package main

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"log"
	"math"
	"net"
	"net/http"
	"net/url"
	"os"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"
	_ "github.com/jackc/pgx/v5/stdlib"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/common/expfmt"
)

// -----------------------------------------------------------------------------
// Config
// -----------------------------------------------------------------------------

type Config struct {
	DSN  string
	Addr string
	Port int

	ConnectTimeout     int
	StatementTimeoutMS int

	TopQueriesLimit     int
	TopSkipEmptyQuery   bool
	TopOnlyActive       bool
	SlowQueryLabelMax   int

	TableSizeEnabled       bool
	TableSizeCacheTTL      time.Duration
	TableSizeBatchSize     int
	TableSizeWorkersOnly   bool
	TableSizeFunction      string
	WorkerDSNTemplate      string
}

var (
	cfg    Config
	gpidRE = regexp.MustCompile(`gpid=(\d+)`)
)

func envStr(key, def string) string {
	if v, ok := os.LookupEnv(key); ok && strings.TrimSpace(v) != "" {
		return v
	}
	return def
}

func envInt(key string, def int) int {
	v := envStr(key, "")
	if v == "" {
		return def
	}

	n, err := strconv.Atoi(v)
	if err != nil {
		log.Printf("WARNING: invalid integer value for %s=%q, using default %d", key, v, def)
		return def
	}

	return n
}

func envBool(key string, def bool) bool {
	v := strings.ToLower(strings.TrimSpace(envStr(key, "")))
	if v == "" {
		return def
	}

	switch v {
	case "1", "true", "yes", "on":
		return true
	case "0", "false", "no", "off":
		return false
	default:
		return def
	}
}

func loadConfig() Config {
	c := Config{
		DSN: envStr(
			"CITUS_DSN",
			"postgresql://postgres@localhost:5432/postgres",
		),
		Addr: envStr("CITUS_EXPORTER_ADDR", "0.0.0.0"),
		Port: envInt("CITUS_EXPORTER_PORT", 9432),

		ConnectTimeout:     envInt("CITUS_CONNECT_TIMEOUT", 5),
		StatementTimeoutMS: envInt("CITUS_STATEMENT_TIMEOUT_MS", 5000),

		TopQueriesLimit:   envInt("TOP_QUERIES_LIMIT", 5),
		TopSkipEmptyQuery: envBool("TOP_SKIP_EMPTY_QUERY", true),
		TopOnlyActive:     envBool("TOP_ONLY_ACTIVE", false),
		SlowQueryLabelMax: envInt("SLOW_QUERY_LABEL_MAX", 1024),

		TableSizeEnabled:     envBool("TABLE_SIZE_ENABLED", true),
		TableSizeCacheTTL:    time.Duration(envInt("TABLE_SIZE_CACHE_TTL_SECONDS", 60)) * time.Second,
		TableSizeBatchSize:   envInt("TABLE_SIZE_BATCH_SIZE", 500),
		TableSizeWorkersOnly: envBool("TABLE_SIZE_WORKERS_ONLY", true),
		TableSizeFunction:    envStr("TABLE_SIZE_FUNCTION", "pg_total_relation_size"),
		WorkerDSNTemplate:    envStr("CITUS_WORKER_DSN_TEMPLATE", ""),
	}

	if c.TopQueriesLimit <= 0 {
		c.TopQueriesLimit = 5
	}

	if c.TableSizeBatchSize <= 0 {
		c.TableSizeBatchSize = 500
	}

	if c.SlowQueryLabelMax < 0 {
		c.SlowQueryLabelMax = 0
	}

	allowedSizeFunctions := map[string]bool{
		"pg_relation_size":       true,
		"pg_total_relation_size": true,
		"pg_table_size":          true,
	}

	if !allowedSizeFunctions[c.TableSizeFunction] {
		log.Printf(
			"WARNING: unknown TABLE_SIZE_FUNCTION=%q, using pg_total_relation_size",
			c.TableSizeFunction,
		)
		c.TableSizeFunction = "pg_total_relation_size"
	}

	return c
}

// -----------------------------------------------------------------------------
// Helpers
// -----------------------------------------------------------------------------

func boolToFloat(b bool) float64 {
	if b {
		return 1
	}
	return 0
}

func nullString(v sql.NullString) string {
	if v.Valid {
		return v.String
	}
	return ""
}

func normalizeNode(nodeID string) string {
	nodeID = strings.TrimSpace(nodeID)
	if nodeID == "" {
		return "unknown"
	}
	return nodeID
}

func sanitizeLabel(s string) string {
	return strings.ToValidUTF8(s, "\uFFFD")
}

func truncateLabel(s string, max int) string {
	s = sanitizeLabel(s)

	if max <= 0 {
		return s
	}

	r := []rune(s)
	if len(r) <= max {
		return s
	}

	return string(r[:max])
}

func humanSize(sizeBytes int64) string {
	size := float64(sizeBytes)

	units := []string{
		"bytes",
		"kB",
		"MB",
		"GB",
		"TB",
		"PB",
	}

	unitIndex := 0

	for math.Abs(size) >= 1024.0 && unitIndex < len(units)-1 {
		size /= 1024.0
		unitIndex++
	}

	return fmt.Sprintf("%.2f %s", size, units[unitIndex])
}

func queryTimeout() time.Duration {
	return time.Duration(cfg.ConnectTimeout)*time.Second +
		time.Duration(cfg.StatementTimeoutMS)*time.Millisecond +
		2*time.Second
}

func openDB(dsn string) (*sql.DB, error) {
	db, err := sql.Open("pgx", dsn)
	if err != nil {
		return nil, err
	}

	db.SetMaxOpenConns(4)
	db.SetMaxIdleConns(1)
	db.SetConnMaxIdleTime(30 * time.Second)

	return db, nil
}

func isCitusInternal(applicationName string) bool {
	app := strings.ToLower(strings.TrimSpace(applicationName))

	if app == "" {
		return false
	}

	if app == "citus_internal" {
		return true
	}

	if strings.HasPrefix(app, "citus_run_command") {
		return true
	}

	if strings.Contains(app, "gpid=") {
		return true
	}

	return false
}

func normalizeApplicationName(applicationName string) string {
	if isCitusInternal(applicationName) {
		return "citus_internal"
	}

	app := strings.TrimSpace(applicationName)
	if app == "" {
		return "unknown"
	}

	return app
}

func extractGpid(applicationName string, sqlGpid string) string {
	sqlGpid = strings.TrimSpace(sqlGpid)
	if sqlGpid != "" {
		return sqlGpid
	}

	match := gpidRE.FindStringSubmatch(applicationName)
	if len(match) > 1 {
		return match[1]
	}

	return ""
}

func sumIntMap(m map[string]int) float64 {
	sum := 0
	for _, v := range m {
		sum += v
	}
	return float64(sum)
}

func escapeSQLString(s string) string {
	return strings.ReplaceAll(s, "'", "''")
}

// -----------------------------------------------------------------------------
// citus_stat_activity collection
// -----------------------------------------------------------------------------

type ActivityRow struct {
	Datname                string
	ClientAddr             string
	Usename                string
	ApplicationName        string
	State                  string
	WaitEventType          string
	WaitEvent              string
	BackendType            string
	NodeID                 string
	Gpid                   string
	BackendXid             string
	XactQueryDiffSeconds   float64
	ExecuteTimeSeconds     float64
	Query                  string
}

type TopQuery struct {
	Rank                      int     `json:"rank"`
	NodeID                    string  `json:"nodeid"`
	Datname                   string  `json:"datname"`
	ClientAddr                string  `json:"client_addr"`
	Usename                   string  `json:"usename"`
	ApplicationName           string  `json:"application_name"`
	ApplicationNameNormalized string  `json:"application_name_normalized"`
	Internal                  bool    `json:"internal"`
	Gpid                      string  `json:"gpid"`
	State                     string  `json:"state"`
	WaitEventType             string  `json:"wait_event_type"`
	WaitEvent                 string  `json:"wait_event"`
	BackendType               string  `json:"backend_type"`
	BackendXid                string  `json:"backend_xid"`
	XactQueryDiffSeconds      float64 `json:"xact_query_diff_seconds"`
	ExecuteTimeSeconds        float64 `json:"execute_time_seconds"`
	Query                     string  `json:"query"`
}

type ActivityStats struct {
	Nodes                     map[string]struct{}
	TotalByNode               map[string]int
	SimpleByNode              map[string]int
	InterconnectByNode        map[string]int
	BlockedByNode             map[string]int
	DistributedSessionsTotal  int
	DistributedSessionsByNode map[string]int
	TopQueries                []TopQuery
}

const activitySQL = `
SELECT
    datname,
    client_addr::text AS client_addr,
    usename,
    application_name,
    state,
    wait_event_type,
    wait_event,
    backend_type,
    nodeid::text AS nodeid,
    substring(application_name FROM 'gpid=([0-9]+)') AS gpid,
    backend_xid::text AS backend_xid,
    COALESCE(
        EXTRACT(EPOCH FROM (query_start - xact_start)),
        0
    )::float AS xact_query_diff_seconds,
    COALESCE(
        EXTRACT(EPOCH FROM (clock_timestamp() - query_start)),
        0
    )::float AS execute_time_seconds,
    query
FROM citus_stat_activity
WHERE backend_type = 'client backend'
`

func fetchActivityRows(ctx context.Context) ([]ActivityRow, error) {
	db, err := openDB(cfg.DSN)
	if err != nil {
		return nil, err
	}
	defer db.Close()

	rows, err := db.QueryContext(ctx, activitySQL)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	result := make([]ActivityRow, 0, 256)

	for rows.Next() {
		var (
			datname         sql.NullString
			clientAddr      sql.NullString
			usename         sql.NullString
			applicationName sql.NullString
			state           sql.NullString
			waitEventType   sql.NullString
			waitEvent       sql.NullString
			backendType     sql.NullString
			nodeID          sql.NullString
			gpid            sql.NullString
			backendXid      sql.NullString
			query           sql.NullString

			xactQueryDiffSeconds float64
			executeTimeSeconds   float64
		)

		err := rows.Scan(
			&datname,
			&clientAddr,
			&usename,
			&applicationName,
			&state,
			&waitEventType,
			&waitEvent,
			&backendType,
			&nodeID,
			&gpid,
			&backendXid,
			&xactQueryDiffSeconds,
			&executeTimeSeconds,
			&query,
		)
		if err != nil {
			return nil, err
		}

		result = append(result, ActivityRow{
			Datname:              nullString(datname),
			ClientAddr:           nullString(clientAddr),
			Usename:              nullString(usename),
			ApplicationName:      nullString(applicationName),
			State:                nullString(state),
			WaitEventType:        nullString(waitEventType),
			WaitEvent:            nullString(waitEvent),
			BackendType:          nullString(backendType),
			NodeID:               nullString(nodeID),
			Gpid:                 nullString(gpid),
			BackendXid:           nullString(backendXid),
			XactQueryDiffSeconds: xactQueryDiffSeconds,
			ExecuteTimeSeconds:   executeTimeSeconds,
			Query:                nullString(query),
		})
	}

	return result, rows.Err()
}

func computeStats(rows []ActivityRow) *ActivityStats {
	stats := &ActivityStats{
		Nodes:                     make(map[string]struct{}),
		TotalByNode:               make(map[string]int),
		SimpleByNode:              make(map[string]int),
		InterconnectByNode:        make(map[string]int),
		BlockedByNode:             make(map[string]int),
		DistributedSessionsByNode: make(map[string]int),
		TopQueries:                []TopQuery{},
	}

	distributedGpidsGlobal := make(map[string]struct{})
	distributedGpidsByNode := make(map[string]map[string]struct{})

	topCandidates := []TopQuery{}

	for _, row := range rows {
		node := normalizeNode(row.NodeID)
		stats.Nodes[node] = struct{}{}
		stats.TotalByNode[node]++

		applicationName := row.ApplicationName
		gpid := extractGpid(applicationName, row.Gpid)
		internal := isCitusInternal(applicationName)

		if internal {
			stats.InterconnectByNode[node]++

			if gpid != "" {
				distributedGpidsGlobal[gpid] = struct{}{}

				if distributedGpidsByNode[node] == nil {
					distributedGpidsByNode[node] = make(map[string]struct{})
				}

				distributedGpidsByNode[node][gpid] = struct{}{}
			}
		} else {
			stats.SimpleByNode[node]++
		}

		waitEventType := strings.ToLower(strings.TrimSpace(row.WaitEventType))
		waitEvent := strings.ToLower(strings.TrimSpace(row.WaitEvent))

		if waitEventType == "lock" && waitEvent == "transactionid" {
			stats.BlockedByNode[node]++
		}

		state := strings.ToLower(strings.TrimSpace(row.State))
		queryText := row.Query

		if cfg.TopOnlyActive && state != "active" {
			continue
		}

		if cfg.TopSkipEmptyQuery && strings.TrimSpace(queryText) == "" {
			continue
		}

		topCandidates = append(topCandidates, TopQuery{
			NodeID:                    node,
			Datname:                   row.Datname,
			ClientAddr:                row.ClientAddr,
			Usename:                   row.Usename,
			ApplicationName:           applicationName,
			ApplicationNameNormalized: normalizeApplicationName(applicationName),
			Internal:                  internal,
			Gpid:                      gpid,
			State:                     row.State,
			WaitEventType:             row.WaitEventType,
			WaitEvent:                 row.WaitEvent,
			BackendType:               row.BackendType,
			BackendXid:                row.BackendXid,
			XactQueryDiffSeconds:      row.XactQueryDiffSeconds,
			ExecuteTimeSeconds:        row.ExecuteTimeSeconds,
			Query:                     queryText,
		})
	}

	sort.Slice(topCandidates, func(i, j int) bool {
		if topCandidates[i].ExecuteTimeSeconds != topCandidates[j].ExecuteTimeSeconds {
			return topCandidates[i].ExecuteTimeSeconds > topCandidates[j].ExecuteTimeSeconds
		}

		if topCandidates[i].NodeID != topCandidates[j].NodeID {
			return topCandidates[i].NodeID < topCandidates[j].NodeID
		}

		return topCandidates[i].ApplicationName < topCandidates[j].ApplicationName
	})

	if len(topCandidates) > cfg.TopQueriesLimit {
		topCandidates = topCandidates[:cfg.TopQueriesLimit]
	}

	for i := range topCandidates {
		topCandidates[i].Rank = i + 1
	}

	stats.TopQueries = topCandidates
	stats.DistributedSessionsTotal = len(distributedGpidsGlobal)

	for node, gpids := range distributedGpidsByNode {
		stats.DistributedSessionsByNode[node] = len(gpids)
	}

	return stats
}

// -----------------------------------------------------------------------------
// Table sizes
// -----------------------------------------------------------------------------

type PlacementRow struct {
	NodeID              string
	NodeName            string
	NodePort            int
	LogicalRelID        string
	SchemaName          string
	TableName           string
	ShardID             int64
	ShardRelationQuoted string
}

type nodeKey struct {
	NodeID   string
	NodeName string
	NodePort int
}

type shardItem struct {
	Table         string
	ShardRelation string
}

type NodeTableSize struct {
	NodeID     string `json:"nodeid"`
	NodeName   string `json:"nodename"`
	NodePort   int    `json:"nodeport"`
	Table      string `json:"table"`
	SizeBytes  int64  `json:"size_bytes"`
	SizePretty string `json:"size_pretty"`
	ShardCount int    `json:"shard_count"`
}

type GlobalTableSize struct {
	Table      string `json:"table"`
	SizeBytes  int64  `json:"size_bytes"`
	SizePretty string `json:"size_pretty"`
	ShardCount int    `json:"shard_count"`
}

type TableSizeError struct {
	NodeID   string `json:"nodeid"`
	NodeName string `json:"nodename"`
	NodePort int    `json:"nodeport"`
	Error    string `json:"error"`
}

type TableStats struct {
	Enabled      bool              `json:"enabled"`
	Success      bool              `json:"success"`
	SizeFunction string            `json:"size_function"`
	PerNode      []NodeTableSize   `json:"per_node"`
	Global       []GlobalTableSize `json:"global"`
	Errors       []TableSizeError  `json:"errors"`
	Timestamp    float64           `json:"timestamp"`
	Cached       bool              `json:"cached"`
	StaleError   string            `json:"stale_error,omitempty"`
}

var (
	tableCacheMu     sync.Mutex
	tableCollectMu   sync.Mutex
	tableCache       *TableStats
	tableCacheTime   time.Time
)

func fetchPlacementRows(ctx context.Context) ([]PlacementRow, error) {
	workerFilter := ""
	if cfg.TableSizeWorkersOnly {
		workerFilter = "AND n.groupid > 0"
	}

	q := `
SELECT
    n.nodeid::text AS nodeid,
    n.nodename,
    n.nodeport,
    s.logicalrelid::text AS logicalrelid,
    ns.nspname AS schema_name,
    c.relname AS table_name,
    s.shardid,
    format(
        '%I.%I',
        ns.nspname,
        c.relname || '_' || s.shardid
    ) AS shard_relation_quoted
FROM pg_dist_node n
JOIN pg_dist_placement p
    ON n.groupid = p.groupid
JOIN pg_dist_shard s
    ON p.shardid = s.shardid
JOIN pg_class c
    ON c.oid = s.logicalrelid
JOIN pg_namespace ns
    ON ns.oid = c.relnamespace
WHERE n.noderole = 'primary'
` + workerFilter + `
ORDER BY
    n.nodeid,
    s.logicalrelid,
    s.shardid
`

	db, err := openDB(cfg.DSN)
	if err != nil {
		return nil, err
	}
	defer db.Close()

	rows, err := db.QueryContext(ctx, q)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	result := make([]PlacementRow, 0, 256)

	for rows.Next() {
		var (
			nodeID              string
			nodeName            string
			nodePort            int
			logicalRelID        string
			schemaName          string
			tableName           string
			shardID             int64
			shardRelationQuoted string
		)

		err := rows.Scan(
			&nodeID,
			&nodeName,
			&nodePort,
			&logicalRelID,
			&schemaName,
			&tableName,
			&shardID,
			&shardRelationQuoted,
		)
		if err != nil {
			return nil, err
		}

		result = append(result, PlacementRow{
			NodeID:              nodeID,
			NodeName:            nodeName,
			NodePort:            nodePort,
			LogicalRelID:        logicalRelID,
			SchemaName:          schemaName,
			TableName:           tableName,
			ShardID:             shardID,
			ShardRelationQuoted: shardRelationQuoted,
		})
	}

	return result, rows.Err()
}

func baseURLParts() (dbname, user, password string) {
	u, err := url.Parse(cfg.DSN)
	if err != nil {
		return "", "", ""
	}

	if u.Scheme != "postgres" && u.Scheme != "postgresql" {
		return "", "", ""
	}

	dbname = strings.TrimPrefix(u.Path, "/")

	if u.User != nil {
		user = u.User.Username()
		password, _ = u.User.Password()
	}

	return dbname, user, password
}

func buildWorkerDSN(host string, port int) (string, error) {
	if cfg.WorkerDSNTemplate != "" {
		dbname, user, password := baseURLParts()

		replacer := strings.NewReplacer(
			"{host}", host,
			"{port}", strconv.Itoa(port),
			"{dbname}", dbname,
			"{user}", user,
			"{password}", password,
		)

		return replacer.Replace(cfg.WorkerDSNTemplate), nil
	}

	u, err := url.Parse(cfg.DSN)
	if err != nil {
		return "", err
	}

	if u.Scheme != "postgres" && u.Scheme != "postgresql" {
		return "", fmt.Errorf(
			"CITUS_DSN must be a postgres:// URL or set CITUS_WORKER_DSN_TEMPLATE",
		)
	}

	u.Host = net.JoinHostPort(host, strconv.Itoa(port))

	return u.String(), nil
}

func buildWorkerUnionQuery(batch []shardItem, sizeFunc string) string {
	var sb strings.Builder

	for i, item := range batch {
		if i > 0 {
			sb.WriteString(" UNION ALL ")
		}

		sb.WriteString(fmt.Sprintf(
			"SELECT %d AS idx, COALESCE(%s(to_regclass('%s')), 0) AS size_bytes",
			i,
			sizeFunc,
			escapeSQLString(item.ShardRelation),
		))
	}

	return sb.String()
}

func collectTableSizes() (*TableStats, error) {
	ctx, cancel := context.WithTimeout(context.Background(), queryTimeout())
	defer cancel()

	placementRows, err := fetchPlacementRows(ctx)
	if err != nil {
		return nil, err
	}

	nodes := make(map[nodeKey][]shardItem)

	for _, row := range placementRows {
		key := nodeKey{
			NodeID:   row.NodeID,
			NodeName: row.NodeName,
			NodePort: row.NodePort,
		}

		tableLabel := row.SchemaName + "." + row.TableName

		nodes[key] = append(nodes[key], shardItem{
			Table:         tableLabel,
			ShardRelation: row.ShardRelationQuoted,
		})
	}

	stats := &TableStats{
		Enabled:      true,
		SizeFunction: cfg.TableSizeFunction,
		PerNode:      []NodeTableSize{},
		Global:       []GlobalTableSize{},
		Errors:       []TableSizeError{},
	}

	globalSizes := make(map[string]int64)
	globalShardCounts := make(map[string]int)

	for key, items := range nodes {
		tableSizes := make(map[string]int64)
		tableShardCounts := make(map[string]int)

		dsn, err := buildWorkerDSN(key.NodeName, key.NodePort)
		if err != nil {
			stats.Errors = append(stats.Errors, TableSizeError{
				NodeID:   key.NodeID,
				NodeName: key.NodeName,
				NodePort: key.NodePort,
				Error:    err.Error(),
			})
			continue
		}

		db, err := openDB(dsn)
		if err != nil {
			stats.Errors = append(stats.Errors, TableSizeError{
				NodeID:   key.NodeID,
				NodeName: key.NodeName,
				NodePort: key.NodePort,
				Error:    err.Error(),
			})
			continue
		}

		var nodeErr error

		for start := 0; start < len(items); start += cfg.TableSizeBatchSize {
			end := start + cfg.TableSizeBatchSize
			if end > len(items) {
				end = len(items)
			}

			batch := items[start:end]
			if len(batch) == 0 {
				continue
			}

			q := buildWorkerUnionQuery(batch, cfg.TableSizeFunction)

			ctx, cancel := context.WithTimeout(context.Background(), queryTimeout())
			rows, err := db.QueryContext(ctx, q)
			if err != nil {
				cancel()
				nodeErr = err
				break
			}

			var scanErr error

			for rows.Next() {
				var (
					idx       int
					sizeBytes int64
				)

				if err := rows.Scan(&idx, &sizeBytes); err != nil {
					scanErr = err
					break
				}

				if idx < 0 || idx >= len(batch) {
					continue
				}

				item := batch[idx]
				tableSizes[item.Table] += sizeBytes
				tableShardCounts[item.Table]++
			}

			if scanErr == nil {
				scanErr = rows.Err()
			}

			rows.Close()
			cancel()

			if scanErr != nil {
				nodeErr = scanErr
				break
			}
		}

		db.Close()

		if nodeErr != nil {
			stats.Errors = append(stats.Errors, TableSizeError{
				NodeID:   key.NodeID,
				NodeName: key.NodeName,
				NodePort: key.NodePort,
				Error:    nodeErr.Error(),
			})
			continue
		}

		tables := make([]string, 0, len(tableSizes))
		for table := range tableSizes {
			tables = append(tables, table)
		}

		sort.Strings(tables)

		for _, table := range tables {
			sizeBytes := tableSizes[table]
			shardCount := tableShardCounts[table]

			stats.PerNode = append(stats.PerNode, NodeTableSize{
				NodeID:     key.NodeID,
				NodeName:   key.NodeName,
				NodePort:   key.NodePort,
				Table:      table,
				SizeBytes:  sizeBytes,
				SizePretty: humanSize(sizeBytes),
				ShardCount: shardCount,
			})

			globalSizes[table] += sizeBytes
			globalShardCounts[table] += shardCount
		}
	}

	globalTables := make([]string, 0, len(globalSizes))
	for table := range globalSizes {
		globalTables = append(globalTables, table)
	}

	sort.Strings(globalTables)

	for _, table := range globalTables {
		sizeBytes := globalSizes[table]

		stats.Global = append(stats.Global, GlobalTableSize{
			Table:      table,
			SizeBytes:  sizeBytes,
			SizePretty: humanSize(sizeBytes),
			ShardCount: globalShardCounts[table],
		})
	}

	stats.Success = len(stats.Errors) == 0

	return stats, nil
}

func copyTableStats(src *TableStats) *TableStats {
	if src == nil {
		return nil
	}

	dst := *src
	return &dst
}

func getTableSizeStats(force bool) *TableStats {
	if !cfg.TableSizeEnabled {
		return &TableStats{
			Enabled:   false,
			Success:   false,
			PerNode:   []NodeTableSize{},
			Global:    []GlobalTableSize{},
			Errors:    []TableSizeError{},
			Timestamp: float64(time.Now().Unix()),
			Cached:    false,
		}
	}

	tableCacheMu.Lock()

	if !force && tableCache != nil && time.Since(tableCacheTime) < cfg.TableSizeCacheTTL {
		result := copyTableStats(tableCache)
		result.Cached = true
		tableCacheMu.Unlock()
		return result
	}

	tableCacheMu.Unlock()

	tableCollectMu.Lock()
	defer tableCollectMu.Unlock()

	tableCacheMu.Lock()

	if !force && tableCache != nil && time.Since(tableCacheTime) < cfg.TableSizeCacheTTL {
		result := copyTableStats(tableCache)
		result.Cached = true
		tableCacheMu.Unlock()
		return result
	}

	tableCacheMu.Unlock()

	stats, err := collectTableSizes()
	if err != nil {
		log.Printf("ERROR: failed to collect Citus table sizes: %v", err)

		tableCacheMu.Lock()
		stale := tableCache
		tableCacheMu.Unlock()

		if stale != nil {
			result := copyTableStats(stale)
			result.Cached = true
			result.StaleError = err.Error()
			return result
		}

		return &TableStats{
			Enabled:      true,
			Success:      false,
			SizeFunction: cfg.TableSizeFunction,
			PerNode:      []NodeTableSize{},
			Global:       []GlobalTableSize{},
			Errors: []TableSizeError{
				{
					Error: err.Error(),
				},
			},
			Timestamp: float64(time.Now().Unix()),
			Cached:    false,
		}
	}

	stats.Timestamp = float64(time.Now().Unix())
	stats.Cached = false

	tableCacheMu.Lock()
	tableCache = stats
	tableCacheTime = time.Now()
	tableCacheMu.Unlock()

	return stats
}

// -----------------------------------------------------------------------------
// Prometheus registry
// -----------------------------------------------------------------------------

func addTableSizeMetrics(reg *prometheus.Registry, tableStats *TableStats) {
	if tableStats == nil {
		return
	}

	if !tableStats.Enabled {
		return
	}

	tableSizeUp := prometheus.NewGauge(prometheus.GaugeOpts{
		Name: "citus_table_size_up",
		Help: "1 if Citus table size collection was successful",
	})
	tableSizeUp.Set(boolToFloat(tableStats.Success))
	reg.MustRegister(tableSizeUp)

	if tableStats.Timestamp > 0 {
		lastTimestamp := prometheus.NewGauge(prometheus.GaugeOpts{
			Name: "citus_table_size_last_success_timestamp_seconds",
			Help: "Unix timestamp of last Citus table size collection",
		})
		lastTimestamp.Set(tableStats.Timestamp)
		reg.MustRegister(lastTimestamp)
	}

	nodeErrors := prometheus.NewGauge(prometheus.GaugeOpts{
		Name: "citus_table_size_node_errors",
		Help: "Number of worker nodes with table size collection errors",
	})
	nodeErrors.Set(float64(len(tableStats.Errors)))
	reg.MustRegister(nodeErrors)

	tableSizeBytes := prometheus.NewGaugeVec(
		prometheus.GaugeOpts{
			Name: "citus_table_size_bytes",
			Help: "Citus distributed table size in bytes by node and table",
		},
		[]string{"nodeid", "table"},
	)
	reg.MustRegister(tableSizeBytes)

	tableShardCount := prometheus.NewGaugeVec(
		prometheus.GaugeOpts{
			Name: "citus_table_shard_count",
			Help: "Number of shards used for table size aggregation by node and table",
		},
		[]string{"nodeid", "table"},
	)
	reg.MustRegister(tableShardCount)

	for _, row := range tableStats.PerNode {
		tableSizeBytes.WithLabelValues(
			row.NodeID,
			row.Table,
		).Set(float64(row.SizeBytes))

		tableShardCount.WithLabelValues(
			row.NodeID,
			row.Table,
		).Set(float64(row.ShardCount))
	}

	tableSizeAllBytes := prometheus.NewGaugeVec(
		prometheus.GaugeOpts{
			Name: "citus_table_size_all_bytes",
			Help: "Global Citus distributed table size in bytes across all nodes",
		},
		[]string{"table"},
	)
	reg.MustRegister(tableSizeAllBytes)

	tableShardCountAll := prometheus.NewGaugeVec(
		prometheus.GaugeOpts{
			Name: "citus_table_shard_count_all",
			Help: "Number of shards used for global table size aggregation",
		},
		[]string{"table"},
	)
	reg.MustRegister(tableShardCountAll)

	for _, row := range tableStats.Global {
		tableSizeAllBytes.WithLabelValues(
			row.Table,
		).Set(float64(row.SizeBytes))

		tableShardCountAll.WithLabelValues(
			row.Table,
		).Set(float64(row.ShardCount))
	}
}

func buildActivityRegistry(stats *ActivityStats, tableStats *TableStats) *prometheus.Registry {
	reg := prometheus.NewRegistry()

	up := prometheus.NewGauge(prometheus.GaugeOpts{
		Name: "citus_up",
		Help: "1 if citus_stat_activity was queried successfully",
	})
	up.Set(1)
	reg.MustRegister(up)

	sessionsTotal := prometheus.NewGaugeVec(
		prometheus.GaugeOpts{
			Name: "citus_sessions",
			Help: "Total client backend sessions by Citus node",
		},
		[]string{"nodeid"},
	)
	reg.MustRegister(sessionsTotal)

	sessionsSimple := prometheus.NewGaugeVec(
		prometheus.GaugeOpts{
			Name: "citus_sessions_simple",
			Help: "Simple sessions, not Citus internal, by Citus node",
		},
		[]string{"nodeid"},
	)
	reg.MustRegister(sessionsSimple)

	sessionsInterconnect := prometheus.NewGaugeVec(
		prometheus.GaugeOpts{
			Name: "citus_sessions_interconnect",
			Help: "Citus internal sessions by Citus node",
		},
		[]string{"nodeid"},
	)
	reg.MustRegister(sessionsInterconnect)

	blockedByNode := prometheus.NewGaugeVec(
		prometheus.GaugeOpts{
			Name: "citus_processes_blocked_transactionid",
			Help: "Processes waiting on Lock/transactionid by Citus node",
		},
		[]string{"nodeid"},
	)
	reg.MustRegister(blockedByNode)

	distributedTotal := prometheus.NewGauge(prometheus.GaugeOpts{
		Name: "citus_distributed_sessions",
		Help: "Unique gpid values extracted from Citus internal application_name",
	})
	reg.MustRegister(distributedTotal)

	distributedByNode := prometheus.NewGaugeVec(
		prometheus.GaugeOpts{
			Name: "citus_distributed_sessions_by_node",
			Help: "Unique gpid values extracted from Citus internal application_name by Citus node",
		},
		[]string{"nodeid"},
	)
	reg.MustRegister(distributedByNode)

	nodes := make([]string, 0, len(stats.Nodes))
	for node := range stats.Nodes {
		nodes = append(nodes, node)
	}

	sort.Strings(nodes)

	for _, node := range nodes {
		sessionsTotal.WithLabelValues(node).Set(float64(stats.TotalByNode[node]))
		sessionsSimple.WithLabelValues(node).Set(float64(stats.SimpleByNode[node]))
		sessionsInterconnect.WithLabelValues(node).Set(float64(stats.InterconnectByNode[node]))
		blockedByNode.WithLabelValues(node).Set(float64(stats.BlockedByNode[node]))
		distributedByNode.WithLabelValues(node).Set(float64(stats.DistributedSessionsByNode[node]))
	}

	distributedTotal.Set(float64(stats.DistributedSessionsTotal))

	sessionsAll := prometheus.NewGauge(prometheus.GaugeOpts{
		Name: "citus_sessions_all",
		Help: "Total client backend sessions in cluster",
	})
	sessionsAll.Set(sumIntMap(stats.TotalByNode))
	reg.MustRegister(sessionsAll)

	sessionsSimpleAll := prometheus.NewGauge(prometheus.GaugeOpts{
		Name: "citus_sessions_simple_all",
		Help: "Total simple sessions in cluster",
	})
	sessionsSimpleAll.Set(sumIntMap(stats.SimpleByNode))
	reg.MustRegister(sessionsSimpleAll)

	sessionsInterconnectAll := prometheus.NewGauge(prometheus.GaugeOpts{
		Name: "citus_sessions_interconnect_all",
		Help: "Total Citus internal sessions in cluster",
	})
	sessionsInterconnectAll.Set(sumIntMap(stats.InterconnectByNode))
	reg.MustRegister(sessionsInterconnectAll)

	blockedAll := prometheus.NewGauge(prometheus.GaugeOpts{
		Name: "citus_processes_blocked_transactionid_all",
		Help: "Total processes blocked on Lock/transactionid in cluster",
	})
	blockedAll.Set(sumIntMap(stats.BlockedByNode))
	reg.MustRegister(blockedAll)

	slowQuery := prometheus.NewGaugeVec(
		prometheus.GaugeOpts{
			Name: "citus_query_slow_seconds",
			Help: "Top slowest queries by execute_time_seconds",
		},
		[]string{
			"rank",
			"nodeid",
			"datname",
			"usename",
			"application_name_normalized",
			"query",
		},
	)
	reg.MustRegister(slowQuery)

	for _, q := range stats.TopQueries {
		slowQuery.WithLabelValues(
			strconv.Itoa(q.Rank),
			sanitizeLabel(q.NodeID),
			sanitizeLabel(q.Datname),
			sanitizeLabel(q.Usename),
			sanitizeLabel(q.ApplicationNameNormalized),
			truncateLabel(q.Query, cfg.SlowQueryLabelMax),
		).Set(q.ExecuteTimeSeconds)
	}

	addTableSizeMetrics(reg, tableStats)

	return reg
}

// -----------------------------------------------------------------------------
// HTTP handlers
// -----------------------------------------------------------------------------

func writeJSON(w http.ResponseWriter, status int, v interface{}) {
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.WriteHeader(status)

	enc := json.NewEncoder(w)
	enc.SetEscapeHTML(false)
	enc.SetIndent("", "  ")

	if err := enc.Encode(v); err != nil {
		log.Printf("ERROR: failed to encode JSON response: %v", err)
	}
}

func writePrometheusRegistry(w http.ResponseWriter, r *http.Request, reg *prometheus.Registry) {
	mfs, err := reg.Gather()
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}

	contentType := expfmt.Negotiate(r.Header)
	w.Header().Set("Content-Type", string(contentType))
	w.WriteHeader(http.StatusOK)

	enc := expfmt.NewEncoder(w, contentType)

	for _, mf := range mfs {
		if err := enc.Encode(mf); err != nil {
			log.Printf("ERROR: failed to encode Prometheus metric family: %v", err)
			return
		}
	}
}

func metricsHandler(w http.ResponseWriter, r *http.Request) {
	ctx, cancel := context.WithTimeout(r.Context(), queryTimeout())
	defer cancel()

	rows, err := fetchActivityRows(ctx)
	if err != nil {
		log.Printf("ERROR: failed to collect citus_stat_activity metrics: %v", err)

		reg := prometheus.NewRegistry()

		up := prometheus.NewGauge(prometheus.GaugeOpts{
			Name: "citus_up",
			Help: "1 if citus_stat_activity was queried successfully",
		})
		up.Set(0)
		reg.MustRegister(up)

		lastError := prometheus.NewGauge(prometheus.GaugeOpts{
			Name: "citus_exporter_last_error_timestamp_seconds",
			Help: "Unix timestamp of last collection error",
		})
		lastError.Set(float64(time.Now().Unix()))
		reg.MustRegister(lastError)

		writePrometheusRegistry(w, r, reg)
		return
	}

	stats := computeStats(rows)

	var tableStats *TableStats

	if cfg.TableSizeEnabled {
		tableStats = getTableSizeStats(false)
	}

	reg := buildActivityRegistry(stats, tableStats)
	writePrometheusRegistry(w, r, reg)
}

func slowQueriesHandler(w http.ResponseWriter, r *http.Request) {
	ctx, cancel := context.WithTimeout(r.Context(), queryTimeout())
	defer cancel()

	rows, err := fetchActivityRows(ctx)
	if err != nil {
		log.Printf("ERROR: failed to collect slow queries: %v", err)
		writeJSON(w, http.StatusInternalServerError, map[string]string{
			"error": err.Error(),
		})
		return
	}

	stats := computeStats(rows)

	payload := map[string]interface{}{
		"limit":                cfg.TopQueriesLimit,
		"top_only_active":      cfg.TopOnlyActive,
		"top_skip_empty_query": cfg.TopSkipEmptyQuery,
		"top_queries":          stats.TopQueries,
	}

	writeJSON(w, http.StatusOK, payload)
}

func tableSizesHandler(w http.ResponseWriter, r *http.Request) {
	force := false

	v := strings.ToLower(strings.TrimSpace(r.URL.Query().Get("force")))
	switch v {
	case "1", "true", "yes", "on":
		force = true
	}

	stats := getTableSizeStats(force)
	writeJSON(w, http.StatusOK, stats)
}

func healthHandler(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "text/plain; charset=utf-8")
	w.WriteHeader(http.StatusOK)
	w.Write([]byte("ok"))
}

// -----------------------------------------------------------------------------
// main
// -----------------------------------------------------------------------------

func main() {
	cfg = loadConfig()

	mux := http.NewServeMux()

	mux.HandleFunc("/metrics", metricsHandler)
	mux.HandleFunc("/slow-queries", slowQueriesHandler)
	mux.HandleFunc("/table-sizes", tableSizesHandler)
	mux.HandleFunc("/health", healthHandler)

	addr := fmt.Sprintf("%s:%d", cfg.Addr, cfg.Port)

	server := &http.Server{
		Addr:    addr,
		Handler: mux,
	}

	log.Printf("Starting citus_exporter on %s", addr)

	if err := server.ListenAndServe(); err != nil {
		log.Fatal(err)
	}
}