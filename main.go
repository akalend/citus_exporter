package main

import (
	"context"
	"database/sql"
	"flag"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"

	_ "github.com/jackc/pgx/v5/stdlib"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promhttp"
)

const namespace = "citus_exporter"

type Exporter struct {
	db      *sql.DB
	logger  *slog.Logger
	timeout time.Duration
	view    string

	mu          sync.Mutex
	labelNames  []string
	query       string
	metricCount int

	upDesc                  *prometheus.Desc
	scrapeDurationDesc      *prometheus.Desc
	scrapeSuccessDesc       *prometheus.Desc
	sessionsDesc            *prometheus.Desc
	maxQueryAgeDesc         *prometheus.Desc
	maxTransactionAgeDesc   *prometheus.Desc
	activeSessionsDesc      *prometheus.Desc
	idleSessionsDesc        *prometheus.Desc
	idleInTxSessionsDesc    *prometheus.Desc
	lockWaitingSessionsDesc *prometheus.Desc
}

type rowSample struct {
	labelValues []string
	metrics     []float64
}

func main() {
	listen := flag.String("listen", ":9432", "HTTP listen address")
	dsn := flag.String("dsn", "", "PostgreSQL DSN, e.g. postgres://user:pass@host:5432/postgres?sslmode=disable")
	view := flag.String("view", "citus_stat_activity", "Citus activity view/table to query")
	timeout := flag.String("timeout", "5s", "query timeout")
	logLevel := flag.String("log-level", "info", "debug|info|warn|error")
	flag.Parse()

	queryTimeout, err := time.ParseDuration(*timeout)
	if err != nil {
		fmt.Fprintf(os.Stderr, "invalid --timeout: %v\n", err)
		os.Exit(1)
	}

	if *dsn == "" {
		*dsn = os.Getenv("CITUS_EXPORTER_DSN")
	}
	if *dsn == "" {
		*dsn = os.Getenv("DATABASE_URL")
	}
	if *dsn == "" {
		fmt.Fprintln(os.Stderr, "DSN is empty: set --dsn, CITUS_EXPORTER_DSN, or DATABASE_URL")
		os.Exit(1)
	}

	var level slog.Level
	switch strings.ToLower(*logLevel) {
	case "debug":
		level = slog.LevelDebug
	case "warn":
		level = slog.LevelWarn
	case "error":
		level = slog.LevelError
	default:
		level = slog.LevelInfo
	}

	logger := slog.New(slog.NewTextHandler(os.Stdout, &slog.HandlerOptions{Level: level}))

	exporter, err := NewExporter(*dsn, *view, queryTimeout, logger)
	if err != nil {
		logger.Error("failed to initialize exporter", "err", err)
		os.Exit(1)
	}

	prometheus.MustRegister(exporter)

	mux := http.NewServeMux()
	mux.Handle("/metrics", promhttp.Handler())
	mux.HandleFunc("/", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/html; charset=utf-8")
		_, _ = w.Write([]byte(`<html><head><title>Citus Exporter</title></head><body><h1>Citus Exporter</h1><p><a href="/metrics">/metrics</a></p></body></html>`))
	})

	srv := &http.Server{
		Addr:              *listen,
		Handler:           mux,
		ReadHeaderTimeout: 10 * time.Second,
	}

	go func() {
		logger.Info("starting citus_exporter", "addr", *listen, "view", *view)
		if err := srv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			logger.Error("http server failed", "err", err)
			os.Exit(1)
		}
	}()

	stop := make(chan os.Signal, 1)
	signal.Notify(stop, os.Interrupt, syscall.SIGTERM)
	<-stop

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	_ = srv.Shutdown(ctx)
	_ = exporter.db.Close()

	logger.Info("stopped")
}

func NewExporter(dsn, view string, timeout time.Duration, logger *slog.Logger) (*Exporter, error) {
	db, err := sql.Open("pgx", dsn)
	if err != nil {
		return nil, fmt.Errorf("open db: %w", err)
	}

	db.SetMaxOpenConns(2)
	db.SetMaxIdleConns(1)
	db.SetConnMaxLifetime(5 * time.Minute)

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	if err := db.PingContext(ctx); err != nil {
		_ = db.Close()
		return nil, fmt.Errorf("ping db: %w", err)
	}

	e := &Exporter{
		db:          db,
		logger:      logger,
		timeout:     timeout,
		view:        view,
		metricCount: 7,
	}

	if err := e.prepare(ctx); err != nil {
		_ = db.Close()
		return nil, err
	}

	return e, nil
}

func (e *Exporter) prepare(ctx context.Context) error {
	rows, err := e.db.QueryContext(
		ctx,
		fmt.Sprintf("SELECT * FROM %s WHERE 1=0", quoteRelation(e.view)),
	)
	if err != nil {
		return fmt.Errorf("introspect view %s: %w", e.view, err)
	}

	cols, err := rows.Columns()
	_ = rows.Close()
	if err != nil {
		return fmt.Errorf("get columns: %w", err)
	}

	has := make(map[string]bool, len(cols))
	for _, c := range cols {
		has[strings.ToLower(c)] = true
	}

	// Только относительно безопасные label'ы.
	// query, pid, global_pid, client_addr и т.п. сознательно не берем,
	// чтобы не раздуть cardinality в Prometheus.
	candidates := []string{
		"datname",
		"usename",
		"application_name",
		"state",
		"wait_event_type",
		"wait_event",
		"backend_type",
		"nodename",
		"nodeid",
		"transaction_state",
	}

	for _, c := range candidates {
		if has[c] {
			e.labelNames = append(e.labelNames, c)
		}
	}

	var selectExprs []string
	for _, c := range e.labelNames {
		selectExprs = append(
			selectExprs,
			fmt.Sprintf("COALESCE(%s::text, '') AS %s", quoteIdent(c), quoteIdent(c)),
		)
	}

	metricExprs := []string{
		"COUNT(*) AS sessions",
	}

	if has["query_start"] {
		metricExprs = append(
			metricExprs,
			"COALESCE(MAX(EXTRACT(EPOCH FROM (now() - query_start))), 0) AS max_query_age_seconds",
		)
	} else {
		metricExprs = append(metricExprs, "0 AS max_query_age_seconds")
	}

	if has["xact_start"] {
		metricExprs = append(
			metricExprs,
			"COALESCE(MAX(EXTRACT(EPOCH FROM (now() - xact_start))), 0) AS max_transaction_age_seconds",
		)
	} else {
		metricExprs = append(metricExprs, "0 AS max_transaction_age_seconds")
	}

	if has["state"] {
		metricExprs = append(metricExprs,
			"COALESCE(SUM(CASE WHEN state = 'active' THEN 1 ELSE 0 END), 0) AS active_sessions",
			"COALESCE(SUM(CASE WHEN state = 'idle' THEN 1 ELSE 0 END), 0) AS idle_sessions",
			"COALESCE(SUM(CASE WHEN state IN ('idle in transaction', 'idle in transaction (aborted)') THEN 1 ELSE 0 END), 0) AS idle_in_transaction_sessions",
		)
	} else {
		metricExprs = append(metricExprs,
			"0 AS active_sessions",
			"0 AS idle_sessions",
			"0 AS idle_in_transaction_sessions",
		)
	}

	if has["wait_event_type"] {
		metricExprs = append(
			metricExprs,
			"COALESCE(SUM(CASE WHEN wait_event_type = 'Lock' THEN 1 ELSE 0 END), 0) AS lock_waiting_sessions",
		)
	} else {
		metricExprs = append(metricExprs, "0 AS lock_waiting_sessions")
	}

	allExprs := append(selectExprs, metricExprs...)

	query := fmt.Sprintf(
		"SELECT %s FROM %s",
		strings.Join(allExprs, ", "),
		quoteRelation(e.view),
	)

	if len(e.labelNames) > 0 {
		group := make([]string, len(e.labelNames))
		for i := range e.labelNames {
			group[i] = strconv.Itoa(i + 1)
		}
		query += " GROUP BY " + strings.Join(group, ", ")
	}

	fmt.Print(query)
	e.query = query
	e.logger.Debug("prepared query", "query", query)

	labelsHelp := strings.Join(e.labelNames, ", ")
	if labelsHelp == "" {
		labelsHelp = "no labels"
	}

	e.upDesc = prometheus.NewDesc(
		namespace+"_up",
		"Whether citus_exporter can connect to PostgreSQL",
		nil,
		nil,
	)

	e.scrapeDurationDesc = prometheus.NewDesc(
		namespace+"_scrape_duration_seconds",
		"Duration of citus_stat_activity scrape",
		nil,
		nil,
	)

	e.scrapeSuccessDesc = prometheus.NewDesc(
		namespace+"_scrape_success",
		"Whether citus_stat_activity scrape succeeded",
		nil,
		nil,
	)

	e.sessionsDesc = prometheus.NewDesc(
		"citus_stat_activity_sessions",
		"Number of sessions from citus_stat_activity by labels: "+labelsHelp,
		e.labelNames,
		nil,
	)

	e.maxQueryAgeDesc = prometheus.NewDesc(
		"citus_stat_activity_max_query_age_seconds",
		"Maximum query age in seconds by labels: "+labelsHelp,
		e.labelNames,
		nil,
	)

	e.maxTransactionAgeDesc = prometheus.NewDesc(
		"citus_stat_activity_max_transaction_age_seconds",
		"Maximum transaction age in seconds by labels: "+labelsHelp,
		e.labelNames,
		nil,
	)

	e.activeSessionsDesc = prometheus.NewDesc(
		"citus_stat_activity_active_sessions",
		"Number of active sessions by labels: "+labelsHelp,
		e.labelNames,
		nil,
	)

	e.idleSessionsDesc = prometheus.NewDesc(
		"citus_stat_activity_idle_sessions",
		"Number of idle sessions by labels: "+labelsHelp,
		e.labelNames,
		nil,
	)

	e.idleInTxSessionsDesc = prometheus.NewDesc(
		"citus_stat_activity_idle_in_transaction_sessions",
		"Number of idle in transaction sessions by labels: "+labelsHelp,
		e.labelNames,
		nil,
	)

	e.lockWaitingSessionsDesc = prometheus.NewDesc(
		"citus_stat_activity_lock_waiting_sessions",
		"Number of sessions waiting on locks by labels: "+labelsHelp,
		e.labelNames,
		nil,
	)

	return nil
}

func (e *Exporter) Describe(ch chan<- *prometheus.Desc) {
	ch <- e.upDesc
	ch <- e.scrapeDurationDesc
	ch <- e.scrapeSuccessDesc
	ch <- e.sessionsDesc
	ch <- e.maxQueryAgeDesc
	ch <- e.maxTransactionAgeDesc
	ch <- e.activeSessionsDesc
	ch <- e.idleSessionsDesc
	ch <- e.idleInTxSessionsDesc
	ch <- e.lockWaitingSessionsDesc
}

func (e *Exporter) Collect(ch chan<- prometheus.Metric) {
	e.mu.Lock()
	defer e.mu.Unlock()

	start := time.Now()

	ctx, cancel := context.WithTimeout(context.Background(), e.timeout)
	defer cancel()

	success := 1.0
	if err := e.collect(ctx, ch); err != nil {
		e.logger.Error("scrape failed", "err", err)
		success = 0.0
	}

	ch <- prometheus.MustNewConstMetric(
		e.upDesc,
		prometheus.GaugeValue,
		success,
	)

	ch <- prometheus.MustNewConstMetric(
		e.scrapeDurationDesc,
		prometheus.GaugeValue,
		time.Since(start).Seconds(),
	)

	ch <- prometheus.MustNewConstMetric(
		e.scrapeSuccessDesc,
		prometheus.GaugeValue,
		success,
	)
}

func (e *Exporter) collect(ctx context.Context, ch chan<- prometheus.Metric) error {
	rows, err := e.db.QueryContext(ctx, e.query)
	if err != nil {
		return fmt.Errorf("query: %w", err)
	}
	defer rows.Close()

	numLabels := len(e.labelNames)
	var samples []rowSample

	for rows.Next() {
		values := make([]interface{}, numLabels+e.metricCount)
		pointers := make([]interface{}, len(values))

		for i := range values {
			pointers[i] = &values[i]
		}

		if err := rows.Scan(pointers...); err != nil {
			return fmt.Errorf("scan: %w", err)
		}

		labelValues := make([]string, numLabels)
		for i := 0; i < numLabels; i++ {
			labelValues[i] = toString(values[i])
		}

		fmt.Printf("---------  labels  -----------------\n")
		fmt.Println(labelValues)


		metrics := make([]float64, e.metricCount)
		for i := 0; i < e.metricCount; i++ {
			metrics[i] = toFloat(values[numLabels+i])
		}

		fmt.Print("---------- metrics  ----------------\n")
		fmt.Println(metrics)
		fmt.Println()


		samples = append(samples, rowSample{
			labelValues: labelValues,
			metrics:     metrics,
		})
	}

	if err := rows.Err(); err != nil {
		return fmt.Errorf("rows: %w", err)
	}

	for _, s := range samples {
		ch <- prometheus.MustNewConstMetric(
			e.sessionsDesc,
			prometheus.GaugeValue,
			s.metrics[0],
			s.labelValues...,
		)

		ch <- prometheus.MustNewConstMetric(
			e.maxQueryAgeDesc,
			prometheus.GaugeValue,
			s.metrics[1],
			s.labelValues...,
		)

		ch <- prometheus.MustNewConstMetric(
			e.maxTransactionAgeDesc,
			prometheus.GaugeValue,
			s.metrics[2],
			s.labelValues...,
		)

		ch <- prometheus.MustNewConstMetric(
			e.activeSessionsDesc,
			prometheus.GaugeValue,
			s.metrics[3],
			s.labelValues...,
		)

		ch <- prometheus.MustNewConstMetric(
			e.idleSessionsDesc,
			prometheus.GaugeValue,
			s.metrics[4],
			s.labelValues...,
		)

		ch <- prometheus.MustNewConstMetric(
			e.idleInTxSessionsDesc,
			prometheus.GaugeValue,
			s.metrics[5],
			s.labelValues...,
		)

		ch <- prometheus.MustNewConstMetric(
			e.lockWaitingSessionsDesc,
			prometheus.GaugeValue,
			s.metrics[6],
			s.labelValues...,
		)
	}

	return nil
}

func quoteIdent(s string) string {
	return `"` + strings.ReplaceAll(s, `"`, `""`) + `"`
}

func quoteRelation(rel string) string {
	parts := strings.Split(rel, ".")
	for i := range parts {
		parts[i] = quoteIdent(strings.TrimSpace(parts[i]))
	}
	return strings.Join(parts, ".")
}

func toString(v interface{}) string {
	if v == nil {
		return ""
	}

	switch t := v.(type) {
	case []byte:
		return string(t)
	case string:
		return t
	default:
		return fmt.Sprint(t)
	}
}

func toFloat(v interface{}) float64 {
	if v == nil {
		return 0
	}

	switch t := v.(type) {
	case int64:
		return float64(t)
	case float64:
		return t
	case []byte:
		f, err := strconv.ParseFloat(string(t), 64)
		if err != nil {
			return 0
		}
		return f
	case string:
		f, err := strconv.ParseFloat(t, 64)
		if err != nil {
			return 0
		}
		return f
	default:
		f, err := strconv.ParseFloat(fmt.Sprint(t), 64)
		if err != nil {
			return 0
		}
		return f
	}
}
