SELECT  COALESCE( datname , '') AS  datname ,
 COALESCE( usename , '') AS  usename ,
 COALESCE( application_name , '') AS  application_name , 
 COALESCE( state , '') AS  state , 
 COALESCE( wait_event_type, '') AS  wait_event_type , 
 COALESCE( wait_event, '') AS  wait_event , 
 COALESCE( backend_type , '') AS  backend_type , 
 COALESCE( nodeid ::text, '') AS  nodeid , 
 COUNT(*) AS sessions,
 COALESCE(MAX(EXTRACT(EPOCH FROM (now() - query_start))), 0) AS max_query_age_seconds,
 COALESCE(MAX(EXTRACT(EPOCH FROM (now() - xact_start))), 0) AS max_transaction_age_seconds,
 COALESCE(SUM(CASE WHEN state = 'active' THEN 1 ELSE 0 END), 0) AS active_sessions,
 COALESCE(SUM(CASE WHEN state = 'idle' THEN 1 ELSE 0 END), 0) AS idle_sessions,
 COALESCE(SUM(CASE WHEN state IN ('idle in transaction', 'idle in transaction (aborted)') THEN 1 ELSE 0 END), 0) AS idle_in_transaction_sessions,
 COALESCE(SUM(CASE WHEN wait_event_type = 'Lock' THEN 1 ELSE 0 END), 0) AS lock_waiting_sessions 
FROM  citus_stat_activity  GROUP BY datname,usename,application_name,state,wait_event,wait_event_type,backend_type,nodeid;

  SELECT
      CONCAT(nodename, ':', nodeport) AS node,
      current_database() AS datname,
      nodeid AS id,
      groupid AS group,
      hasmetadata::BOOLEAN::INT AS has_meta,
      isactive::BOOLEAN::INT AS is_active,
      metadatasynced::BOOLEAN::INT AS meta_synced,
      shouldhaveshards::BOOLEAN::INT AS have_shards
    FROM pg_dist_node;
