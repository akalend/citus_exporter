#!/bin/bash

./citus_exporter \
  --listen=:9432 \
  --dsn="postgres://postgres:password@127.0.0.1:5432/postgres?sslmode=disable" \
  --timeout=5s \
  --log-level=info
  
  # --view=citus_stat_activity \