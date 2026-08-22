# Citus exporter

## Installation

	
	git clone http//github.com/akalend/citus_exporter
	cd citus_exporter
	go mod init citus_exporter
	go mod tidy
    
	go build -o citus_exporter .
	sudo install -o root -g root -m 0755 citus_exporter /usr/local/bin/citus_exporter


## Before start, Configuration

Before start set in the postgresql.conf:

	shared_preload_libraries = 'citus,pg_stat_statements'
	pg_stat_statements.track = all
	citus.stat_statements_track = all

## Start exporter

	./citus_exporter \
	  --listen=:9432 \
	  --dsn="postgres://citus_exporter:password@127.0.0.1:5432/postgres?sslmode=disable" \
	  --view=citus_stat_activity \
	  --timeout=5s \
	  --log-level=info

or 

	
	  ./start.sh





## Service installation

	./install_citus_exporter.service.sh																# install service citus_exporter
																									#
	sudo mkdir -p /etc/citus_exporter      															# create configuration file
	sudo tee /etc/citus_exporter/citus_exporter.env > /dev/null <<'EOF'								#
	CITUS_EXPORTER_DSN=postgres://citus_exporter:CHANGE_ME@127.0.0.1:5432/postgres?sslmode=disable	#
	EOF																								#
																									#
	sudo useradd \																					# create user
	--system \
  	--user-group \
  	--no-create-home \
  	--shell /usr/sbin/nologin \
	  citus_exporter 																				
	  																								#
	sudo chown root:citus_exporter /etc/citus_exporter/citus_exporter.env							# set permission
	sudo chmod 640 /etc/citus_exporter/citus_exporter.env
																									#
	sudo systemctl daemon-reload 																	# install service
	sudo systemctl enable --now citus_exporter 														#
	sudo systemctl start citus_exporter 															# start 
	sudo systemctl status citus_exporter 															# check status
	sudo systemctl stop citus_exporter 																# stop
	sudo systemctl enable citus_exporter 															# autostart
	sudo systemctl disable citus_exporter 															# stop autostart




## Metrics

	
	citus_exporter_up




Check metrics:
	
	curl -s http://127.0.0.1:9432/metrics 

Check logging:

	journalctl -u citus_exporter -f
	journalctl -u citus_exporter -n 10

## Enviroment Variable

	export CITUS_DSN="postgresql://user:password@coordinator:5432/postgres"
	
	export CITUS_EXPORTER_ADDR="0.0.0.0"
	export CITUS_EXPORTER_PORT="9432"
	
	export CITUS_CONNECT_TIMEOUT="5"
	export CITUS_STATEMENT_TIMEOUT_MS="5000"
	
	export TOP_QUERIES_LIMIT="5"
	export TOP_SKIP_EMPTY_QUERY="1"
	export TOP_ONLY_ACTIVE="0"
	
	export TABLE_SIZE_ENABLED="1"
	export TABLE_SIZE_CACHE_TTL_SECONDS="60"
	export TABLE_SIZE_BATCH_SIZE="500"
	export TABLE_SIZE_WORKERS_ONLY="1"
	export TABLE_SIZE_FUNCTION="pg_total_relation_size"


