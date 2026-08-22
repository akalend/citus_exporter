#!/bin/bash

sudo tee /etc/systemd/system/citus_exporter.service > /dev/null <<'EOF'
[Unit]
Description=Citus Exporter
Documentation=https://github.com/citusdata/citus
After=network-online.target
Wants=network-online.target

# Если PostgreSQL/Citus находится на этом же сервере,
# можно раскомментировать строки ниже:
# After=postgresql.service
# Wants=postgresql.service

[Service]
Type=simple

User=citus_exporter
Group=citus_exporter

EnvironmentFile=-/etc/citus_exporter/citus_exporter.env

ExecStart=/usr/local/bin/citus_exporter \
  --listen=:9432 \
  --view=citus_stat_activity \
  --timeout=5s \
  --log-level=info

Restart=always
RestartSec=5

SyslogIdentifier=citus_exporter

# Базовая безопасность
NoNewPrivileges=true
PrivateTmp=true
ProtectHome=true
ProtectSystem=full
ProtectKernelTunables=true
ProtectKernelModules=true
ProtectControlGroups=true
RestrictNamespaces=true
RestrictRealtime=true
LockPersonality=true

# Если exporter не должен открывать сырые сокеты и т.п.
RestrictSockets=true

# Лимиты
LimitNOFILE=65536

[Install]
WantedBy=multi-user.target
EOF