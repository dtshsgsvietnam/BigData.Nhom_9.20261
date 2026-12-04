#!/bin/sh
set -eu
superset db upgrade
if [ ! -f /app/superset_home/.wao-initialized ]; then
  superset fab create-admin --username admin --firstname WAO --lastname Lab \
    --email admin@example.invalid --password "$WAO_SUPERSET_ADMIN_PASSWORD"
  superset init
  touch /app/superset_home/.wao-initialized
fi
exec gunicorn --workers 1 --threads 4 --timeout 120 --bind 0.0.0.0:8088 'superset.app:create_app()'
