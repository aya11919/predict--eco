#!/usr/bin/env bash
set -e
superset db upgrade
superset fab create-admin --username admin --firstname Olist --lastname Admin --email admin@olist.local --password "$SUPERSET_ADMIN_PASSWORD" || true
superset init
exec gunicorn --bind 0.0.0.0:8088 --worker-class gthread --workers 3 --threads 4 --timeout 180 'superset.app:create_app()'