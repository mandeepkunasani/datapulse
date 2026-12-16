#!/bin/sh
set -e
echo "Applying database migrations…"
for i in $(seq 1 30); do
  alembic upgrade head && break
  echo "Database not ready yet ($i/30)…"; sleep 2
done
exec uvicorn app.main:app --host 0.0.0.0 --port 8000 --proxy-headers
