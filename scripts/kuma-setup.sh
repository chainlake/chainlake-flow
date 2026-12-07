#!/bin/bash
# Idempotent Kuma monitor setup for chainlake-flow.
# Ensures the two expected monitors exist and prints the Push URL for .env.
# Usage: ./scripts/kuma-setup.sh  (run on the host that runs uptime-kuma)
set -e
CONTAINER="uptime-kuma"
DB="/app/data/kuma.db"
# Ensure http monitor exists (idempotent)
docker exec "$CONTAINER" sqlite3 "$DB" "INSERT OR IGNORE INTO monitor (id, name, active, user_id, interval, type, url) VALUES (1, 'rpcstream monitoring', 1, 1, 60, 'http', 'http://localhost:8080/healthz');" 2>&1 | head -n 1
# Ensure push monitor exists
EXISTS=$(docker exec "$CONTAINER" sqlite3 "$DB" "select count(*) from monitor where name='rpcstream-block-push';" 2>&1 | tr -d '\r')
if [ "$EXISTS" = "0" ]; then
  TOKEN=$(openssl rand -hex 16)
  docker exec "$CONTAINER" sqlite3 "$DB" "INSERT INTO monitor (name, active, user_id, interval, type, push_token) VALUES ('rpcstream-block-push', 1, 1, 90, 'push', '$TOKEN');" 2>&1 | head -n 1
  echo "Created push monitor with token $TOKEN"
else
  TOKEN=$(docker exec "$CONTAINER" sqlite3 "$DB" "select push_token from monitor where name='rpcstream-block-push' limit 1;" 2>&1 | tr -d '\r')
  echo "Push monitor already exists, token $TOKEN"
fi
echo "Push URL: http://localhost:3001/api/push/$TOKEN?status=up&msg=OK&ping="
echo "Add to ~/chainlake-flow/.env: KUMA_PUSH_URL=http://localhost:3001/api/push/$TOKEN"
