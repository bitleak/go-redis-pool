#!/usr/bin/env sh
# Waits until every Redis container of docker-compose.yml answers PING and every replica has an
# established link to its master, so the integration tests do not race the initial sync.
set -eu

COMPOSE=${COMPOSE:-docker compose}
TIMEOUT=${TIMEOUT:-60}

cd "$(dirname "$0")"

masters="redis_master_1 redis_master_2 redis_master_3"
replicas="redis_master_1_slave_1 redis_master_1_slave_2 redis_master_2_slave_1"

deadline=$(($(date +%s) + TIMEOUT))

wait_for() {
	service=$1
	check=$2
	until $COMPOSE exec -T "$service" redis-cli $check 2>/dev/null | tr -d '\r' | grep -q "$3"; do
		if [ "$(date +%s)" -ge "$deadline" ]; then
			echo "timed out waiting for $service ($check)" >&2
			$COMPOSE ps >&2
			$COMPOSE logs --tail=20 "$service" >&2
			exit 1
		fi
		sleep 1
	done
}

for s in $masters $replicas; do
	wait_for "$s" "ping" "PONG"
done
for s in $replicas; do
	wait_for "$s" "info replication" "master_link_status:up"
done
echo "redis is ready"
