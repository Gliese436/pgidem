#!/usr/bin/env bash
# Starts or stops a Citus cluster for the integration tests: a coordinator
# that also holds shards, and two workers. Shards then live both on the node
# the tests connect to and on workers it reaches over the network, so both
# of Citus's execution paths are exercised.
#
#   scripts/citus-cluster.sh up     # prints the PGIDEM_TEST_CITUS_URL to use
#   scripts/citus-cluster.sh down
#
# CITUS_IMAGE (default citusdata/citus:13) and CITUS_PORT (default 55433,
# the coordinator's port on the host) can be overridden. Authentication is
# disabled; use it only for tests.
set -euo pipefail

image=${CITUS_IMAGE:-citusdata/citus:13}
port=${CITUS_PORT:-55433}
net=pgidem-citus
nodes=(coordinator worker1 worker2)

psql_on() {
	local node=$1
	shift
	docker exec "pgidem-$node" psql -U postgres -h localhost -X -q -v ON_ERROR_STOP=1 "$@"
}

case ${1:-} in
up)
	docker network create "$net" >/dev/null
	for node in "${nodes[@]}"; do
		publish=()
		if [ "$node" = coordinator ]; then publish=(-p "$port:5432"); fi
		docker run -d --rm --name "pgidem-$node" --network "$net" --network-alias "$node" \
			-e POSTGRES_HOST_AUTH_METHOD=trust "${publish[@]}" "$image" >/dev/null
	done
	for node in "${nodes[@]}"; do
		# Over TCP, so the temporary server of the image's first start does
		# not count: it listens on the Unix socket only.
		for _ in $(seq 60); do
			docker exec "pgidem-$node" pg_isready -U postgres -h localhost -q && break
			sleep 1
		done
		psql_on "$node" -c "CREATE EXTENSION IF NOT EXISTS citus" \
			-c "ALTER SYSTEM SET citus.node_conninfo = 'sslmode=prefer'" \
			-c "SELECT pg_reload_conf()" >/dev/null
	done
	psql_on coordinator -c "SELECT citus_set_coordinator_host('coordinator', 5432)" \
		-c "SELECT citus_set_node_property('coordinator', 5432, 'shouldhaveshards', true)" \
		-c "SELECT citus_add_node('worker1', 5432)" \
		-c "SELECT citus_add_node('worker2', 5432)" >/dev/null
	psql_on coordinator -At -c "SELECT nodename || ' shouldhaveshards=' || shouldhaveshards FROM pg_dist_node ORDER BY nodeid" >&2
	echo "PGIDEM_TEST_CITUS_URL=postgres://postgres@127.0.0.1:$port/postgres?sslmode=disable"
	;;
down)
	docker rm -f "${nodes[@]/#/pgidem-}" >/dev/null 2>&1 || true
	docker network rm "$net" >/dev/null 2>&1 || true
	;;
*)
	echo "usage: $0 up|down" >&2
	exit 2
	;;
esac
