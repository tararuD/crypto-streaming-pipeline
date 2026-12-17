#!/usr/bin/env bash
# Create the topics, the tables and the connectors.
# Run it on the main VM once the three nodes are up. Running it twice is fine.
set -euo pipefail
cd "$(dirname "$0")"
set -a; source .env; set +a

create_topic() {
  docker exec kafka /opt/kafka/bin/kafka-topics.sh \
    --bootstrap-server "$SELF_IP:9092" \
    --create --if-not-exists \
    --topic "$1" --partitions "$2" --replication-factor 3
}

create_connector() {
  sed -e "s/CASSANDRA_HOSTS/$CASSANDRA_HOSTS/" -e "s/CASSANDRA_DC/$CASSANDRA_DC/" "connectors/$1.json" |
    curl -fsS -X PUT -H "Content-Type: application/json" --data @- \
      "http://$SELF_IP:8083/connectors/$1/config"
  echo
}

create_topic events_raw 3
create_topic binance_ticker 3
create_topic prices_ticks 10

docker exec -i cassandra cqlsh < schema.cql

create_connector news
create_connector ticker
