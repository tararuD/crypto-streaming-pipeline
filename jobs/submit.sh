#!/usr/bin/env bash
# Run a job on the cluster, from the main VM: ./submit.sh moving_average.py
set -euo pipefail
cd "$(dirname "$0")"
set -a; source ../cluster/.env; set +a

docker run --rm \
  --network host \
  -v "$PWD":/opt/spark/jobs:ro \
  -v /data/spark-events:/data/spark-events \
  crypto-spark:3.5.3 \
  /opt/spark/bin/spark-submit \
    --master "spark://$MAIN_IP:7077" \
    --packages com.datastax.spark:spark-cassandra-connector_2.12:3.5.0 \
    --conf spark.jars.ivy=/tmp/.ivy2 \
    --conf spark.executor.cores=1 \
    --conf spark.cores.max=2 \
    --conf spark.eventLog.enabled=true \
    --conf spark.eventLog.dir=file:/data/spark-events \
    --conf spark.sql.extensions=com.datastax.spark.connector.CassandraSparkExtensions \
    --conf "spark.cassandra.connection.host=$CASSANDRA_HOSTS" \
    --conf "spark.cassandra.connection.localDC=$CASSANDRA_DC" \
    "/opt/spark/jobs/$1"
