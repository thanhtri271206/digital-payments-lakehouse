#!/bin/sh
set -eu
umask 077
export MC_CONFIG_DIR=/tmp/mc-bootstrap
# Never enable shell tracing: this container alone receives bootstrap credentials.
mc alias set bootstrap http://minio:9000 "$MINIO_ROOT_USER" "$MINIO_ROOT_PASSWORD" >/dev/null
for bucket in bronze silver gold checkpoints ground-truth; do
    mc mb --ignore-existing "bootstrap/$bucket" >/dev/null
done
mc admin user add bootstrap "$SIMULATOR_ACCESS_KEY" "$SIMULATOR_SECRET_KEY" >/dev/null
mc admin user add bootstrap "$SPARK_ACCESS_KEY" "$SPARK_SECRET_KEY" >/dev/null
# Versioned policies: fail visibly if creation/update is not supported by the server.
mc admin policy create bootstrap dp-simulator-v1 /policies/simulator.json >/dev/null
mc admin policy create bootstrap dp-spark-v1 /policies/spark.json >/dev/null
mc admin policy attach bootstrap dp-simulator-v1 --user "$SIMULATOR_ACCESS_KEY" >/dev/null
mc admin policy attach bootstrap dp-spark-v1 --user "$SPARK_ACCESS_KEY" >/dev/null
printf 'Storage bootstrap complete\n'
