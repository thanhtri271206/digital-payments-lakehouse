#!/bin/bash
set -eu
# Use the S3A jars bundled with this image's Hadoop 3.1.0, not Spark's Hadoop jars.
export HADOOP_CLASSPATH="/opt/hadoop/share/hadoop/tools/lib/hadoop-aws-3.1.0.jar:/opt/hadoop/share/hadoop/tools/lib/aws-java-sdk-bundle-1.11.271.jar${HADOOP_CLASSPATH:+:$HADOOP_CLASSPATH}"
# Credentials live in a private hive-site.xml; never use the upstream set -x entrypoint.
if ! /opt/hive/bin/schematool -dbType postgres -info >/tmp/schema-check.log 2>&1; then
    /opt/hive/bin/schematool -dbType postgres -initSchema
fi
exec /opt/hive/bin/hive --skiphadoopversion --skiphbasecp --service metastore
