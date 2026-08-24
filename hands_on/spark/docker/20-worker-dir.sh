#!/bin/bash
# Root-context startup hook (runs as uid 0 when the container starts as root).
# Creates the standalone-worker work dir needed by 17_oom_driver_executor Part B:
# local-cluster[] workers hardcode $SPARK_HOME/work, which jovyan cannot create.
mkdir -p /usr/local/spark/work
chown jovyan:users /usr/local/spark/work
