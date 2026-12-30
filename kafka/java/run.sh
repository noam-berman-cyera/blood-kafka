#!/bin/sh
# Runs one of the programs here with the real Java client: run.sh <folder of jars> <docker network or none> Program.java [args].
set -eu
jars=$1 network=$2 program=$3
shift 3
kafka=$(cd "$(dirname "$0")/.." && pwd)
exec docker run --rm -i --label blood-kafka=1 --network "$network" -v "$jars:/jars:ro" -v "$kafka:/kafka:ro" -w /kafka/java \
    eclipse-temurin:21-jdk java -cp '/jars/*' -Dorg.slf4j.simpleLogger.defaultLogLevel="${LOG:-error}" "$program" "$@"
