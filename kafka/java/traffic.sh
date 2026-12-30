#!/bin/sh
# Compares what the Java and the Blood producer send for the same steps: traffic.sh <folder of jars> <built kafka/compare>.
# Starts and removes a throwaway broker with Proxy.java in front of it.
set -eu
jars=$1 program=$2
here=$(cd "$(dirname "$0")" && pwd)
proxy=blood-kafka-proxy
log=$(mktemp)
trap 'docker rm -f $proxy >/dev/null 2>&1; sh "$here/broker.sh" stop; rm -f "$log"' EXIT
sh "$here/broker.sh" start 29192 29190
docker run -d --name $proxy --label blood-kafka=1 --network blood-kafka -p 127.0.0.1:29190:29190 -v "$jars:/jars:ro" -v "$here:/java:ro" \
    eclipse-temurin:21-jdk java -cp '/jars/*' /java/Proxy.java 29190 blood-kafka-broker 29192 >/dev/null
until docker logs $proxy 2>&1 | grep -q ready; do
    docker inspect -f '{{.State.Running}}' $proxy | grep -q true || { docker logs $proxy >&2; exit 1; }
    sleep 0.3
done
java() { sh "$here/run.sh" "$jars" container:$proxy Traffic.java "$@" 2>/dev/null; }
# A fresh broker answers "not ready" at first, which makes a client repeat itself. The first run is for that.
java topics 29190 warm-; java run 29190 warm-
java topics 29190 java-; java topics 29190 blood-
java run 29190 java-
"$program" traffic 29190 blood-
sleep 0.5
docker logs $proxy >"$log" 2>&1
[ -z "${KEEP:-}" ] || cp "$log" "$KEEP"
python3 "$here/same_traffic.py" "$log" java- blood-
