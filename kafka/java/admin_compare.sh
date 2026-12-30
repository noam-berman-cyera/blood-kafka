#!/bin/sh
# Runs every operation of the admin client from Java and from Blood against a throwaway broker, and shows where the
# answers differ: admin_compare.sh <folder of jars> <kafka_compare program> <folder for the output>.
set -eu
jars=$1 program=$2 out=$3
here=$(cd "$(dirname "$0")" && pwd)
broker=blood-kafka-admin state=blood-kafka-admin-state cases=blood-kafka-admin-cases
[ "$(docker ps --filter label=blood-kafka=1 --filter ancestor=apache/kafka:4.4.0 -q | wc -l)" -lt 3 ] || { echo "three brokers run already" >&2; exit 3; }
java() {
    name=$1
    shift
    docker run --rm --name "$name" --label blood-kafka=1 --network container:$broker -v "$jars:/jars:ro" -v "$here:/w:ro" -w /w \
        eclipse-temurin:21-jdk java -Xmx400m -cp '/jars/*' -Dorg.slf4j.simpleLogger.defaultLogLevel=error "$@"
}
trap 'docker rm -f $cases $state >/dev/null 2>&1 || true; "$here/admin_broker.sh" stop' EXIT
mkdir -p "$out"
"$here/admin_broker.sh" start
java $state AdminState.java localhost:29392 >"$out/state.txt" 2>&1 &
helper=$!
until grep -q ready "$out/state.txt"; do
    kill -0 $helper 2>/dev/null || { cat "$out/state.txt" >&2; exit 1; }
    sleep 0.5
done
"$program" streams 29392
"$program" streams 29392
java $cases AdminCases.java java localhost:29392 localhost:29393 >"$out/java.txt" 2>"$out/java.err"
"$program" admin 29392 >"$out/blood.txt" 2>"$out/blood.err"
wc -l "$out/java.txt" "$out/blood.txt"
sort "$out/java.txt" >"$out/java.sorted"
sort "$out/blood.txt" >"$out/blood.sorted"
diff "$out/java.sorted" "$out/blood.sorted"
