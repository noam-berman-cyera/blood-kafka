#!/bin/sh
# Takes the same steps with the Java and the Blood share consumer against a throwaway broker, and shows where what a
# program sees differs, and where the requests do: share_compare.sh <folder of jars> <kafka_compare program> <folder for the output>.
set -eu
jars=$1 program=$2 out=$3
here=$(cd "$(dirname "$0")" && pwd)
mkdir -p "$out"
trap 'docker rm -f blood-kafka-share-cases >/dev/null 2>&1 || true; sh "$here/share_broker.sh" stop' EXIT
sh "$here/share_broker.sh" start "$jars"
java() {
    docker run --rm --name blood-kafka-share-cases --label blood-kafka=1 --network container:blood-kafka-share-proxy -v "$jars:/jars:ro" -v "$here:/w:ro" -w /w \
        eclipse-temurin:21-jdk java -Xmx300m -cp '/jars/*' -Dorg.slf4j.simpleLogger.defaultLogLevel=error ShareCases.java "$@"
}
java setup 29490 java- 2>"$out/setup.err"
java setup 29490 blood- 2>>"$out/setup.err"
java run 29490 java- >"$out/java.txt" 2>"$out/java.err" || true
"$program" share 29490 blood- >"$out/blood.txt" 2>"$out/blood.err" || true
docker logs blood-kafka-share-proxy >"$out/requests.log" 2>&1
wc -l "$out/java.txt" "$out/blood.txt"
diff "$out/java.txt" "$out/blood.txt" && echo "a program sees the same"
python3 "$here/same_share_traffic.py" "$out/requests.log" java- blood-
