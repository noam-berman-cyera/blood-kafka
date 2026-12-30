#!/bin/sh
# What the Java and the Blood clients say about themselves after the same steps, and what they push to a broker that asks:
# a producer without security, one with TLS and SASL whose sessions end after 4 seconds, one with a wrong password, and an admin client: metrics.sh <folder of jars> <built kafka/compare> <folder for the results>. Starts and removes a throwaway broker.
set -eu
jars=$1 program=$2 out=$3
here=$(cd "$(dirname "$0")" && pwd)
name=blood-kafka-metrics port=29592 safe=29593
[ "$(docker ps --filter label=blood-kafka=1 --filter ancestor=apache/kafka:4.4.0 -q | wc -l)" -lt 3 ] || { echo "three brokers run already" >&2; exit 3; }
trap 'docker rm -f $name >/dev/null 2>&1; docker network rm $name >/dev/null 2>&1' EXIT
mkdir -p "$out/plugin"
docker run --rm --network none --label blood-kafka=1 -v "$jars:/jars:ro" -v "$here:/java:ro" -v "$out/plugin:/out" eclipse-temurin:21-jdk \
    sh -c "javac -cp '/jars/*' -d /tmp/made /java/Receiver.java && jar cf /out/receiver.jar -C /tmp/made ."
secret=$(openssl rand -hex 12)
docker run --rm --network none --label blood-kafka=1 -v "$out:/keys" -w /keys -e p="$secret" eclipse-temurin:21-jdk sh -c '
    rm -f own.p12; keytool -storepass "$p" -keyalg RSA -validity 30 -genkeypair -alias own -dname CN=own -ext SAN=dns:localhost -keystore own.p12 2>/dev/null
    keytool -storepass "$p" -exportcert -rfc -alias own -keystore own.p12 >own.pem 2>/dev/null; chmod 644 own.p12 own.pem'
safe() {
    printf 'bootstrap.servers=localhost:%s\nsecurity.protocol=SASL_SSL\nssl.truststore.type=PEM\nssl.truststore.location=%s\nsasl.mechanism=PLAIN\nsasl.jaas.config=org.apache.kafka.common.security.plain.PlainLoginModule required username="alice" password="%s";\n' $safe "$1/own.pem" "$2"
}
safe /out "$secret" >"$out/safe.java"; safe "$out" "$secret" >"$out/safe.blood"
safe /out wrong >"$out/wrong.java"; safe "$out" wrong >"$out/wrong.blood"
echo enable.metrics.push=true | tee "$out/tell.java" >"$out/tell.blood"
docker network create --label blood-kafka=1 $name >/dev/null
docker run -d --name $name --label blood-kafka=1 --network $name -p "127.0.0.1:$port:$port" -p "127.0.0.1:$safe:$safe" -v "$out/own.p12:/keys/own.p12:ro" -v "$out/plugin/receiver.jar:/opt/kafka/libs/receiver.jar:ro" \
    -e KAFKA_NODE_ID=1 -e KAFKA_PROCESS_ROLES=broker,controller -e KAFKA_LISTENERS="HOST://:$port,SAFE://:$safe,CONTROLLER://:9095" \
    -e KAFKA_ADVERTISED_LISTENERS="HOST://localhost:$port,SAFE://localhost:$safe" -e KAFKA_LISTENER_SECURITY_PROTOCOL_MAP=HOST:PLAINTEXT,SAFE:SASL_SSL,CONTROLLER:PLAINTEXT \
    -e KAFKA_CONTROLLER_LISTENER_NAMES=CONTROLLER -e KAFKA_INTER_BROKER_LISTENER_NAME=HOST -e KAFKA_CONTROLLER_QUORUM_VOTERS=1@localhost:9095 \
    -e KAFKA_LISTENER_NAME_SAFE_CONNECTIONS_MAX_REAUTH_MS=4000 -e KAFKA_LISTENER_NAME_SAFE_SASL_ENABLED_MECHANISMS=PLAIN \
    -e KAFKA_LISTENER_NAME_SAFE_PLAIN_SASL_JAAS_CONFIG="org.apache.kafka.common.security.plain.PlainLoginModule required user_alice=\"$secret\";" \
    -e KAFKA_LISTENER_NAME_SAFE_SSL_KEYSTORE_LOCATION=/keys/own.p12 -e KAFKA_LISTENER_NAME_SAFE_SSL_KEYSTORE_TYPE=PKCS12 -e KAFKA_LISTENER_NAME_SAFE_SSL_KEYSTORE_PASSWORD="$secret" \
    -e KAFKA_METRIC_REPORTERS=Receiver -e KAFKA_HEAP_OPTS="-Xms256m -Xmx512m" apache/kafka:4.4.0 >/dev/null
until docker logs $name 2>&1 | grep -q 'Kafka Server started'; do
    docker inspect -f '{{.State.Running}}' $name | grep -q true || { docker logs $name 2>&1 | tail -20 >&2; exit 1; }
    sleep 0.3
done
java() {
    docker run --rm --label blood-kafka=1 --network container:$name -v "$jars:/jars:ro" -v "$here:/java:ro" -v "$out:/out:ro" eclipse-temurin:21-jdk \
        java -cp '/jars/*' -Dorg.slf4j.simpleLogger.defaultLogLevel=error /java/LiveMetrics.java "$@"
}
java prepare $port x
both() {
    case=$1 what=$2 configs=${3:-}
    java "$what" $port "java-$case" ${configs:+"/out/$configs.java"} >"$out/$case.java.txt" 2>"$out/$case.java.err"
    "$program" metrics "$what" $port "blood-$case" ${configs:+"$out/$configs.blood"} >"$out/$case.blood.txt" 2>"$out/$case.blood.err"
}
both plain- run
both safe- run safe
both refused- refused wrong
both admin- admin tell
sleep 1
docker logs $name 2>&1 | grep -E '^(PUSH|METRIC)' >"$out/pushes.txt" || true
python3 "$here/same_metrics.py" "$out"
