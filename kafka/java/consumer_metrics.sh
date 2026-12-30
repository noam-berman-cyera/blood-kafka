#!/bin/sh
# What the Java and the Blood consumer say about themselves after the same steps, and what they push to a broker that asks:
# for both group protocols, each in a group, without telemetry, without a group, with TLS and SASL where sessions end after 4 seconds, and with a wrong password: consumer_metrics.sh <folder of jars> <built kafka/compare> <folder for the results>. Starts and removes a throwaway broker.
set -eu
jars=$1 program=$2 out=$3
here=$(cd "$(dirname "$0")" && pwd)
name=blood-kafka-consumer-metrics port=29692 safe=29693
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
docker network create --label blood-kafka=1 $name >/dev/null
docker run -d --name $name --label blood-kafka=1 --network $name -p "127.0.0.1:$port:$port" -p "127.0.0.1:$safe:$safe" -v "$out/own.p12:/keys/own.p12:ro" -v "$out/plugin/receiver.jar:/opt/kafka/libs/receiver.jar:ro" \
    -e KAFKA_NODE_ID=1 -e KAFKA_PROCESS_ROLES=broker,controller -e KAFKA_LISTENERS="HOST://:$port,SAFE://:$safe,CONTROLLER://:9095" \
    -e KAFKA_ADVERTISED_LISTENERS="HOST://localhost:$port,SAFE://localhost:$safe" -e KAFKA_LISTENER_SECURITY_PROTOCOL_MAP=HOST:PLAINTEXT,SAFE:SASL_SSL,CONTROLLER:PLAINTEXT \
    -e KAFKA_CONTROLLER_LISTENER_NAMES=CONTROLLER -e KAFKA_INTER_BROKER_LISTENER_NAME=HOST -e KAFKA_CONTROLLER_QUORUM_VOTERS=1@localhost:9095 \
    -e KAFKA_LISTENER_NAME_SAFE_CONNECTIONS_MAX_REAUTH_MS=4000 -e KAFKA_LISTENER_NAME_SAFE_SASL_ENABLED_MECHANISMS=PLAIN \
    -e KAFKA_LISTENER_NAME_SAFE_PLAIN_SASL_JAAS_CONFIG="org.apache.kafka.common.security.plain.PlainLoginModule required user_alice=\"$secret\";" \
    -e KAFKA_LISTENER_NAME_SAFE_SSL_KEYSTORE_LOCATION=/keys/own.p12 -e KAFKA_LISTENER_NAME_SAFE_SSL_KEYSTORE_TYPE=PKCS12 -e KAFKA_LISTENER_NAME_SAFE_SSL_KEYSTORE_PASSWORD="$secret" \
    -e KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR=1 -e KAFKA_OFFSETS_TOPIC_NUM_PARTITIONS=3 \
    -e KAFKA_GROUP_CONSUMER_MIN_HEARTBEAT_INTERVAL_MS=500 -e KAFKA_GROUP_CONSUMER_HEARTBEAT_INTERVAL_MS=500 -e KAFKA_GROUP_INITIAL_REBALANCE_DELAY_MS=0 \
    -e KAFKA_METRIC_REPORTERS=Receiver -e KAFKA_HEAP_OPTS="-Xms256m -Xmx512m" apache/kafka:4.4.0 >/dev/null
until docker logs $name 2>&1 | grep -q 'Kafka Server started'; do
    docker inspect -f '{{.State.Running}}' $name | grep -q true || { docker logs $name 2>&1 | tail -20 >&2; exit 1; }
    sleep 0.3
done
java() {
    docker run --rm --label blood-kafka=1 --network container:$name -v "$jars:/jars:ro" -v "$here:/java:ro" -v "$out:/out:ro" eclipse-temurin:21-jdk \
        java -cp '/jars/*' -Dorg.slf4j.simpleLogger.defaultLogLevel=error /java/ConsumerMetrics.java "$@"
}
both() {
    case=$1 configs=${2:-}
    echo "$protocol $case" >&2
    java run $port "java-$protocol-$case-" "$protocol" "$case" ${configs:+"/out/$configs.java"} >"$out/$protocol-$case.java.txt" 2>"$out/$protocol-$case.java.err" &
    "$program" consumer-metrics $port "ours-$protocol-$case-" "$protocol" "$case" ${configs:+"$out/$configs.blood"} >"$out/$protocol-$case.blood.txt" 2>"$out/$protocol-$case.blood.err" || echo "it stopped with $?" >&2
    wait $! || echo "Java stopped" >&2
}
java prepare $port
for protocol in classic consumer; do
    both group
    both quiet
    both alone
    both safe safe
    both refused wrong
done
sleep 1
docker logs $name 2>&1 | grep -E '^(PUSH|METRIC)' >"$out/pushes.txt" || true
python3 "$here/same_consumer_metrics.py" "$out"
