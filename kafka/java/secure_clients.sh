#!/bin/sh
# The Blood producer and consumer over TLS with SASL, for 14 and 18 seconds each, on a listener that ends every session that has not
# authenticated again after 4 seconds: secure_clients.sh <folder of jars> <empty folder> <built kafka/compare>.
# The Java consumer then reads what was written, and what the Blood consumers read meanwhile has to be the same: one uses the classic group protocol, one the new one. Keys and passwords are made for the run.
set -eu
jars=$1 work=$2 program=$3
name=blood-kafka-secure
java=$(cd "$(dirname "$0")" && pwd)
[ "$(docker ps --filter label=blood-kafka=1 --filter ancestor=apache/kafka:4.4.0 -q | wc -l)" -lt 3 ] || { echo "three brokers run already" >&2; exit 3; }
stop() { docker rm -f $name >/dev/null 2>&1 || true; docker network rm $name >/dev/null 2>&1 || true; }
trap stop EXIT
mkdir -p "$work"
secret=$(openssl rand -hex 12)
docker run --rm --label blood-kafka=1 --network none -v "$work:/keys" -w /keys -e p="$secret" eclipse-temurin:21-jdk sh -c '
    keytool -storepass "$p" -keyalg RSA -validity 30 -genkeypair -alias own -dname CN=own -ext SAN=dns:localhost -keystore own.p12 2>/dev/null
    keytool -storepass "$p" -exportcert -rfc -alias own -keystore own.p12 >own.pem 2>/dev/null; chmod 644 *'
docker network create --label blood-kafka=1 $name >/dev/null
docker run -d --rm --name $name --label blood-kafka=1 --network $name -p 127.0.0.1:29292:29292 -v "$work:/keys:ro" \
    -e KAFKA_NODE_ID=1 -e KAFKA_PROCESS_ROLES=broker,controller -e KAFKA_CONTROLLER_LISTENER_NAMES=CONTROLLER -e KAFKA_INTER_BROKER_LISTENER_NAME=INSIDE \
    -e KAFKA_CONTROLLER_QUORUM_VOTERS=1@localhost:9095 -e KAFKA_LISTENERS="SAFE://:29292,INSIDE://:9094,CONTROLLER://:9095" \
    -e KAFKA_ADVERTISED_LISTENERS="SAFE://localhost:29292,INSIDE://$name:9094" -e KAFKA_LISTENER_SECURITY_PROTOCOL_MAP=SAFE:SASL_SSL,INSIDE:PLAINTEXT,CONTROLLER:PLAINTEXT \
    -e KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR=1 -e KAFKA_HEAP_OPTS="-Xms256m -Xmx512m" -e KAFKA_LISTENER_NAME_SAFE_CONNECTIONS_MAX_REAUTH_MS=4000 \
    -e KAFKA_LISTENER_NAME_SAFE_SASL_ENABLED_MECHANISMS=PLAIN,OAUTHBEARER \
    -e KAFKA_LISTENER_NAME_SAFE_PLAIN_SASL_JAAS_CONFIG="org.apache.kafka.common.security.plain.PlainLoginModule required user_alice=\"$secret\";" \
    -e KAFKA_LISTENER_NAME_SAFE_OAUTHBEARER_SASL_JAAS_CONFIG='org.apache.kafka.common.security.oauthbearer.OAuthBearerLoginModule required unsecuredLoginStringClaim_sub="broker";' \
    -e KAFKA_LISTENER_NAME_SAFE_SSL_KEYSTORE_LOCATION=/keys/own.p12 -e KAFKA_LISTENER_NAME_SAFE_SSL_KEYSTORE_TYPE=PKCS12 -e KAFKA_LISTENER_NAME_SAFE_SSL_KEYSTORE_PASSWORD="$secret" \
    apache/kafka:4.4.0 >/dev/null
until docker logs $name 2>&1 | grep -q 'Kafka Server started'; do
    docker inspect $name >/dev/null 2>&1 || { echo "the broker stopped" >&2; exit 1; }
    sleep 0.3
done
common="security.protocol=SASL_SSL
ssl.truststore.type=PEM
ssl.truststore.location=$work/own.pem"
printf '%s\nsasl.mechanism=PLAIN\nsasl.jaas.config=org.apache.kafka.common.security.plain.PlainLoginModule required username="alice" password="%s";\n' "$common" "$secret" >"$work/plain"
printf '%s\nsasl.mechanism=PLAIN\nsasl.jaas.config=org.apache.kafka.common.security.plain.PlainLoginModule required username="alice" password="wrong";\n' "$common" >"$work/wrong"
printf '%s\nsasl.mechanism=OAUTHBEARER\nsasl.jaas.config=org.apache.kafka.common.security.oauthbearer.OAuthBearerLoginModule required unsecuredLoginStringClaim_sub="alice" unsecuredLoginLifetimeSeconds="8";\nsasl.login.refresh.min.period.seconds=0\nsasl.login.refresh.buffer.seconds=0\n' "$common" >"$work/bearer"
printf 'security.protocol=SASL_SSL\nsasl.mechanism=PLAIN\nsasl.jaas.config=org.apache.kafka.common.security.plain.PlainLoginModule required username="alice" password="x";\nssl.truststore.type=PEM\nssl.truststore.location=%s\n' "$work/none.pem" >"$work/nofile"
for case in plain bearer wrong nofile; do "$program" steady 29292 "topic-$case" "$work/$case" >"$work/$case.out" 2>"$work/$case.log" & done
cp "$work/plain" "$work/plain.group"
{ cat "$work/bearer"; echo group.protocol=consumer; } >"$work/bearer.group"
{ cat "$work/wrong"; echo group.protocol=consumer; } >"$work/wrong.group"
for case in plain bearer wrong; do "$program" follow 29292 "topic-$case" "$work/$case.group" >"$work/$case.followed" 2>"$work/$case.follow.log" & done
wait
for case in plain bearer; do
    sh "$java/run.sh" "$jars" $name ReadAll.java $name:9094 "topic-$case" >"$work/$case.read" 2>/dev/null
    test -s "$work/$case.read" && cmp "$work/$case.out" "$work/$case.read" && echo "$case: $(wc -l <"$work/$case.read") records, read back the same"
    cmp "$work/$case.followed" "$work/$case.read" && echo "$case: the Blood consumer read the same"
done
for case in plain bearer wrong nofile; do echo "== $case"; sort "$work/$case.log" | uniq -c | sort -rn | head -6; done
for case in plain bearer wrong; do echo "== consumer, $case"; sort "$work/$case.follow.log" | uniq -c | sort -rn | head -8; done
