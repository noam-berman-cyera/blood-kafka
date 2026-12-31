#!/bin/sh
# Compares how the Java client and this one connect to a broker with every kind of security:
# security_live.sh <folder of jars> <empty folder to work in> <program of kafka/compare>.
# For tokens Java also needs jose4j and jackson (core, databind, annotations), which are in /opt/kafka/libs of the broker's image.
# Every key and password is made for the run. It starts one broker and removes it at the end.
set -eu
jars=$1 work=$2 program=$3
name=blood-kafka-security
java=$(cd "$(dirname "$0")" && pwd)
image=eclipse-temurin:21-jdk
if [ "$(docker ps --filter label=blood-kafka=1 --filter ancestor=apache/kafka:4.4.0 -q | wc -l)" -ge 3 ]; then
    echo "three brokers run already: try again later" >&2
    exit 3
fi
mkdir -p "$work/keys" "$work/cases"
secret=$(openssl rand -hex 12) wrong=$(openssl rand -hex 12) cluster=$(openssl rand -base64 16 | tr '+/' '-_' | cut -c1-22)
printf %s "$secret" >"$work/keys/secret"
stop() {
    docker rm -f $name $name-java >/dev/null 2>&1 || true
    docker network rm $name >/dev/null 2>&1 || true
}
trap stop EXIT
docker run --rm --label blood-kafka=1 --network none -v "$work/keys:/keys" -w /keys $image sh -c '
    p=$(cat secret); san="SAN=dns:localhost,dns:'$name',dns:'$name-java'"
    k() { keytool -storepass "$p" -keyalg RSA -validity 30 "$@" 2>/dev/null; }
    k -genkeypair -alias ca -dname CN=ca -ext bc:c -keystore ca.p12
    k -exportcert -rfc -alias ca -keystore ca.p12 >ca.pem
    k -genkeypair -alias broker -dname CN=broker -ext "$san" -keystore signed.p12
    k -certreq -alias broker -keystore signed.p12 | k -gencert -rfc -alias ca -ext "$san" -keystore ca.p12 >broker.pem
    k -importcert -noprompt -alias ca -file ca.pem -keystore signed.p12
    k -importcert -alias broker -file broker.pem -keystore signed.p12
    k -genkeypair -alias own -dname CN=own -ext "$san" -keystore own.p12
    k -exportcert -rfc -alias own -keystore own.p12 >own.pem
    k -genkeypair -alias other -dname CN=other -ext SAN=dns:other.test -keystore other.p12
    k -genkeypair -alias self -dname CN=self -ext "$san" -ext bc:c -keystore self.p12
    k -exportcert -rfc -alias self -keystore self.p12 >self.pem
    k -exportcert -rfc -alias other -keystore other.p12 >other.pem
    k -importcert -noprompt -alias ca -file ca.pem -keystore trust.p12
    k -importcert -noprompt -alias ca -file ca.pem -keystore trust.jks -storetype JKS
    chmod 644 *'
docker network create --label blood-kafka=1 $name >/dev/null
plain="org.apache.kafka.common.security.plain.PlainLoginModule required user_alice=\"$secret\";"
scram="org.apache.kafka.common.security.scram.ScramLoginModule required;"
bearer="org.apache.kafka.common.security.oauthbearer.OAuthBearerLoginModule required unsecuredLoginStringClaim_sub=\"broker\";"
set -- -e KAFKA_NODE_ID=1 -e KAFKA_PROCESS_ROLES=broker,controller -e CLUSTER_ID="$cluster" \
    -e KAFKA_CONTROLLER_LISTENER_NAMES=CONTROLLER -e KAFKA_INTER_BROKER_LISTENER_NAME=INSIDE -e KAFKA_CONTROLLER_QUORUM_VOTERS=1@localhost:9095 \
    -e KAFKA_LISTENERS="SELF://:29290,CLEAR://:29292,SAFE://:29293,OWN://:29294,OLD://:29295,MUTUAL://:29296,OTHER://:29298,INSIDE://:9094,CONTROLLER://:9095" \
    -e KAFKA_ADVERTISED_LISTENERS="SELF://$name:29290,CLEAR://$name:29292,SAFE://$name:29293,OWN://$name:29294,OLD://$name:29295,MUTUAL://$name:29296,OTHER://$name:29298,INSIDE://$name:9094" \
    -e KAFKA_LISTENER_SECURITY_PROTOCOL_MAP=SELF:SSL,CLEAR:SASL_PLAINTEXT,SAFE:SASL_SSL,OWN:SSL,OLD:SSL,MUTUAL:SSL,OTHER:SSL,INSIDE:PLAINTEXT,CONTROLLER:PLAINTEXT \
    -e KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR=1 -e KAFKA_DELEGATION_TOKEN_SECRET_KEY="$secret" -e KAFKA_HEAP_OPTS="-Xms256m -Xmx512m" \
    -e KAFKA_LISTENER_NAME_CLEAR_CONNECTIONS_MAX_REAUTH_MS=60000 -e KAFKA_LISTENER_NAME_OLD_SSL_ENABLED_PROTOCOLS=TLSv1.2 \
    -e KAFKA_LISTENER_NAME_MUTUAL_SSL_CLIENT_AUTH=required -e KAFKA_LISTENER_NAME_SAFE_CONNECTIONS_MAX_REAUTH_MS=60000 \
    -e KAFKA_OPTS="-Dorg.apache.kafka.sasl.oauthbearer.allowed.urls=file:/keys/jwks.json" \
    -e KAFKA_LISTENER_NAME_SAFE_OAUTHBEARER_SASL_SERVER_CALLBACK_HANDLER_CLASS=org.apache.kafka.common.security.oauthbearer.OAuthBearerValidatorCallbackHandler \
    -e KAFKA_LISTENER_NAME_SAFE_OAUTHBEARER_SASL_OAUTHBEARER_JWKS_ENDPOINT_URL=file:/keys/jwks.json \
    -e KAFKA_LISTENER_NAME_SAFE_OAUTHBEARER_SASL_OAUTHBEARER_EXPECTED_AUDIENCE=kafka -e KAFKA_LISTENER_NAME_SAFE_OAUTHBEARER_SASL_OAUTHBEARER_EXPECTED_ISSUER=live
for l in CLEAR SAFE; do
    set -- "$@" -e KAFKA_LISTENER_NAME_${l}_SASL_ENABLED_MECHANISMS=PLAIN,SCRAM-SHA-256,SCRAM-SHA-512,OAUTHBEARER \
        -e KAFKA_LISTENER_NAME_${l}_PLAIN_SASL_JAAS_CONFIG="$plain" -e KAFKA_LISTENER_NAME_${l}_OAUTHBEARER_SASL_JAAS_CONFIG="$bearer" \
        -e "KAFKA_LISTENER_NAME_${l}_SCRAM-SHA-256_SASL_JAAS_CONFIG=$scram" -e "KAFKA_LISTENER_NAME_${l}_SCRAM-SHA-512_SASL_JAAS_CONFIG=$scram"
done
for pair in SAFE:signed OWN:own OLD:signed MUTUAL:signed OTHER:other SELF:self; do
    l=${pair%:*}
    set -- "$@" -e KAFKA_LISTENER_NAME_${l}_SSL_KEYSTORE_LOCATION=/keys/${pair#*:}.p12 -e KAFKA_LISTENER_NAME_${l}_SSL_KEYSTORE_TYPE=PKCS12 \
        -e KAFKA_LISTENER_NAME_${l}_SSL_KEYSTORE_PASSWORD="$secret" -e KAFKA_LISTENER_NAME_${l}_SSL_TRUSTSTORE_LOCATION=/keys/trust.p12 \
        -e KAFKA_LISTENER_NAME_${l}_SSL_TRUSTSTORE_TYPE=PKCS12 -e KAFKA_LISTENER_NAME_${l}_SSL_TRUSTSTORE_PASSWORD="$secret"
done
ports=
for p in 29290 29292 29293 29294 29295 29296 29298; do ports="$ports -p 127.0.0.1:$p:$p"; done
docker run -d --name $name-java --label blood-kafka=1 --network $name -p 127.0.0.1:29291:29291 -p 127.0.0.1:29297:29297 -p 127.0.0.1:29299:29299 -e WRONG="$wrong" \
    -v "$jars:/jars:ro" -v "$java:/java:ro" -v "$work:/work" -v "$work/keys:/keys:ro" $image \
    java -cp '/jars/*' -Dorg.slf4j.simpleLogger.defaultLogLevel=off /java/SecurityLive.java $name $name-java >/dev/null
until [ -e "$work/keys/jwks.json" ]; do
    [ "$(docker inspect -f '{{.State.Running}}' $name-java)" = true ] || { docker logs $name-java 2>&1 | tail -8 >&2; exit 1; }
    sleep 0.3
done
docker run -d --name $name --label blood-kafka=1 --network $name $ports -v "$work/keys:/keys:ro" "$@" apache/kafka:4.4.0 >/dev/null
until docker logs $name 2>&1 | grep -q 'Kafka Server started'; do
    [ "$(docker inspect -f '{{.State.Running}}' $name)" = true ] || { docker logs $name 2>&1 | tail -5 >&2; exit 1; }
    sleep 0.3
done
touch "$work/broker-runs"
until [ -e "$work/java.txt" ]; do
    [ "$(docker inspect -f '{{.State.Running}}' $name-java)" = true ] || { docker logs $name-java 2>&1 | tail -8 >&2; exit 1; }
    sleep 0.3
done
rm -f "$work/blood.txt"
while read -r case port how; do
    sed "s|/keys/|$work/keys/|g; s|$name-java|localhost|g" "$work/cases/$case" >"$work/cases/$case.local"
    echo "$case: $("$program" security localhost "$port" "$work/cases/$case.local" "$how" 2>&1)" >>"$work/blood.txt" </dev/null
done <"$work/cases.txt"
# Cases that both connect are counted, and the others printed for a reader to compare: Java's text first.
paste -d '\n' "$work/java.txt" "$work/blood.txt" | awk '
    NR % 2 { java = $0; next }
    java ~ /: ok/ && / ok/ { both++; next }
    { print java; print "    " substr($0, index($0, ": ") + 2) }
    END { print both " cases connect with both clients" }' | cut -c1-600
