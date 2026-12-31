#!/bin/sh
# Compares how the Java client and this one connect to a broker with TLS 1.2 and 1.3, with and without certificates of the client:
# openssl_live.sh <folder of jars> <empty folder to work in> <program of kafka/compare>.
# At the same time a producer sends and a consumer reads for 14 and 18 seconds with a client certificate, over each version, and Java reads the records too.
# A program for Linux runs in the image of Java, which has OpenSSL 3. Keys and passwords are made for the run. It starts one broker and removes it at the end.
set -eu
jars=$1 work=$2 program=$3
name=blood-kafka-openssl
java=$(cd "$(dirname "$0")" && pwd)
image=eclipse-temurin:21-jdk
[ "$(docker ps --filter label=blood-kafka=1 --filter ancestor=apache/kafka:4.4.0 -q | wc -l)" -lt 3 ] || { echo "three brokers run already" >&2; exit 3; }
mkdir -p "$work/keys" "$work/cases" "$work/records"
stop() {
    docker rm -f $name >/dev/null 2>&1 || true
    docker network rm $name >/dev/null 2>&1 || true
}
trap stop EXIT
secret=$(openssl rand -hex 12) other=$(openssl rand -hex 12) cluster=$(openssl rand -base64 16 | tr '+/' '-_' | cut -c1-22)
cat >"$work/keys.sh" <<'KEYS'
set -eu
cd /work/keys
key() { openssl genpkey -algorithm RSA -pkeyopt rsa_keygen_bits:2048 -out "$1.key" 2>/dev/null; }
root() { key "$1"; openssl req -x509 -new -key "$1.key" -subj "/CN=$1" -days 30 -addext basicConstraints=critical,CA:TRUE -addext keyUsage=critical,keyCertSign,cRLSign -out "$1.crt"; }
# signed <name> <authority> <extensions> [more options]
signed() {
    n=$1 a=$2; printf '%b' "$3" >"$n.ext"; shift 3
    openssl req -new -key "$n.key" -subj "/CN=$n" | openssl x509 -req -CA "$a.crt" -CAkey "$a.key" -extfile "$n.ext" -out "$n.crt" "$@" 2>/dev/null
    cat "$n.key" "$n.crt" >"$n.pem"
}
leaf='basicConstraints=CA:FALSE\nkeyUsage=digitalSignature,keyEncipherment\n'
root ca & root unknown & key broker & key misnamed & key client & key stranger & key middle & key chained & key expired & wait
openssl genpkey -algorithm EC -pkeyopt ec_paramgen_curve:P-256 -out curve.key 2>/dev/null
openssl genpkey -algorithm EC -pkeyopt ec_paramgen_curve:P-521 -out curve521.key 2>/dev/null
signed broker ca "${leaf}subjectAltName=DNS:localhost\n" -days 30
signed misnamed ca "${leaf}subjectAltName=DNS:other.test\n" -days 30
signed client ca "$leaf" -days 30
openssl req -x509 -newkey rsa:2048 -nodes -keyout authority.key -subj /CN=authority -days 30 -addext basicConstraints=critical,CA:TRUE -addext subjectAltName=DNS:localhost -out authority.crt 2>/dev/null
cat authority.key authority.crt >authority.pem
for bits in 1024 2048; do
    n=short; [ $bits = 1024 ] || n=sha1
    openssl genpkey -algorithm RSA -pkeyopt rsa_keygen_bits:$bits -out $n.key 2>/dev/null
done
signed short ca "${leaf}subjectAltName=DNS:localhost\n" -days 30
signed sha1 ca "${leaf}subjectAltName=DNS:localhost\n" -days 30 -sha1
for n in curve curve521; do signed $n ca 'basicConstraints=CA:FALSE\nkeyUsage=digitalSignature\n' -days 30; done
signed stranger unknown "$leaf" -days 30
signed middle ca 'basicConstraints=critical,CA:TRUE\nkeyUsage=critical,keyCertSign\n' -days 30
signed chained middle "$leaf" -days 30
signed expired ca "$leaf" -not_before 20200101000000Z -not_after 20200201000000Z
cat chained.key chained.crt middle.crt >chained.pem
cat stranger.key client.crt >mismatched.pem
openssl pkcs8 -topk8 -in client.key -v2 aes-256-cbc -passout "pass:$SECRET" -out locked.key
cat locked.key client.crt >locked.pem
openssl pkcs12 -export -inkey chained.key -in chained.crt -certfile middle.crt -name own -passout "pass:$SECRET" -out chained.p12
keytool -importkeystore -srckeystore chained.p12 -srcstoretype PKCS12 -srcstorepass "$SECRET" -destkeystore chained.jks -deststoretype JKS -deststorepass "$SECRET" -destkeypass "$OTHER" 2>/dev/null
chmod 644 ./*
KEYS
docker run --rm --label blood-kafka=1 --network none -v "$work:/work" -e SECRET="$secret" -e OTHER="$other" $image sh /work/keys.sh
pem() { printf 'ssl.keystore.type=PEM\nssl.keystore.location=/work/keys/%s.pem\n' "$1"; }
: >"$work/cases.txt"
# run <case> <port>, with the configs beside the trusted authority on standard input
run() {
    echo "$1 $2" >>"$work/cases.txt"
    { printf 'security.protocol=SSL\nssl.truststore.type=PEM\nssl.truststore.location=/work/keys/ca.crt\n'; cat; } | awk -F= '{ at[$1] = $0 } END { for (n in at) print at[n] }' >"$work/cases/$1"
}
one_line() { tr '\n' ' ' <"$work/keys/$1"; }
for v in 1.3:29291:29294:29296 1.2:29290:29293:29295; do
    IFS=: read -r version open mutual misnamed <<END
$v
END
    run "$version-broker-only" "$open" </dev/null
    run "$version-untrusted-broker" "$open" <<END
ssl.truststore.location=/work/keys/unknown.crt
END
    run "$version-wrong-name" "$misnamed" </dev/null
    echo "ssl.endpoint.identification.algorithm=" | run "$version-wrong-name-unchecked" "$misnamed"
    run "$version-no-certificate" "$mutual" </dev/null
    for who in client curve curve521 chained stranger mismatched expired; do pem $who | run "$version-$who" "$mutual"; done
    { pem locked; echo "ssl.key.password=$secret"; } | run "$version-locked-key" "$mutual"
    { pem locked; echo "ssl.key.password=$other"; } | run "$version-locked-key-wrong-password" "$mutual"
    pem locked | run "$version-locked-key-no-password" "$mutual"
    printf 'ssl.keystore.type=PEM\nssl.keystore.key=%s\nssl.keystore.certificate.chain=%s\n' "$(one_line client.key)" "$(one_line client.crt)" | run "$version-in-the-configs" "$mutual"
    printf 'ssl.keystore.type=PKCS12\nssl.keystore.location=/work/keys/chained.p12\nssl.keystore.password=%s\n' "$secret" | run "$version-p12" "$mutual"
    printf 'ssl.keystore.type=PKCS12\nssl.keystore.location=/work/keys/chained.p12\nssl.keystore.password=%s\n' "$other" | run "$version-p12-wrong-password" "$mutual"
    printf 'ssl.keystore.type=JKS\nssl.keystore.location=/work/keys/chained.jks\nssl.keystore.password=%s\nssl.key.password=%s\n' "$secret" "$other" | run "$version-jks" "$mutual"
    printf 'ssl.keystore.type=JKS\nssl.keystore.location=/work/keys/chained.jks\nssl.keystore.password=%s\n' "$secret" | run "$version-jks-wrong-key-password" "$mutual"
done
echo "ssl.enabled.protocols=TLSv1.2" | run "only-1.2-to-1.3" 29291
echo "ssl.enabled.protocols=TLSv1.3" | run "only-1.3-to-1.2" 29290
echo "ssl.enabled.protocols=TLSv1.2" | run "only-1.2-to-both" 29297
echo "ssl.protocol=TLSv1.2" | run "protocol-1.2-to-both" 29297
printf 'ssl.protocol=TLSv1.2\nssl.enabled.protocols=TLSv1.3\n' | run "protocol-1.2-only-1.3" 29297
printf 'ssl.protocol=TLSv1.2\nssl.cipher.suites=TLS_AES_128_GCM_SHA256\n' | run "protocol-1.2-suite-of-1.3" 29297
run "both-to-both" 29297 </dev/null
pem stranger | run "asked-but-not-required-stranger" 29297
pem client | run "asked-but-not-required" 29297
echo "ssl.cipher.suites=TLS_ECDHE_RSA_WITH_AES_128_GCM_SHA256" | run "one-suite-1.2" 29297
echo "ssl.cipher.suites=TLS_AES_128_GCM_SHA256" | run "one-suite-1.3" 29297
echo "ssl.cipher.suites=TLS_ECDHE_RSA_WITH_AES_128_CBC_SHA256" | run "cbc-suite" 29290
echo "ssl.cipher.suites=TLS_NO_SUCH_SUITE" | run "unknown-suite" 29297
echo "ssl.enabled.protocols=TLSv1.1" | run "only-1.1" 29297
printf 'security.protocol=SASL_SSL\nsasl.mechanism=PLAIN\nsasl.jaas.config=org.apache.kafka.common.security.plain.PlainLoginModule required username="alice" password="%s";\n' "$secret" | run "1.2-sasl" 29298
run "to-clear" 29299 </dev/null
echo "ssl.truststore.location=/work/keys/authority.crt" | run "broker-certificate-is-of-an-authority" 29280
run "broker-certificate-is-of-an-authority-untrusted" 29280 </dev/null
run "broker-key-of-1024-bits" 29281 </dev/null
run "broker-certificate-with-sha1" 29282 </dev/null

docker network create --label blood-kafka=1 $name >/dev/null
all="OLD NEW OLDMUTUAL NEWMUTUAL OLDNAME NEWNAME BOTH OLDSASL AUTHORITY SHORT SHA1"
listeners="OLD://:29290,NEW://:29291,OLDMUTUAL://:29293,NEWMUTUAL://:29294,OLDNAME://:29295,NEWNAME://:29296,BOTH://:29297,OLDSASL://:29298,CLEAR://:29299,AUTHORITY://:29280,SHORT://:29281,SHA1://:29282"
set -- -e KAFKA_NODE_ID=1 -e KAFKA_PROCESS_ROLES=broker,controller -e CLUSTER_ID="$cluster" -e KAFKA_CONTROLLER_LISTENER_NAMES=CONTROLLER \
    -e KAFKA_INTER_BROKER_LISTENER_NAME=CLEAR -e KAFKA_CONTROLLER_QUORUM_VOTERS=1@localhost:9095 -e KAFKA_LISTENERS="$listeners,CONTROLLER://:9095" \
    -e KAFKA_ADVERTISED_LISTENERS="$(echo "$listeners" | sed "s|://:|://localhost:|g")" \
    -e KAFKA_LISTENER_SECURITY_PROTOCOL_MAP=OLD:SSL,NEW:SSL,OLDMUTUAL:SSL,NEWMUTUAL:SSL,OLDNAME:SSL,NEWNAME:SSL,BOTH:SSL,AUTHORITY:SSL,SHORT:SSL,SHA1:SSL,OLDSASL:SASL_SSL,CLEAR:PLAINTEXT,CONTROLLER:PLAINTEXT \
    -e KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR=1 -e KAFKA_HEAP_OPTS="-Xms256m -Xmx512m" -e KAFKA_LISTENER_NAME_OLDSASL_SASL_ENABLED_MECHANISMS=PLAIN \
    -e KAFKA_LISTENER_NAME_OLDSASL_PLAIN_SASL_JAAS_CONFIG="org.apache.kafka.common.security.plain.PlainLoginModule required user_alice=\"$secret\";" \
    -e KAFKA_LISTENER_NAME_BOTH_SSL_CLIENT_AUTH=requested -e KAFKA_LISTENER_NAME_OLDMUTUAL_SSL_CLIENT_AUTH=required -e KAFKA_LISTENER_NAME_NEWMUTUAL_SSL_CLIENT_AUTH=required
ports=
for p in 80 81 82 90 91 93 94 95 96 97 98 99; do ports="$ports -p 127.0.0.1:292$p:292$p"; done
for l in $all; do
    file=broker versions=TLSv1.2,TLSv1.3
    case $l in OLD*) versions=TLSv1.2 ;; NEW*) versions=TLSv1.3 ;; esac
    case $l in *NAME) file=misnamed ;; AUTHORITY) file=authority ;; SHORT) file=short ;; SHA1) file=sha1 ;; esac
    set -- "$@" -e KAFKA_LISTENER_NAME_${l}_SSL_KEYSTORE_TYPE=PEM -e KAFKA_LISTENER_NAME_${l}_SSL_KEYSTORE_LOCATION=/work/keys/$file.pem \
        -e KAFKA_LISTENER_NAME_${l}_SSL_TRUSTSTORE_TYPE=PEM -e KAFKA_LISTENER_NAME_${l}_SSL_TRUSTSTORE_LOCATION=/work/keys/ca.crt -e KAFKA_LISTENER_NAME_${l}_SSL_ENABLED_PROTOCOLS=$versions
done
docker run -d --name $name --label blood-kafka=1 --network $name $ports -v "$work:/work:ro" "$@" apache/kafka:4.4.0 >/dev/null
until docker logs $name 2>&1 | grep -q 'Kafka Server started'; do
    [ "$(docker inspect -f '{{.State.Running}}' $name)" = true ] || { docker logs $name 2>&1 | tail -8 >&2; exit 1; }
    sleep 0.3
done
docker run --rm --label blood-kafka=1 --network container:$name -v "$jars:/jars:ro" -v "$java:/java:ro" -v "$work:/work:ro" $image \
    java -cp '/jars/*' -Dorg.slf4j.simpleLogger.defaultLogLevel=off /java/OpensslLive.java localhost >"$work/java.txt" &
cat >"$work/ours.sh" <<'OURS'
# ours.sh <program> <where the work folder is> <where the records go>
while read -r case port; do
    sed "s|/work/|$2/|g" "$2/cases/$case" >"/tmp/$$.$case"
    { "$1" security localhost "$port" "/tmp/$$.$case" once >"/tmp/$$.$case.out" 2>&1 || echo "ended with $?" >>"/tmp/$$.$case.out"; } </dev/null &
done <"$2/cases.txt"
for v in 1.2:29293 1.3:29294; do
    for what in steady follow; do
        sed "s|/work/|$2/|g" "$2/cases/${v%:*}-chained" >"/tmp/$$.$what.${v%:*}"
        "$1" $what "${v#*:}" "topic-${v%:*}" "/tmp/$$.$what.${v%:*}" >"$3/$what.${v%:*}" 2>"$3/$what.${v%:*}.log" </dev/null &
    done
done
wait
rm /tmp/$$.steady.* /tmp/$$.follow.*
while read -r case port; do
    echo "$case|$(tr '\n' ' ' <"/tmp/$$.$case.out")"
    rm "/tmp/$$.$case" "/tmp/$$.$case.out"
done <"$2/cases.txt"
OURS
if [ "$(head -c 4 "$program" | tail -c 3)" = ELF ]; then
    docker run --rm --label blood-kafka=1 --network container:$name -v "$work:/work:ro" -v "$work/records:/records" -v "$(cd "$(dirname "$program")" && pwd)/$(basename "$program"):/program:ro" $image sh /work/ours.sh /program /work /records >"$work/blood.txt"
else
    sh "$work/ours.sh" "$program" "$work" "$work/records" >"$work/blood.txt"
fi
wait
paste -d '|' "$work/java.txt" "$work/blood.txt" | awk -F'|' '
    { j = $2 ~ /^ok/; b = $4 ~ /^ok/; same = j == b && (!j || $2 == $4 || index($4 " ", $2 " ")); if (same) n++; print (same ? "same      " : "DIFFERENT ") $1; print "    Java:  " substr($2, 1, 330); print "    Blood: " substr($4, 1, 330) }
    END { print n " of " NR " cases end the same" }'
for v in 1.2 1.3; do
    docker run --rm --label blood-kafka=1 --network container:$name -v "$jars:/jars:ro" -v "$java:/java:ro" $image \
        java -cp '/jars/*' -Dorg.slf4j.simpleLogger.defaultLogLevel=off /java/ReadAll.java localhost:29299 "topic-$v" >"$work/records/java.$v" &
done
wait
for v in 1.2 1.3; do
    for what in steady follow; do
        test -s "$work/records/java.$v" && cmp "$work/records/$what.$v" "$work/records/java.$v" && echo "TLS $v, $what: the same $(wc -l <"$work/records/java.$v") records as Java reads"
    done
done
for word in "$secret" "$other" "$(sed -n 2p "$work/keys/client.key")" "$(sed -n 3p "$work/keys/locked.key")"; do
    if grep -rqF -- "$word" "$work/blood.txt" "$work/records"; then echo "A SECRET IS IN THE OUTPUT" >&2; exit 1; fi
done
