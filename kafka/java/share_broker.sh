#!/bin/sh
# Starts or removes the throwaway broker for share consumers, with Proxy.java in front of it: share_broker.sh start <folder of jars> | stop.
# Clients on this machine use port 29490, Java containers share the network of blood-kafka-share-proxy.
set -eu
here=$(cd "$(dirname "$0")" && pwd)
name=blood-kafka-share
proxy=$name-proxy
case $1 in
start)
    [ "$(docker ps --filter label=blood-kafka=1 --filter ancestor=apache/kafka:4.4.0 -q | wc -l)" -lt 3 ] || { echo "three brokers run already" >&2; exit 3; }
    docker network create --label blood-kafka=1 $name >/dev/null
    docker run -d --rm --name $name --label blood-kafka=1 --network $name -p 127.0.0.1:29492:29492 \
        -e KAFKA_NODE_ID=1 -e KAFKA_PROCESS_ROLES=broker,controller \
        -e KAFKA_LISTENERS="HOST://:29492,INSIDE://:9094,CONTROLLER://:9095" -e KAFKA_ADVERTISED_LISTENERS="HOST://localhost:29490,INSIDE://$name:9094" \
        -e KAFKA_LISTENER_SECURITY_PROTOCOL_MAP=HOST:PLAINTEXT,INSIDE:PLAINTEXT,CONTROLLER:PLAINTEXT \
        -e KAFKA_CONTROLLER_LISTENER_NAMES=CONTROLLER -e KAFKA_INTER_BROKER_LISTENER_NAME=INSIDE \
        -e KAFKA_CONTROLLER_QUORUM_VOTERS=1@localhost:9095 -e KAFKA_AUTO_CREATE_TOPICS_ENABLE=false \
        -e KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR=1 -e KAFKA_OFFSETS_TOPIC_NUM_PARTITIONS=3 \
        -e KAFKA_SHARE_COORDINATOR_STATE_TOPIC_REPLICATION_FACTOR=1 -e KAFKA_SHARE_COORDINATOR_STATE_TOPIC_MIN_ISR=1 -e KAFKA_SHARE_COORDINATOR_STATE_TOPIC_NUM_PARTITIONS=3 \
        -e KAFKA_GROUP_SHARE_MIN_HEARTBEAT_INTERVAL_MS=500 -e KAFKA_GROUP_SHARE_HEARTBEAT_INTERVAL_MS=500 \
        -e KAFKA_GROUP_SHARE_MIN_RECORD_LOCK_DURATION_MS=1000 \
        -e KAFKA_GROUP_INITIAL_REBALANCE_DELAY_MS=0 -e KAFKA_HEAP_OPTS="-Xms256m -Xmx512m" \
        apache/kafka:4.4.0 >/dev/null
    until docker logs $name 2>&1 | grep -q 'Kafka Server started'; do
        docker inspect $name >/dev/null 2>&1 || { echo "the broker stopped" >&2; exit 1; }
        sleep 0.3
    done
    docker run -d --name $proxy --label blood-kafka=1 --network $name -p 127.0.0.1:29490:29490 -v "$2:/jars:ro" -v "$here:/java:ro" \
        eclipse-temurin:21-jdk java -Xmx200m -cp '/jars/*' /java/Proxy.java 29490 $name 29492 >/dev/null
    until docker logs $proxy 2>&1 | grep -q ready; do
        docker inspect -f '{{.State.Running}}' $proxy | grep -q true || { docker logs $proxy >&2; exit 1; }
        sleep 0.3
    done
    ;;
stop)
    docker rm -f $proxy $name >/dev/null 2>&1 || true
    docker network rm $name >/dev/null 2>&1 || true
    ;;
*) echo "usage: share_broker.sh start <folder of jars> | stop" >&2; exit 2 ;;
esac
