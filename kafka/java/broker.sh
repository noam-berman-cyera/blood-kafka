#!/bin/sh
# Starts or removes one throwaway broker: broker.sh start|stop [local port] [port it tells clients]. Other containers
# reach it as blood-kafka-broker:9094. The last port is for a proxy in front of it.
set -eu
port=${2:-29192}
told=${3:-$port}
name=blood-kafka-broker
case $1 in
start)
    docker network inspect blood-kafka >/dev/null 2>&1 || docker network create --label blood-kafka=1 blood-kafka >/dev/null
    docker run -d --rm --name $name --label blood-kafka=1 --network blood-kafka -p "127.0.0.1:$port:$port" \
        -e KAFKA_NODE_ID=1 -e KAFKA_PROCESS_ROLES=broker,controller \
        -e KAFKA_LISTENERS="HOST://:$port,INSIDE://:9094,CONTROLLER://:9095" \
        -e KAFKA_ADVERTISED_LISTENERS="HOST://localhost:$told,INSIDE://$name:9094" \
        -e KAFKA_LISTENER_SECURITY_PROTOCOL_MAP=HOST:PLAINTEXT,INSIDE:PLAINTEXT,CONTROLLER:PLAINTEXT \
        -e KAFKA_CONTROLLER_LISTENER_NAMES=CONTROLLER -e KAFKA_INTER_BROKER_LISTENER_NAME=INSIDE \
        -e KAFKA_CONTROLLER_QUORUM_VOTERS=1@localhost:9095 \
        -e KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR=1 \
        -e KAFKA_TRANSACTION_STATE_LOG_REPLICATION_FACTOR=1 -e KAFKA_TRANSACTION_STATE_LOG_MIN_ISR=1 \
        -e KAFKA_SHARE_COORDINATOR_STATE_TOPIC_REPLICATION_FACTOR=1 -e KAFKA_SHARE_COORDINATOR_STATE_TOPIC_MIN_ISR=1 \
        -e KAFKA_GROUP_INITIAL_REBALANCE_DELAY_MS=0 -e KAFKA_HEAP_OPTS="-Xms256m -Xmx512m" \
        apache/kafka:4.4.0 >/dev/null
    until docker logs $name 2>&1 | grep -q 'Kafka Server started'; do
        docker inspect $name >/dev/null 2>&1 || { echo "the broker stopped" >&2; exit 1; }
        sleep 0.3
    done
    ;;
stop)
    docker rm -f $name >/dev/null 2>&1 || true
    docker network rm blood-kafka >/dev/null 2>&1 || true
    ;;
*) echo "usage: broker.sh start|stop [local port]" >&2; exit 2 ;;
esac
