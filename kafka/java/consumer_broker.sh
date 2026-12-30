#!/bin/sh
# Starts or removes the throwaway broker of the consumer comparison: consumer_broker.sh start|stop [local port]. Other containers reach it as blood-kafka-consumer:9094.
set -eu
port=${2:-29692}
name=blood-kafka-consumer
case $1 in
start)
    docker network inspect blood-kafka-consumer-net >/dev/null 2>&1 || docker network create --label blood-kafka=1 blood-kafka-consumer-net >/dev/null
    docker run -d --rm --name $name --label blood-kafka=1 --network blood-kafka-consumer-net -p "127.0.0.1:$port:$port" \
        -e KAFKA_NODE_ID=1 -e KAFKA_PROCESS_ROLES=broker,controller \
        -e KAFKA_LISTENERS="HOST://:$port,INSIDE://:9094,CONTROLLER://:9095" \
        -e KAFKA_ADVERTISED_LISTENERS="HOST://localhost:$port,INSIDE://$name:9094" \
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
    docker network rm blood-kafka-consumer-net >/dev/null 2>&1 || true
    ;;
*) echo "usage: consumer_broker.sh start|stop [local port]" >&2; exit 2 ;;
esac
