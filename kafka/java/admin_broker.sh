#!/bin/sh
# Starts or removes the throwaway broker for the admin client: admin_broker.sh start|stop [local port]. Its controllers
# listen on the next port. Everything is on localhost, also for a Java container that shares the network of this one:
# run.sh <jars> container:blood-kafka-admin AdminCases.java ...
set -eu
port=${2:-29392}
controllers=$((port + 1))
name=blood-kafka-admin
case $1 in
start)
    docker run -d --rm --name $name --label blood-kafka=1 -p "127.0.0.1:$port:$port" -p "127.0.0.1:$controllers:$controllers" \
        -e KAFKA_NODE_ID=1 -e KAFKA_PROCESS_ROLES=broker,controller \
        -e KAFKA_LISTENERS="HOST://:$port,CONTROLLER://:$controllers" \
        -e KAFKA_ADVERTISED_LISTENERS="HOST://localhost:$port,CONTROLLER://localhost:$controllers" \
        -e KAFKA_LISTENER_SECURITY_PROTOCOL_MAP=HOST:PLAINTEXT,CONTROLLER:PLAINTEXT \
        -e KAFKA_CONTROLLER_LISTENER_NAMES=CONTROLLER -e KAFKA_INTER_BROKER_LISTENER_NAME=HOST \
        -e KAFKA_CONTROLLER_QUORUM_VOTERS="1@localhost:$controllers" \
        -e KAFKA_LOG_DIRS=/tmp/kafka-one,/tmp/kafka-two \
        -e KAFKA_AUTHORIZER_CLASS_NAME=org.apache.kafka.metadata.authorizer.StandardAuthorizer -e KAFKA_SUPER_USERS=User:ANONYMOUS \
        -e KAFKA_DELEGATION_TOKEN_SECRET_KEY=throwaway \
        -e KAFKA_AUTO_CREATE_TOPICS_ENABLE=false \
        -e KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR=1 -e KAFKA_OFFSETS_TOPIC_NUM_PARTITIONS=3 \
        -e KAFKA_TRANSACTION_STATE_LOG_REPLICATION_FACTOR=1 -e KAFKA_TRANSACTION_STATE_LOG_MIN_ISR=1 -e KAFKA_TRANSACTION_STATE_LOG_NUM_PARTITIONS=3 \
        -e KAFKA_SHARE_COORDINATOR_STATE_TOPIC_REPLICATION_FACTOR=1 -e KAFKA_SHARE_COORDINATOR_STATE_TOPIC_MIN_ISR=1 \
        -e KAFKA_GROUP_STREAMS_MAX_SESSION_TIMEOUT_MS=1800000 -e KAFKA_GROUP_STREAMS_SESSION_TIMEOUT_MS=1800000 \
        -e KAFKA_GROUP_SHARE_MAX_SESSION_TIMEOUT_MS=1800000 -e KAFKA_GROUP_SHARE_SESSION_TIMEOUT_MS=1800000 \
        -e KAFKA_GROUP_CONSUMER_MAX_SESSION_TIMEOUT_MS=1800000 -e KAFKA_GROUP_CONSUMER_SESSION_TIMEOUT_MS=1800000 \
        -e KAFKA_GROUP_INITIAL_REBALANCE_DELAY_MS=0 -e KAFKA_HEAP_OPTS="-Xms256m -Xmx512m" \
        apache/kafka:4.4.0 >/dev/null
    until docker logs $name 2>&1 | grep -q 'Kafka Server started'; do
        docker inspect $name >/dev/null 2>&1 || { echo "the broker stopped" >&2; exit 1; }
        sleep 0.3
    done
    ;;
stop) docker rm -f $name >/dev/null 2>&1 || true ;;
*) echo "usage: admin_broker.sh start|stop [local port]" >&2; exit 2 ;;
esac
