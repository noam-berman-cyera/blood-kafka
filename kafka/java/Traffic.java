import java.util.*;
import org.apache.kafka.clients.admin.*;
import org.apache.kafka.clients.consumer.*;
import org.apache.kafka.clients.producer.*;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.*;

/**
 * The same steps as `compare/traffic.blood`, to compare what both clients send. Traffic.java topics|run <port> <topic prefix>
 */
public class Traffic {
    static String port;
    static String prefix;

    static KafkaProducer<String, String> producer(String id, String... settings) {
        Map<String, Object> all = new HashMap<>(Map.of("bootstrap.servers", "localhost:" + port, "client.id", id, "linger.ms", "50"));
        for (int i = 0; i < settings.length; i += 2) all.put(settings[i], settings[i + 1]);
        return new KafkaProducer<>(all, new StringSerializer(), new StringSerializer());
    }

    static void five(Producer<String, String> p) throws Exception {
        for (int i = 0; i < 5; i++) p.send(new ProducerRecord<>(prefix + "a", "key" + i, "value" + i));
        p.flush();
        p.send(new ProducerRecord<>(prefix + "a", 2, null, "last")).get();
    }

    public static void main(String[] args) throws Exception {
        port = args[1];
        prefix = args[2];
        if (args[0].equals("topics")) {
            try (Admin admin = Admin.create(Map.of("bootstrap.servers", "localhost:" + port))) {
                admin.createTopics(List.of(new NewTopic(prefix + "a", 3, (short) 1), new NewTopic(prefix + "b", 1, (short) 1))).all().get();
            }
            return;
        }
        try (var p = producer("plain")) { five(p); }
        try (var p = producer("one", "acks", "1", "enable.idempotence", "false", "compression.type", "gzip")) { five(p); }
        try (var p = producer("none", "acks", "0", "enable.idempotence", "false")) { five(p); }
        try (var p = producer("new")) {
            p.partitionsFor(prefix + "made").size();
            p.send(new ProducerRecord<>(prefix + "made", "x")).get();
        }
        try (var p = producer("txn", "transactional.id", prefix + "t")) {
            p.initTransactions();
            p.beginTransaction();
            p.send(new ProducerRecord<>(prefix + "a", 0, null, "one"));
            p.send(new ProducerRecord<>(prefix + "b", 0, null, "two"));
            p.sendOffsetsToTransaction(Map.of(new TopicPartition(prefix + "b", 0), new OffsetAndMetadata(3, "note")), new ConsumerGroupMetadata(prefix + "g"));
            p.commitTransaction();
            p.beginTransaction();
            p.send(new ProducerRecord<>(prefix + "a", 1, null, "three")).get();
            p.abortTransaction();
            p.beginTransaction();
            p.commitTransaction();
        }
    }
}
