// What the two admin clients look at: topics with records, groups of every kind with members, an open transaction.
// AdminState.java <bootstrap>. Runs until it is stopped, because the members have to stay.
import java.time.Duration;
import java.util.*;
import org.apache.kafka.clients.admin.*;
import org.apache.kafka.clients.consumer.*;
import org.apache.kafka.clients.producer.*;
import org.apache.kafka.common.*;
import org.apache.kafka.common.serialization.*;

public class AdminState {
    static String servers;

    static KafkaConsumer<String, String> consumer(String group, String protocol, String instance) {
        Map<String, Object> c = new HashMap<>(Map.of("bootstrap.servers", servers, "group.id", group, "group.protocol", protocol, "auto.offset.reset", "earliest", "client.id", "c-" + group));
        if (instance != null) c.put("group.instance.id", instance);
        KafkaConsumer<String, String> k = new KafkaConsumer<>(c, new StringDeserializer(), new StringDeserializer());
        k.subscribe(List.of("st-a"));
        return k;
    }

    public static void main(String[] args) throws Exception {
        servers = args[0];
        List<Consumer<String, String>> members = new ArrayList<>();
        ShareConsumer<String, String> share;
        try (Admin admin = Admin.create(Map.of("bootstrap.servers", servers))) {
            admin.createTopics(List.of(new NewTopic("st-a", 3, (short) 1), new NewTopic("st-changelog", 3, (short) 1), new NewTopic("java-r", 2, (short) 1), new NewTopic("blood-r", 2, (short) 1))).all().get();
            long now = System.currentTimeMillis();
            try (KafkaProducer<String, String> p = new KafkaProducer<>(Map.of("bootstrap.servers", servers), new StringSerializer(), new StringSerializer())) {
                for (String topic : List.of("st-a", "java-r", "blood-r"))
                    for (int i = 0; i < 10; i++) for (int q = 0; q < 2; q++) p.send(new ProducerRecord<>(topic, q, now + i, "k", "v" + i)).get();
            }
            KafkaProducer<String, String> open = new KafkaProducer<>(Map.of("bootstrap.servers", servers, "transactional.id", "st-txn", "transaction.timeout.ms", 900000), new StringSerializer(), new StringSerializer());
            open.initTransactions();
            open.beginTransaction();
            open.send(new ProducerRecord<>("st-a", 0, now + 10, "k", "open")).get();
            admin.alterConsumerGroupOffsets("st-empty", Map.of(new TopicPartition("st-a", 0), new OffsetAndMetadata(4, Optional.of(0), "note"), new TopicPartition("st-a", 1), new OffsetAndMetadata(5))).all().get();
        }
        members.add(consumer("st-consumer", "consumer", "one"));
        members.add(consumer("st-classic", "classic", null));
        for (String side : List.of("java", "blood")) {
            members.add(consumer(side + "-members", "classic", "first"));
            members.add(consumer(side + "-members", "classic", null));
        }
        share = new KafkaShareConsumer<>(Map.of("bootstrap.servers", servers, "group.id", "st-share", "client.id", "c-share"), new StringDeserializer(), new StringDeserializer());
        share.subscribe(List.of("st-a"));
        boolean said = false;
        for (long i = 0; ; i++) {
            for (Consumer<String, String> m : members) try { m.poll(Duration.ofMillis(20)); } catch (KafkaException e) { }
            share.poll(Duration.ofMillis(20));
            if (!said && i > 100) { System.out.println("ready"); said = true; }
        }
    }
}
