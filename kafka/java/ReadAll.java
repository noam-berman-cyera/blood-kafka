import java.time.Duration;
import java.util.*;
import org.apache.kafka.clients.consumer.*;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.StringDeserializer;

/** Prints every committed record of a topic as `partition offset key value`: ReadAll <bootstrap> <topic>. */
public class ReadAll {
    public static void main(String[] args) {
        Properties p = new Properties();
        p.put("bootstrap.servers", args[0]);
        p.put("isolation.level", "read_committed");
        try (KafkaConsumer<String, String> c = new KafkaConsumer<>(p, new StringDeserializer(), new StringDeserializer())) {
            List<TopicPartition> all = c.partitionsFor(args[1]).stream().map(i -> new TopicPartition(i.topic(), i.partition())).toList();
            c.assign(all);
            c.seekToBeginning(all);
            Map<TopicPartition, Long> ends = c.endOffsets(all);
            while (!all.stream().allMatch(t -> c.position(t) >= ends.get(t)))
                for (ConsumerRecord<String, String> r : c.poll(Duration.ofMillis(200)))
                    System.out.println(r.partition() + " " + r.offset() + " " + r.key() + " " + r.value());
        }
    }
}
