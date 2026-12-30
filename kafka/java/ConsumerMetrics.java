import java.time.Duration;
import java.util.*;
import org.apache.kafka.clients.admin.*;
import org.apache.kafka.clients.consumer.*;
import org.apache.kafka.clients.producer.*;
import org.apache.kafka.common.Metric;
import org.apache.kafka.common.MetricName;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.config.ConfigResource;
import org.apache.kafka.common.errors.RecordDeserializationException;
import org.apache.kafka.common.metrics.*;
import org.apache.kafka.common.metrics.stats.CumulativeSum;
import org.apache.kafka.common.serialization.*;

/**
 * The same steps as `compare/consumer_metrics.blood`, to compare what both consumers say about themselves.
 * ConsumerMetrics.java prepare <port> | run <port> <prefix> <protocol> <case> [file of configs]
 */
public class ConsumerMetrics {
    static final long STEP_MS = 5000;
    static final String DOTTED = "a.b", ODD = "odd";

    public static void main(String[] args) throws Exception {
        String servers = "localhost:" + args[1];
        if (args[0].equals("prepare")) prepare(servers); else run(servers, args[2], args[3], args[4], args.length > 5 ? args[5] : null);
    }

    static void run(String servers, String prefix, String protocol, String what, String file) throws Exception {
        boolean alone = what.equals("alone");
        Map<String, Object> config = new HashMap<>(Map.of("bootstrap.servers", servers, "client.id", prefix + "c", "client.rack", "r1", "group.protocol", protocol,
            "auto.offset.reset", "earliest", "enable.auto.commit", "false", "max.poll.records", "3", "enable.metrics.push", String.valueOf(!what.equals("quiet"))));
        if (!alone) config.put("group.id", prefix + "g");
        if (protocol.equals("classic")) config.put("heartbeat.interval.ms", "500");
        if (file != null) {
            Properties more = new Properties();
            try (var in = new java.io.FileInputStream(file)) { more.load(in); }
            more.forEach((k, v) -> config.put((String) k, v));
        }
        var c = new KafkaConsumer<>(config, new StringDeserializer(), new IntegerDeserializer());
        try {
            c.registerMetricForSubscription(new KafkaMetric(new Object(), new MetricName("seen", "my-app-metrics", "", Map.of("kind", "x")), new CumulativeSum(3), new MetricConfig(), org.apache.kafka.common.utils.Time.SYSTEM));
            Thread.sleep(2000);
            print("start", c.metrics());
            if (!alone) {
                c.subscribe(List.of(DOTTED, ODD), new ConsumerRebalanceListener() {
                    @Override public void onPartitionsAssigned(Collection<TopicPartition> partitions) {}
                    @Override public void onPartitionsRevoked(Collection<TopicPartition> partitions) {}
                });
                poll(c);
                c.commitSync();
                c.committed(new HashSet<>(c.assignment()));
                print("group", c.metrics());
                c.subscribe(List.of(DOTTED), new ConsumerRebalanceListener() {
                    @Override public void onPartitionsAssigned(Collection<TopicPartition> partitions) {}
                    @Override public void onPartitionsRevoked(Collection<TopicPartition> partitions) {}
                });
                poll(c);
                print("less", c.metrics());
                c.unsubscribe();
            }
            c.assign(List.of(new TopicPartition(ODD, 0)));
            c.seekToBeginning(List.of());
            poll(c);
            print("assigned", c.metrics());
            System.err.println("id " + (c.clientInstanceId(Duration.ofSeconds(10)) != null));
        } catch (Exception e) {
            System.err.println(e);
            var odd = new TopicPartition(ODD, 0);
            if (!alone) {
                try { c.commitSync(Map.of(odd, new OffsetAndMetadata(1)), Duration.ofSeconds(1)); } catch (Exception f) { System.err.println(f); }
                try { c.committed(Set.of(odd), Duration.ofSeconds(1)); } catch (Exception f) { System.err.println(f); }
            }
        }
        c.close();
        print("closed", c.metrics());
        try { System.err.println("id " + (c.clientInstanceId(Duration.ZERO) != null)); } catch (Exception e) { System.err.println(e); }
    }

    /** Goes past the record that is no number after it failed twice. */
    static void poll(KafkaConsumer<String, Integer> c) {
        long until = System.currentTimeMillis() + STEP_MS;
        int seen = 0, failed = 0;
        while (System.currentTimeMillis() < until) {
            try { seen += c.poll(Duration.ofMillis(330)).count(); } catch (RecordDeserializationException e) {
                if (++failed == 2) c.seek(new TopicPartition(ODD, 0), e.offset() + 1);
            }
        }
        System.err.println(seen + " records, " + failed + " failures");
    }

    static void prepare(String servers) throws Exception {
        try (Admin admin = Admin.create(Map.of("bootstrap.servers", servers))) {
            admin.createTopics(List.of(new NewTopic(DOTTED, 2, (short) 1), new NewTopic(ODD, 1, (short) 1))).all().get();
            admin.incrementalAlterConfigs(Map.of(new ConfigResource(ConfigResource.Type.CLIENT_METRICS, "all"), List.of(set("interval.ms", "1000"), set("metrics", "*")))).all().get();
        }
        // Two batches per partition, one of them compressed. The broker deletes records that are old after half a minute.
        long now = System.currentTimeMillis();
        for (String codec : List.of("none", "gzip")) {
            Map<String, Object> config = Map.of("bootstrap.servers", servers, "enable.metrics.push", "false", "linger.ms", "10000", "compression.type", codec);
            try (var p = new KafkaProducer<>(config, new StringSerializer(), new ByteArraySerializer())) {
                for (int i = 0; i < 10; i++) {
                    var record = new ProducerRecord<>(DOTTED, i % 2, now + i, "key" + i, new byte[] {0, 0, 0, (byte) i});
                    if (i == 3) record.headers().add("h", new byte[] {1, 2, 3});
                    p.send(record);
                    p.send(new ProducerRecord<>(ODD, 0, now + i, "key" + i, codec.equals("none") && i == 4 ? new byte[] {1} : new byte[] {0, 0, 1, (byte) i}));
                }
            }
        }
    }

    static AlterConfigOp set(String name, String value) { return new AlterConfigOp(new ConfigEntry(name, value), AlterConfigOp.OpType.SET); }

    static void print(String step, Map<MetricName, ? extends Metric> metrics) {
        TreeSet<String> lines = new TreeSet<>();
        metrics.forEach((name, metric) -> {
            TreeMap<String, String> tags = new TreeMap<>(name.tags());
            tags.remove("client-id");
            lines.add(step + "\t" + name.group() + "\t" + name.name() + "\t" + tags + "\t" + metric.metricValue());
        });
        lines.forEach(System.out::println);
    }
}
