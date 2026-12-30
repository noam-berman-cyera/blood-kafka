import java.time.Duration;
import java.util.*;
import org.apache.kafka.clients.admin.*;
import org.apache.kafka.clients.consumer.KafkaShareConsumer;
import org.apache.kafka.clients.producer.*;
import org.apache.kafka.common.Metric;
import org.apache.kafka.common.MetricName;
import org.apache.kafka.common.config.ConfigResource;
import org.apache.kafka.common.metrics.*;
import org.apache.kafka.common.metrics.stats.CumulativeSum;
import org.apache.kafka.common.serialization.*;

/**
 * The same steps as `compare/share_metrics.blood`, to compare what both share consumers say about themselves.
 * ShareMetrics.java prepare <port> | run <port> <prefix> [file of configs]
 */
public class ShareMetrics {
    static final List<String> CASES = List.of("java-plain-", "blood-plain-", "java-safe-", "blood-safe-");

    public static void main(String[] args) throws Exception {
        String servers = "localhost:" + args[1];
        if (args[0].equals("prepare")) {
            prepare(servers);
            return;
        }
        String prefix = args[2];
        Map<String, Object> config = new HashMap<>(Map.of("bootstrap.servers", servers, "client.id", prefix + "s", "client.rack", "r1", "group.id", prefix + "g"));
        if (args.length > 3) {
            Properties more = new Properties();
            try (var in = new java.io.FileInputStream(args[3])) { more.load(in); }
            more.forEach((k, v) -> config.put((String) k, v));
        }
        try (var c = new KafkaShareConsumer<>(config, new StringDeserializer(), new StringDeserializer())) {
            var own = new KafkaMetric(new Object(), new MetricName("seen", "my-app-metrics", "", Map.of("kind", "x")), new CumulativeSum(3), new MetricConfig(), org.apache.kafka.common.utils.Time.SYSTEM);
            c.registerMetricForSubscription(own);
            c.subscribe(List.of(prefix + "a"));
            long until = System.currentTimeMillis() + 9000;
            int seen = 0;
            try {
                while (System.currentTimeMillis() < until) seen += c.poll(Duration.ofMillis(330)).count();
                System.err.println("id " + (c.clientInstanceId(Duration.ofSeconds(10)) != null));
            } catch (Exception e) { System.err.println(e); }
            System.err.println(seen + " records");
            print(c.metrics(), prefix);
        }
    }

    static void prepare(String servers) throws Exception {
        try (Admin admin = Admin.create(Map.of("bootstrap.servers", servers))) {
            admin.createTopics(CASES.stream().map(c -> new NewTopic(c + "a", 1, (short) 1)).toList()).all().get();
            Map<ConfigResource, Collection<AlterConfigOp>> configs = new HashMap<>();
            configs.put(new ConfigResource(ConfigResource.Type.CLIENT_METRICS, "all"), List.of(set("interval.ms", "1000"), set("metrics", "*")));
            for (String c : CASES) configs.put(new ConfigResource(ConfigResource.Type.GROUP, c + "g"), List.of(set("share.auto.offset.reset", "earliest")));
            admin.incrementalAlterConfigs(configs).all().get();
        }
        // All read the same: two batches, one of them compressed. The broker deletes records that are old after half a minute.
        long now = System.currentTimeMillis();
        for (String codec : List.of("none", "gzip")) {
            Map<String, Object> config = Map.of("bootstrap.servers", servers, "enable.metrics.push", "false", "linger.ms", "10000", "compression.type", codec);
            try (var p = new KafkaProducer<>(config, new StringSerializer(), new StringSerializer())) {
                for (String c : CASES) for (int i = 0; i < 5; i++) {
                    var record = new ProducerRecord<>(c + "a", 0, now + i, "key" + i, "value" + i);
                    if (i == 3) record.headers().add("h", new byte[] {1, 2, 3});
                    p.send(record);
                }
            }
        }
    }

    static AlterConfigOp set(String name, String value) { return new AlterConfigOp(new ConfigEntry(name, value), AlterConfigOp.OpType.SET); }

    static void print(Map<MetricName, ? extends Metric> metrics, String prefix) {
        TreeSet<String> lines = new TreeSet<>();
        metrics.forEach((name, metric) -> {
            TreeMap<String, String> tags = new TreeMap<>(name.tags());
            tags.remove("client-id");
            lines.add(name.group() + "\t" + name.name() + "\t" + tags.toString().replace(prefix, "") + "\t" + metric.metricValue());
        });
        lines.forEach(System.out::println);
    }
}
