import java.time.Duration;
import java.util.*;
import org.apache.kafka.clients.admin.*;
import org.apache.kafka.clients.producer.*;
import org.apache.kafka.common.MetricName;
import org.apache.kafka.common.config.ConfigResource;
import org.apache.kafka.common.metrics.KafkaMetric;
import org.apache.kafka.common.metrics.stats.CumulativeSum;
import org.apache.kafka.common.serialization.StringSerializer;

/**
 * The same steps as `compare/metrics.blood`, to compare what both clients say about themselves.
 * LiveMetrics.java prepare|run|admin|refused <port> <topic prefix> [file of configs]
 */
public class LiveMetrics {
    public static void main(String[] args) throws Exception {
        String servers = "localhost:" + args[1], topic = args[2] + "a";
        if (args[0].equals("prepare")) {
            try (Admin admin = Admin.create(Map.of("bootstrap.servers", servers))) {
                admin.createTopics(List.of(new NewTopic("java-a", 1, (short) 1), new NewTopic("java-plain-a", 1, (short) 1), new NewTopic("blood-plain-a", 1, (short) 1), new NewTopic("java-safe-a", 1, (short) 1), new NewTopic("blood-safe-a", 1, (short) 1))).all().get();
                admin.incrementalAlterConfigs(Map.of(new ConfigResource(ConfigResource.Type.CLIENT_METRICS, "all"), List.of(
                    new AlterConfigOp(new ConfigEntry("interval.ms", "1000"), AlterConfigOp.OpType.SET),
                    new AlterConfigOp(new ConfigEntry("metrics", "*"), AlterConfigOp.OpType.SET)))).all().get();
            }
            // A new broker has no ids for producers yet, and the first client would have to ask twice.
            try (var p = new KafkaProducer<>(Map.<String, Object>of("bootstrap.servers", servers, "enable.metrics.push", "false"), new StringSerializer(), new StringSerializer())) {
                p.send(new ProducerRecord<>("java-a", "x")).get();
            }
            return;
        }
        Map<String, Object> config = new HashMap<>(Map.of("bootstrap.servers", servers, "client.id", args[2] + "p", "client.rack", "r1"));
        if (args.length > 3) {
            Properties more = new Properties();
            try (var in = new java.io.FileInputStream(args[3])) { more.load(in); }
            more.forEach((k, v) -> config.put((String) k, v));
        }
        switch (args[0]) {
            case "admin" -> admin(config, args[2]);
            case "refused" -> refused(config, args[2]);
            default -> producer(config, args[2], topic);
        }
    }

    static void producer(Map<String, Object> config, String prefix, String topic) throws Exception {
        config.putAll(Map.of("linger.ms", "60000", "max.request.size", "2000"));
        try (var p = new KafkaProducer<>(config, new StringSerializer(), new StringSerializer())) {
            var own = new KafkaMetric(new Object(), new MetricName("seen", "my-app-metrics", "", Map.of("kind", "x")), new CumulativeSum(3), new org.apache.kafka.common.metrics.MetricConfig(), org.apache.kafka.common.utils.Time.SYSTEM);
            p.registerMetricForSubscription(own);
            System.err.println("id " + (p.clientInstanceId(Duration.ofSeconds(10)) != null));
            for (int i = 0; i < 5; i++) p.send(new ProducerRecord<>(topic, "key" + i, "value" + i));
            p.flush();
            for (int i = 0; i < 3; i++) p.send(new ProducerRecord<>(topic, "key" + i, "a longer value" + i));
            p.flush();
            p.send(new ProducerRecord<>(topic, "x".repeat(3000)));
            Thread.sleep(6500);
            print(p.metrics(), prefix);
            p.send(new ProducerRecord<>(topic, "last"));
        }
    }

    static void refused(Map<String, Object> config, String prefix) throws Exception {
        try (var p = new KafkaProducer<>(config, new StringSerializer(), new StringSerializer())) {
            try { p.send(new ProducerRecord<>(prefix + "a", "x")).get(); } catch (Exception e) { System.err.println("refused"); }
            print(p.metrics(), prefix);
        }
    }

    static void admin(Map<String, Object> config, String prefix) throws Exception {
        try (Admin a = Admin.create(config)) {
            System.err.println("id " + (a.clientInstanceId(Duration.ofSeconds(10)) != null));
            a.createTopics(List.of(new NewTopic(prefix + "new", 1, (short) 1))).all().get();
            a.listTopics().names().get();
            a.describeCluster().nodes().get();
            Thread.sleep(2500);
            print(a.metrics(), prefix);
        }
    }

    static void print(Map<MetricName, ? extends org.apache.kafka.common.Metric> metrics, String prefix) {
        TreeSet<String> lines = new TreeSet<>();
        metrics.forEach((name, metric) -> {
            TreeMap<String, String> tags = new TreeMap<>(name.tags());
            tags.remove("client-id");
            lines.add(name.group() + "\t" + name.name() + "\t" + tags.toString().replace(prefix, "") + "\t" + metric.metricValue());
        });
        lines.forEach(System.out::println);
    }
}
