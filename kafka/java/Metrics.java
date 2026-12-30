import java.lang.reflect.*;
import java.util.*;
import java.util.concurrent.TimeUnit;
import java.util.regex.*;
import org.apache.kafka.clients.admin.*;
import org.apache.kafka.clients.consumer.*;
import org.apache.kafka.clients.consumer.internals.*;
import org.apache.kafka.clients.consumer.internals.metrics.*;
import org.apache.kafka.clients.producer.*;
import org.apache.kafka.common.MetricName;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.metrics.*;
import org.apache.kafka.common.metrics.stats.*;
import org.apache.kafka.common.serialization.*;
import org.apache.kafka.common.utils.internals.LogContext;
import org.apache.kafka.common.utils.Time;
import org.apache.kafka.common.utils.internals.AppInfoParser;

/**
 * Prints the metrics of the Java clients. `blood` prints `metrics_table.blood`, one enum per group of
 * sensors that Java makes together. `names` prints every metric of whole clients, and `stats` the
 * values of random recordings; tests compare both.
 */
public class Metrics {
    static final String ID = "c1";

    public static void main(String[] args) throws Exception {
        switch (args[0]) {
            case "blood" -> blood();
            case "names" -> names();
            case "stats" -> stats();
            default -> throw new IllegalArgumentException(args[0]);
        }
    }

    // What a registry holds.

    record Row(String sensor, String name, String group, String about, Map<String, String> tags, String stat, String level) {}

    static Object field(Object of, String name) throws Exception {
        for (Class<?> c = of.getClass(); c != null; c = c.getSuperclass()) {
            for (Field f : c.getDeclaredFields()) {
                if (!f.getName().equals(name)) continue;
                f.setAccessible(true);
                return f.get(of);
            }
        }
        throw new NoSuchFieldException(name);
    }

    static Object call(Object of, String name, Object... args) throws Exception {
        for (Class<?> c = of.getClass(); c != null; c = c.getSuperclass()) {
            for (Method m : c.getDeclaredMethods()) {
                if (!m.getName().equals(name) || m.getParameterCount() != args.length) continue;
                m.setAccessible(true);
                return m.invoke(of, args);
            }
        }
        throw new NoSuchMethodException(name);
    }

    static String fold(Object stat) {
        return "." + stat.getClass().getSimpleName().replace("Windowed", "");
    }

    /** The sums of meters that count: a meter adds 1 to them, whatever the value. */
    static final Set<Object> times = Collections.newSetFromMap(new IdentityHashMap<>());

    static void note(Sensor sensor) throws Exception {
        for (Object one : (List<?>) field(sensor, "stats")) {
            if (field(one, "stat") instanceof Meter meter && field(field(meter, "rate"), "stat") instanceof WindowedCount) times.add(field(meter, "total"));
        }
    }

    static String stat(KafkaMetric metric) throws Exception {
        Object by = field(metric, "metricValueProvider");
        if (by instanceof CumulativeCount || times.contains(by)) return ".Times";
        if (by instanceof CumulativeSum) return ".Total";
        if (by instanceof Value) return ".Last";
        if (by instanceof SampledStat) return ".Recent(" + fold(by) + ")";
        if (by instanceof Rate rate) {
            TimeUnit unit = (TimeUnit) field(rate, "unit");
            long window = (long) field(rate, "timeWindowMs");
            String per = switch (unit) {
                case SECONDS -> ".Second";
                case NANOSECONDS -> ".Nanosecond";
                case HOURS -> ".Hour";
                default -> throw new IllegalStateException("" + unit);
            };
            if (window != (unit == TimeUnit.HOURS ? 3_600_000 : -1)) throw new IllegalStateException("window " + window);
            return ".Rate(" + fold(field(rate, "stat")) + ", " + per + ")";
        }
        if (by instanceof Measurable) return ".Last";
        Object value = metric.metricValue();
        if (value instanceof Integer || value instanceof Long) return ".Whole";
        if (value instanceof String) return ".Text";
        throw new IllegalStateException(by.getClass() + " " + value);
    }

    @SuppressWarnings("unchecked")
    static List<Row> rows(org.apache.kafka.common.metrics.Metrics registry) throws Exception {
        List<Row> rows = new ArrayList<>();
        Set<MetricName> seen = new HashSet<>();
        for (var one : new TreeMap<>((Map<String, Sensor>) field(registry, "sensors")).entrySet()) {
            long expires = (long) field(one.getValue(), "inactiveSensorExpirationTimeMs");
            String level = field(one.getValue(), "recordingLevel") + (expires == Long.MAX_VALUE ? " never expires" : " expires after " + expires);
            note(one.getValue());
            for (var metric : ((Map<MetricName, KafkaMetric>) field(one.getValue(), "metrics")).values()) {
                rows.add(row(one.getKey(), metric, level));
                seen.add(metric.metricName());
            }
        }
        List<KafkaMetric> alone = new ArrayList<>(registry.metrics().values());
        alone.removeIf(m -> seen.contains(m.metricName()));
        alone.sort(Comparator.comparing(m -> m.metricName().name()));
        for (KafkaMetric metric : alone) rows.add(row(metric.metricName().name(), metric, "INFO never expires"));
        return rows;
    }

    static Row row(String sensor, KafkaMetric metric, String level) throws Exception {
        MetricName name = metric.metricName();
        return new Row(sensor, name.name(), name.group(), name.description(), name.tags(), stat(metric), level);
    }

    // The parts of the clients.

    static org.apache.kafka.common.metrics.Metrics registry() {
        return new org.apache.kafka.common.metrics.Metrics(new MetricConfig().tags(new LinkedHashMap<>(Map.of("client-id", ID))));
    }

    interface Part { void in(org.apache.kafka.common.metrics.Metrics m) throws Exception; }

    static List<Row> part(Part part) throws Exception {
        var m = registry();
        part.in(m);
        List<Row> rows = rows(m);
        rows.removeIf(r -> r.group.equals("kafka-metrics-count"));
        return rows;
    }

    static org.apache.kafka.common.network.Selector selector(org.apache.kafka.common.metrics.Metrics m) {
        return new org.apache.kafka.common.network.Selector(1000, m, Time.SYSTEM, "P", null, new LogContext());
    }

    static List<Row> without(List<Row> all, List<List<Row>> parts) {
        Set<String> known = new HashSet<>();
        for (var part : parts) for (Row r : part) known.add(r.name + r.group.replaceFirst("^P-", "producer-") + r.tags);
        for (var part : parts) for (Row r : part) known.add(r.name + r.group.replaceFirst("^P-", "consumer-") + r.tags);
        return all.stream().filter(r -> !known.contains(r.name + r.group + r.tags)).toList();
    }

    static final Map<String, Object> SERVERS = Map.of("bootstrap.servers", "localhost:1", "client.id", ID, "enable.metrics.push", "false");

    static Map<String, Object> with(Object... more) {
        Map<String, Object> all = new HashMap<>(SERVERS);
        for (int i = 0; i < more.length; i += 2) all.put((String) more[i], more[i + 1]);
        return all;
    }

    static KafkaProducer<byte[], byte[]> producer() {
        return new KafkaProducer<>(SERVERS, new ByteArraySerializer(), new ByteArraySerializer());
    }

    static KafkaConsumer<byte[], byte[]> consumer(String protocol, boolean hasGroup) {
        var config = with("group.protocol", protocol, "enable.auto.commit", "false");
        if (hasGroup) config.put("group.id", "g");
        return new KafkaConsumer<>(config, new ByteArrayDeserializer(), new ByteArrayDeserializer());
    }

    static org.apache.kafka.common.metrics.Metrics of(Object client) throws Exception {
        if (client instanceof KafkaProducer || client instanceof KafkaAdminClient) return (org.apache.kafka.common.metrics.Metrics) field(client, "metrics");
        return (org.apache.kafka.common.metrics.Metrics) field(field(client, "delegate"), "metrics");
    }

    static final List<String> GROUPS = List.of("consumer-share", "consumer", "producer", "admin-client", "P");

    static Map<String, List<Row>> parts() throws Exception {
        Map<String, List<Row>> parts = new LinkedHashMap<>();
        parts.put("Client", rows(registryOf(m -> AppInfoParser.registerAppInfo("kafka.x", ID, m, 5))));
        parts.put("Network", part(m -> selector(m)));
        List<Row> node = new ArrayList<>(part(m -> call(field(selector(m), "sensors"), "maybeRegisterConnectionMetrics", "7")));
        node.removeAll(parts.get("Network"));
        parts.put("Node", node);
        parts.put("Cipher", tagged(m -> {
            Object suite = field(field(selector(m), "sensors"), "connectionsByCipher");
            call(suite, "increment", new org.apache.kafka.common.network.CipherInformation("C", "V"));
        }, "cipher", null));
        var shared = List.of(parts.get("Client"), parts.get("Network"));
        try (var client = producer()) {
            parts.put("Producer", without(rows(of(client)), shared));
            call(field(field(client, "sender"), "sensors"), "maybeRegisterTopicMetrics", "T");
            parts.put("ProducerTopic", rows(of(client)).stream().filter(r -> r.tags.containsKey("topic")).toList());
        }
        parts.put("Poll", part(m -> new KafkaConsumerMetrics(m)));
        parts.put("Background", part(m -> new AsyncConsumerMetrics(m, "consumer-metrics")));
        parts.put("Callbacks", part(m -> new RebalanceCallbackMetricsManager(m)));
        parts.put("Heartbeat", part(m -> new HeartbeatMetricsManager(m)));
        parts.put("Commit", part(m -> new OffsetCommitMetricsManager(m)));
        parts.put("Rebalance", part(m -> new ConsumerRebalanceMetricsManager(m, null)));
        Part fetch = m -> new FetchMetricsManager(m, new FetchMetricsRegistry(Set.of("client-id"), "consumer"));
        parts.put("Fetch", part(fetch));
        parts.put("FetchTopic", tagged(m -> fetched(new FetchMetricsManager(m, new FetchMetricsRegistry(Set.of("client-id"), "consumer"))), "topic", "partition"));
        parts.put("FetchPartition", tagged(m -> fetched(new FetchMetricsManager(m, new FetchMetricsRegistry(Set.of("client-id"), "consumer"))), "partition", null));
        try (var client = consumer("classic", true)) {
            parts.put("ClassicCoordinator", without(rows(of(client)), List.of(parts.get("Client"), parts.get("Network"), parts.get("Poll"), parts.get("Fetch"), parts.get("Node"))));
        }
        parts.put("SharePoll", part(m -> new KafkaShareConsumerMetrics(m)));
        parts.put("ShareRebalance", part(m -> new ShareRebalanceMetricsManager(m)));
        parts.put("ShareFetch", part(m -> new ShareFetchMetricsManager(m, new ShareFetchMetricsRegistry(Set.of("client-id"), "consumer-share"))));
        return parts;
    }

    static org.apache.kafka.common.metrics.Metrics registryOf(Part part) throws Exception {
        var m = registry();
        part.in(m);
        return m;
    }

    static List<Row> tagged(Part part, String with, String without) throws Exception {
        return part(part).stream().filter(r -> r.tags.containsKey(with) && !r.tags.containsKey(without)).toList();
    }

    static final TopicPartition PLACE = new TopicPartition("T", 3);

    static void fetched(Object manager) throws Exception {
        call(manager, "recordBytesFetched", "T", 1);
        call(manager, "recordRecordsFetched", "T", 1);
        call(manager, "recordPartitionLag", PLACE, 1L);
        call(manager, "recordPartitionLead", PLACE, 1L);
        assign(manager, PLACE);
    }

    /** One for all, because a manager looks again only when the number of the assignment changes. */
    static final SubscriptionState subscriptions = new SubscriptionState(new LogContext(), AutoOffsetResetStrategy.LATEST);

    static void assign(Object manager, TopicPartition... places) throws Exception {
        subscriptions.assignFromUser(Set.of(places));
        call(manager, "maybeUpdateAssignment", subscriptions);
    }

    // The table.

    static String camel(String sensor) {
        String name = sensor.replaceFirst(":.*", "").replaceFirst("^(topic\\.T|node-7|T-3)\\.", "");
        StringBuilder out = new StringBuilder();
        for (String word : name.split("[-.]")) out.append(Character.toUpperCase(word.charAt(0))).append(word.substring(1));
        return out.toString();
    }

    static String text(String s) { return '"' + s.replace("\\", "\\\\").replace("\"", "\\\"").replace("$", "$$") + '"'; }

    static String suffix(String group) {
        for (String one : GROUPS) if (group.startsWith(one + "-")) return group.substring(one.length());
        return group;
    }

    static final Map<String, String> ABOUT = Map.ofEntries(
        Map.entry("Client", "What every client has. Its groups stand alone: open it with the prefix \"\"."),
        Map.entry("Network", "All connections together. The prefix is `producer`, `consumer` (the share consumer too) or `admin-client`."),
        Map.entry("Node", "One connection. Tag: `node-id`, for example `node-1`. The prefix is that of `Network`."),
        Map.entry("Cipher", "The connections with one cipher and version of TLS. Tags: `cipher`, `protocol`. The prefix is that of `Network`."),
        Map.entry("Producer", "Prefix `producer`."),
        Map.entry("ProducerTopic", "One topic of a producer. Tag: `topic`. Prefix `producer`."),
        Map.entry("Poll", "The calls of the application, in both consumers. Prefix `consumer`."),
        Map.entry("Background", "The background thread of the new consumer and the share consumer. Prefix `consumer` or `consumer-share`."),
        Map.entry("Callbacks", "The rebalance listener. Prefix `consumer`."),
        Map.entry("Heartbeat", "The new consumer and the share consumer. Prefix `consumer` or `consumer-share`."),
        Map.entry("Commit", "The new consumer. Prefix `consumer`."),
        Map.entry("Rebalance", "The new consumer. Prefix `consumer`."),
        Map.entry("Fetch", "Both consumers. Prefix `consumer`."),
        Map.entry("FetchTopic", "One topic of a consumer. Tag: `topic`. Prefix `consumer`."),
        Map.entry("FetchPartition", "One assigned partition. Tags: `topic`, `partition`. Prefix `consumer`."),
        Map.entry("ClassicCoordinator", "The classic consumer. Prefix `consumer`."),
        Map.entry("SharePoll", "Prefix `consumer-share`."),
        Map.entry("ShareRebalance", "Prefix `consumer-share`."),
        Map.entry("ShareFetch", "Prefix `consumer-share`."));

    static void blood() throws Exception {
        System.out.println("// Derived from Apache Kafka 4.4.0 (Apache License 2.0). Printed by java/Metrics.java; do not edit.");
        System.out.println("/// Every metric of the Java clients. An enum stands for the sensors that a client makes together, a");
        System.out.println("/// variant for one sensor or gauge.");
        System.out.println("namespace kafka.metrics");
        for (var part : parts().entrySet()) {
            Map<String, List<Row>> sensors = new LinkedHashMap<>();
            for (Row r : part.getValue()) sensors.computeIfAbsent(camel(r.sensor), k -> new ArrayList<>()).add(r);
            System.out.println("\n/// " + ABOUT.get(part.getKey()));
            System.out.println("@derive(Copy, Eq, std.EnumTag, std.Variants)");
            System.out.println("pub enum " + part.getKey() + " { " + String.join(", ", sensors.keySet()) + " }\n");
            System.out.println("impl Sensors for " + part.getKey() + " {");
            System.out.println("    fn metrics(s: " + part.getKey() + ") -> Vec<Line> {\n        match s {");
            for (var sensor : sensors.entrySet()) {
                System.out.println("            ." + sensor.getKey() + " => [");
                for (Row r : sensor.getValue()) {
                    System.out.println("                Line { name: " + text(r.name) + ", group: " + text(suffix(r.group)) + ", stat: " + r.stat + ", about: " + text(r.about) + " }");
                }
                System.out.println("            ]");
            }
            System.out.println("        }\n    }\n}");
        }
    }

    // Whole clients.

    static void print(String client, org.apache.kafka.common.metrics.Metrics m) throws Exception {
        List<String> lines = new ArrayList<>();
        for (Row r : rows(m)) {
            // The client may or may not have tried its first address yet.
            if ("node--1".equals(r.tags.get("node-id"))) continue;
            StringJoiner tags = new StringJoiner(",");
            r.tags.forEach((k, v) -> tags.add(k + "=" + v));
            lines.add(String.join("\t", client, r.group, r.name, tags.toString(), r.stat, r.about, r.level));
        }
        Collections.sort(lines);
        lines.forEach(System.out::println);
    }

    static void node(Object client) throws Exception {
        var m = of(client);
        Object net = client instanceof KafkaProducer ? field(field(client, "sender"), "client") : null;
        if (client instanceof KafkaAdminClient) net = field(client, "client");
        if (net == null) {
            Object delegate = field(client, "delegate");
            net = delegate.getClass().getSimpleName().startsWith("Classic")
                ? field(field(delegate, "client"), "client")
                : field(field(field(field(delegate, "applicationEventHandler"), "networkThread"), "networkClientDelegateSupplier"), "val$networkClientDelegate");
        }
        call(field(field(net, "selector"), "sensors"), "maybeRegisterConnectionMetrics", "7");
    }

    static void names() throws Exception {
        try (var client = producer()) {
            print("producer", of(client));
            call(field(field(client, "sender"), "sensors"), "maybeRegisterTopicMetrics", "T");
            node(client);
            print("producer-used", of(client));
        }
        for (String protocol : List.of("classic", "consumer")) {
            try (var client = consumer(protocol, true)) {
                print(protocol, of(client));
                Object manager = field(field(client, "delegate"), "fetchMetricsManager");
                var dotted = new TopicPartition("a.b", 0);
                fetched(manager);
                call(manager, "recordBytesFetched", "a.b", 1);
                call(manager, "recordRecordsFetched", "a.b", 1);
                call(manager, "recordPartitionLag", dotted, 1L);
                call(manager, "recordPartitionLead", dotted, 1L);
                assign(manager, PLACE, dotted);
                print(protocol + "-used", of(client));
            }
            try (var client = consumer(protocol, false)) { print(protocol + "-alone", of(client)); }
        }
        try (var client = new KafkaShareConsumer<>(with("group.id", "g"), new ByteArrayDeserializer(), new ByteArrayDeserializer())) { print("share", of(client)); }
        try (var client = Admin.create(SERVERS)) {
            node(client);
            print("admin-used", of(client));
        }
    }

    // Statistics.

    static final List<String> KINDS = List.of("Avg", "Max", "Min", "Sum", "Count", "RateSum", "RateCount", "RateNanos", "RateHour",
        "SimpleRate", "Total", "Times", "Last", "MeterSum", "MeterCount");

    static List<MeasurableStat> made(String kind) {
        return switch (kind) {
            case "Avg" -> List.of(new Avg());
            case "Max" -> List.of(new Max());
            case "Min" -> List.of(new Min());
            case "Sum" -> List.of(new WindowedSum());
            case "Count" -> List.of(new WindowedCount());
            case "RateSum" -> List.of(new Rate());
            case "RateCount" -> List.of(new Rate(new WindowedCount()));
            case "RateNanos" -> List.of(new Rate(TimeUnit.NANOSECONDS));
            case "RateHour" -> List.of(new Rate(TimeUnit.HOURS, new WindowedCount(), 1));
            case "SimpleRate" -> List.of(new SimpleRate());
            case "Total" -> List.of(new CumulativeSum());
            case "Times" -> List.of(new CumulativeCount());
            case "Last" -> List.of(new Value());
            default -> List.of();
        };
    }

    /** One line for each run of a statistic: a hash of all that it said, and the last value. */
    static void stats() {
        Random random = new Random(44);
        MetricName rate = new MetricName("rate", "g", "", Map.of()), total = new MetricName("total", "g", "", Map.of());
        for (String kind : KINDS) {
            for (int run = 0; run < 12; run++) {
                MetricConfig config = new MetricConfig().samples(1 + random.nextInt(4)).timeWindow(1 + random.nextInt(20_000), TimeUnit.MILLISECONDS);
                long now = 1_000_000 + random.nextInt(1000);
                List<MeasurableStat> stats = made(kind);
                Meter meter = null;
                if (stats.isEmpty()) {
                    meter = kind.equals("MeterSum") ? new Meter(rate, total) : new Meter(new WindowedCount(), rate, total);
                    stats = meter.stats().stream().map(s -> (MeasurableStat) s.stat()).toList();
                }
                long hash = 0;
                double last = 0;
                for (int step = 0; step < 400; step++) {
                    now += random.nextInt(switch (random.nextInt(8)) { case 0 -> 30_000; case 1 -> kind.equals("RateHour") ? 5_000_000 : 3_000; default -> 100; });
                    double value = random.nextInt(1_000_000) / 7.0 - 1000;
                    if (random.nextInt(3) > 0) {
                        if (meter != null) meter.record(config, value, now);
                        else for (var stat : stats) stat.record(config, value, now);
                    } else {
                        for (var stat : stats) {
                            last = stat.measure(config, now);
                            hash = hash * 31 + Double.doubleToLongBits(last);
                        }
                    }
                }
                System.out.println(kind + " " + config.samples() + " " + config.timeWindowMs() + " " + hash + " " + Double.doubleToLongBits(last));
            }
        }
    }
}
