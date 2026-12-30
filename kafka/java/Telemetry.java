import java.nio.ByteBuffer;
import java.util.*;
import java.util.concurrent.TimeUnit;
import java.util.function.Supplier;
import org.apache.kafka.common.*;
import org.apache.kafka.common.errors.*;
import org.apache.kafka.common.message.*;
import org.apache.kafka.common.metrics.*;
import org.apache.kafka.common.metrics.stats.*;
import org.apache.kafka.common.record.internal.CompressionType;
import org.apache.kafka.common.requests.*;
import org.apache.kafka.common.telemetry.internals.*;
import org.apache.kafka.common.utils.Time;
import org.apache.kafka.common.utils.internals.AppInfoParser;
import org.apache.kafka.common.utils.internals.LogContext;

/**
 * Plays random runs with the telemetry of the Java client and prints every step with what came of it.
 * `telemetry_tests.blood` plays the same steps. The metrics of a push are a hash that does not depend on
 * their order, because Java has none.
 */
public class Telemetry {
    static long now;

    static final Time TIME = new Time() {
        public long milliseconds() { return now; }
        public long nanoseconds() { return now * 1_000_000; }
        public void sleep(long ms) { now += ms; }
        public void waitObject(Object obj, Supplier<Boolean> condition, long deadlineMs) { throw new UnsupportedOperationException(); }
    };

    static Object field(Object of, String name) throws Exception {
        for (Class<?> c = of.getClass(); c != null; c = c.getSuperclass()) {
            for (var f : c.getDeclaredFields()) if (f.getName().equals(name)) { f.setAccessible(true); return f.get(of); }
        }
        throw new NoSuchFieldException(name);
    }

    static void set(Object of, String name, Object value) throws Exception {
        var f = of.getClass().getDeclaredField(name);
        f.setAccessible(true);
        f.set(of, value);
    }

    static void call(Object of, String name, Object arg) throws Exception {
        for (var m : of.getClass().getDeclaredMethods()) if (m.getName().equals(name)) { m.setAccessible(true); m.invoke(of, arg); return; }
        throw new NoSuchMethodException(name);
    }

    static final Random random = new Random(714);
    static final int[] CODES = {0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 76, 76, 89, 117, 118, 118, 117, 89, 0, 0, 1, 35, 42, 87};
    static final int[] INTERVALS = {1000, 1000, 60_000, 60_000, 300_000, 0, -5, 7};
    static final List<String> WANTED = List.of("*", "*", "*", "*", "", "org.apache.kafka.producer.request", "org.apache.kafka.producer.node.,org.apache.kafka.my.",
        "org.apache.kafka.producer.incoming.byte.total,org.apache.kafka.kafka.count,org.apache.kafka.app.info.start.time.ms", "*,nothing", "nothing");
    static final List<String> SENSORS = List.of("BytesSent", "BytesReceived", "RequestsSent", "ResponsesReceived", "SelectTime", "IoTime");
    static final List<String> STATS = List.of("Total", "Last", "Times", "Whole");

    static long hash(byte[] payload) throws Exception {
        long sum = 0;
        for (var one : org.apache.kafka.shaded.io.opentelemetry.proto.metrics.v1.MetricsData.parseFrom(payload).getResourceMetricsList()) {
            long h = 1;
            for (byte b : one.toByteArray()) h = h * 31 + (b & 0xff);
            sum += h;
        }
        return sum;
    }

    static byte[] bytes(ByteBuffer b) {
        byte[] all = new byte[b.remaining()];
        b.duplicate().get(all);
        return all;
    }

    static String kebab(String camel) { return camel.replaceAll("(?<=.)([A-Z])", "-$1").toLowerCase(Locale.ROOT); }

    static Sensor sensor(Metrics m, String name) throws Exception {
        for (var one : ((Map<String, Sensor>) field(m, "sensors")).entrySet()) if (one.getKey().startsWith(name)) return one.getValue();
        throw new IllegalStateException(name);
    }

    static <T> T any(List<T> of) { return of.get(random.nextInt(of.size())); }

    public static void main(String[] args) throws Exception {
        for (int run = 0; run < 150; run++) play(run);
    }

    @SuppressWarnings("unchecked")
    static void play(int run) throws Exception {
        now = 1_700_000_000_000L + random.nextInt(1_000_000);
        Map<String, Object> config = new LinkedHashMap<>();
        config.put("client.id", "c1");
        if (run % 3 > 0) config.put("transactional.id", "tx " + run);
        if (run % 3 > 1) config.put("client.rack", "ré" + run);
        System.out.println("run\t" + now + "\t" + config.getOrDefault("transactional.id", "") + "\t" + config.getOrDefault("client.rack", ""));
        var reporter = new ClientTelemetryReporter(TIME);
        reporter.configure(config);
        reporter.contextChange(new KafkaMetricsContext("kafka.producer", Map.of()));
        // It reads a clock of its own.
        set(field(reporter, "kafkaMetricsCollector"), "time", TIME);
        var m = new Metrics(new MetricConfig().tags(new LinkedHashMap<>(Map.of("client-id", "c1"))), new ArrayList<>(List.of(reporter)), TIME, new KafkaMetricsContext("kafka.producer", Map.of()));
        AppInfoParser.registerAppInfo("kafka.x", "c1", m, now);
        var selector = new org.apache.kafka.common.network.Selector(1000, m, TIME, "producer", null, new LogContext());
        var sender = reporter.telemetrySender();
        var app = new Metrics(new MetricConfig(), List.of(), TIME);
        Map<String, Sensor> guests = new HashMap<>();
        Map<String, KafkaMetric> known = new HashMap<>();
        for (int step = 0; step < 70; step++) {
            // Nothing more happens once it has given up, so few steps are enough to see that.
            if (!(boolean) field(sender, "enabled") && random.nextInt(6) == 0) break;
            now += random.nextInt(switch (random.nextInt(6)) { case 0 -> 400_000; case 1 -> 70_000; default -> 1500; });
            String state = field(sender, "state").toString();
            String op;
            int roll = random.nextInt(100);
            if (state.endsWith("NEEDED") && roll < 40) op = "ask";
            else if (state.contains("PROGRESS") && roll < 45) op = state.startsWith("SUBS") ? "subscribed" : "pushed";
            else if (random.nextInt(4) > 0) op = "record";
            else op = any(List.of("guest", "guest", "leave", "node", "label", "ask", "subscribed", "pushed", "failed", "end"));
            // Java cannot take this one before it has a subscription.
            if (op.equals("pushed") && field(sender, "subscription") == null) op = "ask";
            if (op.equals("end") && step < 15) op = "record";
            String said = "";
            switch (op) {
                case "record" -> {
                    String what = any(SENSORS);
                    long value = random.nextInt(5000);
                    sensor(m, kebab(what) + ":").record(value, now);
                    Sensor node = m.getSensor("node-7." + kebab(what));
                    if (node != null) node.record(value, now);
                    op += "\t" + what + "\t" + value;
                    if (!guests.isEmpty()) {
                        String guest = any(new ArrayList<>(new TreeSet<>(guests.keySet())));
                        guests.get(guest).record(value, now);
                        op += "\t" + guest;
                    }
                }
                case "node" -> {
                    sensor(m, "connections-created:").record(1.0, now);
                    call(field(selector, "sensors"), "maybeRegisterConnectionMetrics", "7");
                }
                case "guest" -> {
                    String name = "App-Metric" + random.nextInt(3), stat = any(STATS);
                    app.removeSensor(name);
                    Sensor sensor = app.sensor(name);
                    var place = new MetricName(name, "My-Group", "", Map.of("App-Tag", "ü-" + name));
                    long whole = random.nextInt(100);
                    switch (stat) {
                        case "Total" -> sensor.add(place, new CumulativeSum());
                        case "Last" -> sensor.add(place, new Value());
                        case "Times" -> sensor.add(place, new CumulativeCount());
                        default -> app.addMetric(place, (Gauge<Long>) (c, t) -> whole);
                    }
                    guests.remove(name);
                    if (!stat.equals("Whole")) guests.put(name, sensor);
                    known.put(name, app.metric(place));
                    reporter.metricChange(app.metric(place));
                    app.removeMetric(place);
                    op += "\t" + name + "\t" + stat + "\t" + whole;
                }
                case "leave" -> {
                    String name = "App-Metric" + random.nextInt(3);
                    if (known.containsKey(name)) reporter.metricRemoval(known.remove(name));
                    guests.remove(name);
                    op += "\t" + name;
                }
                case "label" -> {
                    String value = "m" + random.nextInt(3);
                    reporter.updateMetricsLabels(Map.of("group_member_id", value));
                    op += "\t" + value;
                }
                case "ask" -> {
                    Optional<AbstractRequest.Builder<?>> request = sender.createRequest();
                    if (request.isEmpty()) said = "nothing";
                    else if (request.get().build() instanceof GetTelemetrySubscriptionsRequest q) said = "subscription " + q.data().clientInstanceId();
                    else if (request.get().build() instanceof PushTelemetryRequest q) {
                        var data = q.data();
                        // Java never returns from reading nothing.
                        byte[] payload = data.metrics().remaining() == 0 ? new byte[0] : bytes(ClientTelemetryUtils.decompress(data.metrics(), CompressionType.forId(data.compressionType()), 10_000_000));
                        said = "push " + data.clientInstanceId() + " " + data.subscriptionId() + " " + data.terminating() + " " + data.compressionType() + " " + payload.length + " " + hash(payload);
                        if (System.getenv("SHOW") != null) System.out.println(org.apache.kafka.shaded.io.opentelemetry.proto.metrics.v1.MetricsData.parseFrom(payload));
                    }
                }
                case "subscribed" -> {
                    int code = CODES[random.nextInt(CODES.length)], interval = INTERVALS[random.nextInt(INTERVALS.length)], number = random.nextInt(1000), dice = random.nextInt(8);
                    long id = random.nextInt(20) == 0 ? 0 : 1 + random.nextInt(9);
                    boolean delta = random.nextInt(4) == 0 ? random.nextBoolean() : run % 2 == 0;
                    String wanted = any(WANTED);
                    List<Byte> accepts = any(List.of(List.of(), List.of((byte) 0), List.of((byte) 1), List.of((byte) 9, (byte) 4, (byte) 1), List.of((byte) 3), List.of((byte) 2, (byte) 3)));
                    var answer = new GetTelemetrySubscriptionsResponseData().setErrorCode((short) code).setClientInstanceId(new Uuid(id, id)).setSubscriptionId(number)
                        .setPushIntervalMs(interval).setDeltaTemporality(delta).setAcceptedCompressionTypes(accepts).setRequestedMetrics(wanted.isEmpty() ? List.of() : List.of(wanted.split(",")));
                    Object before = field(sender, "subscription");
                    try { sender.handleResponse(new GetTelemetrySubscriptionsResponse(answer)); } catch (IllegalArgumentException e) { }
                    // The first push after a subscription waits for a random time. Take ours.
                    if (field(sender, "subscription") != before && field(sender, "state").toString().equals("PUSH_NEEDED")) {
                        set(sender, "intervalMs", (int) Math.round((0.5 + dice / 8.0) * (interval <= 0 ? 300_000 : interval)));
                    }
                    StringJoiner codecs = new StringJoiner(",");
                    accepts.forEach(a -> codecs.add("" + a));
                    op += "\t" + code + "\t" + id + "\t" + number + "\t" + interval + "\t" + delta + "\t" + codecs + "\t" + wanted + "\t" + dice;
                }
                case "pushed" -> {
                    int code = CODES[random.nextInt(CODES.length)];
                    sender.handleResponse(new PushTelemetryResponse(new PushTelemetryResponseData().setErrorCode((short) code)));
                    op += "\t" + code;
                }
                case "failed" -> {
                    boolean mayRetry = random.nextInt(6) > 0;
                    sender.handleFailedPushTelemetryRequest(mayRetry ? null : new UnsupportedVersionException("x"));
                    op += "\t" + mayRetry;
                }
                case "end" -> sender.initiateClose();
                default -> throw new IllegalStateException(op);
            }
            System.out.println(op.replaceFirst("\t|$", "\t" + now + "\t").stripTrailing() + "\t=\t" + field(sender, "state") + " " + sender.timeToNextUpdate(30_000) + " " + field(sender, "enabled")
                + " " + field(sender, "intervalMs") + " " + field(sender, "lastRequestMs") + (said.isEmpty() ? "" : " " + said));
        }
        // Java leaves these metrics out when the process has another client with the same id.
        AppInfoParser.unregisterAppInfo("kafka.x", "c1", m);
    }
}
