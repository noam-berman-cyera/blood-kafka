import java.time.Duration;
import java.util.*;
import java.util.stream.*;
import org.apache.kafka.clients.admin.*;
import org.apache.kafka.clients.consumer.*;
import org.apache.kafka.clients.producer.*;
import org.apache.kafka.common.*;
import org.apache.kafka.common.config.ConfigResource;
import org.apache.kafka.common.serialization.*;

/** What a program sees of a share consumer, step by step; ../compare/share.blood takes the same steps. ShareCases.java setup|run &lt;port&gt; &lt;prefix&gt; */
public class ShareCases {
    static String port, prefix, at;

    public static void main(String[] args) throws Exception {
        port = args[1];
        prefix = args[2];
        if (args[0].equals("setup")) { setup(); return; }
        implicit(); explicit(); expired(); limit("limited", "record_limit"); limit("batched", "batch_optimized"); unreadable(); pair(); misuse(); worn(); left(); absent(); many();
        System.exit(0);
    }

    static final Map<String, Integer> TOPICS = new LinkedHashMap<>(Map.of("implicit", 1, "explicit", 1, "expired", 1, "limited", 1, "batched", 1, "unreadable", 1, "pair", 4, "misuse", 1, "worn", 1, "left", 1));

    static void setup() throws Exception {
        try (Admin admin = Admin.create(Map.of("bootstrap.servers", "localhost:" + port))) {
            List<NewTopic> topics = new ArrayList<>();
            TOPICS.forEach((name, partitions) -> topics.add(new NewTopic(prefix + name, partitions, (short) 1)));
            topics.add(new NewTopic(prefix + "many", 3, (short) 1));
            admin.createTopics(topics).all().get();
            Map<ConfigResource, Collection<AlterConfigOp>> configs = new HashMap<>();
            for (NewTopic topic : topics) {
                List<AlterConfigOp> ops = new ArrayList<>(List.of(new AlterConfigOp(new ConfigEntry("share.auto.offset.reset", "earliest"), AlterConfigOp.OpType.SET)));
                if (topic.name().endsWith("expired")) ops.add(new AlterConfigOp(new ConfigEntry("share.record.lock.duration.ms", "2000"), AlterConfigOp.OpType.SET));
                configs.put(new ConfigResource(ConfigResource.Type.GROUP, topic.name()), ops);
            }
            admin.incrementalAlterConfigs(configs).all().get();
        }
        try (var producer = new KafkaProducer<>(Map.of("bootstrap.servers", "localhost:" + port, "linger.ms", 5000), new StringSerializer(), new StringSerializer())) {
            for (var topic : TOPICS.entrySet())
                for (int p = 0; p < topic.getValue(); p++)
                    for (int i = 0; i < 6; i++) producer.send(new ProducerRecord<>(prefix + topic.getKey(), p, i == 0 ? null : "k" + i, "value" + i));
            producer.flush();
            for (int batch = 0; batch < 5; batch++) {
                for (int i = 0; i < 300; i++) producer.send(new ProducerRecord<>(prefix + "many", i % 3, null, "x".repeat(100) + i));
                producer.flush();
            }
        }
    }

    static <V> KafkaShareConsumer<String, V> open(String name, Deserializer<V> values, String... more) {
        at = name;
        Map<String, Object> configs = new HashMap<>(Map.of("bootstrap.servers", "localhost:" + port, "group.id", prefix + name, "client.id", name));
        for (int i = 0; i < more.length; i += 2) configs.put(more[i], more[i + 1]);
        return new KafkaShareConsumer<>(configs, new StringDeserializer(), values);
    }

    static KafkaShareConsumer<String, String> open(String name, String... more) { return open(name, new StringDeserializer(), more); }

    static void say(String text) { System.out.println(at + ": " + text.replace(prefix, "")); }

    /** An error without a message has an empty one in Blood. */
    static String shown(Exception e) { return e.getClass().getSimpleName() + ": " + (e.getMessage() == null ? "" : e.getMessage()); }

    interface Step { void run() throws Exception; }

    static void attempt(String what, Step step) {
        try { step.run(); say(what + " ok"); } catch (Exception e) { say(what + " " + shown(e)); }
    }

    /** A wait that ends when the broker's 500 ms do would make it a matter of luck whether another fetch goes out. */
    static <V> ConsumerRecords<String, V> some(ShareConsumer<String, V> consumer) {
        for (int i = 0; i < 30; i++) {
            var got = consumer.poll(Duration.ofMillis(330));
            if (!got.isEmpty()) return got;
        }
        return ConsumerRecords.empty();
    }

    static <V> void show(String what, Iterable<ConsumerRecord<String, V>> records) {
        for (var r : records) say(what + " p" + r.partition() + " " + r.offset() + " " + r.key() + "=" + r.value() + " sizes " + r.serializedKeySize() + "," + r.serializedValueSize() + " epoch " + r.leaderEpoch().get() + " delivery " + r.deliveryCount().get());
    }

    static void commit(ShareConsumer<?, ?> consumer) {
        attempt("commit", () -> {
            var result = consumer.commitSync();
            result.entrySet().stream().sorted(Comparator.comparing(e -> e.getKey().toString().replaceAll("^.*:", ""))).forEach(e ->
                say("commit " + e.getKey().topicPartition() + " " + e.getValue().map(ShareCases::shown).orElse("fine")));
        });
    }

    static final List<String> heard = new ArrayList<>();

    static void watch(ShareConsumer<?, ?> consumer) {
        heard.clear();
        consumer.setAcknowledgementCommitCallback((offsets, error) -> offsets.forEach((tp, which) ->
            heard.add(tp.topicPartition() + " " + new TreeSet<>(which) + " " + (error == null ? "fine" : shown(error)))));
    }

    static void hear() { heard.forEach(text -> say("heard " + text)); heard.clear(); }

    static void implicit() {
        try (var c = open("implicit")) {
            watch(c);
            say("lock " + c.acquisitionLockTimeoutMs().isPresent());
            c.subscribe(List.of(prefix + "implicit"));
            say("subscription " + c.subscription());
            var got = some(c);
            show("got", got);
            say("lock " + c.acquisitionLockTimeoutMs().orElse(-1));
            attempt("acknowledge", () -> c.acknowledge(got.iterator().next()));
            say("then " + c.poll(Duration.ofMillis(300)).count());
            commit(c);
            hear();
        }
        try (var c = open("implicit")) {
            c.subscribe(List.of(prefix + "implicit"));
            say("another " + c.poll(Duration.ofMillis(2500)).count());
        }
    }

    static void explicit() {
        try (var c = open("explicit", "share.acknowledgement.mode", "explicit")) {
            String topic = prefix + "explicit";
            watch(c);
            c.subscribe(List.of(topic));
            var got = some(c);
            show("got", got);
            attempt("poll too early", () -> c.poll(Duration.ZERO));
            var all = new ArrayList<ConsumerRecord<String, String>>();
            got.forEach(all::add);
            c.acknowledge(all.get(0));
            c.acknowledge(all.get(1), AcknowledgeType.RELEASE);
            c.acknowledge(all.get(2), AcknowledgeType.REJECT);
            c.acknowledge(all.get(3), AcknowledgeType.RENEW);
            attempt("by offset", () -> c.acknowledge(topic, 0, 4, AcknowledgeType.ACCEPT));
            attempt("unknown offset", () -> c.acknowledge(topic, 0, 77, AcknowledgeType.ACCEPT));
            attempt("unknown partition", () -> c.acknowledge(topic, 3, 1, AcknowledgeType.ACCEPT));
            attempt("poll with one left", () -> c.poll(Duration.ZERO));
            c.acknowledge(all.get(4));
            c.acknowledge(all.get(5), AcknowledgeType.ACCEPT);
            c.acknowledge(all.get(5), AcknowledgeType.RELEASE);
            commit(c);
            hear();
            var renewed = some(c);
            show("renewed", renewed);
            for (var r : renewed) c.acknowledge(r);
            commit(c);
            hear();
            var again = some(c);
            show("again", again);
            for (var r : again) c.acknowledge(r);
            c.commitAsync();
            say("then " + c.poll(Duration.ofMillis(500)).count());
            hear();
        }
    }

    static void expired() throws Exception {
        try (var c = open("expired", "share.acknowledgement.mode", "explicit")) {
            watch(c);
            c.subscribe(List.of(prefix + "expired"));
            var got = some(c);
            show("got", got);
            say("lock " + c.acquisitionLockTimeoutMs().orElse(-1));
            Thread.sleep(3000);
            for (var r : got) c.acknowledge(r);
            commit(c);
            hear();
            var again = some(c);
            show("again", again);
            for (var r : again) c.acknowledge(r);
        }
        hear();
    }

    static void limit(String name, String mode) {
        try (var c = open(name, "share.acquire.mode", mode, "max.poll.records", "4")) {
            watch(c);
            c.subscribe(List.of(prefix + name));
            show("first", some(c));
            show("second", c.poll(Duration.ofMillis(1500)));
            show("third", c.poll(Duration.ofMillis(300)));
            hear();
        }
        hear();
    }

    static void unreadable() {
        try (var c = open("unreadable", new IntegerDeserializer(), "share.acknowledgement.mode", "explicit")) {
            watch(c);
            c.subscribe(List.of(prefix + "unreadable"));
            for (int i = 0; i < 3; i++) {
                attempt("poll", () -> some(c));
                hear();
            }
            attempt("reject", () -> c.acknowledge(prefix + "unreadable", 0, 0, AcknowledgeType.REJECT));
            commit(c);
            hear();
            attempt("poll", () -> some(c));
        }
        hear();
    }

    static void pair() {
        try (var a = open("pair"); var b = open("pair", "client.id", "pair2")) {
            a.subscribe(List.of(prefix + "pair"));
            b.subscribe(List.of(prefix + "pair"));
            var seen = new TreeSet<String>();
            for (int i = 0; i < 20; i++)
                for (var c : List.of(a, b)) for (var r : c.poll(Duration.ofMillis(100))) if (!seen.add(r.partition() + "/" + r.offset())) say("twice " + r.partition() + "/" + r.offset());
            say("together " + seen);
        }
    }

    static void misuse() {
        var c = open("misuse");
        attempt("poll without topics", () -> c.poll(Duration.ZERO));
        attempt("empty topic", () -> c.subscribe(List.of(" ")));
        c.subscribe(List.of(prefix + "misuse"));
        c.wakeup();
        attempt("poll after wakeup", () -> c.poll(Duration.ofSeconds(5)));
        show("got", some(c));
        attempt("unsubscribe", c::unsubscribe);
        say("subscription " + c.subscription());
        attempt("poll without topics", () -> c.poll(Duration.ZERO));
        attempt("negative", () -> c.close(Duration.ofMillis(-1)));
        attempt("close", c::close);
        attempt("close", c::close);
        attempt("poll", () -> c.poll(Duration.ZERO));
        attempt("commit async", c::commitAsync);
        attempt("subscription", c::subscription);
        attempt("no group", () -> new KafkaShareConsumer<>(Map.of("bootstrap.servers", "localhost:" + port), new StringDeserializer(), new StringDeserializer()));
        attempt("bad address", () -> new KafkaShareConsumer<>(Map.of("bootstrap.servers", "localhost", "group.id", "g"), new StringDeserializer(), new StringDeserializer()));
        attempt("bad mode", () -> open("misuse", "share.acknowledgement.mode", "maybe"));
        attempt("bad acquire", () -> open("misuse", "share.acquire.mode", "maybe"));
    }

    static void worn() {
        try (var c = open("worn", "share.acknowledgement.mode", "explicit")) {
            c.subscribe(List.of(prefix + "worn"));
            for (int i = 0; i < 6; i++) {
                var got = i < 5 ? some(c) : c.poll(Duration.ofMillis(1000));
                show("round " + i, got);
                for (var r : got) c.acknowledge(r, AcknowledgeType.RELEASE);
            }
        }
    }

    static void left() {
        try (var c = open("left", "share.acknowledgement.mode", "explicit")) {
            watch(c);
            c.subscribe(List.of(prefix + "left"));
            var got = some(c);
            c.acknowledge(got.iterator().next());
        }
        hear();
        try (var c = open("left")) {
            c.subscribe(List.of(prefix + "left"));
            show("after", some(c));
        }
    }

    static void absent() {
        try (var c = open("absent")) {
            c.subscribe(List.of(prefix + "absent"));
            attempt("poll", () -> say("got " + c.poll(Duration.ofMillis(700)).count()));
            c.subscribe(List.of("not a topic"));
            attempt("poll", () -> { for (int i = 0; i < 5; i++) c.poll(Duration.ofMillis(300)); });
        }
    }

    static void many() {
        try (var c = open("many", "max.poll.records", "100")) {
            c.subscribe(List.of(prefix + "many"));
            int count = 0;
            long sum = 0;
            for (int i = 0; i < 200 && count < 1500; i++) for (var r : c.poll(Duration.ofMillis(200))) {
                count++;
                sum += r.offset() * (r.partition() + 1) + r.value().length();
            }
            say("read " + count + " sum " + sum);
            commit(c);
        }
    }
}
