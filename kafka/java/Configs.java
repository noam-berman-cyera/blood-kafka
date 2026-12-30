import java.io.*;
import java.lang.reflect.*;
import java.time.Duration;
import java.util.*;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.Collectors;
import org.apache.kafka.clients.admin.*;
import org.apache.kafka.clients.consumer.*;
import org.apache.kafka.clients.producer.*;
import org.apache.kafka.common.config.*;
import org.apache.kafka.common.config.types.Password;
import org.apache.kafka.common.serialization.*;

/**
 * Gives a few thousand sets of configs to the Java client and prints what it makes of them, one row each:
 * `client stage given outcome unknown warnings`. The stage is `config` when only the config object was made, and
 * `client` when the whole client was made from it. The outcome is `ok` with the values that differ from those of
 * the first row of that client, or the exception. Lists of pairs are `a=b&c=d` with percent escapes.
 */
public class Configs {
    static final Map<String, ConfigDef> DEFINITIONS = new LinkedHashMap<>();
    static final Map<String, Map<String, String>> USUAL = new HashMap<>();
    /** What the client had logged when it was ready, before it was closed. */
    static String logged;
    static final Set<String> SEEN = new HashSet<>();
    static final PrintStream OUT = new PrintStream(new FileOutputStream(FileDescriptor.out), false, java.nio.charset.StandardCharsets.UTF_8);
    static final ByteArrayOutputStream LOG = new ByteArrayOutputStream();

    public static void main(String[] args) throws Exception {
        System.setProperty("org.slf4j.simpleLogger.defaultLogLevel", "warn");
        System.setErr(new PrintStream(LOG, true));
        DEFINITIONS.put("producer", ProducerConfig.configDef());
        DEFINITIONS.put("consumer", ConsumerConfig.configDef());
        DEFINITIONS.put("share", ConsumerConfig.configDef());
        DEFINITIONS.put("admin", AdminClientConfig.configDef());
        for (String client : DEFINITIONS.keySet()) run(client, "client");
        sweep();
        combinations();
        OUT.flush();
        System.exit(0);
    }

    // One config at a time.

    static void sweep() throws Exception {
        Set<String> done = new HashSet<>();
        for (var client : DEFINITIONS.entrySet()) {
            if (client.getKey().equals("share")) continue;
            for (ConfigDef.ConfigKey key : client.getValue().configKeys().values()) {
                boolean first = done.add(key.name + key.type + key.validator);
                List<String> values = first ? values(key) : List.of("", " bad ");
                // Making a client also reads key files, and connects a class with its interface: other parts of the client do that.
                String stage = key.name.startsWith("ssl.") || key.name.startsWith("sasl.") || key.name.startsWith("security.") || key.type == ConfigDef.Type.CLASS ? "config" : "client";
                for (String value : values) run(client.getKey(), stage, key.name, value);
            }
        }
    }

    static List<String> values(ConfigDef.ConfigKey key) throws Exception {
        List<String> all = new ArrayList<>();
        if (key.hasDefault() && key.defaultValue != null) all.add(" " + ConfigDef.convertToString(key.defaultValue, key.type).replace("class ", "") + "\t");
        switch (key.type) {
            case BOOLEAN -> all.addAll(List.of("true", "FALSE", " True ", "", "yes", "1"));
            case SHORT -> all.addAll(List.of("7", "+7", "-32769", "32768", "", "1.0", "x"));
            case INT -> all.addAll(List.of("7", "+7", "-2147483649", "2147483648", "", "1.0", "x", "1_000", "0x10", "- 1"));
            case LONG -> all.addAll(List.of("7", "+7", "-9223372036854775809", "9223372036854775808", "", "1.0", "x", "5L"));
            case DOUBLE -> all.addAll(List.of("0.1", "+0.6", ".7", "1", "1.5", "-0.5", "1e-5", "2.5E9", "1234567.25", "0.6f", "0.7D", "NaN", "-Infinity", "infinity", "nan", "", "x", "0x1p-1"));
            case STRING -> all.addAll(List.of("a", " spaced out ", "", "   ", "\u00e9t\u00e9"));
            case PASSWORD -> all.addAll(List.of("secret", " spaced out ", ""));
            case LIST -> all.addAll(List.of("", " ", "a:1", "a:1,b:2", " a:1 ,\tb:2 , c:3", "a:1,,b:2", "a:1,", ",a:1", "a:1,a:1", "a:1, ,b:2", ","));
            case CLASS -> all.addAll(List.of("", "com.example.Missing", " com.example.Missing "));
        }
        if (key.validator instanceof ConfigDef.Range) {
            for (String end : List.of("min", "max")) {
                Number n = (Number) read(key.validator, end);
                if (n == null) continue;
                if (key.type == ConfigDef.Type.DOUBLE) all.addAll(List.of("" + n, "" + (n.doubleValue() - 0.001), "" + (n.doubleValue() + 0.001)));
                else for (int d = -1; d <= 1; d++) if (n.longValue() + d <= Integer.MAX_VALUE) all.add("" + (n.longValue() + d));
            }
        }
        if (key.validator != null && key.type == ConfigDef.Type.STRING) {
            for (String word : key.validator.toString().replaceAll("^.*\\[|\\].*$", "").split(", "))
                all.addAll(List.of(word, word.toUpperCase(Locale.ROOT), word.toLowerCase(Locale.ROOT), " " + word));
        }
        if (key.name.equals("compression.gzip.level")) all.addAll(List.of("-2", "-1", "0", "1", "9", "10"));
        if (key.name.startsWith("bootstrap.")) all.replaceAll(x -> x.replaceAll("[abc]:", "127.0.0.1:")); // Resolves without a network.
        return all.stream().distinct().toList();
    }

    // Several together.

    static void combinations() throws Exception {
        String[] all = {"producer", "consumer", "share", "admin"};
        for (String client : all) {
            for (String protocol : List.of("PLAINTEXT", "ssl", "SASL_PLAINTEXT", "sasl_ssl"))
                for (String mechanism : List.of("", "  ", "PLAIN", "SCRAM-SHA-512", "OAUTHBEARER"))
                    run(client, "config", "security.protocol", protocol, "sasl.mechanism", mechanism);
            run(client, "client", "reconnect.backoff.ms", "2000");
            run(client, "client", "reconnect.backoff.ms", "10");
            run(client, "client", "reconnect.backoff.ms", "2000", "reconnect.backoff.max.ms", "500");
            run(client, "client", "reconnect.backoff.max.ms", "10");
            run(client, "client", "retry.backoff.ms", "2000");
            run(client, "client", "retry.backoff.ms", "2000", "retry.backoff.max.ms", "2000");
            run(client, "client", "socket.connection.setup.timeout.ms", "40000");
            run(client, "client", "socket.connection.setup.timeout.max.ms", "1");
            run(client, "client", "retry.backoff.max.ms", "1", "socket.connection.setup.timeout.max.ms", "1", "reconnect.backoff.ms", "7");
            run(client, "client", "client.id", "me", "no.such.config", "1", "another", "", "metrics.context.team", "blue");
            run(client, "client", "client.id", " spaced ");
            run(client, "client", "request.timeout.ms", "70000");
            run(client, "client", "request.timeout.ms", "60000");
            run(client, "client", "request.timeout.ms", "70000", "default.api.timeout.ms", "60000");
            run(client, "client", "default.api.timeout.ms", "10");
            for (String servers : List.of("127.0.0.1", "127.0.0.1:", ":9092", "127.0.0.1:port", "127.0.0.1:65535", "127.0.0.1:65536", "127.0.0.1:99999999999",
                "[::1]:9092", "::1:9092", "[::1]", "PLAINTEXT://127.0.0.1:9092", "://127.0.0.1:9092", "a b:9092", "127.0.0.1:9092/", "http://127.0.0.1:9092/x", "127.0.0.1:-1", "127.0.0.1:+1",
                "127.0.0.1:0", "127.0.0.1:1,127.0.0.1:2", "127.0.0.1:1,bad", "bad,127.0.0.1:1", "127.0.0.1:1,127.0.0.1:70000,bad", "[127.0.0.1:9", "127.0.0.1]:9", "x://y://127.0.0.1:1", "127.0.0.1:1;127.0.0.1:2", "127.0.0.1 :1"))
                for (String wait : List.of("0", "1000")) run(client, "client", "bootstrap.servers", servers, "bootstrap.resolve.timeout.ms", wait);
        }
        run("admin", "client", "bootstrap.servers", "", "bootstrap.controllers", "127.0.0.1:1");
        run("admin", "client", "bootstrap.servers", "", "bootstrap.controllers", "");
        run("admin", "client", "bootstrap.controllers", "127.0.0.1:1");
        run("admin", "client", "bootstrap.servers", "", "bootstrap.controllers", "bad");
        run("admin", "client", "bootstrap.servers", "", "bootstrap.controllers", "127.0.0.1:70000");
        run("admin", "client", "bootstrap.servers", null, "bootstrap.controllers", "127.0.0.1:1");
        run("admin", "client", "bootstrap.servers", null);
        run("admin", "client", "bootstrap.servers", "bad", "default.api.timeout.ms", "10");
        run("admin", "client", "retries", "0");
        for (String client : List.of("producer", "consumer", "share")) {
            run(client, "client", "bootstrap.servers", null);
            run(client, "client", "bootstrap.servers", null, "retry.backoff.ms", "x");
        }

        // The idempotent and the transactional producer.
        for (String idempotence : new String[] {null, "true", "false"})
            for (String acks : new String[] {null, "all", "-1", "1", "0"})
                for (String retries : new String[] {null, "0", "1"})
                    for (String inFlight : new String[] {null, "5", "6"})
                        run("producer", "client", "enable.idempotence", idempotence, "acks", acks, "retries", retries, "max.in.flight.requests.per.connection", inFlight);
        for (String acks : List.of("ALL", " all ", "2", "+1", "01")) run("producer", "client", "acks", acks);
        for (String id : List.of("tx", " tx ", "", " "))
            for (String[] with : new String[][] {{}, {"enable.idempotence", "false"}, {"acks", "1"}, {"retries", "0"}, {"client.id", "me"}, {"client.id", ""}, {"max.in.flight.requests.per.connection", "9"},
                {"transaction.two.phase.commit.enable", "true"}, {"transaction.two.phase.commit.enable", "true", "transaction.timeout.ms", "60000"}, {"transaction.timeout.ms", "1"}})
                run("producer", "client", join(with, "transactional.id", id));
        run("producer", "client", "transaction.two.phase.commit.enable", "true");
        run("producer", "client", "transaction.two.phase.commit.enable", "true", "transaction.timeout.ms", "1");
        run("producer", "client", "transaction.two.phase.commit.enable", "false", "transaction.timeout.ms", "1");
        run("producer", "client", "client.id", "");
        for (String delivery : new String[] {null, "120000", "30004", "30005", "0", "2147483647"})
            for (String linger : new String[] {null, "0", "100000", "9223372036854775807"})
                for (String request : new String[] {null, "0", "120000", "2147483647"})
                    run("producer", "client", "delivery.timeout.ms", delivery, "linger.ms", linger, "request.timeout.ms", request);
        run("producer", "client", "delivery.timeout.ms", "1", "bootstrap.servers", "bad");
        for (String strategy : List.of("incremental", "INCREMENTAL", "full"))
            for (String batch : new String[] {null, "16383", "16384", "0"})
                for (String codec : new String[] {null, "none", "gzip", "lz4"})
                    run("producer", "client", "buffer.memory.allocation.strategy", strategy, "batch.size", batch, "compression.type", codec);
        run("producer", "client", "buffer.memory.allocation.strategy", "incremental", "compression.type", "gzip", "bootstrap.servers", "bad");
        for (String rack : new String[] {null, "", " ", "r1"}) run("producer", "client", "partitioner.rack.aware", "true", "client.rack", rack);
        run("producer", "client", "partitioner.rack.aware", "true", "delivery.timeout.ms", "1");
        run("producer", "client", "partitioner.rack.aware", "true", "bootstrap.servers", "bad");
        run("producer", "client", "partitioner.rack.aware", "true", "buffer.memory.allocation.strategy", "incremental", "compression.type", "gzip");
        run("producer", "client", "partitioner.rack.aware", "true", "partitioner.class", "org.apache.kafka.clients.producer.RoundRobinPartitioner");
        run("producer", "client", "interceptor.classes", "com.example.Missing");
        run("producer", "client", "metric.reporters", "");
        run("producer", "client", "metric.reporters", "org.apache.kafka.common.metrics.JmxReporter");
        run("producer", "client", "metric.reporters", "com.example.Missing");
        for (String name : List.of("org.apache.kafka.clients.producer.RoundRobinPartitioner", "java.lang.String")) run("producer", "client", "partitioner.class", name);
        for (String name : List.of("org.apache.kafka.common.serialization.StringSerializer", " org.apache.kafka.common.serialization.LongSerializer ", "com.example.Missing"))
            run("producer", "config", "key.serializer", name);

        // Groups.
        for (String group : new String[] {null, "g", " g ", "", "  "})
            for (String protocol : new String[] {null, "classic", "CONSUMER", "consumer"})
                for (String[] with : new String[][] {{}, {"enable.auto.commit", "true"}, {"enable.auto.commit", "false"}, {"client.id", "me"}, {"client.id", ""}, {"client.id", "me", "group.instance.id", "a b"},
                    {"group.instance.id", "one"}, {"group.instance.id", "a b"}, {"group.instance.id", ".."}, {"group.instance.id", "x".repeat(250)}, {"group.instance.id", "\u00e9".repeat(249)},
                    {"group.instance.id", "\ud83d\ude00".repeat(125)}})
                    run("consumer", "client", join(with, "group.id", group, "group.protocol", protocol));
        for (String protocol : new String[] {null, "classic", "Consumer"})
            for (String[] with : new String[][] {{"session.timeout.ms", "10000"}, {"heartbeat.interval.ms", "100"}, {"session.timeout.ms", "3000"}, {"heartbeat.interval.ms", "45000"}, {"heartbeat.interval.ms", "44999"},
                {"partition.assignment.strategy", ""}, {"partition.assignment.strategy", " "}, {"partition.assignment.strategy", "org.apache.kafka.clients.consumer.StickyAssignor"},
                {"partition.assignment.strategy", "org.apache.kafka.clients.consumer.RangeAssignor , org.apache.kafka.clients.consumer.RoundRobinAssignor,org.apache.kafka.clients.consumer.RangeAssignor"},
                {"partition.assignment.strategy", "com.example.Missing"}, {"group.remote.assignor", "uniform"}, {"group.remote.assignor", " "}, {"share.acknowledgement.mode", "explicit"}, {"share.acquire.mode", "record_limit"},
                {"group.remote.assignor", "range", "share.acquire.mode", "record_limit", "share.acknowledgement.mode", "implicit"},
                {"session.timeout.ms", "1", "heartbeat.interval.ms", "1", "partition.assignment.strategy", "x"}, {"session.timeout.ms", " "}, {"connections.max.idle.ms", "299999"}, {"connections.max.idle.ms", "300000"},
                {"connections.max.idle.ms", "-1"}, {"max.poll.interval.ms", "600000"}, {"isolation.level", "read_committed"}, {"interceptor.classes", "com.example.Missing"}})
                for (String group : new String[] {null, "g"})
                    run("consumer", "client", join(with, "group.id", group, "group.protocol", protocol));
        run("consumer", "client", "enable.auto.commit", "true", "group.remote.assignor", "x");
        run("consumer", "client", "group.instance.id", "a b", "enable.auto.commit", "true");
        for (String reset : List.of("by_duration:PT1H", "by_duration:P1D", "by_duration:p1dt2h3m4.5s", "by_duration:PT0S", "by_duration:-PT1S", "by_duration:PT-1S", "by_duration:-PT-1S", "by_duration:PT-0.5S", "by_duration:PT1M-30S",
            "by_duration:P", "by_duration:PT", "by_duration:P1DT", "by_duration:", "by_duration", "by_duration:1H", "by_duration:PT1H1D", "by_duration:PT1.1234567891S", "by_duration:PT1.S", "by_duration:PT1,5S", "by_duration:PT.5S",
            "by_duration:P1W", "by_duration:PT99999999999999999999S", "by_duration:P106751991167300D", "by_duration:P106751991167301D", "by_duration:PT9223372036854775807S", "by_duration:PT1M9223372036854775807S", "by_duration: PT1H", "BY_DURATION:PT1H", "Earliest"))
            run("consumer", "client", "auto.offset.reset", reset);

        // What a share consumer refuses.
        String[] refused = {"auto.offset.reset", "enable.auto.commit", "group.instance.id", "isolation.level", "partition.assignment.strategy", "interceptor.classes", "session.timeout.ms", "heartbeat.interval.ms", "group.protocol", "group.remote.assignor"};
        for (String name : refused) run("share", "client", name, name.equals("group.protocol") ? "consumer" : "");
        run("share", "client", "group.remote.assignor", "x", "auto.offset.reset", "nonsense", "session.timeout.ms", "1");
        for (String group : new String[] {null, "", " "}) run("share", "client", "group.id", group);
        for (String mode : List.of("implicit", "explicit", "EXPLICIT", "x", "")) run("share", "client", "share.acknowledgement.mode", mode);
        for (String mode : List.of("batch_optimized", "Record_Limit", "x", "")) run("share", "client", "share.acquire.mode", mode);
        run("share", "client", "client.id", "me", "max.poll.records", "5");
        run("share", "client", "connections.max.idle.ms", "1");

        // Which of two mistakes is reported.
        run("producer", "client", "acks", "5", "linger.ms", "x", "retries", "-1");
        run("producer", "client", "security.protocol", "SASL_SSL", "sasl.mechanism", "", "retries", "0", "enable.idempotence", "true");
        run("consumer", "client", "max.poll.records", "0", "group.id", "g", "session.timeout.ms", "x");
        run("consumer", "client", "client.id", "", "group.id", "g", "group.protocol", "nope");
        for (String protocol : List.of("classic", "consumer")) {
            run("consumer", "client", "group.protocol", protocol, "group.id", "", "bootstrap.servers", "bad");
            run("consumer", "client", "group.protocol", protocol, "group.id", "", "client.id", "me", "group.instance.id", "a b");
            run("consumer", "client", "group.protocol", protocol, "group.id", "g", "client.id", "me", "group.instance.id", "a b", "bootstrap.servers", "bad");
        }
        run("consumer", "client", "group.id", "g", "session.timeout.ms", "1", "bootstrap.servers", "bad");
        run("consumer", "client", "session.timeout.ms", "1", "group.instance.id", "a b", "client.id", "me", "bootstrap.servers", "bad");
        run("share", "client", "group.id", null, "bootstrap.servers", "bad");
        run("share", "client", "group.id", null, "session.timeout.ms", "1", "acks", "1");
        run("producer", "client", "metadata.max.idle.ms", "1", "acks", "9");

        // Values from elsewhere.
        for (String client : all) {
            run(client, "config", "config.providers", "env");
            run(client, "config", "config.providers", "env", "config.providers.env.class", "com.example.Missing");
            run(client, "config", "config.providers", "env", "config.providers.env.class", "org.apache.kafka.common.config.provider.EnvVarConfigProvider", "client.id", "${env:NO_SUCH}");
            run(client, "config", "client.id", "${env:PATH}");
        }
    }

    static String[] join(String[] a, String... b) {
        String[] all = Arrays.copyOf(b, a.length + b.length);
        System.arraycopy(a, 0, all, b.length, a.length);
        return all;
    }

    // Running one.

    /** A value of null takes the config away. */
    static void run(String client, String stage, String... pairs) throws Exception {
        Map<String, Object> given = new LinkedHashMap<>();
        given.put("bootstrap.servers", "127.0.0.1:19999");
        if (client.equals("share")) given.put("group.id", "g"); // It cannot do without.
        for (int i = 0; i < pairs.length; i += 2) if (pairs[i + 1] == null) given.remove(pairs[i]); else given.put(pairs[i], pairs[i + 1]);
        String shown = pairs(given.entrySet().stream().collect(Collectors.toMap(Map.Entry::getKey, x -> (String) x.getValue(), (x, y) -> y, LinkedHashMap::new)));
        if (!SEEN.add(client + stage + shown)) return;
        for (var sequence : Map.of(ProducerConfig.class, "PRODUCER_CLIENT_ID_SEQUENCE", ConsumerConfig.class, "CONSUMER_CLIENT_ID_SEQUENCE", KafkaAdminClient.class, "ADMIN_CLIENT_ID_SEQUENCE").entrySet()) {
            Field f = sequence.getKey().getDeclaredField(sequence.getValue());
            f.setAccessible(true);
            ((AtomicInteger) f.get(null)).set(1);
        }
        // Only the serializers have to be named in Java. In Blood they follow from the types.
        String end = client.equals("producer") ? "serializer" : "deserializer";
        if (!client.equals("admin"))
            for (String side : List.of("key.", "value.")) given.putIfAbsent(side + end, (client.equals("producer") ? ByteArraySerializer.class : ByteArrayDeserializer.class).getName());
        LOG.reset();
        logged = null;
        String outcome;
        String unknown = "";
        try {
            AbstractConfig config = config(client, given);
            Map<String, Object> values = new HashMap<>(config.values());
            if (stage.equals("client")) unknown = make(client, config, values);
            else if (client.equals("admin")) values.put("client.id", (Arrays.stream(KafkaAdminClient.class.getDeclaredMethods()).filter(x -> x.getName().equals("generateClientId")).peek(x -> x.setAccessible(true)).findFirst().get()).invoke(null, config));
            Map<String, String> texts = new LinkedHashMap<>();
            for (String name : DEFINITIONS.get(client).configKeys().keySet()) if (!name.endsWith("serializer") || given.get(name) != null && shown.contains(name)) texts.put(name, text(values.get(name)));
            if (!USUAL.containsKey(client)) {
                USUAL.put(client, texts);
                outcome = "ok " + pairs(texts);
            } else {
                Map<String, String> changed = new LinkedHashMap<>();
                texts.forEach((name, value) -> { if (!value.equals(USUAL.get(client).get(name))) changed.put(name, value); });
                outcome = "ok " + pairs(changed);
            }
        } catch (InvocationTargetException e) {
            outcome = failure(e.getCause());
        } catch (RuntimeException e) {
            outcome = failure(e);
        }
        List<String> warnings = new ArrayList<>();
        for (String line : (logged == null ? LOG.toString() : logged).split("\n")) {
            if (!line.startsWith("[main] WARN ")) continue;
            String said = line.substring(line.indexOf(" - ") + 3);
            // The name of the client, which each client puts before what it logs.
            warnings.add(escaped(said.replaceFirst("^\\[(Producer|Consumer|ShareConsumer|AdminClient) clientId=[^\\]]*\\] ", "")));
        }
        OUT.println(String.join("\t", client, stage, shown, outcome, unknown, String.join("&", warnings)));
    }

    static String failure(Throwable e) {
        while (e.getMessage() != null && e.getMessage().matches("(?i)Failed (to construct|to create|create) .*") && e.getCause() != null) e = e.getCause();
        return e.getClass().getSimpleName() + " " + escaped("" + e.getMessage());
    }

    static AbstractConfig config(String client, Map<String, Object> given) throws Exception {
        String name = switch (client) {
            case "producer" -> "org.apache.kafka.clients.producer.ProducerConfig";
            case "consumer" -> "org.apache.kafka.clients.consumer.ConsumerConfig";
            case "share" -> "org.apache.kafka.clients.consumer.ShareConsumerConfig";
            default -> "org.apache.kafka.clients.admin.AdminClientConfig";
        };
        Constructor<?> made = Class.forName(name).getDeclaredConstructor(Map.class);
        made.setAccessible(true);
        return (AbstractConfig) made.newInstance(given);
    }

    /** Makes the client, puts the values it settles on itself into `values`, and returns the configs it does not know. */
    static String make(String client, AbstractConfig config, Map<String, Object> values) throws Exception {
        switch (client) {
            case "producer" -> {
                Constructor<?> made = Arrays.stream(KafkaProducer.class.getDeclaredConstructors()).filter(x -> x.getParameterCount() == 8 && x.getParameterTypes()[0] == ProducerConfig.class).findFirst().get();
                made.setAccessible(true);
                KafkaProducer<?, ?> p = (KafkaProducer<?, ?>) made.newInstance(config, new ByteArraySerializer(), new ByteArraySerializer(), null, null, null, new org.apache.kafka.clients.ApiVersions(), org.apache.kafka.common.utils.Time.SYSTEM);
                values.put("delivery.timeout.ms", read(read(p, "accumulator"), "deliveryTimeoutMs"));
                logged = LOG.toString();
                p.close(Duration.ZERO);
            }
            case "consumer" -> {
                Constructor<?> made = KafkaConsumer.class.getDeclaredConstructor(ConsumerConfig.class, Deserializer.class, Deserializer.class);
                made.setAccessible(true);
                KafkaConsumer<?, ?> c = (KafkaConsumer<?, ?>) made.newInstance(config, new ByteArrayDeserializer(), new ByteArrayDeserializer());
                logged = LOG.toString();
                c.close(Duration.ZERO);
            }
            case "share" -> {
                Constructor<?> made = Arrays.stream(KafkaShareConsumer.class.getDeclaredConstructors()).filter(x -> x.getParameterCount() == 3 && x.getParameterTypes()[0].getSimpleName().equals("ShareConsumerConfig")).findFirst().get();
                made.setAccessible(true);
                KafkaShareConsumer<?, ?> c = (KafkaShareConsumer<?, ?>) made.newInstance(config, new ByteArrayDeserializer(), new ByteArrayDeserializer());
                logged = LOG.toString();
                c.close(Duration.ZERO);
            }
            default -> {
                Method made = Arrays.stream(KafkaAdminClient.class.getDeclaredMethods()).filter(x -> x.getName().equals("createInternal") && x.getParameterCount() == 2).findFirst().get();
                made.setAccessible(true);
                KafkaAdminClient a = (KafkaAdminClient) made.invoke(null, config, null);
                values.put("client.id", read(a, "clientId"));
                values.put("default.api.timeout.ms", read(a, "defaultApiTimeoutMs"));
                logged = LOG.toString();
                a.close(Duration.ZERO);
            }
        }
        Set<String> names = DEFINITIONS.get(client).names();
        return config.unused().stream().filter(x -> !names.contains(x)).sorted().map(Configs::escaped).collect(Collectors.joining("&"));
    }

    static Object read(Object from, String field) throws Exception {
        for (Class<?> at = from.getClass(); at != null; at = at.getSuperclass()) {
            for (Field f : at.getDeclaredFields()) {
                if (!f.getName().equals(field)) continue;
                f.setAccessible(true);
                return f.get(from);
            }
        }
        throw new NoSuchFieldException(field);
    }

    static String text(Object value) {
        if (value instanceof Class<?> c) return c.getName();
        if (value instanceof Password p) return p.value();
        if (value instanceof List<?> list) return "[" + list.stream().map(Configs::text).collect(Collectors.joining(", ")) + "]";
        return "" + value;
    }

    static String pairs(Map<String, String> all) {
        return all.entrySet().stream().map(x -> escaped(x.getKey()) + "=" + escaped(x.getValue())).collect(Collectors.joining("&"));
    }

    static String escaped(String s) {
        StringBuilder out = new StringBuilder();
        for (char c : s.toCharArray()) if (c < 0x20 || "%&=".indexOf(c) >= 0) out.append(String.format("%%%02X", (int) c)); else out.append(c);
        return out.toString();
    }
}
