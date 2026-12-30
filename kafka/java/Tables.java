import java.lang.reflect.*;
import java.util.*;
import java.util.jar.JarFile;
import org.apache.kafka.clients.admin.AdminClientConfig;
import org.apache.kafka.clients.consumer.*;
import org.apache.kafka.clients.producer.*;
import org.apache.kafka.common.KafkaException;
import org.apache.kafka.common.config.ConfigDef;
import org.apache.kafka.common.errors.*;
import org.apache.kafka.common.protocol.Errors;

/**
 * Prints the tables of the Java client. `errors` prints rows that a test compares with
 * `errors_table.blood`, which `errors-blood` prints. `configs` and `configs-blood` do the same for
 * `config_table.blood`.
 */
public class Tables {
    /** Exceptions of the JDK that the client throws at its user. */
    static final List<Class<?>> JDK = List.of(IllegalStateException.class, IllegalArgumentException.class,
        UnsupportedOperationException.class, ConcurrentModificationException.class, NullPointerException.class);

    static final List<Class<?>> FAMILIES = List.of(ApiException.class, RetriableException.class, RefreshRetriableException.class,
        InvalidMetadataException.class, ApplicationRecoverableException.class, AuthorizationException.class, AuthenticationException.class);

    public static void main(String[] args) throws Exception {
        List<Class<?>> classes = exceptions();
        switch (args[0]) {
            case "errors" -> errors(classes);
            case "errors-blood" -> errorsBlood(classes);
            case "configs" -> configs();
            case "configs-blood" -> configsBlood();
            default -> throw new IllegalArgumentException(args[0]);
        }
    }

    static List<Class<?>> exceptions() throws Exception {
        List<Class<?>> all = new ArrayList<>(JDK);
        String jar = KafkaException.class.getProtectionDomain().getCodeSource().getLocation().getPath();
        try (JarFile file = new JarFile(jar)) {
            for (var entry : Collections.list(file.entries())) {
                String name = entry.getName();
                if (!name.matches("org/apache/kafka/(clients|common)/.*\\.class")) continue;
                Class<?> one;
                try {
                    one = Class.forName(name.replace(".class", "").replace('/', '.'), false, Tables.class.getClassLoader());
                } catch (NoClassDefFoundError e) {
                    continue; // Needs a library that is not here, so it is no plain exception.
                }
                if (KafkaException.class.isAssignableFrom(one) || Throwable.class.isAssignableFrom(one) && JDK.contains(one.getSuperclass())) all.add(one);
            }
        }
        all.sort(Comparator.comparing(Tables::kind));
        return all;
    }

    static String parent(Class<?> one) {
        Class<?> up = one.getSuperclass();
        return JDK.contains(up) || KafkaException.class.isAssignableFrom(up) ? up.getName() : "-";
    }

    /** `class name parent abstract code-of-forException families`, then `code number constant class message`. */
    static void errors(List<Class<?>> classes) throws Exception {
        Field field = Class.forName("sun.misc.Unsafe").getDeclaredField("theUnsafe");
        field.setAccessible(true);
        sun.misc.Unsafe maker = (sun.misc.Unsafe) field.get(null);
        for (Class<?> one : classes) {
            boolean isAbstract = Modifier.isAbstract(one.getModifiers());
            StringBuilder families = new StringBuilder();
            for (Class<?> family : FAMILIES) families.append(family.isAssignableFrom(one) ? '1' : '0');
            String code = isAbstract ? "-" : "" + Errors.forException((Throwable) maker.allocateInstance(one)).code();
            System.out.println(String.join("\t", "class", one.getName(), parent(one), "" + isAbstract, code, families));
        }
        List<Integer> codes = new ArrayList<>(List.of(-32768, 1000, 32767));
        for (int i = -3; i < 200; i++) codes.add(i);
        for (int code : codes) {
            Errors e = Errors.forCode((short) code);
            System.out.println(String.join("\t", "code", "" + code, e.name(), e.exception() == null ? "-" : e.exception().getClass().getName(), e.message()));
        }
    }

    /** The consumer has its own InvalidOffsetException and OffsetOutOfRangeException, unrelated to those of the protocol. */
    static String kind(Class<?> one) {
        String name = one.getSimpleName().replaceAll("Exception$", "");
        boolean twice = one.getPackageName().equals("org.apache.kafka.clients.consumer") && (name.equals("InvalidOffset") || name.equals("OffsetOutOfRange"));
        return twice ? "Consumer" + name : name;
    }

    static String quoted(String s) { return '"' + s.replace("\\", "\\\\").replace("\"", "\\\"").replace("$", "$$") + '"'; }

    static void errorsBlood(List<Class<?>> classes) {
        StringBuilder out = new StringBuilder("""
            // Derived from Apache Kafka 4.4.0 (Apache License 2.0). Printed by java/Tables.java; do not edit.
            namespace kafka

            /// Every exception of the Java client, without the word Exception. As in Java, some stand for a
            /// family of others: `Kind.is_a` tells whether a kind belongs to one.
            @derive(Copy, Eq, Hash)
            pub enum Kind {
            """);
        for (Class<?> one : classes) out.append("    ").append(kind(one)).append('\n');
        out.append("}\n\npub const KINDS: [Kind; ").append(classes.size()).append("] = [\n");
        for (Class<?> one : classes) out.append("    .").append(kind(one)).append(",\n");
        out.append("]\n\n/// The name of the Java class.\npub fn Kind.name(k: Kind) -> str {\n    match k {\n");
        for (Class<?> one : classes) out.append("        .").append(kind(one)).append(" => \"").append(one.getSimpleName()).append("\"\n");
        out.append("    }\n}\n\n/// The class that this one extends in Java.\npub fn Kind.parent(k: Kind) -> Option<Kind> {\n    match k {\n");
        Map<String, List<String>> children = new TreeMap<>();
        for (Class<?> one : classes) if (!parent(one).equals("-")) children.computeIfAbsent(kind(one.getSuperclass()), x -> new ArrayList<>()).add("." + kind(one));
        children.forEach((up, kids) -> out.append("        ").append(String.join(" | ", kids)).append(" => .Some(.").append(up).append(")\n"));
        List<String> roots = new ArrayList<>();
        for (Class<?> one : classes) if (parent(one).equals("-")) roots.add("." + kind(one));
        out.append("        ").append(String.join(" | ", roots)).append(" => .None\n    }\n}\n");
        out.append("""

            /// A row of Java's `Errors`: the name of the code, and the exception and text it stands for.
            pub struct Known { pub name: str, pub kind: Kind, pub message: str }

            priv fn known(code: i16) -> Option<Known> {
                match code {
            """);
        for (Errors e : Errors.values()) {
            if (e.exception() == null) continue;
            out.append("        ").append(e.code()).append(" => .Some(Known { name: ").append(quoted(e.name())).append(", kind: .").append(kind(e.exception().getClass()))
                .append(", message: ").append(quoted(e.message())).append(" })\n");
        }
        out.append("        _ => .None\n    }\n}\n\n/// The code of exactly this kind, without its parents.\npriv fn own_code(k: Kind) -> Option<i16> {\n    match k {\n");
        // Two codes can share a class; Java's table keeps the last.
        Map<String, Short> own = new LinkedHashMap<>();
        for (Errors e : Errors.values()) if (e.exception() != null) own.put(kind(e.exception().getClass()), e.code());
        own.forEach((kind, code) -> out.append("        .").append(kind).append(" => .Some(").append(code).append(")\n"));
        out.append("        _ => .None\n    }\n}\n");
        System.out.print(out);
    }

    static Map<String, ConfigDef> definitions() {
        Map<String, ConfigDef> all = new LinkedHashMap<>();
        all.put("producer", ProducerConfig.configDef());
        all.put("consumer", ConsumerConfig.configDef());
        all.put("admin", AdminClientConfig.configDef());
        return all;
    }

    static Object read(Object from, String field) throws Exception {
        for (Class<?> at = from.getClass(); ; at = at.getSuperclass()) {
            try {
                Field f = at.getDeclaredField(field);
                f.setAccessible(true);
                return f.get(from);
            } catch (NoSuchFieldException e) {
                if (at.getSuperclass() == null) throw e;
            }
        }
    }

    /** As the user would write it. */
    static String defaultText(ConfigDef.ConfigKey key) {
        Object value = key.defaultValue;
        if (value instanceof List<?> list) return String.join(",", list.stream().map(x -> x instanceof Class<?> c ? c.getName() : x.toString()).toList());
        return value instanceof Class<?> c ? c.getName() : value.toString();
    }

    /** `client name type default importance internal empty-allowed validator`, in the order in which Java checks them. */
    static void configs() throws Exception {
        for (var client : definitions().entrySet()) {
            for (ConfigDef.ConfigKey key : client.getValue().configKeys().values()) {
                String value = !key.hasDefault() ? "required" : key.defaultValue == null ? "null" : "'" + defaultText(key) + "'";
                String empty = key.validator instanceof ConfigDef.ValidList v ? "" + read(v, "isEmptyAllowed") : "-";
                System.out.println(String.join("\t", client.getKey(), key.name, "" + key.type, value, "" + key.importance, "" + key.internalConfig, empty, key.validator == null ? "-" : key.validator.toString()));
            }
        }
        for (var one : ownClasses().entrySet()) for (String name : one.getValue()) System.out.println("class\t" + one.getKey() + "\t" + name);
        for (String text : List.of("PT1H", "P1D", "p1dt2h3m4.5s", "PT0S", "PT1M-30S", "PT-1M90.25S", "PT1.S", "PT1,5S", "PT0.000000001S", "-PT-1.5S", "PT-0.5S", "PT-0.5S", "-PT0.5S", "-P1DT1S", "+PT+5S", "P106751991167300DT15H30M7S", "PT1M-0.5S"))
            System.out.println("duration\t" + text + "\t" + java.time.Duration.parse(text).getSeconds() + "\t" + java.time.Duration.parse(text).getNano());
        for (String text : List.of("a:1", "[::1]:9092", "::1:9092", "PLAINTEXT://b.c-d_e:65535", "://f:0", ":9092", "[g:9", "h]:9", "x%y://1.2.3.4:0080", "[fe80::1%en0]:1"))
            System.out.println("address\t" + text + "\t" + org.apache.kafka.common.utils.Utils.getHost(text) + "\t" + org.apache.kafka.common.utils.Utils.getPort(text));
        for (double x : new double[] {0, -0.0, 1, 0.1, -2.5, 0.001, 0.00099, 9999999, 10000000, 12345678.9, 1.5E-10, 1E300, -2.2250738585072014E-308, 1.7976931348623157E308, 123456789012345680.0, 0.30000000000000004, 1E22, 1E23, Double.NaN, Double.NEGATIVE_INFINITY})
            System.out.println("double\t" + x);
    }

    static final Map<String, String> TYPES = Map.of("BOOLEAN", "Boolean", "STRING", "Text", "INT", "Int", "SHORT", "Short", "LONG", "Long",
        "DOUBLE", "Double", "LIST", "List", "CLASS", "Class", "PASSWORD", "Password");

    static String title(Object x) { return x.toString().charAt(0) + x.toString().substring(1).toLowerCase(Locale.ROOT); }

    static String words(Collection<?> all) { return quoted(String.join(", ", all.stream().map(Object::toString).toList())); }

    static String rule(ConfigDef.Validator v) throws Exception {
        if (v instanceof ConfigDef.Range) {
            Number min = (Number) read(v, "min"), max = (Number) read(v, "max");
            return max == null ? "AtLeast(" + min.doubleValue() + ")" : "Between(" + min.doubleValue() + ", " + max.doubleValue() + ")";
        }
        if (v instanceof ConfigDef.ValidString) return "OneOf(" + words((Collection<?>) read(v, "validStrings")) + ")";
        if (v instanceof ConfigDef.CaseInsensitiveValidString) return "OneOfAnyCase(" + words((Collection<?>) read(v, "validStrings")) + ")";
        if (v instanceof ConfigDef.NonEmptyString) return "NonEmpty";
        if (v instanceof ConfigDef.ValidList) {
            if (!v.toString().isEmpty()) throw new IllegalStateException("a list with fixed values: " + v);
            return (boolean) read(v, "isEmptyAllowed") ? "Items" : "NonEmptyItems";
        }
        if (v instanceof ConfigDef.LambdaValidator) return "GzipLevel";
        return switch (v.getClass().getName().replaceAll(".*[.]", "")) {
            case "AutoOffsetResetStrategy$Validator" -> "OffsetReset";
            case "ShareAcknowledgementMode$Validator" -> "ShareAcknowledgementMode";
            case "ShareAcquireMode$Validator" -> "ShareAcquireMode";
            default -> throw new IllegalStateException("unknown validator " + v.getClass());
        };
    }

    /** What the client itself brings for each config that names a class. */
    static Map<String, List<String>> ownClasses() throws Exception {
        Map<String, String> interfaces = new LinkedHashMap<>();
        interfaces.put("key.serializer", "common.serialization.Serializer");
        interfaces.put("value.serializer", "common.serialization.Serializer");
        interfaces.put("key.deserializer", "common.serialization.Deserializer");
        interfaces.put("value.deserializer", "common.serialization.Deserializer");
        interfaces.put("partitioner.class", "clients.producer.Partitioner");
        interfaces.put("partition.assignment.strategy", "clients.consumer.ConsumerPartitionAssignor");
        interfaces.put("metric.reporters", "common.metrics.MetricsReporter");
        interfaces.put("sasl.client.callback.handler.class", "common.security.auth.AuthenticateCallbackHandler");
        interfaces.put("sasl.login.callback.handler.class", "common.security.auth.AuthenticateCallbackHandler");
        interfaces.put("sasl.login.class", "common.security.auth.Login");
        interfaces.put("sasl.oauthbearer.jwt.retriever.class", "common.security.oauthbearer.JwtRetriever");
        interfaces.put("sasl.oauthbearer.jwt.validator.class", "common.security.oauthbearer.JwtValidator");
        interfaces.put("ssl.engine.factory.class", "common.security.auth.SslEngineFactory");
        Map<String, List<String>> all = new LinkedHashMap<>();
        String jar = KafkaException.class.getProtectionDomain().getCodeSource().getLocation().getPath();
        List<Class<?>> made = new ArrayList<>();
        try (JarFile file = new JarFile(jar)) {
            for (var entry : Collections.list(file.entries())) {
                String name = entry.getName();
                if (!name.matches("org/apache/kafka/(clients|common)/.*\\.class")) continue;
                try {
                    Class<?> one = Class.forName(name.replace(".class", "").replace('/', '.'), false, Tables.class.getClassLoader());
                    if (Modifier.isPublic(one.getModifiers()) && !Modifier.isAbstract(one.getModifiers())) made.add(one);
                } catch (NoClassDefFoundError e) {
                    continue; // Needs a library that is not here.
                }
            }
        }
        for (var one : interfaces.entrySet()) {
            Class<?> type = Class.forName("org.apache.kafka." + one.getValue());
            List<String> names = new ArrayList<>();
            for (Class<?> c : made) {
                if (!type.isAssignableFrom(c)) continue;
                boolean plain;
                try {
                    plain = Arrays.stream(c.getConstructors()).anyMatch(x -> x.getParameterCount() == 0);
                } catch (NoClassDefFoundError e) {
                    plain = true; // The validators have a second constructor that takes a type of jose4j.
                }
                if (plain) names.add(c.getName());
            }
            Collections.sort(names);
            all.put(one.getKey(), names);
        }
        return all;
    }

    static void configsBlood() throws Exception {
        StringBuilder out = new StringBuilder("""
            // Derived from Apache Kafka 4.4.0 (Apache License 2.0). Printed by java/Tables.java; do not edit.
            namespace kafka.config
            """);
        for (var client : definitions().entrySet()) {
            var keys = client.getValue().configKeys().values();
            out.append("\npub const ").append(client.getKey().toUpperCase(Locale.ROOT)).append(": [Definition; ").append(keys.size()).append("] = [\n");
            for (ConfigDef.ConfigKey key : keys) {
                out.append("    Definition { name: ").append(quoted(key.name)).append(", kind: .").append(TYPES.get(key.type.name()));
                if (!key.hasDefault()) out.append(", required: true");
                else if (key.defaultValue != null) out.append(", default: .Some(").append(quoted(defaultText(key))).append(")");
                if (key.validator != null) out.append(", rule: .").append(rule(key.validator));
                out.append(", importance: .").append(title(key.importance));
                if (key.internalConfig) out.append(", internal: true");
                out.append(" },\n");
            }
            out.append("]\n");
        }
        out.append("\n/// Whether Kafka itself brings `class` for this config.\npub fn is_own_class(config: str, class: str) -> bool {\n    match config {\n");
        Map<String, List<String>> byClasses = new LinkedHashMap<>();
        for (var one : ownClasses().entrySet()) byClasses.computeIfAbsent(String.join(" | ", one.getValue().stream().map(Tables::quoted).toList()), x -> new ArrayList<>()).add(quoted(one.getKey()));
        for (var one : byClasses.entrySet())
            out.append("        ").append(String.join(" | ", one.getValue())).append(" => match class { ").append(one.getKey()).append(" => true, _ => false }\n");
        out.append("        _ => false\n    }\n}\n");
        System.out.print(out);
    }
}
