import java.io.*;
import java.lang.reflect.Field;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.nio.file.*;
import java.util.*;
import org.apache.kafka.common.protocol.*;
import org.apache.kafka.common.protocol.types.*;

/** Prints random valid messages as the Java client writes them: `name version hex`, for every version of every message. */
public class Messages {
    static Random dice;

    public static void main(String[] args) throws Exception {
        int samples = Integer.parseInt(args[1]);
        try (DirectoryStream<Path> files = Files.newDirectoryStream(Path.of(args[0]), "*.json"); PrintStream out = new PrintStream(new BufferedOutputStream(System.out))) {
            List<String> names = new ArrayList<>();
            for (Path p : files) names.add(p.getFileName().toString().replace(".json", ""));
            Collections.sort(names);
            for (String name : names) {
                boolean api = (name.endsWith("Request") || name.endsWith("Response"));
                Class<?> type = Class.forName("org.apache.kafka.common.message." + name + (api || name.endsWith("Header") ? "Data" : ""));
                Schema[] schemas = (Schema[]) type.getField("SCHEMAS").get(null);
                for (int version = 0; version < schemas.length; version++) {
                    if (schemas[version] == null) continue;
                    dice = new Random(name.hashCode() * 31L + version);
                    for (int i = 0; i < samples; i++) {
                        ByteArrayOutputStream made = new ByteArrayOutputStream();
                        write(new DataOutputStream(made), schemas[version], 0);
                        Message message = (Message) type.getConstructor().newInstance();
                        ByteBuffer in = ByteBuffer.wrap(made.toByteArray());
                        message.read(new ByteBufferAccessor(in), (short) version);
                        if (in.hasRemaining()) throw new IllegalStateException(name + " v" + version + " left bytes");
                        ObjectSerializationCache cache = new ObjectSerializationCache();
                        ByteBuffer again = ByteBuffer.allocate(message.size(cache, (short) version));
                        message.write(new ByteBufferAccessor(again), cache, (short) version);
                        out.println(name + " " + version + " " + HexFormat.of().formatHex(made.toByteArray()) + " " + HexFormat.of().formatHex(again.array()));
                    }
                }
            }
        }
    }

    static void uvarint(DataOutputStream out, int n) throws IOException {
        while ((n & ~0x7f) != 0) { out.writeByte((n & 0x7f) | 0x80); n >>>= 7; }
        out.writeByte(n);
    }

    static byte[] text() {
        String[] words = {"", "a", "topic-1", "h\u00e9llo", "\u65e5\u672c", "x".repeat(130)};
        return words[dice.nextInt(words.length)].getBytes(StandardCharsets.UTF_8);
    }

    static byte[] data() { byte[] b = new byte[dice.nextInt(20)]; dice.nextBytes(b); return b; }

    static long number() { return switch (dice.nextInt(5)) { case 0 -> 0; case 1 -> -1; case 2 -> 1; default -> dice.nextLong(); }; }

    static void write(DataOutputStream out, Type type, int depth) throws Exception {
        if (type instanceof NullableSchema) {
            boolean none = dice.nextInt(3) == 0;
            out.writeByte(none ? -1 : 1);
            if (none) return;
        }
        if (type instanceof Schema schema) {
            for (BoundField f : schema.fields()) write(out, f.def.type, depth);
            return;
        }
        if (type instanceof TaggedFields) {
            Field f = TaggedFields.class.getDeclaredField("fields");
            f.setAccessible(true);
            Map<?, ?> known = (Map<?, ?>) f.get(type);
            Map<Integer, byte[]> chosen = new TreeMap<>();
            for (Map.Entry<?, ?> e : known.entrySet()) {
                if (dice.nextBoolean()) continue;
                ByteArrayOutputStream one = new ByteArrayOutputStream();
                write(new DataOutputStream(one), ((org.apache.kafka.common.protocol.types.Field) e.getValue()).type, depth + 1);
                chosen.put((Integer) e.getKey(), one.toByteArray());
            }
            if (dice.nextInt(4) == 0) chosen.put(200 + dice.nextInt(100), data());
            uvarint(out, chosen.size());
            for (Map.Entry<Integer, byte[]> e : chosen.entrySet()) {
                uvarint(out, e.getKey());
                uvarint(out, e.getValue().length);
                out.write(e.getValue());
            }
            return;
        }
        if (type.arrayElementType().isPresent()) {
            boolean compact = type instanceof CompactArrayOf;
            int n = type.isNullable() && dice.nextInt(4) == 0 ? -1 : dice.nextInt(depth > 1 ? 2 : 3);
            if (compact) uvarint(out, n + 1); else out.writeInt(n);
            for (int i = 0; i < n; i++) write(out, type.arrayElementType().get(), depth + 1);
            return;
        }
        String name = type.toString();
        boolean compact = name.startsWith("COMPACT_");
        boolean none = type.isNullable() && dice.nextInt(4) == 0;
        switch (name.replace("COMPACT_", "").replace("NULLABLE_", "")) {
            case "BOOLEAN" -> out.writeByte(dice.nextInt(2));
            case "INT8" -> out.writeByte((int) number());
            case "INT16", "UINT16" -> out.writeShort((int) number());
            case "INT32", "UINT32" -> out.writeInt((int) number());
            case "INT64" -> out.writeLong(number());
            case "FLOAT64" -> out.writeDouble(dice.nextDouble());
            case "UUID" -> { out.writeLong(number()); out.writeLong(number()); }
            case "STRING" -> {
                byte[] b = text();
                if (compact) uvarint(out, none ? 0 : b.length + 1); else out.writeShort(none ? -1 : b.length);
                if (!none) out.write(b);
            }
            case "BYTES", "RECORDS" -> {
                byte[] b = data();
                if (compact) uvarint(out, none ? 0 : b.length + 1); else out.writeInt(none ? -1 : b.length);
                if (!none) out.write(b);
            }
            default -> throw new IllegalStateException("unknown type " + name);
        }
    }
}
