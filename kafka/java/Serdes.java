import java.nio.ByteBuffer;
import java.util.*;
import org.apache.kafka.common.header.internals.RecordHeaders;
import org.apache.kafka.common.serialization.*;

/** Prints what the serializers of Kafka's Java client write, and what its deserializers make of good and bad bytes. */
public class Serdes {
    static final HexFormat HEX = HexFormat.of();
    static final Random random = new Random(7);

    static String hex(byte[] b) { return b == null ? "null" : "x" + HEX.formatHex(b); }

    static String show(Object o) {
        if (o == null) return "null";
        if (o instanceof Float f) return Integer.toUnsignedString(Float.floatToRawIntBits(f));
        if (o instanceof Double d) return Long.toUnsignedString(Double.doubleToRawLongBits(d));
        if (o instanceof String s) return hex(s.getBytes(java.nio.charset.StandardCharsets.UTF_8));
        if (o instanceof byte[] b) return hex(b);
        if (o instanceof List<?> l) { StringJoiner j = new StringJoiner(",", "[", "]"); for (Object x : l) j.add(show(x)); return j.toString(); }
        return o.toString();
    }

    static <T> void read(String type, Deserializer<T> d, Serializer<T> s, byte[] in) {
        String got;
        String back = "";
        try {
            T value = d.deserialize("t", new RecordHeaders(), in == null ? null : ByteBuffer.wrap(in));
            got = show(value);
            back = hex(s.serialize("t", value));
        } catch (Exception e) {
            got = "error " + e.getClass().getSimpleName() + " " + e.getMessage();
        }
        System.out.println(type + "\t" + hex(in) + "\t" + got + "\t" + back);
    }

    static byte[] bytes(int n) { byte[] b = new byte[n]; random.nextBytes(b); return b; }

    static <T> void all(String type, Deserializer<T> d, Serializer<T> s, int size) {
        read(type, d, s, null);
        for (int n = 0; n < 10; n++) read(type, d, s, bytes(n));
        for (int i = 0; i < 40; i++) read(type, d, s, bytes(size));
    }

    static <T> void lists(String type, Deserializer<T> d, Serializer<T> s, List<List<T>> samples) {
        Deserializer<List<T>> ld = new ListDeserializer<>(ArrayList.class, d);
        Serializer<List<T>> ls = new ListSerializer<>(s);
        read(type, ld, ls, null);
        for (List<T> sample : samples) {
            byte[] good = ls.serialize("t", sample);
            read(type, ld, ls, good);
            for (int cut = 0; cut < good.length; cut += 1 + good.length / 12) read(type, ld, ls, Arrays.copyOf(good, cut));
            for (int i = 0; i < Math.min(good.length, 14); i++)
                for (byte x : new byte[] {0, 1, 2, 7, 127, -1}) { byte[] bad = good.clone(); bad[i] = x; read(type, ld, ls, bad); }
        }
    }

    public static void main(String[] args) {
        all("short", new ShortDeserializer(), new ShortSerializer(), 2);
        all("int", new IntegerDeserializer(), new IntegerSerializer(), 4);
        all("long", new LongDeserializer(), new LongSerializer(), 8);
        all("float", new FloatDeserializer(), new FloatSerializer(), 4);
        all("double", new DoubleDeserializer(), new DoubleSerializer(), 8);
        all("bytes", new ByteArrayDeserializer(), new ByteArraySerializer(), 12);
        all("void", new VoidDeserializer(), new VoidSerializer(), 1);
        for (byte b : new byte[] {0, 1, 2, -1}) read("bool", new BooleanDeserializer(), new BooleanSerializer(), new byte[] {b});
        all("bool", new BooleanDeserializer(), new BooleanSerializer(), 1);
        all("str", new StringDeserializer(), new StringSerializer(), 20);
        byte[] odd = {(byte) 0xe2, (byte) 0x82, (byte) 0xac, (byte) 0xf0, (byte) 0x9f, (byte) 0x98, (byte) 0x80, (byte) 0xc0, (byte) 0x80, (byte) 0xed, (byte) 0xa0, (byte) 0x80, 0x41, (byte) 0xf4, (byte) 0x90, (byte) 0x80, (byte) 0xe0, (byte) 0xf0, (byte) 0xc3, (byte) 0xf8, (byte) 0xbf};
        for (int i = 0; i < 3000; i++) {
            byte[] b = new byte[random.nextInt(9)];
            for (int k = 0; k < b.length; k++) b[k] = odd[random.nextInt(odd.length)];
            read("str", new StringDeserializer(), new StringSerializer(), b);
        }
        for (String s : new String[] {"", "-", "----", "1-1-1-1-1", "+1-1-1-1-1", "1-+1-1-1-+f", "123456789-1-1-1-1", "1-12345-1-1-1", "1-2-3-4-5-6", "1-2-3-4",
                "00000000-0000-0000-0000-000000000000", "ABCDEF01-2345-6789-abcd-ef0123456789", "abcdef01-2345-6789-abcd-ef012345678g", "abcdef01-2345-6789-abcd-ef01234567890",
                "abcdef0-12345-6789-abcd-ef0123456789", "1-1-1-1-7fffffffffffffff", "1-1-1-1-8000000000000000", "1--1-1-1", " 1-1-1-1-1", "0000000000001-1-1-1-1"})
            read("uuid", new UUIDDeserializer(), new UUIDSerializer(), s.getBytes());
        lists("ints", new IntegerDeserializer(), new IntegerSerializer(), List.of(List.of(), List.of(1, -2, 3), Arrays.asList(null, 5, null)));
        lists("longs", new LongDeserializer(), new LongSerializer(), List.of(List.of(1L), Arrays.asList(null, Long.MIN_VALUE)));
        lists("strs", new StringDeserializer(), new StringSerializer(), List.of(List.of(), List.of("a", "", "béta"), Arrays.asList(null, "x", null)));
        lists("bools", new BooleanDeserializer(), new BooleanSerializer(), List.of(Arrays.asList(true, null, false)));
    }
}
