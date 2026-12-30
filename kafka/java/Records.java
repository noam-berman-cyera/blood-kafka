import java.io.*;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.*;
import org.apache.kafka.common.compress.*;
import org.apache.kafka.common.header.Header;
import org.apache.kafka.common.header.internals.RecordHeader;
import org.apache.kafka.common.record.TimestampType;
import org.apache.kafka.common.record.internal.*;

/**
 * `write` prints batches as the Java client makes them: `name hex what-Java-reads`.
 * `read` takes `name hex` lines and prints `name what-Java-reads`.
 */
public class Records {
    static final HexFormat HEX = HexFormat.of();

    public static void main(String[] args) throws Exception {
        if (args[0].equals("read")) {
            for (String line : (Iterable<String>) new BufferedReader(new InputStreamReader(System.in)).lines()::iterator) {
                String[] parts = line.split(" ");
                System.out.println(parts[0] + " " + shown(ByteBuffer.wrap(HEX.parseHex(parts[1]))));
            }
            return;
        }
        Map<String, Compression> codecs = new LinkedHashMap<>();
        codecs.put("none", Compression.NONE);
        codecs.put("gzip", Compression.gzip().build());
        codecs.put("snappy", Compression.snappy().build());
        codecs.put("lz4", Compression.lz4().build());
        codecs.put("zstd", Compression.zstd().build());
        Random dice = new Random(44);
        for (byte magic = 0; magic <= 2; magic++) {
            for (var codec : codecs.entrySet()) {
                if (magic < 2 && codec.getKey().equals("zstd")) continue;
                for (int kind = 0; kind < 5; kind++) {
                    ByteBuffer out = ByteBuffer.allocate(1 << 20);
                    // Two batches after each other, then the start of a third.
                    for (int b = 0; b < 2; b++) batch(out, magic, codec.getValue(), kind, 1000L * b, dice);
                    if (kind == 1) out.put(new byte[] {0, 0, 0, 0, 0, 0, 0, 9, 0, 0});
                    out.flip();
                    byte[] made = new byte[out.remaining()];
                    out.get(made);
                    System.out.println("v" + magic + "-" + codec.getKey() + "-" + kind + " " + HEX.formatHex(made) + " " + shown(ByteBuffer.wrap(made)));
                }
            }
        }
        ByteBuffer out = ByteBuffer.allocate(4096);
        for (ControlRecordType type : List.of(ControlRecordType.COMMIT, ControlRecordType.ABORT)) {
            ByteBuffer one = MemoryRecords.withEndTransactionMarker(70 + type.type(), 1700000000000L, 3, 4242L, (short) 7, new EndTransactionMarker(type, 12)).buffer();
            out.put(one.duplicate());
        }
        out.flip();
        byte[] made = new byte[out.remaining()];
        out.get(made);
        System.out.println("v2-control-0 " + HEX.formatHex(made) + " " + shown(ByteBuffer.wrap(made)));
    }

    static void batch(ByteBuffer out, byte magic, Compression codec, int kind, long base, Random dice) {
        boolean idempotent = magic == 2 && kind >= 2;
        TimestampType stamp = magic > 0 && kind == 3 ? TimestampType.LOG_APPEND_TIME : TimestampType.CREATE_TIME;
        MemoryRecordsBuilder builder = new MemoryRecordsBuilder(new org.apache.kafka.common.utils.internals.ByteBufferOutputStream(out), magic, codec, stamp, base,
            1700000009999L, idempotent ? 9_000_000_001L : -1, (short) (idempotent ? 5 : -1),
            idempotent ? (kind == 4 ? Integer.MAX_VALUE - 2 : 17) : -1, idempotent && kind == 4, false, kind == 2 ? 8 : -1, 1 << 20);
        int count = kind == 0 ? 1 : 12;
        for (int i = 0; i < count; i++) {
            byte[] key = i % 3 == 0 ? null : ("key-" + i).getBytes(StandardCharsets.UTF_8);
            byte[] value = i % 5 == 4 ? null : value(codec, kind, i, dice);
            Header[] headers = magic < 2 || i % 2 == 0 ? new Header[0]
                : new Header[] {new RecordHeader("trace", new byte[] {1, 2, (byte) i}), new RecordHeader("h\u00e9", null), new RecordHeader("", new byte[0])};
            // Times go back and forth, so deltas are negative too.
            builder.append(magic == 0 ? -1 : 1700000000000L + (i % 4) * 1000L - i * 300L, key, value, headers);
        }
        builder.close();
    }

    static byte[] value(Compression codec, int kind, int i, Random dice) {
        if (kind == 3 && i < 2 && codec.type() != CompressionType.NONE) {
            // Larger than one block of every codec, half of it hard to compress.
            byte[] big = new byte[70_000];
            Arrays.fill(big, (byte) 'z');
            byte[] noise = new byte[1000];
            dice.nextBytes(noise);
            System.arraycopy(noise, 0, big, 30_000, 1000);
            return big;
        }
        if (i == 0) return new byte[0];
        return "the value of record ".repeat(i).getBytes(StandardCharsets.UTF_8);
    }

    static String text(ByteBuffer b) {
        if (b == null) return "-";
        byte[] x = new byte[b.remaining()];
        b.duplicate().get(x);
        return x.length > 200 ? "crc" + new Object() { long of() { var c = new java.util.zip.CRC32C(); c.update(x); return c.getValue(); } }.of() + "/" + x.length : "x" + HEX.formatHex(x);
    }

    static String shown(ByteBuffer raw) {
        StringBuilder s = new StringBuilder();
        for (MutableRecordBatch b : MemoryRecords.readableRecords(raw).batches()) {
            b.ensureValid();
            s.append("batch,").append(b.baseOffset()).append(',').append(b.lastOffset()).append(',').append(b.magic()).append(',').append(b.compressionType().name)
                .append(',').append(b.timestampType().name).append(',').append(b.maxTimestamp()).append(',').append(b.producerId()).append(',').append(b.producerEpoch())
                .append(',').append(b.baseSequence()).append(',').append(b.isTransactional()).append(',').append(b.isControlBatch()).append(',').append(b.partitionLeaderEpoch()).append(';');
            for (org.apache.kafka.common.record.internal.Record r : b) {
                s.append(r.offset()).append(',').append(r.timestamp()).append(',').append(r.sequence()).append(',').append(text(r.key())).append(',').append(text(r.value()));
                for (Header h : r.headers()) s.append(',').append(text(ByteBuffer.wrap(h.key().getBytes(StandardCharsets.UTF_8)))).append('=').append(text(h.value() == null ? null : ByteBuffer.wrap(h.value())));
                s.append(';');
            }
        }
        return s.toString();
    }
}
