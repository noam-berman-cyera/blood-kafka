import java.io.*;
import java.nio.ByteBuffer;
import java.time.*;
import java.util.*;
import java.util.concurrent.*;
import java.util.function.*;
import java.util.regex.Pattern;
import java.util.stream.*;
import org.apache.kafka.clients.admin.*;
import org.apache.kafka.clients.consumer.*;
import org.apache.kafka.clients.producer.*;
import org.apache.kafka.common.*;
import org.apache.kafka.common.header.internals.RecordHeader;
import org.apache.kafka.common.serialization.*;

/** Does what a script says with the real consumer and prints what a user sees. `../compare/consumer.blood` does the same in Blood.
 *  Consume.java <broker> setup            makes the topics
 *  Consume.java <broker> <name> [k=v ..]  runs the script on standard input; $ in it stands for the name. */
public class Consume {
    static KafkaConsumer<byte[], byte[]> c;
    static final Map<String, String> on = new HashMap<>();
    static final PrintStream out = new PrintStream(new FileOutputStream(FileDescriptor.out), true);

    public static void main(String[] args) throws Exception {
        if (args[1].equals("setup")) { setup(args[0]); return; }
        String name = args[1];
        Map<String, Object> config = new HashMap<>();
        config.put("bootstrap.servers", args[0]);
        for (int i = 2; i < args.length; i++) config.put(args[i].split("=", 2)[0], args[i].split("=", 2)[1].replace("$", name));
        try {
            c = new KafkaConsumer<>(config, new ByteArrayDeserializer(), new ByteArrayDeserializer());
        } catch (Exception e) {
            out.println("start: " + show(e));
            return;
        }
        BufferedReader in = new BufferedReader(new InputStreamReader(System.in));
        for (String line; (line = in.readLine()) != null; ) {
            line = line.replace("$", name).strip();
            if (line.isEmpty() || line.startsWith("#")) continue;
            out.println("> " + line);
            String result;
            try { result = run(line.split(" ")); } catch (Exception e) { result = show(e); }
            if (!result.isEmpty()) out.println("  " + result);
        }
        System.exit(0);
    }

    static String show(Throwable e) {
        String text = e.getClass().getSimpleName() + ": " + (e.getMessage() == null ? "" : e.getMessage());
        if (e.getCause() != null && e.getCause() != e) text += " / " + e.getCause().getClass().getSimpleName() + ": " + (e.getCause().getMessage() == null ? "" : e.getCause().getMessage());
        return text.replaceAll("java\\.util\\.concurrent\\.|org\\.apache\\.kafka\\.common\\.errors\\.", "").replaceAll("member\\.?id [^ ]+", "member id X").replaceAll("[A-Za-z0-9_.-]+-[0-9a-f]{8}-[0-9a-f-]{27}", "ID");
    }

    static TopicPartition tp(String s) { int i = s.lastIndexOf(':'); return new TopicPartition(s.substring(0, i), Integer.parseInt(s.substring(i + 1))); }
    static List<TopicPartition> tps(String[] a, int from) { return Arrays.stream(a).skip(from).map(Consume::tp).toList(); }
    static String tpsShown(Collection<TopicPartition> all) { return all.stream().map(TopicPartition::toString).sorted().collect(Collectors.joining(" ", "[", "]")); }
    static String at(OffsetAndMetadata o) { return o == null ? "none" : o.offset() + "/" + o.leaderEpoch().map(String::valueOf).orElse("-") + "/" + o.metadata(); }
    static <T> String mapShown(Map<TopicPartition, T> m, Function<T, String> f) { return m == null ? "{}" : m.entrySet().stream().map(e -> e.getKey() + "=" + f.apply(e.getValue())).sorted().collect(Collectors.joining(" ", "{", "}")); }

    /** topic:partition=offset[/epoch[/metadata]] */
    static Map<TopicPartition, OffsetAndMetadata> offsets(String[] a, int from) {
        Map<TopicPartition, OffsetAndMetadata> all = new LinkedHashMap<>();
        for (int i = from; i < a.length; i++) {
            String[] parts = a[i].split("=", 2), o = parts[1].split("/", 3);
            all.put(tp(parts[0]), new OffsetAndMetadata(Long.parseLong(o[0]), o.length > 1 && !o[1].equals("-") ? Optional.of(Integer.parseInt(o[1])) : Optional.empty(), o.length > 2 ? o[2] : ""));
        }
        return all;
    }

    static final ConsumerRebalanceListener listener = new ConsumerRebalanceListener() {
        void told(String what, Collection<TopicPartition> partitions) {
            out.println("  * " + what + " " + (on.containsKey("counts") ? partitions.size() : tpsShown(partitions)));
            String todo = on.get(what);
            if (todo == null) return;
            String[] a = todo.split(" ");
            switch (a[0]) {
                case "fail" -> throw new IllegalStateException("from the callback");
                case "fail-kafka" -> throw new KafkaException("from the callback");
                case "commit" -> { c.commitSync(); out.println("  * committed inside"); }
                case "seek" -> { for (TopicPartition p : partitions) c.seek(p, Long.parseLong(a[1])); }
                case "position" -> { for (TopicPartition p : partitions) out.println("  * position " + p + " " + c.position(p)); }
                case "assignment" -> out.println("  * assignment " + tpsShown(c.assignment()));
                case "pause" -> c.pause(partitions);
            }
        }
        public void onPartitionsAssigned(Collection<TopicPartition> p) { told("assigned", p); }
        public void onPartitionsRevoked(Collection<TopicPartition> p) { told("revoked", p); }
        public void onPartitionsLost(Collection<TopicPartition> p) { told("lost", p); }
    };

    static String record(ConsumerRecord<byte[], byte[]> r) {
        return "  " + r.topic() + ":" + r.partition() + "@" + r.offset() + " " + (r.key() == null ? "null" : new String(r.key())) + "=" + (r.value() == null ? "null" : new String(r.value()))
            + " epoch " + r.leaderEpoch().map(String::valueOf).orElse("-") + " sizes " + r.serializedKeySize() + "," + r.serializedValueSize() + " " + r.timestampType()
            + Arrays.stream(r.headers().toArray()).map(h -> " " + h.key() + "=" + (h.value() == null ? "null" : new String(h.value()))).collect(Collectors.joining());
    }

    static final List<ConsumerRecord<byte[], byte[]>> kept = new ArrayList<>();
    static final Map<TopicPartition, OffsetAndMetadata> keptNext = new HashMap<>();

    /** The records of a poll that was made for the group stay for the next `read`. */
    static void pollForGroup() {
        ConsumerRecords<byte[], byte[]> some = c.poll(Duration.ofMillis(50));
        some.forEach(kept::add);
        keptNext.putAll(some.nextOffsets());
    }

    static String gather(int wanted, long wait, boolean isQuiet) {
        List<ConsumerRecord<byte[], byte[]>> got = new ArrayList<>(kept);
        Map<TopicPartition, OffsetAndMetadata> next = new HashMap<>(keptNext);
        kept.clear();
        keptNext.clear();
        long until = System.currentTimeMillis() + wait;
        while (got.size() < wanted && System.currentTimeMillis() < until) {
            ConsumerRecords<byte[], byte[]> some = c.poll(Duration.ofMillis(100));
            some.forEach(got::add);
            next.putAll(some.nextOffsets());
        }
        got.sort(Comparator.comparing((ConsumerRecord<byte[], byte[]> r) -> r.topic()).thenComparing(r -> r.partition()).thenComparing(r -> r.offset()));
        if (!isQuiet) got.forEach(r -> out.println(record(r)));
        return got.size() + " records, next " + mapShown(next, Consume::at);
    }

    static String run(String[] a) throws Exception {
        switch (a[0]) {
            case "on": on.put(a[1], String.join(" ", Arrays.copyOfRange(a, 2, a.length))); return "";
            case "off": on.clear(); return "";
            case "sleep": Thread.sleep(Long.parseLong(a[1])); return "";
            case "subscribe": c.subscribe(Arrays.asList(a).subList(1, a.length), listener); return "";
            case "subscribe-quietly": c.subscribe(Arrays.asList(a).subList(1, a.length)); return "";
            case "match": c.subscribe(Pattern.compile(a[1]), listener); return "";
            case "re2j": c.subscribe(new SubscriptionPattern(a[1]), listener); return "";
            case "unsubscribe": c.unsubscribe(); return "";
            case "assign": c.assign(tps(a, 1)); return "";
            // Polls until the number of records is there, or the time in ms is over.
            case "read": return gather(Integer.parseInt(a[1]), a.length > 2 ? Long.parseLong(a[2]) : 15000, false);
            case "count": return gather(Integer.parseInt(a[1]), a.length > 2 ? Long.parseLong(a[2]) : 15000, true);
            // One poll that waits until there is something.
            case "poll": { ConsumerRecords<byte[], byte[]> r = c.poll(Duration.ofMillis(Long.parseLong(a[1]))); r.forEach(x -> out.println(record(x))); return r.count() + " records"; }
            // Polls until this many partitions are assigned, or for the time.
            case "join": {
                long until = System.currentTimeMillis() + 20000;
                while (c.assignment().size() != Integer.parseInt(a[1]) && System.currentTimeMillis() < until) pollForGroup();
                return tpsShown(c.assignment());
            }
            case "spin": { long until = System.currentTimeMillis() + Long.parseLong(a[1]); while (System.currentTimeMillis() < until) pollForGroup(); return ""; }
            case "sleep-until": Thread.sleep(Math.max(0, Long.parseLong(a[1]) - System.currentTimeMillis())); return "";
            case "spin-until": while (System.currentTimeMillis() < Long.parseLong(a[1])) pollForGroup(); return on.containsKey("counts") ? "" + c.assignment().size() : tpsShown(c.assignment());
            case "commit": if (a.length == 1) c.commitSync(); else c.commitSync(offsets(a, 1)); return "done";
            case "commit-within": c.commitSync(Duration.ofMillis(Long.parseLong(a[1]))); return "done";
            case "commit-async": {
                OffsetCommitCallback told = (o, e) -> out.println("  * commit ended " + mapShown(o, Consume::at) + (e == null ? "" : " " + show(e)));
                if (a.length == 1) c.commitAsync(told); else c.commitAsync(offsets(a, 1), told);
                return "";
            }
            case "committed": return mapShown(c.committed(new HashSet<>(tps(a, 1))), Consume::at);
            case "position": return "" + c.position(tp(a[1]));
            case "position-within": return "" + c.position(tp(a[2]), Duration.ofMillis(Long.parseLong(a[1])));
            case "seek": c.seek(tp(a[1]), Long.parseLong(a[2])); return "";
            case "seek-epoch": c.seek(tp(a[1]), new OffsetAndMetadata(Long.parseLong(a[2]), Optional.of(Integer.parseInt(a[3])), "")); return "";
            case "seek-begin": c.seekToBeginning(tps(a, 1)); return "";
            case "seek-end": c.seekToEnd(tps(a, 1)); return "";
            case "pause": c.pause(tps(a, 1)); return "";
            case "resume": c.resume(tps(a, 1)); return "";
            case "paused": return tpsShown(c.paused());
            case "assignment": return tpsShown(c.assignment());
            case "subscription": return new TreeSet<>(c.subscription()).toString();
            case "begin": return mapShown(c.beginningOffsets(tps(a, 1)), String::valueOf);
            case "end": return mapShown(c.endOffsets(tps(a, 1)), String::valueOf);
            case "times": {
                Map<TopicPartition, Long> times = new HashMap<>();
                for (int i = 1; i < a.length; i++) times.put(tp(a[i].split("=")[0]), Long.parseLong(a[i].split("=")[1]));
                return mapShown(c.offsetsForTimes(times), o -> o == null ? "none" : o.offset() + "/" + o.timestamp() + "/" + o.leaderEpoch().map(String::valueOf).orElse("-"));
            }
            case "lag": { OptionalLong lag = c.currentLag(tp(a[1])); return lag.isPresent() ? "" + lag.getAsLong() : "none"; }
            case "partitions": { List<PartitionInfo> all = new ArrayList<>(c.partitionsFor(a[1])); all.sort(Comparator.comparing(PartitionInfo::partition)); return all.stream().map(Consume::info).collect(Collectors.joining(" ")); }
            case "topics": { TreeMap<String, List<PartitionInfo>> all = new TreeMap<>(c.listTopics()); all.keySet().removeIf(t -> !t.startsWith(a[1])); return all.entrySet().stream().map(e -> e.getKey() + ":" + e.getValue().size()).collect(Collectors.joining(" ")); }
            case "group": { ConsumerGroupMetadata g = c.groupMetadata(); return g.groupId() + " " + g.generationId() + " " + (g.memberId().isEmpty() ? "no member" : "member") + " " + g.groupInstanceId().orElse("-"); }
            case "enforce": c.enforceRebalance(); return "";
            case "wakeup-during": {
                Thread t = new Thread(() -> { try { Thread.sleep(Long.parseLong(a[1])); } catch (InterruptedException e) { } c.wakeup(); });
                t.start();
                try { return run(Arrays.copyOfRange(a, 2, a.length)); } finally { t.join(); }
            }
            case "close": c.close(); return "done";
            case "close-as": c.close(CloseOptions.groupMembershipOperation(a[1].equals("leave") ? CloseOptions.GroupMembershipOperation.LEAVE_GROUP : CloseOptions.GroupMembershipOperation.REMAIN_IN_GROUP)); return "done";
            default: return "unknown command";
        }
    }

    static String info(PartitionInfo p) { return p.partition() + "/" + p.leader().id() + "/" + p.replicas().length + "/" + p.inSyncReplicas().length + "/" + p.offlineReplicas().length; }

    static void setup(String broker) throws Exception {
        try (Admin admin = Admin.create(Map.of("bootstrap.servers", broker))) {
            admin.createTopics(List.of(new NewTopic("one", 1, (short) 1), new NewTopic("three", 3, (short) 1), new NewTopic("more", 2, (short) 1), new NewTopic("empty", 1, (short) 1), new NewTopic("txn", 1, (short) 1),
                new NewTopic("cut", 1, (short) 1), new NewTopic("stamped", 1, (short) 1).configs(Map.of("message.timestamp.type", "LogAppendTime")), new NewTopic("big", 1, (short) 1), new NewTopic("open", 1, (short) 1))).all().get();
            Map<String, Object> config = Map.of("bootstrap.servers", broker);
            try (KafkaProducer<String, String> p = new KafkaProducer<>(config, new StringSerializer(), new StringSerializer())) {
                for (int i = 0; i < 10; i++) p.send(new ProducerRecord<>("one", 0, "k" + i, "v" + i)).get();
                for (int i = 0; i < 30; i++) p.send(new ProducerRecord<>("three", i % 3, "k" + i, "v" + i)).get();
                for (int i = 0; i < 6; i++) p.send(new ProducerRecord<>("more", i % 2, "m" + i, "w" + i)).get();
                p.send(new ProducerRecord<>("stamped", 0, null, "no key")).get();
                p.send(new ProducerRecord<>("stamped", 0, (Long) null, "no value", null, List.of(new RecordHeader("h", "x".getBytes()), new RecordHeader("nothing", (byte[]) null)))).get();
                for (int i = 0; i < 2000; i++) p.send(new ProducerRecord<>("big", 0, "k" + i, "x".repeat(1000)));
                for (int i = 0; i < 10; i++) p.send(new ProducerRecord<>("cut", 0, "k" + i, "v" + i)).get();
                p.flush();
            }
            admin.deleteRecords(Map.of(new TopicPartition("cut", 0), RecordsToDelete.beforeOffset(4))).all().get();
            for (String codec : List.of("none", "gzip", "lz4")) {
                Map<String, Object> with = new HashMap<>(config);
                with.put("transactional.id", "t-" + codec);
                with.put("compression.type", codec);
                try (KafkaProducer<String, String> p = new KafkaProducer<>(with, new StringSerializer(), new StringSerializer())) {
                    p.initTransactions();
                    for (int round = 0; round < 4; round++) {
                        p.beginTransaction();
                        for (int i = 0; i < 3; i++) p.send(new ProducerRecord<>("txn", 0, codec + round, (round % 2 == 0 ? "kept" : "aborted") + i));
                        p.flush();
                        if (round % 2 == 0) p.commitTransaction(); else p.abortTransaction();
                    }
                }
            }
            // One transaction stays open behind some plain records, with an aborted one between.
            Map<String, Object> with = new HashMap<>(config);
            try (KafkaProducer<String, String> p = new KafkaProducer<>(config, new StringSerializer(), new StringSerializer())) { for (int i = 0; i < 3; i++) p.send(new ProducerRecord<>("open", 0, "k", "plain" + i)).get(); }
            with.put("transactional.id", "t-open");
            with.put("transaction.timeout.ms", 900000);
            KafkaProducer<String, String> p = new KafkaProducer<>(with, new StringSerializer(), new StringSerializer());
            p.initTransactions();
            p.beginTransaction();
            p.send(new ProducerRecord<>("open", 0, "k", "aborted")).get();
            p.abortTransaction();
            p.beginTransaction();
            p.send(new ProducerRecord<>("open", 0, "k", "still open")).get();
            System.out.println("ready");
            // Without close(), which would end the transaction.
            Runtime.getRuntime().halt(0);
        }
    }
}
