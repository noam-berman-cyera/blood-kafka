import java.lang.reflect.Constructor;
import java.lang.reflect.Field;
import java.lang.reflect.Method;
import java.nio.ByteBuffer;
import java.util.*;
import java.util.zip.CRC32;
import org.apache.kafka.clients.MetadataSnapshot;
import org.apache.kafka.clients.consumer.*;
import org.apache.kafka.clients.consumer.ConsumerPartitionAssignor.*;
import org.apache.kafka.clients.consumer.internals.*;
import org.apache.kafka.clients.producer.RoundRobinPartitioner;
import org.apache.kafka.clients.producer.internals.*;
import org.apache.kafka.common.*;
import org.apache.kafka.common.compress.Compression;
import org.apache.kafka.common.metrics.Metrics;
import org.apache.kafka.common.utils.internals.LogContext;
import org.apache.kafka.common.utils.Time;
import org.apache.kafka.common.utils.Utils;

/**
 * Random groups through the real assignors, and random records through the real partitioners.
 * Only the results are printed: `assign_tests.blood` and `partition_tests.blood` make the same
 * inputs again from the same `java.util.Random`, so every draw here has its twin there.
 *
 * groups: `crc result` for each rebalance and assignor. A word of the result is a member, then for each
 *   run of one topic its capital letter and the partitions; `crc` is over the bytes of all subscriptions and assignments.
 * bytes: subscriptions and assignments, whole and damaged, with what Java reads.
 * checks: the leader's check of cooperative assignments and the comparison of metadata.
 * maps: `crc` of the keys of a HashMap in its order, for keys of which many share a place.
 * records: hashes of keys, and the choices of both partitioners.
 */
public class Assign {
    static final HexFormat HEX = HexFormat.of();
    static final String SIGNS = "0123456789abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ";
    static Random dice;

    static int below(int n) { return dice.nextInt(n); }
    static boolean one(int n) { return below(n) == 0; }

    public static void main(String[] args) throws Exception {
        StringBuilder out = new StringBuilder();
        switch (args[0]) {
            case "groups" -> { for (int seed = 0; seed < Integer.parseInt(args[1]); seed++) story(seed, out); }
            case "bytes" -> bytes(Integer.parseInt(args[1]), out);
            case "checks" -> checks(Integer.parseInt(args[1]), out);
            case "maps" -> maps(Integer.parseInt(args[1]), out);
            case "records" -> records(Integer.parseInt(args[1]), out);
            default -> throw new IllegalArgumentException(args[0]);
        }
        System.out.print(out);
    }

    // ---- groups

    static class Topic {
        String name;
        /** The racks of the replicas of each partition; null for a broker without one. */
        List<List<String>> partitions = new ArrayList<>();
    }

    static class One {
        String id, instance, rack;
        List<String> topics;
        List<AbstractPartitionAssignor> assignors = assignors();
        List<List<TopicPartition>> held = new ArrayList<>(List.of(List.of(), List.of(), List.of(), List.of()));
        int[] generation = {-1, -1, -1, -1};
    }

    static List<AbstractPartitionAssignor> assignors() {
        return new ArrayList<>(List.of(new RangeAssignor(), new RoundRobinAssignor(), new StickyAssignor(), new CooperativeStickyAssignor()));
    }

    static final String[] PAIRS = {"Aa", "BB"};

    /** Names of these with the same length and number have the same hash. */
    static String colliding(int n) { return PAIRS[n & 1] + PAIRS[n >> 1 & 1] + PAIRS[n >> 2 & 1]; }

    static String topicName(int i) {
        switch (below(4)) {
            case 0: return "t" + i;
            case 1: return "orders." + SIGNS.charAt(10 + below(26)) + below(1000);
            case 2: return i < 8 ? colliding(i) : "topic-" + i;
            default: {
                StringBuilder name = new StringBuilder();
                for (int n = 1 + below(20); n > 0; n--) name.append(SIGNS.charAt(below(62)));
                return name.toString();
            }
        }
    }

    static final String[] STARTS = {"consumer-g-", "", "é", "漢字-", "😀", "～", "app_"};

    static class Story {
        List<Topic> topics = new ArrayList<>();
        List<One> members = new ArrayList<>();
        List<String> shared;
        boolean uniform = below(2) == 0, racks = below(5) < 2, aligned = below(2) == 0, statics = one(3), colliding = one(6);
        int rackCount = 1 + below(4), made = 0;
        String start = STARTS[below(STARTS.length)];

        List<String> replicas(int p) {
            List<String> made = new ArrayList<>();
            int count = 1 + below(3);
            for (int r = 0; r < count; r++) {
                int rack = aligned ? (p + r) % rackCount : below(rackCount);
                made.add(!racks || one(12) ? null : "r" + rack);
            }
            return made;
        }

        void resize(Topic t, int count) {
            while (t.partitions.size() > count) t.partitions.remove(t.partitions.size() - 1);
            while (t.partitions.size() < count) t.partitions.add(replicas(t.partitions.size()));
        }

        List<String> someTopics() {
            List<String> all = new ArrayList<>();
            for (Topic t : topics) if (below(3) > 0) all.add(t.name);
            if (all.isEmpty()) all.add(topics.get(below(topics.size())).name);
            shuffle(all);
            if (one(60)) all.add(all.get(0));
            return all;
        }

        void join() {
            One m = new One();
            int n = made++;
            m.id = colliding && n < 8 ? colliding(n) : start + n + "-" + below(1000000);
            m.instance = statics && below(3) > 0 ? "i" + below(100) + "-" + n : null;
            m.rack = racks && below(6) > 0 ? "r" + below(rackCount + (one(10) ? 1 : 0)) : null;
            m.topics = uniform ? shared : someTopics();
            members.add(m);
        }
    }

    static <T> void shuffle(List<T> list) { for (int i = list.size() - 1; i > 0; i--) Collections.swap(list, i, below(i + 1)); }

    static void story(int seed, StringBuilder out) {
        dice = new Random(seed);
        Story s = new Story();
        int topicCount = one(10) ? 1 + below(26) : 1 + below(6);
        Set<String> names = new HashSet<>();
        for (int i = 0; i < topicCount; i++) {
            Topic t = new Topic();
            t.name = topicName(i);
            if (!names.add(t.name)) { t.name += "-" + i; names.add(t.name); }
            s.resize(t, one(12) ? 0 : 1 + below(topicCount > 6 ? 5 : 9));
            s.topics.add(t);
        }
        s.shared = s.someTopics();
        for (int n = one(12) ? 9 + below(30) : 1 + below(7); n > 0; n--) s.join();
        List<AbstractPartitionAssignor> leaders = assignors();
        int generation = 0;
        for (int round = 0; round < 6; round++) {
            if (round > 0) change(s);
            generation = one(20) ? 1 : generation + 1;
            if (one(5)) leaders = assignors();
            List<Integer> order = new ArrayList<>();
            for (int i = 0; i < s.members.size(); i++) order.add(i);
            shuffle(order);
            int[] version = new int[order.size()], oddData = new int[order.size()];
            boolean[] missed = new boolean[order.size()];
            TopicPartition[] extra = new TopicPartition[order.size()];
            for (int i = 0; i < order.size(); i++) {
                version[i] = one(8) ? below(4) : 3;
                oddData[i] = one(25) ? 1 + below(9) : 0;
                missed[i] = one(9);
                extra[i] = one(15) ? new TopicPartition(s.topics.get(below(topicCount)).name, below(8)) : null;
            }
            for (int k = 0; k < 4; k++) rebalance(s, k, generation, leaders.get(k), order, version, oddData, missed, extra, out);
        }
    }

    static void change(Story s) {
        if (one(2)) for (int n = 1 + below(3); n > 0; n--) s.join();
        if (one(2) && s.members.size() > 1) s.members.remove(below(s.members.size()));
        if (one(4)) {
            Topic t = s.topics.get(below(s.topics.size()));
            s.resize(t, one(3) ? below(8) : t.partitions.size() + 1 + below(3));
        }
        if (one(8)) s.uniform = !s.uniform;
        if (one(6)) {
            s.shared = s.someTopics();
            if (s.uniform) for (One m : s.members) m.topics = s.shared;
        }
        if (!s.uniform && one(2)) s.members.get(below(s.members.size())).topics = s.someTopics();
    }

    static Cluster cluster(List<Topic> topics) {
        Map<String, Node> nodes = new HashMap<>();
        List<PartitionInfo> partitions = new ArrayList<>();
        for (Topic t : topics) {
            for (int p = 0; p < t.partitions.size(); p++) {
                Node[] replicas = t.partitions.get(p).stream()
                    .map(rack -> nodes.computeIfAbsent(String.valueOf(rack), k -> new Node(nodes.size(), "h", 1, rack))).toArray(Node[]::new);
                partitions.add(new PartitionInfo(t.name, p, replicas[0], replicas, replicas));
            }
        }
        return new Cluster("c", nodes.values(), partitions, Set.of(), Set.of());
    }

    static byte[] raw(ByteBuffer b) { return Utils.toArray(b.duplicate()); }

    static void rebalance(Story s, int k, int generation, AbstractPartitionAssignor leader, List<Integer> order, int[] version, int[] oddData,
                          boolean[] missed, TopicPartition[] extra, StringBuilder out) {
        CRC32 crc = new CRC32();
        Map<String, Subscription> group = new HashMap<>();
        Map<String, Integer> number = new HashMap<>();
        for (int i : order) {
            One m = s.members.get(i);
            number.put(m.id, i);
            ByteBuffer data = m.assignors.get(k).subscriptionUserData(new HashSet<>(m.topics));
            // A few members of other clients: no data, or some that is too short.
            if (oddData[i] == 1) data = null;
            if (oddData[i] > 1 && data != null) data = ByteBuffer.wrap(Arrays.copyOf(raw(data), Math.max(0, data.remaining() + 1 - oddData[i])));
            Subscription mine = new Subscription(m.topics, data, k == 3 ? m.held.get(k) : List.of(), m.generation[k], Optional.ofNullable(m.rack));
            byte[] sent = raw(ConsumerProtocol.serializeSubscription(mine, (short) version[i]));
            crc.update(sent);
            Subscription read = ConsumerProtocol.deserializeSubscription(ByteBuffer.wrap(sent));
            read.setGroupInstanceId(Optional.ofNullable(m.instance));
            group.put(m.id, read);
        }
        StringBuilder body = new StringBuilder();
        try {
            Map<String, Assignment> result = leader.assign(cluster(s.topics), new GroupSubscription(group)).groupAssignment();
            for (Map.Entry<String, Assignment> e : result.entrySet()) {
                int i = number.get(e.getKey());
                body.append(' ').append(SIGNS.charAt(i));
                String last = null;
                for (TopicPartition tp : e.getValue().partitions()) {
                    if (!tp.topic().equals(last)) {
                        last = tp.topic();
                        int t = 0;
                        while (!s.topics.get(t).name.equals(last)) t++;
                        body.append(SIGNS.charAt(36 + t));
                    }
                    body.append(SIGNS.charAt(tp.partition()));
                }
                byte[] sent = raw(ConsumerProtocol.serializeAssignment(e.getValue()));
                crc.update(sent);
                if (missed[i]) continue;
                One m = s.members.get(i);
                List<TopicPartition> held = new ArrayList<>(ConsumerProtocol.deserializeAssignment(ByteBuffer.wrap(sent)).partitions());
                if (extra[i] != null) held.add(extra[i]);
                m.held.set(k, held);
                m.generation[k] = generation;
                m.assignors.get(k).onAssignment(new Assignment(held), new ConsumerGroupMetadata("g", generation, m.id, Optional.empty()));
            }
        } catch (RuntimeException e) {
            body.append(" !").append(e.getClass().getSimpleName());
        }
        out.append(String.format("%08x", crc.getValue())).append(body).append('\n');
    }

    // ---- bytes

    static List<TopicPartition> somePartitions() {
        List<TopicPartition> all = new ArrayList<>();
        for (int n = below(8); n > 0; n--) all.add(new TopicPartition("t" + below(4), below(300)));
        return all;
    }

    static ByteBuffer someData() {
        if (one(2)) return null;
        byte[] data = new byte[below(6)];
        dice.nextBytes(data);
        return ByteBuffer.wrap(data);
    }

    static String shown(ByteBuffer b) { return b == null ? "-" : "x" + HEX.formatHex(raw(b)); }

    static byte[] damaged(byte[] made) {
        byte[] bad = made.clone();
        switch (below(4)) {
            case 0: return Arrays.copyOf(bad, below(bad.length));
            case 1: bad[1] = (byte) below(9); return bad;
            case 2: bad[0] = (byte) 0xff; return bad;
            default: bad[2 + below(bad.length - 2)] = (byte) below(256); return bad;
        }
    }

    static void bytes(int count, StringBuilder out) {
        dice = new Random(9);
        for (int i = 0; i < count; i++) {
            List<String> topics = new ArrayList<>();
            for (int n = below(4); n > 0; n--) topics.add("t" + below(9));
            Subscription s = new Subscription(topics, someData(), somePartitions(), below(9) - 2, Optional.ofNullable(one(2) ? null : "r" + below(3)));
            byte[] made = raw(ConsumerProtocol.serializeSubscription(s, (short) below(6)));
            out.append("s ").append(HEX.formatHex(made)).append(' ').append(readSubscription(made)).append('\n');
            byte[] bad = damaged(made);
            out.append("S ").append(HEX.formatHex(bad)).append(' ').append(readSubscription(bad)).append('\n');
            made = raw(ConsumerProtocol.serializeAssignment(new Assignment(somePartitions(), someData()), (short) below(6)));
            out.append("a ").append(HEX.formatHex(made)).append(' ').append(readAssignment(made)).append('\n');
            bad = damaged(made);
            out.append("A ").append(HEX.formatHex(bad)).append(' ').append(readAssignment(bad)).append('\n');
        }
        // One topic twice, which only another client would send.
        byte[] twice = HEX.parseHex("0000" + "00000002" + "000174" + "0000000100000001" + "000174" + "0000000100000002" + "ffffffff");
        out.append("A ").append(HEX.formatHex(twice)).append(' ').append(readAssignment(twice)).append('\n');
    }

    /** Topics by their hash: damaged ones have characters that would break the line. */
    static String shown(List<TopicPartition> all) {
        StringBuilder out = new StringBuilder("[");
        for (TopicPartition tp : all) out.append(Integer.toHexString(tp.hashCode())).append(',');
        return out.append(']').toString();
    }

    static String readSubscription(byte[] bytes) {
        try {
            Subscription s = ConsumerProtocol.deserializeSubscription(ByteBuffer.wrap(bytes));
            StringBuilder topics = new StringBuilder("[");
            for (String t : s.topics()) topics.append(Integer.toHexString(t.hashCode())).append(',');
            return topics + "]" + shown(s.userData()) + shown(s.ownedPartitions()) + s.generationId().map(String::valueOf).orElse("-")
                + "/" + s.rackId().map(r -> Integer.toHexString(r.hashCode())).orElse("-");
        } catch (RuntimeException e) {
            return "!" + e.getClass().getSimpleName() + ": " + e.getMessage();
        }
    }

    static String readAssignment(byte[] bytes) {
        try {
            Assignment a = ConsumerProtocol.deserializeAssignment(ByteBuffer.wrap(bytes));
            return shown(a.partitions()) + shown(a.userData());
        } catch (RuntimeException e) {
            return "!" + e.getClass().getSimpleName() + ": " + e.getMessage();
        }
    }

    // ---- checks

    static sun.misc.Unsafe unsafe() throws Exception {
        Field f = sun.misc.Unsafe.class.getDeclaredField("theUnsafe");
        f.setAccessible(true);
        return (sun.misc.Unsafe) f.get(null);
    }

    static void checks(int count, StringBuilder out) throws Exception {
        dice = new Random(5);
        sun.misc.Unsafe unsafe = unsafe();
        ConsumerCoordinator coordinator = (ConsumerCoordinator) unsafe.allocateInstance(ConsumerCoordinator.class);
        Field log = ConsumerCoordinator.class.getDeclaredField("log");
        unsafe.putObject(coordinator, unsafe.objectFieldOffset(log), org.slf4j.helpers.NOPLogger.NOP_LOGGER);
        Method validate = ConsumerCoordinator.class.getDeclaredMethod("validateCooperativeAssignment", Map.class, Map.class);
        validate.setAccessible(true);
        for (int i = 0; i < count; i++) {
            Map<String, List<TopicPartition>> owned = new HashMap<>();
            Map<String, Assignment> assigned = new HashMap<>();
            int members = 1 + below(4);
            for (int m = 0; m < members; m++) owned.put("m" + m, new ArrayList<>());
            for (int p = 0; p < 6; p++) if (one(2)) owned.get("m" + below(members)).add(new TopicPartition("t", p));
            Map<String, List<TopicPartition>> given = new HashMap<>();
            for (int m = 0; m < members; m++) if (!one(9)) given.put("m" + m, new ArrayList<>());
            if (one(20)) given.put("stranger", new ArrayList<>());
            List<String> takers = new ArrayList<>(new TreeSet<>(given.keySet()));
            for (int p = 0; p < 6 && !takers.isEmpty(); p++) {
                String owner = null;
                for (String m : owned.keySet()) if (owned.get(m).contains(new TopicPartition("t", p))) owner = m;
                String to = owner != null && !one(8) ? owner : owner != null && !one(3) ? null : takers.get(below(takers.size()));
                if (to != null && given.containsKey(to)) given.get(to).add(new TopicPartition("t", p));
            }
            given.forEach((m, list) -> assigned.put(m, new Assignment(list)));
            try {
                validate.invoke(coordinator, owned, assigned);
                out.append("c ok\n");
            } catch (java.lang.reflect.InvocationTargetException e) {
                out.append("c ").append(e.getCause().getClass().getSimpleName()).append('\n');
            }
        }
        Class<?> snapshot = Class.forName("org.apache.kafka.clients.consumer.internals.ConsumerCoordinator$MetadataSnapshot");
        Constructor<?> make = snapshot.getDeclaredConstructors()[0];
        make.setAccessible(true);
        Method matches = snapshot.getDeclaredMethod("matches", snapshot);
        matches.setAccessible(true);
        for (int i = 0; i < count; i++) {
            Optional<String> rack = one(4) ? Optional.empty() : Optional.of("r0");
            int[][][] shape = new int[1 + below(3)][][];
            for (int t = 0; t < shape.length; t++) shape[t] = someReplicas();
            List<String> topics = new ArrayList<>(List.of("t0", "t1", "t2").subList(0, shape.length));
            Object before = snapshot(make, rack, topics, shape, below(3));
            switch (below(4)) {
                case 0: shape[below(shape.length)] = someReplicas(); break;
                case 1: if (topics.size() > 1) topics.remove(below(topics.size())); break;
                default: {
                    int[][] t = shape[below(shape.length)];
                    if (t.length > 0) { int[] p = t[below(t.length)]; p[below(p.length)] = below(9); }
                }
            }
            Object after = snapshot(make, rack, topics, shape, below(3));
            out.append("m ").append(matches.invoke(before, after)).append(' ').append(matches.invoke(after, before)).append('\n');
        }
    }

    /** For each partition the brokers of its replicas. Brokers 0 to 5 are on racks 0 to 2, 6 has none, 7 and 8 are offline 1 and 2. */
    static int[][] someReplicas() {
        int[][] made = new int[below(4)][];
        for (int p = 0; p < made.length; p++) {
            made[p] = new int[1 + below(3)];
            for (int r = 0; r < made[p].length; r++) made[p][r] = below(9);
        }
        return made;
    }

    static Object snapshot(Constructor<?> make, Optional<String> rack, List<String> topics, int[][][] shape, int version) throws Exception {
        List<PartitionInfo> partitions = new ArrayList<>();
        for (int t = 0; t < shape.length; t++) {
            for (int p = 0; p < shape[t].length; p++) {
                Node[] replicas = Arrays.stream(shape[t][p])
                    .mapToObj(b -> b > 6 ? new Node(b - 6, "", -1) : new Node(b, "h", 1, b == 6 ? null : "r" + b % 3)).toArray(Node[]::new);
                partitions.add(new PartitionInfo("t" + t, p, null, replicas, replicas));
            }
        }
        SubscriptionState wanted = new SubscriptionState(new LogContext(), AutoOffsetResetStrategy.LATEST);
        wanted.subscribe(new HashSet<>(topics), Optional.empty());
        return make.newInstance(rack, wanted, new Cluster("c", List.of(), partitions, Set.of(), Set.of()), version);
    }

    // ---- maps

    static String crowdedKey() {
        switch (below(3)) {
            case 0: return "k" + below(1000);
            case 1: return String.valueOf((char) (5 + 64 * below(200)));
            default: {
                StringBuilder key = new StringBuilder();
                for (int i = 0; i < 5; i++) key.append(PAIRS[below(2)]);
                return key.append(below(3)).toString();
            }
        }
    }

    static void maps(int count, StringBuilder out) {
        dice = new Random(7);
        for (int i = 0; i < count; i++) {
            HashMap<String, Integer> map = one(3) ? new HashMap<>(below(100)) : new HashMap<>();
            boolean compute = one(2);
            for (int n = 1 + below(150); n > 0; n--) {
                String key = crowdedKey();
                if (compute) map.computeIfAbsent(key, k -> 1); else map.put(key, 1);
            }
            java.util.zip.CRC32 crc = new java.util.zip.CRC32();
            for (String key : map.keySet()) crc.update((key + ",").getBytes(java.nio.charset.StandardCharsets.UTF_8));
            out.append(Long.toHexString(crc.getValue())).append('\n');
        }
    }

    // ---- records

    static void records(int count, StringBuilder out) throws Exception {
        dice = new Random(3);
        for (int i = 0; i < count; i++) {
            byte[] key = new byte[below(40)];
            dice.nextBytes(key);
            out.append("k ").append(Integer.toHexString(Utils.murmur2(key))).append(' ').append(BuiltInPartitioner.partitionForKey(key, 1 + below(1000))).append('\n');
        }
        for (int i = 0; i < count / 4; i++) partitioners(out);
    }

    static final Class<?> STICKY = BuiltInPartitioner.class;

    static void partitioners(StringBuilder out) throws Exception {
        int count = 1 + below(8), batch = 1 + below(200);
        boolean rackAware = one(2);
        long timeout = one(2) ? 0 : 100;
        Node[] leaders = new Node[count];
        List<PartitionInfo> partitions = new ArrayList<>();
        boolean noLeaders = one(8);
        for (int p = 0; p < count; p++) {
            int rack = below(4);
            leaders[p] = noLeaders || one(6) ? null : new Node(p, "h", 1, rack == 3 ? null : "r" + rack);
            partitions.add(new PartitionInfo("t", p, leaders[p], new Node[0], new Node[0]));
        }
        List<Node> nodes = new ArrayList<>();
        for (Node n : leaders) if (n != null) nodes.add(n);
        Cluster cluster = new Cluster("c", nodes, partitions, Set.of(), Set.of());
        out.append('p');
        RoundRobinPartitioner inTurn = new RoundRobinPartitioner();
        for (int i = 0; i < 5; i++) out.append(' ').append(inTurn.partition("t", null, null, null, null, cluster));

        Metrics metrics = new Metrics();
        RecordAccumulator records = new RecordAccumulator(new LogContext(), batch, Compression.NONE, 0, 1, 1, 60000,
            new RecordAccumulator.PartitionerConfig(true, timeout, rackAware, "r0"), metrics, "g", Time.SYSTEM, null,
            new BufferPool(1 << 24, batch, metrics, Time.SYSTEM, "g"));
        // Asking for the topic makes its partitioner.
        records.append("t", 0, 0, null, new byte[1], null, null, 0, 0, cluster);
        records.getDeque(new TopicPartition("t", 0)).clear();
        BuiltInPartitioner sticky = records.getBuiltInPartitioner("t");
        Method peek = STICKY.getDeclaredMethod("peekCurrentPartitionInfo", Cluster.class);
        Method changed = STICKY.getDeclaredMethod("isPartitionChanged", BuiltInPartitioner.StickyPartitionInfo.class);
        Method update = STICKY.getDeclaredMethod("updatePartitionInfo", BuiltInPartitioner.StickyPartitionInfo.class, int.class, Cluster.class, boolean.class);
        for (Method m : List.of(peek, changed, update)) m.setAccessible(true);
        long now = 0;
        for (int step = 0; step < 12; step++) {
            if (one(3)) {
                for (int p = 0; p < count; p++) {
                    TopicPartition tp = new TopicPartition("t", p);
                    if (p > 0 && one(30)) continue;
                    int size = below(4);
                    // No room is left for a second one, even in the smallest batch.
                    records.append("t", p, 0, null, new byte[batch + 100], null, null, 0, 0, cluster);
                    records.getDeque(tp).clear();
                    for (int n = 0; n < size; n++) records.append("t", p, 0, null, new byte[batch + 100], null, null, 0, 0, cluster);
                }
                for (int p = 0; p < count; p++) {
                    long silent = one(4) ? 50 + below(100) : 0;
                    records.updateNodeLatencyStats(p, now, true);
                    records.updateNodeLatencyStats(p, now + silent, false);
                }
                records.ready(new MetadataSnapshot("c", Map.of(), List.of(), Set.of(), Set.of(), Set.of(), null, Map.of(), cluster), now);
                now += 1000;
            }
            seedThread();
            var chosen = (BuiltInPartitioner.StickyPartitionInfo) peek.invoke(sticky, cluster);
            out.append(' ').append(chosen.partition());
            int bytes = below(batch + 1);
            boolean mayMove = one(2);
            seedThread();
            update.invoke(sticky, chosen, bytes, cluster, mayMove);
            out.append((boolean) changed.invoke(sticky, chosen) ? "!" : "");
        }
        out.append('\n');
        metrics.close();
    }

    /** Makes the next `ThreadLocalRandom` numbers known. */
    static void seedThread() throws Exception {
        sun.misc.Unsafe unsafe = unsafe();
        java.util.concurrent.ThreadLocalRandom.current();
        unsafe.putLong(Thread.currentThread(), unsafe.objectFieldOffset(Thread.class.getDeclaredField("threadLocalRandomSeed")), dice.nextLong());
    }
}
