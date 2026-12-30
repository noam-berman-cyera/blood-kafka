// Runs every operation of Java's admin client and prints what comes back, one line per case. `kafka/compare` prints the
// same lines with the admin client of this package. AdminCases.java <side> <brokers> <controllers>, where side is the
// prefix of the names that this run may change; it is printed as X.
import java.util.*;
import java.util.concurrent.*;
import java.util.function.*;
import java.util.stream.*;
import org.apache.kafka.clients.admin.*;
import org.apache.kafka.clients.admin.ConfigEntry;
import org.apache.kafka.clients.consumer.*;
import org.apache.kafka.common.*;
import org.apache.kafka.common.acl.*;
import org.apache.kafka.common.config.*;
import org.apache.kafka.common.errors.*;
import org.apache.kafka.common.quota.*;
import org.apache.kafka.common.resource.*;
import org.apache.kafka.common.security.auth.*;

public class AdminCases {
    static String side;
    static Admin admin;

    static <T> T now(KafkaFuture<T> f) { try { return f.get(); } catch (Exception e) { throw new RuntimeException(e); } }

    interface Work<T> { T run() throws Exception; }

    static void say(String name, String text) { System.out.println((name + " = " + text).replace(side + "-", "X-").replace("\n", " ")); }

    static String error(Throwable t) {
        while (t instanceof ExecutionException) t = t.getCause();
        // The text of a timeout has times in it.
        if (t instanceof org.apache.kafka.common.errors.TimeoutException) return "!TimeoutException";
        return "!" + t.getClass().getSimpleName() + (t.getMessage() == null || t.getMessage().isEmpty() ? "" : ": " + t.getMessage());
    }

    static <T> void one(String name, Work<KafkaFuture<T>> work, Function<T, String> show) {
        try { say(name, show.apply(work.run().get())); } catch (Throwable t) { say(name, error(t)); }
    }

    static <T> void one(String name, Work<KafkaFuture<T>> work) { one(name, work, x -> "done"); }

    static <K, T> void each(String name, Work<Map<K, KafkaFuture<T>>> work, Function<T, String> show) {
        try { work.run().entrySet().stream().sorted(Comparator.comparing(e -> key(e.getKey()))).forEach(e -> one(name + " " + key(e.getKey()), () -> e.getValue(), show)); }
        catch (Throwable t) { say(name, error(t)); }
    }

    static <K, T> void each(String name, Work<Map<K, KafkaFuture<T>>> work) { each(name, work, x -> "done"); }

    static String key(Object k) { return k instanceof ClientQuotaEntity q ? quota(q) : k instanceof Uuid ? "id" : String.valueOf(k); }

    static String quota(ClientQuotaEntity q) { return new TreeMap<>(q.entries()).toString(); }

    static <T> String list(Collection<T> all, Function<T, String> show) { return all.stream().map(show).sorted().collect(Collectors.joining("; ", "[", "]")); }

    static String ids(Collection<Node> nodes) { return list(nodes, n -> "" + n.id()); }

    static String ops(Set<AclOperation> ops) { return ops == null ? "none" : list(ops, o -> o.name()); }

    static String or(Optional<?> o) { return o.map(String::valueOf).orElse("none"); }

    static String or(OptionalInt o) { return o.isPresent() ? "" + o.getAsInt() : "none"; }

    static String or(OptionalLong o) { return o.isPresent() ? "" + o.getAsLong() : "none"; }

    // The broker answers before it has applied everything.
    static void pause() { try { Thread.sleep(500); } catch (InterruptedException e) { throw new RuntimeException(e); } }

    static TopicPartition tp(String topic, int p) { return new TopicPartition(topic, p); }

    static String x(String name) { return side + "-" + name; }

    static String topic(TopicDescription t) {
        return t.name() + " id " + !t.topicId().equals(Uuid.ZERO_UUID) + " internal " + t.isInternal() + " ops " + ops(t.authorizedOperations()) + " " + t.partitions().stream().map(p ->
            p.partition() + ":" + (p.leader() == null ? "none" : p.leader().id()) + ids(p.replicas()) + ids(p.isr()) + (p.elr() == null ? "none" : ids(p.elr())) + (p.lastKnownElr() == null ? "none" : ids(p.lastKnownElr()))).collect(Collectors.joining(" "));
    }

    static String entry(ConfigEntry e, boolean all) {
        return e.name() + "=" + e.value() + " " + e.source() + " " + e.isSensitive() + " " + e.isReadOnly()
            + (all ? " " + e.type() + " " + (e.documentation() == null ? "none" : "" + e.documentation().length()) + " " + e.synonyms().stream().map(s -> s.name() + "=" + s.value() + " " + s.source()).collect(Collectors.joining("; ", "[", "]")) : "");
    }

    static String offset(OffsetAndMetadata o) { return o == null ? "none" : o.offset() + " " + or(o.leaderEpoch()) + " '" + o.metadata() + "'"; }

    static String offsets(Map<TopicPartition, OffsetAndMetadata> m) { return list(m.entrySet(), e -> e.getKey() + " " + offset(e.getValue())); }

    static String partitions(Collection<TopicPartition> all) { return list(all, String::valueOf); }

    static String member(MemberDescription m) {
        return m.consumerId() + " " + or(m.groupInstanceId()) + " " + or(m.rackId()) + " " + m.clientId() + " " + m.host() + " " + partitions(m.assignment().topicPartitions())
            + " target " + m.targetAssignment().map(a -> partitions(a.topicPartitions())).orElse("none") + " epoch " + or(m.memberEpoch()) + " upgraded " + or(m.upgraded());
    }

    static String tasks(StreamsGroupMemberAssignment a) { return tasks(a.activeTasks()) + tasks(a.standbyTasks()) + tasks(a.warmupTasks()); }

    static String tasks(List<StreamsGroupMemberAssignment.TaskIds> all) { return list(all, t -> t.subtopologyId() + " " + t.partitions()); }

    static String taskOffsets(List<StreamsGroupMemberDescription.TaskOffset> all) { return list(all, t -> t.subtopologyId() + " " + t.partition() + " " + t.offset()); }

    static String topics(Map<String, StreamsGroupSubtopologyDescription.TopicInfo> all) { return list(all.entrySet(), e -> e.getKey() + " " + e.getValue().partitions() + " " + e.getValue().replicationFactor() + " " + new TreeMap<>(e.getValue().topicConfigs())); }

    static String node(StreamsGroupTopologyDescription.Node n) {
        String what = n instanceof StreamsGroupTopologyDescription.Source s ? "source " + list(s.topics(), t -> t) : n instanceof StreamsGroupTopologyDescription.Processor p ? "processor " + list(p.stores(), t -> t)
            : "sink " + or(((StreamsGroupTopologyDescription.Sink) n).topic());
        return n.name() + " " + what + " before " + list(n.predecessors(), t -> t) + " after " + list(n.successors(), t -> t);
    }

    static String replica(QuorumInfo.ReplicaState r) { return r.replicaId() + " directory " + !r.replicaDirectoryId().equals(Uuid.ZERO_UUID) + " offset " + (r.logEndOffset() > 0) + " " + r.lastFetchTimestamp().isPresent() + r.lastCaughtUpTimestamp().isPresent(); }

    static AlterConfigOp op(String name, String value, AlterConfigOp.OpType type) { return new AlterConfigOp(new ConfigEntry(name, value), type); }

    static <T> Map<Integer, KafkaFuture<T>> alone(int id, KafkaFuture<T> f) { return Map.of(id, f); }

    static void topics() throws Exception {
        List<NewTopic> made = List.of(new NewTopic(x("a"), 3, (short) 1).configs(Map.of("retention.ms", "1000000")), new NewTopic(x("b"), Map.of(0, List.of(1), 1, List.of(1))),
            new NewTopic(x("much"), 1, (short) 5), new NewTopic("", 1, (short) 1), new NewTopic("bad name!", 1, (short) 1), new NewTopic(x("c"), Optional.empty(), Optional.empty()),
            new NewTopic(x("setting"), 1, (short) 1).configs(Map.of("nothing", "1")));
        CreateTopicsResult r = admin.createTopics(made);
        each("createTopics", () -> r.values());
        for (String name : List.of(x("a"), x("b"), x("c"))) one("createTopics settings " + name, () -> r.config(name), c -> now(r.numPartitions(name)) + " " + now(r.replicationFactor(name)) + " id " + !now(r.topicId(name)).equals(Uuid.ZERO_UUID)
            + " " + c.entries().size() + " " + entry(c.get("retention.ms"), false) + "; " + entry(c.get("cleanup.policy"), false));
        each("createTopics again", () -> admin.createTopics(List.of(made.get(0))).values());
        each("createTopics validate", () -> admin.createTopics(List.of(new NewTopic(x("never"), 2, (short) 1)), new CreateTopicsOptions().validateOnly(true)).values());
        pause();
        one("listTopics", () -> admin.listTopics(new ListTopicsOptions().listInternal(true)).listings(), all -> list(all.stream().filter(t -> t.name().startsWith(side) || t.name().startsWith("_")).toList(), t -> t.name() + " " + t.isInternal() + " " + !t.topicId().equals(Uuid.ZERO_UUID)));
        one("listTopics own", () -> admin.listTopics().listings(), all -> list(all.stream().filter(t -> t.name().startsWith("_")).toList(), t -> t.name()));
        DescribeTopicsOptions two = new DescribeTopicsOptions().includeAuthorizedOperations(true).partitionSizeLimitPerResponse(2);
        each("describeTopics", () -> admin.describeTopics(List.of(x("a"), x("b"), x("c"), x("missing"), ""), two).topicNameValues(), t -> topic(t));
        Uuid id = r.topicId(x("b")).get();
        each("describeTopics id", () -> admin.describeTopics(TopicCollection.ofTopicIds(List.of(id))).topicIdValues(), t -> topic(t));
        each("describeTopics no id", () -> admin.describeTopics(TopicCollection.ofTopicIds(List.of(new Uuid(7, 7)))).topicIdValues(), t -> topic(t));
        each("describeTopics zero id", () -> admin.describeTopics(TopicCollection.ofTopicIds(List.of(Uuid.ZERO_UUID))).topicIdValues(), t -> topic(t));
        each("createPartitions", () -> admin.createPartitions(Map.of(x("a"), NewPartitions.increaseTo(4), x("b"), NewPartitions.increaseTo(1), x("missing"), NewPartitions.increaseTo(2), x("c"), NewPartitions.increaseTo(2, List.of(List.of(1))))).values());
        each("createPartitions validate", () -> admin.createPartitions(Map.of(x("a"), NewPartitions.increaseTo(9)), new CreatePartitionsOptions().validateOnly(true)).values());
        pause();
        each("describeTopics after", () -> admin.describeTopics(List.of(x("a"), x("c"))).topicNameValues(), t -> topic(t));
        each("deleteTopics", () -> admin.deleteTopics(List.of(x("c"), x("missing"), "")).topicNameValues());
        each("deleteTopics id", () -> admin.deleteTopics(TopicCollection.ofTopicIds(List.of(id))).topicIdValues());
        each("deleteTopics no id", () -> admin.deleteTopics(TopicCollection.ofTopicIds(List.of(new Uuid(7, 7)))).topicIdValues());
        each("deleteTopics zero id", () -> admin.deleteTopics(TopicCollection.ofTopicIds(List.of(Uuid.ZERO_UUID))).topicIdValues());
    }

    static void partitions() throws Exception {
        Map<String, OffsetSpec> specs = new TreeMap<>(Map.of("earliest", OffsetSpec.earliest(), "latest", OffsetSpec.latest(), "time", OffsetSpec.forTimestamp(5), "later", OffsetSpec.forTimestamp(Long.MAX_VALUE), "max", OffsetSpec.maxTimestamp(), "local", OffsetSpec.earliestLocal(), "tiered", OffsetSpec.latestTiered(), "pending", OffsetSpec.earliestPendingUpload()));
        for (var s : specs.entrySet()) for (IsolationLevel level : IsolationLevel.values()) {
            ListOffsetsResult r = admin.listOffsets(Map.of(tp("st-a", 0), s.getValue(), tp("st-a", 2), s.getValue()), new ListOffsetsOptions(level));
            for (int p : List.of(0, 2)) one("listOffsets " + s.getKey() + " " + level + " " + p, () -> r.partitionResult(tp("st-a", p)), o -> o.offset() + " " + (o.timestamp() > 0) + " " + or(o.leaderEpoch()));
        }
        one("listOffsets missing", () -> admin.listOffsets(Map.of(tp("missing", 0), OffsetSpec.latest())).partitionResult(tp("missing", 0)));
        each("deleteRecords", () -> admin.deleteRecords(Map.of(tp(x("r"), 0), RecordsToDelete.beforeOffset(3), tp(x("r"), 1), RecordsToDelete.beforeOffset(100))).lowWatermarks(), d -> "" + d.lowWatermark());
        each("deleteRecords all", () -> admin.deleteRecords(Map.of(tp(x("r"), 1), RecordsToDelete.beforeOffset(-1))).lowWatermarks(), d -> "" + d.lowWatermark());
        each("deleteRecords missing", () -> admin.deleteRecords(Map.of(tp("missing", 0), RecordsToDelete.beforeOffset(3)), new DeleteRecordsOptions().timeoutMs(1200)).lowWatermarks(), d -> "" + d.lowWatermark());
        Function<DescribeProducersResult.PartitionProducerState, String> producers = s -> list(s.activeProducers(), p -> p.producerId() + " " + p.producerEpoch() + " " + p.lastSequence() + " " + (p.lastTimestamp() > 0) + " " + or(p.coordinatorEpoch()) + " " + or(p.currentTransactionStartOffset()));
        DescribeProducersResult d = admin.describeProducers(List.of(tp("st-a", 0), tp("st-a", 2)));
        for (int p : List.of(0, 2)) one("describeProducers " + p, () -> d.partitionResult(tp("st-a", p)), producers);
        one("describeProducers broker", () -> admin.describeProducers(List.of(tp("st-a", 0)), new DescribeProducersOptions().brokerId(1)).partitionResult(tp("st-a", 0)), producers);
        // Partition 0 would be asked at its leader: the Java client remembers that and then ignores the given broker.
        one("describeProducers no broker", () -> admin.describeProducers(List.of(tp("st-a", 1)), new DescribeProducersOptions().brokerId(9).timeoutMs(1200)).partitionResult(tp("st-a", 1)), producers);
        one("abortTransaction none", () -> admin.abortTransaction(new AbortTransactionSpec(tp(x("r"), 0), 123456, (short) 0, 0)).all());
        for (var kind : ElectionType.values()) {
            one("electLeaders " + kind, () -> admin.electLeaders(kind, Set.of(tp("st-a", 0), tp("missing", 0))).partitions(), m -> list(m.entrySet(), e -> e.getKey() + " " + e.getValue().map(t -> error(t)).orElse("done")));
            one("electLeaders all " + kind, () -> admin.electLeaders(kind, null).partitions(), m -> "" + m.size());
        }
        Map<TopicPartition, Optional<NewPartitionReassignment>> moves = Map.of(tp(x("r"), 0), Optional.of(new NewPartitionReassignment(List.of(1))), tp(x("r"), 1), Optional.empty(), tp("missing", 0), Optional.of(new NewPartitionReassignment(List.of(1))), tp("st-a", 1), Optional.of(new NewPartitionReassignment(List.of(7))),
            tp("", 0), Optional.empty(), tp("st-a", -1), Optional.empty());
        each("alterPartitionReassignments", () -> admin.alterPartitionReassignments(moves).values());
        each("alterPartitionReassignments factor", () -> admin.alterPartitionReassignments(Map.of(tp("st-a", 0), Optional.of(new NewPartitionReassignment(List.of(1)))), new AlterPartitionReassignmentsOptions().allowReplicationFactorChange(false)).values());
        one("listPartitionReassignments", () -> admin.listPartitionReassignments().reassignments(), m -> list(m.entrySet(), e -> e.getKey() + " " + e.getValue()));
        one("listPartitionReassignments some", () -> admin.listPartitionReassignments(Set.of(tp("st-a", 0), tp("missing", 0))).reassignments(), m -> list(m.entrySet(), e -> e.getKey() + " " + e.getValue()));
        one("listPartitionReassignments bad", () -> admin.listPartitionReassignments(Set.of(tp("st-a", -1))).reassignments(), m -> list(m.entrySet(), e -> e.getKey() + " " + e.getValue()));
        TopicPartitionReplica here = new TopicPartitionReplica(x("r"), 0, 1), there = new TopicPartitionReplica("missing", 0, 1), nobody = new TopicPartitionReplica(x("r"), 0, 9);
        one("describeLogDirs", () -> admin.describeLogDirs(List.of(1)).descriptions().get(1), m -> list(m.entrySet(), e -> e.getKey() + " " + e.getValue().error() + " " + (e.getValue().totalBytes().getAsLong() > 0) + " " + (e.getValue().usableBytes().getAsLong() > 0) + " " + e.getValue().isCordoned())
            + " " + list(m.values().stream().flatMap(v -> v.replicaInfos().entrySet().stream()).filter(e -> e.getKey().topic().equals(x("r"))).toList(), e -> e.getKey() + " " + e.getValue().size() + " " + e.getValue().offsetLag() + " " + e.getValue().isFuture()));
        one("describeLogDirs nobody", () -> admin.describeLogDirs(List.of(9), new DescribeLogDirsOptions().timeoutMs(1200)).descriptions().get(9));
        Function<DescribeReplicaLogDirsResult.ReplicaLogDirInfo, String> dirs = i -> (i.getCurrentReplicaLogDir() != null) + " " + i.getCurrentReplicaOffsetLag() + " " + i.getFutureReplicaLogDir() + " " + i.getFutureReplicaOffsetLag();
        each("describeReplicaLogDirs", () -> admin.describeReplicaLogDirs(List.of(here, there)).values(), dirs);
        each("alterReplicaLogDirs", () -> admin.alterReplicaLogDirs(Map.of(here, "/tmp/kafka-two", there, "/tmp/kafka-one")).values());
        each("alterReplicaLogDirs bad", () -> admin.alterReplicaLogDirs(Map.of(here, "/tmp/none")).values());
        each("alterReplicaLogDirs nobody", () -> admin.alterReplicaLogDirs(Map.of(nobody, "/tmp/none"), new AlterReplicaLogDirsOptions().timeoutMs(1200)).values());
        Thread.sleep(1500);
        one("describeReplicaLogDirs moved", () -> admin.describeReplicaLogDirs(List.of(here)).values().get(here), i -> "" + i.getCurrentReplicaLogDir() + " " + i.getFutureReplicaLogDir());
    }

    static void acls() {
        AclBinding write = new AclBinding(new ResourcePattern(ResourceType.TOPIC, x("t"), PatternType.PREFIXED), new AccessControlEntry("User:" + side + "-u", "*", AclOperation.WRITE, AclPermissionType.ALLOW));
        AclBinding read = new AclBinding(new ResourcePattern(ResourceType.GROUP, x("g"), PatternType.LITERAL), new AccessControlEntry("User:" + side + "-u", "10.0.0.1", AclOperation.READ, AclPermissionType.DENY));
        AclBinding odd = new AclBinding(new ResourcePattern(ResourceType.CLUSTER, x("other"), PatternType.LITERAL), new AccessControlEntry("nobody", "*", AclOperation.READ, AclPermissionType.ALLOW));
        each("createAcls", () -> admin.createAcls(List.of(write, read, odd)).values());
        AclBindingFilter mine = new AclBindingFilter(ResourcePatternFilter.ANY, new AccessControlEntryFilter("User:" + side + "-u", null, AclOperation.ANY, AclPermissionType.ANY));
        AclBindingFilter match = new AclBindingFilter(new ResourcePatternFilter(ResourceType.TOPIC, x("t") + "more", PatternType.MATCH), AccessControlEntryFilter.ANY);
        pause();
        one("describeAcls", () -> admin.describeAcls(mine).values(), all -> list(all, String::valueOf));
        one("describeAcls match", () -> admin.describeAcls(match).values(), all -> list(all, String::valueOf));
        Function<DeleteAclsResult.FilterResults, String> gone = r -> list(r.values(), v -> v.binding() + " " + (v.exception() == null ? "done" : error(v.exception())));
        each("deleteAcls", () -> admin.deleteAcls(List.of(match, mine)).values(), gone);
        pause();
        one("describeAcls after", () -> admin.describeAcls(mine).values(), all -> list(all, String::valueOf));
    }

    static void configs() {
        ConfigResource topic = new ConfigResource(ConfigResource.Type.TOPIC, x("a")), missing = new ConfigResource(ConfigResource.Type.TOPIC, "missing"), broker = new ConfigResource(ConfigResource.Type.BROKER, "1"), all = new ConfigResource(ConfigResource.Type.BROKER, ""),
            logger = new ConfigResource(ConfigResource.Type.BROKER_LOGGER, "1"), group = new ConfigResource(ConfigResource.Type.GROUP, x("g")), metrics = new ConfigResource(ConfigResource.Type.CLIENT_METRICS, x("m")), word = new ConfigResource(ConfigResource.Type.BROKER, "word");
        each("incrementalAlterConfigs", () -> admin.incrementalAlterConfigs(Map.of(
            topic, List.of(op("retention.ms", "5000", AlterConfigOp.OpType.SET), op("cleanup.policy", "compact", AlterConfigOp.OpType.APPEND)),
            missing, List.of(op("retention.ms", "5000", AlterConfigOp.OpType.SET)), group, List.of(op("consumer.session.timeout.ms", "50000", AlterConfigOp.OpType.SET)),
            metrics, List.of(op("interval.ms", "1000", AlterConfigOp.OpType.SET), op("metrics", "org.apache", AlterConfigOp.OpType.SET)), logger, List.of(op("kafka." + x("log"), "DEBUG", AlterConfigOp.OpType.SET)),
            all, List.of(op("log.cleaner.threads", "2", AlterConfigOp.OpType.SET)))).values());
        each("incrementalAlterConfigs bad", () -> admin.incrementalAlterConfigs(Map.of(topic, List.of(op("retention.ms", "word", AlterConfigOp.OpType.SET)), all, List.of(op("node.id", "3", AlterConfigOp.OpType.SET)))).values());
        each("incrementalAlterConfigs validate", () -> admin.incrementalAlterConfigs(Map.of(topic, List.of(op("retention.ms", "1", AlterConfigOp.OpType.SET))), new AlterConfigsOptions().validateOnly(true)).values());
        each("incrementalAlterConfigs word", () -> admin.incrementalAlterConfigs(Map.of(word, List.of(op("retention.ms", "1", AlterConfigOp.OpType.SET)))).values());
        pause();
        DescribeConfigsOptions full = new DescribeConfigsOptions().includeSynonyms(true).includeDocumentation(true);
        each("describeConfigs", () -> admin.describeConfigs(List.of(topic, missing, all, group, metrics), full).values(), c -> list(c.entries(), e -> entry(e, true)));
        each("describeConfigs broker", () -> admin.describeConfigs(List.of(broker), full).values(), c -> list(c.entries(), e -> entry(e, true)));
        each("describeConfigs plain", () -> admin.describeConfigs(List.of(topic)).values(), c -> list(c.entries(), e -> entry(e, true)));
        each("describeConfigs logger", () -> admin.describeConfigs(List.of(logger)).values(), c -> list(c.entries().stream().filter(e -> e.name().equals("root") || e.name().contains(side)).toList(), e -> entry(e, true)));
        each("describeConfigs nobody", () -> admin.describeConfigs(List.of(new ConfigResource(ConfigResource.Type.BROKER, "9")), new DescribeConfigsOptions().timeoutMs(1200)).values(), c -> "");
        each("incrementalAlterConfigs back", () -> admin.incrementalAlterConfigs(Map.of(topic, List.of(op("retention.ms", null, AlterConfigOp.OpType.DELETE), op("cleanup.policy", "delete", AlterConfigOp.OpType.SUBTRACT)), all, List.of(op("log.cleaner.threads", null, AlterConfigOp.OpType.DELETE)))).values());
        pause();
        each("describeConfigs after", () -> admin.describeConfigs(List.of(topic, all)).values(), c -> list(c.entries().stream().filter(e -> !e.isDefault()).toList(), e -> entry(e, true)));
        for (var kinds : List.of(Set.<ConfigResource.Type>of(), Set.of(ConfigResource.Type.CLIENT_METRICS), Set.of(ConfigResource.Type.TOPIC, ConfigResource.Type.GROUP, ConfigResource.Type.BROKER), Set.of(ConfigResource.Type.UNKNOWN)))
            one("listConfigResources " + kinds.size(), () -> admin.listConfigResources(kinds, new ListConfigResourcesOptions()).all(), r -> list(r.stream().filter(c -> c.name().length() < 3 || c.name().startsWith(side)).toList(), String::valueOf));
        one("listClientMetricsResources", () -> admin.listClientMetricsResources().all(), r -> list(r.stream().filter(c -> c.name().startsWith(side)).toList(), c -> c.name()));
    }

    static ClientQuotaEntity entity(String... parts) {
        Map<String, String> m = new HashMap<>();
        for (int i = 0; i < parts.length; i += 2) m.put(parts[i], parts[i + 1]);
        return new ClientQuotaEntity(m);
    }

    static ClientQuotaAlteration quota(ClientQuotaEntity e, String key, Double value) { return new ClientQuotaAlteration(e, List.of(new ClientQuotaAlteration.Op(key, value))); }

    static void users() {
        Function<Map<ClientQuotaEntity, Map<String, Double>>, String> quotas = m -> list(m.entrySet(), e -> quota(e.getKey()) + " " + list(e.getValue().entrySet(), v -> v.getKey() + "=" + v.getValue().longValue()));
        each("alterClientQuotas", () -> admin.alterClientQuotas(List.of(quota(entity("user", x("u")), "producer_byte_rate", 1024.5), quota(entity("user", x("u"), "client-id", null), "consumer_byte_rate", 2e10), quota(entity("user", x("u"), "client-id", x("c")), "nothing", 1.0), quota(entity("odd", x("u")), "producer_byte_rate", 1.0),
            quota(entity("user", x("v")), "request_percentage", 50.0))).values());
        each("alterClientQuotas whole", () -> admin.alterClientQuotas(List.of(quota(entity("user", x("u")), "producer_byte_rate", 1024.0))).values());
        pause();
        one("describeClientQuotas", () -> admin.describeClientQuotas(ClientQuotaFilter.contains(List.of(ClientQuotaFilterComponent.ofEntity("user", x("u"))))).entities(), quotas);
        one("describeClientQuotas strict", () -> admin.describeClientQuotas(ClientQuotaFilter.containsOnly(List.of(ClientQuotaFilterComponent.ofEntity("user", x("u"))))).entities(), quotas);
        one("describeClientQuotas default", () -> admin.describeClientQuotas(ClientQuotaFilter.contains(List.of(ClientQuotaFilterComponent.ofEntity("user", x("u")), ClientQuotaFilterComponent.ofDefaultEntity("client-id")))).entities(), quotas);
        one("describeClientQuotas any", () -> admin.describeClientQuotas(ClientQuotaFilter.contains(List.of(ClientQuotaFilterComponent.ofEntityType("client-id")))).entities(), m -> "" + (m.size() > 0));
        one("describeClientQuotas bad", () -> admin.describeClientQuotas(ClientQuotaFilter.contains(List.of(ClientQuotaFilterComponent.ofEntityType("odd")))).entities(), quotas);
        each("alterClientQuotas validate", () -> admin.alterClientQuotas(List.of(quota(entity("user", x("w")), "producer_byte_rate", 1.0)), new AlterClientQuotasOptions().validateOnly(true)).values());
        each("alterClientQuotas away", () -> admin.alterClientQuotas(List.of(quota(entity("user", x("u")), "producer_byte_rate", null), quota(entity("user", x("u"), "client-id", null), "consumer_byte_rate", null))).values());
        pause();
        one("describeClientQuotas after", () -> admin.describeClientQuotas(ClientQuotaFilter.contains(List.of(ClientQuotaFilterComponent.ofEntity("user", x("u"))))).entities(), quotas);
        byte[] salt = "abcdefgh".getBytes(), password = "throwaway".getBytes();
        ScramCredentialInfo small = new ScramCredentialInfo(ScramMechanism.SCRAM_SHA_256, 4096), big = new ScramCredentialInfo(ScramMechanism.SCRAM_SHA_512, 5000);
        each("alterUserScramCredentials", () -> admin.alterUserScramCredentials(List.of(new UserScramCredentialUpsertion(x("u"), small, password, salt), new UserScramCredentialUpsertion(x("few"), new ScramCredentialInfo(ScramMechanism.SCRAM_SHA_256, 10), password, salt),
            new UserScramCredentialDeletion(x("none"), ScramMechanism.SCRAM_SHA_256), new UserScramCredentialUpsertion("", small, password, salt), new UserScramCredentialUpsertion(x("empty"), small, new byte[0], salt), new UserScramCredentialDeletion(x("odd"), ScramMechanism.UNKNOWN),
            new UserScramCredentialUpsertion(x("twice"), small, password, salt), new UserScramCredentialDeletion(x("twice"), ScramMechanism.SCRAM_SHA_256))).values());
        each("alterUserScramCredentials second", () -> admin.alterUserScramCredentials(List.of(new UserScramCredentialUpsertion(x("u"), big, password, salt))).values());
        pause();
        DescribeUserScramCredentialsResult r = admin.describeUserScramCredentials(List.of(x("u"), x("none")));
        for (String user : List.of(x("u"), x("none"))) one("describeUserScramCredentials " + user, () -> r.description(user), d -> list(d.credentialInfos(), String::valueOf));
        one("describeUserScramCredentials all", () -> admin.describeUserScramCredentials().all(), m -> list(m.values().stream().filter(d -> d.name().startsWith(side)).toList(), d -> d.name() + " " + list(d.credentialInfos(), String::valueOf)));
        one("describeUserScramCredentials twice", () -> admin.describeUserScramCredentials(List.of(x("u"), x("u"))).description(x("u")), d -> "" + d);
        each("alterUserScramCredentials away", () -> admin.alterUserScramCredentials(List.of(new UserScramCredentialDeletion(x("u"), ScramMechanism.SCRAM_SHA_256))).values());
        one("createDelegationToken", () -> admin.createDelegationToken().delegationToken());
        one("createDelegationToken owner", () -> admin.createDelegationToken(new CreateDelegationTokenOptions().owner(new KafkaPrincipal("User", "a")).renewers(List.of(new KafkaPrincipal("User", "b"))).maxLifetimeMs(5000)).delegationToken());
        one("renewDelegationToken", () -> admin.renewDelegationToken(new byte[] {1, 2}).expiryTimestamp());
        one("expireDelegationToken", () -> admin.expireDelegationToken(new byte[] {1, 2}).expiryTimestamp());
        one("describeDelegationToken", () -> admin.describeDelegationToken().delegationTokens(), t -> "" + t);
    }

    static void cluster() throws Exception {
        Function<DescribeClusterResult, String> show = r -> { try { return ids(r.nodes().get()) + " " + r.controller().get().id() + " " + r.clusterId().get().length() + " " + ops(r.authorizedOperations().get()); } catch (Exception e) { return error(e); } };
        say("describeCluster", show.apply(admin.describeCluster()));
        say("describeCluster more", show.apply(admin.describeCluster(new DescribeClusterOptions().includeAuthorizedOperations(true).includeFencedBrokers(true))));
        cluster("");
        one("describeFeatures node", () -> admin.describeFeatures(new DescribeFeaturesOptions().nodeId(1)).featureMetadata(), AdminCases::features);
        one("describeFeatures nobody", () -> admin.describeFeatures(new DescribeFeaturesOptions().nodeId(9).timeoutMs(1200)).featureMetadata(), AdminCases::features);
        FeatureUpdate high = new FeatureUpdate((short) 99, FeatureUpdate.UpgradeType.UPGRADE);
        each("updateFeatures high", () -> admin.updateFeatures(Map.of("group.version", high), new UpdateFeaturesOptions()).values());
        each("updateFeatures unknown", () -> admin.updateFeatures(Map.of("odd", high), new UpdateFeaturesOptions()).values());
        each("updateFeatures same", () -> admin.updateFeatures(Map.of("group.version", new FeatureUpdate((short) 1, FeatureUpdate.UpgradeType.UPGRADE)), new UpdateFeaturesOptions().validateOnly(true)).values());
        each("updateFeatures down", () -> admin.updateFeatures(Map.of("group.version", new FeatureUpdate((short) 0, FeatureUpdate.UpgradeType.SAFE_DOWNGRADE)), new UpdateFeaturesOptions().validateOnly(true)).values());
        each("updateFeatures none", () -> admin.updateFeatures(Map.of(), new UpdateFeaturesOptions()).values());
        each("updateFeatures blank", () -> admin.updateFeatures(Map.of(" ", high), new UpdateFeaturesOptions()).values());
        each("updateFeatures zero", () -> admin.updateFeatures(Map.of("a", new FeatureUpdate((short) 0, FeatureUpdate.UpgradeType.UPGRADE)), new UpdateFeaturesOptions()).values());
        one("clientInstanceId", () -> KafkaFuture.completedFuture(admin.clientInstanceId(java.time.Duration.ofSeconds(1))));
    }

    static String features(FeatureMetadata f) { return list(f.finalizedFeatures().entrySet(), e -> e.getKey() + " " + e.getValue().minVersionLevel() + "-" + e.getValue().maxVersionLevel()) + " " + f.finalizedFeaturesEpoch().isPresent() + " " + list(f.supportedFeatures().entrySet(), e -> e.getKey() + " " + e.getValue().minVersion() + "-" + e.getValue().maxVersion()); }

    // The operations that work with brokers and with controllers.
    static void cluster(String where) {
        one("describeFeatures" + where, () -> admin.describeFeatures().featureMetadata(), AdminCases::features);
        one("describeMetadataQuorum" + where, () -> admin.describeMetadataQuorum().quorumInfo(), q -> q.leaderId() + " " + (q.leaderEpoch() > 0) + " " + (q.highWatermark() > 0) + " " + list(q.voters(), AdminCases::replica) + " " + list(q.observers(), AdminCases::replica) + " " + list(q.nodes().values(), n -> n.nodeId() + " " + list(n.endpoints(), e -> e.listener() + " " + e.host() + " " + e.port())));
        one("unregisterBroker" + where, () -> admin.unregisterBroker(99).all());
        one("unregisterController" + where, () -> admin.unregisterController(99).all());
        one("addRaftVoter" + where, () -> admin.addRaftVoter(2, new Uuid(1, 2), Set.of(new RaftVoterEndpoint("CONTROLLER", "localhost", 1)), new AddRaftVoterOptions()).all());
        one("addRaftVoter cluster" + where, () -> admin.addRaftVoter(2, new Uuid(1, 2), Set.of(new RaftVoterEndpoint("CONTROLLER", "localhost", 1)), new AddRaftVoterOptions().setClusterId(Optional.of("odd"))).all());
        one("removeRaftVoter" + where, () -> admin.removeRaftVoter(2, new Uuid(1, 2)).all());
    }

    static void groups() throws Exception {
        Function<GroupListing, String> listing = g -> g.groupId() + " " + or(g.type()) + " '" + g.protocol() + "' " + or(g.groupState());
        Function<Collection<GroupListing>, String> own = all -> list(all.stream().filter(g -> g.groupId().startsWith("st-")).toList(), listing);
        one("listGroups", () -> admin.listGroups().all(), own);
        one("listGroups consumers", () -> admin.listGroups(ListGroupsOptions.forConsumerGroups()).all(), own);
        one("listGroups share", () -> admin.listGroups(ListGroupsOptions.forShareGroups()).all(), own);
        one("listGroups streams", () -> admin.listGroups(ListGroupsOptions.forStreamsGroups()).all(), own);
        one("listGroups empty", () -> admin.listGroups(new ListGroupsOptions().inGroupStates(Set.of(GroupState.EMPTY))).all(), own);
        one("listConsumerGroups", () -> admin.listConsumerGroups().all(), all -> list(all.stream().filter(g -> g.groupId().startsWith("st-")).toList(), g -> g.groupId() + " " + or(g.type()) + " " + g.isSimpleConsumerGroup() + " " + or(g.groupState())));
        List<String> ids = List.of("st-consumer", "st-classic", "st-empty", "st-share", "st-streams", "st-missing");
        each("describeConsumerGroups", () -> admin.describeConsumerGroups(ids, new DescribeConsumerGroupsOptions().includeAuthorizedOperations(true)).describedGroups(), g -> g.groupId() + " " + g.isSimpleConsumerGroup() + " " + g.partitionAssignor() + " " + g.type() + " " + g.groupState() + " at " + g.coordinator() + " " + ops(g.authorizedOperations())
            + " " + or(g.groupEpoch()) + " " + or(g.targetAssignmentEpoch()) + " " + list(g.members(), AdminCases::member));
        each("describeClassicGroups", () -> admin.describeClassicGroups(ids).describedGroups(), g -> g.groupId() + " '" + g.protocol() + "' " + g.protocolData() + " " + g.state() + " at " + g.coordinator() + " " + ops(g.authorizedOperations()) + " " + list(g.members(), AdminCases::member));
        each("describeShareGroups", () -> admin.describeShareGroups(ids, new DescribeShareGroupsOptions().includeAuthorizedOperations(true)).describedGroups(), g -> g.groupId() + " " + g.groupState() + " at " + g.coordinator() + " " + ops(g.authorizedOperations()) + " " + g.groupEpoch() + " " + g.targetAssignmentEpoch()
            + " " + list(g.members(), m -> m.consumerId() + " " + or(m.rackId()) + " " + m.clientId() + " " + m.host() + " " + partitions(m.assignment().topicPartitions()) + " " + m.memberEpoch()));
        each("describeStreamsGroups", () -> admin.describeStreamsGroups(ids, new DescribeStreamsGroupsOptions().includeAuthorizedOperations(true).includeTopologyDescription(true)).describedGroups(), g -> g.groupId() + " " + g.groupState() + " at " + g.coordinator() + " " + ops(g.authorizedOperations()) + " " + g.groupEpoch() + " " + g.targetAssignmentEpoch() + " " + g.topologyEpoch() + " " + or(g.assignorName())
            + " " + list(g.subtopologies(), s -> s.subtopologyId() + " " + list(s.sourceTopics(), t -> t) + list(s.repartitionSinkTopics(), t -> t) + topics(s.stateChangelogTopics()) + topics(s.repartitionSourceTopics()))
            + " " + list(g.members(), m -> m.memberId() + " " + m.memberEpoch() + " " + or(m.instanceId()) + " " + or(m.rackId()) + " " + m.clientId() + " " + m.clientHost() + " " + m.topologyEpoch() + " " + m.processId() + " " + m.userEndpoint().map(e -> e.host() + ":" + e.port()).orElse("none") + " " + new TreeMap<>(m.clientTags())
                + " " + taskOffsets(m.taskOffsets()) + taskOffsets(m.taskEndOffsets()) + " " + tasks(m.assignment()) + " " + tasks(m.targetAssignment()) + " " + m.isClassic())
            + " " + g.topologyDescriptionStatus() + " " + g.topologyDescription().map(t -> list(t.subtopologies(), s -> s.id() + " " + list(s.nodes(), AdminCases::node)) + " " + list(t.globalStores(), s -> node(s.source()) + " " + node(s.processor()))).orElse("none"));
        Map<String, ListConsumerGroupOffsetsSpec> asked = Map.of("st-empty", new ListConsumerGroupOffsetsSpec(), "st-missing", new ListConsumerGroupOffsetsSpec(), "st-classic", new ListConsumerGroupOffsetsSpec().topicPartitions(List.of(tp("st-a", 0), tp("missing", 0))));
        for (boolean stable : List.of(false, true)) {
            var r = admin.listConsumerGroupOffsets(asked, new ListConsumerGroupOffsetsOptions().requireStable(stable));
            for (String g : new TreeSet<>(asked.keySet())) one("listConsumerGroupOffsets " + stable + " " + g, () -> r.partitionsToOffsetAndMetadata(g), AdminCases::offsets);
        }
        one("listStreamsGroupOffsets", () -> admin.listStreamsGroupOffsets(Map.of("st-empty", new ListStreamsGroupOffsetsSpec())).partitionsToOffsetAndMetadata("st-empty"), AdminCases::offsets);
        Map<TopicPartition, OffsetAndMetadata> some = Map.of(tp("st-a", 0), new OffsetAndMetadata(7, Optional.of(3), "mine"), tp("st-a", 1), new OffsetAndMetadata(8), tp("missing", 0), new OffsetAndMetadata(1), tp("st-a", 2), new OffsetAndMetadata(1, "x".repeat(5000)));
        for (String g : List.of(x("g"), "st-consumer")) {
            var r = admin.alterConsumerGroupOffsets(g, some);
            for (TopicPartition p : some.keySet().stream().sorted(Comparator.comparing(String::valueOf)).toList()) one("alterConsumerGroupOffsets " + g + " " + p, () -> r.partitionResult(p));
        }
        one("alterStreamsGroupOffsets", () -> admin.alterStreamsGroupOffsets(x("s"), Map.of(tp("st-a", 0), new OffsetAndMetadata(7))).partitionResult(tp("st-a", 0)));
        one("listConsumerGroupOffsets after", () -> admin.listConsumerGroupOffsets(x("g")).partitionsToOffsetAndMetadata(), AdminCases::offsets);
        for (String g : List.of(x("g"), "st-missing", "st-classic")) {
            Set<TopicPartition> two = Set.of(tp("st-a", 1), tp("missing", 0));
            var r = admin.deleteConsumerGroupOffsets(g, two);
            for (TopicPartition p : List.of(tp("missing", 0), tp("st-a", 1))) one("deleteConsumerGroupOffsets " + g + " " + p, () -> r.partitionResult(p));
        }
        one("deleteStreamsGroupOffsets", () -> admin.deleteStreamsGroupOffsets(x("s"), Set.of(tp("st-a", 0))).partitionResult(tp("st-a", 0)));
        each("deleteConsumerGroups", () -> admin.deleteConsumerGroups(List.of(x("g"), "st-missing", "st-consumer", "st-classic")).deletedGroups());
        each("deleteStreamsGroups", () -> admin.deleteStreamsGroups(List.of(x("s"), "st-streams")).deletedGroups());
        Function<Map<TopicPartition, SharePartitionOffsetInfo>, String> shares = m -> list(m.entrySet(), e -> e.getKey() + " " + (e.getValue() == null ? "none" : e.getValue().startOffset() + " " + or(e.getValue().leaderEpoch()) + " " + or(e.getValue().lag())));
        for (String g : List.of(x("share"), "st-share", "st-classic")) {
            var r = admin.alterShareGroupOffsets(g, Map.of(tp("st-a", 0), 3L, tp("missing", 0), 1L));
            for (TopicPartition p : List.of(tp("missing", 0), tp("st-a", 0))) one("alterShareGroupOffsets " + g + " " + p, () -> r.partitionResult(p));
        }
        for (String g : List.of(x("share"), "st-missing", "st-classic")) {
            one("listShareGroupOffsets " + g, () -> admin.listShareGroupOffsets(Map.of(g, new ListShareGroupOffsetsSpec())).partitionsToOffsetInfo(g), shares);
            one("listShareGroupOffsets some " + g, () -> admin.listShareGroupOffsets(Map.of(g, new ListShareGroupOffsetsSpec().topicPartitions(List.of(tp("st-a", 0), tp("st-a", 2), tp("missing", 0))))).partitionsToOffsetInfo(g), shares);
        }
        for (String g : List.of(x("share"), "st-share", "st-missing")) {
            var r = admin.deleteShareGroupOffsets(g, Set.of("st-a", "missing"));
            for (String t : List.of("missing", "st-a")) one("deleteShareGroupOffsets " + g + " " + t, () -> r.topicResult(t));
        }
        each("deleteShareGroups", () -> admin.deleteShareGroups(List.of(x("share"), "st-share", "st-missing", "st-classic")).deletedGroups());
        var first = admin.removeMembersFromConsumerGroup(x("members"), new RemoveMembersFromConsumerGroupOptions(List.of(new MemberToRemove("first"), new MemberToRemove("odd"))));
        for (String m : List.of("first", "odd")) one("removeMembersFromConsumerGroup " + m, () -> first.memberResult(new MemberToRemove(m)));
        one("removeMembersFromConsumerGroup all", () -> admin.removeMembersFromConsumerGroup(x("members"), new RemoveMembersFromConsumerGroupOptions()).all());
        one("removeMembersFromConsumerGroup missing", () -> admin.removeMembersFromConsumerGroup("st-missing", new RemoveMembersFromConsumerGroupOptions(List.of(new MemberToRemove("first")))).memberResult(new MemberToRemove("first")));
        one("removeMembersFromConsumerGroup all missing", () -> admin.removeMembersFromConsumerGroup("st-missing", new RemoveMembersFromConsumerGroupOptions()).all());
    }

    static void transactions() {
        Function<TransactionDescription, String> show = t -> t.coordinatorId() + " " + t.state() + " " + (t.producerId() >= 0) + " " + t.producerEpoch() + " " + t.transactionTimeoutMs() + " " + t.transactionStartTimeMs().isPresent() + " " + partitions(t.topicPartitions());
        DescribeTransactionsResult r = admin.describeTransactions(List.of("st-txn", "st-missing"));
        for (String id : List.of("st-missing", "st-txn")) one("describeTransactions " + id, () -> r.description(id), show);
        Function<Collection<TransactionListing>, String> all = l -> list(l.stream().filter(t -> t.transactionalId().startsWith("st-")).toList(), t -> t.transactionalId() + " " + (t.producerId() >= 0) + " " + t.state());
        one("listTransactions", () -> admin.listTransactions().allByBrokerId(), m -> list(m.entrySet(), e -> e.getKey() + " " + all.apply(e.getValue())));
        one("listTransactions ongoing", () -> admin.listTransactions(new ListTransactionsOptions().filterStates(Set.of(TransactionState.ONGOING)).filterOnTransactionalIdPattern("st-.*").filterOnDuration(1)).all(), all);
        one("listTransactions empty", () -> admin.listTransactions(new ListTransactionsOptions().filterStates(Set.of(TransactionState.EMPTY))).all(), all);
        one("listTransactions long", () -> admin.listTransactions(new ListTransactionsOptions().filterOnDuration(3600000)).all(), all);
        one("listTransactions producers", () -> admin.listTransactions(new ListTransactionsOptions().filterProducerIds(Set.of(999999L))).all(), all);
        one("listTransactions pattern", () -> admin.listTransactions(new ListTransactionsOptions().filterOnTransactionalIdPattern("(")).all(), all);
        // An empty id is left out: it ends the thread of the Java client, and the call never returns.
        FenceProducersResult f = admin.fenceProducers(List.of(x("p"), x("q")));
        for (String id : List.of(x("p"), x("q"))) one("fenceProducers " + id, () -> f.epochId(id), e -> "" + e);
        one("fenceProducers again", () -> admin.fenceProducers(List.of(x("p"))).epochId(x("p")), e -> "" + e);
        one("forceTerminateTransaction", () -> admin.forceTerminateTransaction(x("p")).result());
    }

    static void controllers() {
        one("controllers describeCluster", () -> admin.describeCluster().nodes(), AdminCases::ids);
        one("controllers describeCluster fenced", () -> admin.describeCluster(new DescribeClusterOptions().includeFencedBrokers(true)).nodes(), AdminCases::ids);
        cluster(" controllers");
        one("controllers listTopics", () -> admin.listTopics().names(), n -> "");
        each("controllers createTopics", () -> admin.createTopics(List.of(new NewTopic(x("z"), 1, (short) 1))).values());
        each("controllers describeConsumerGroups", () -> admin.describeConsumerGroups(List.of("st-empty")).describedGroups(), g -> "");
        ConfigResource all = new ConfigResource(ConfigResource.Type.BROKER, "");
        each("controllers incrementalAlterConfigs", () -> admin.incrementalAlterConfigs(Map.of(all, List.of(op("log.cleaner.threads", "3", AlterConfigOp.OpType.SET)))).values());
        pause();
        each("controllers describeConfigs", () -> admin.describeConfigs(List.of(all)).values(), c -> list(c.entries(), e -> entry(e, true)));
        each("controllers incrementalAlterConfigs back", () -> admin.incrementalAlterConfigs(Map.of(all, List.of(op("log.cleaner.threads", null, AlterConfigOp.OpType.DELETE)))).values());
        one("controllers listPartitionReassignments", () -> admin.listPartitionReassignments().reassignments(), m -> list(m.entrySet(), e -> e.getKey() + " " + e.getValue()));
        one("controllers describeAcls", () -> admin.describeAcls(AclBindingFilter.ANY).values(), a -> "" + a.size());
        each("controllers updateFeatures", () -> admin.updateFeatures(Map.of("odd", new FeatureUpdate((short) 9, FeatureUpdate.UpgradeType.UPGRADE)), new UpdateFeaturesOptions()).values());
    }

    public static void main(String[] args) throws Exception {
        side = args[0];
        admin = Admin.create(Map.of("bootstrap.servers", args[1], "client.id", "cases"));
        topics();
        partitions();
        acls();
        configs();
        users();
        cluster();
        groups();
        transactions();
        admin.close();
        admin = Admin.create(Map.of("bootstrap.controllers", args[2], "client.id", "cases"));
        controllers();
        admin.close();
    }
}
