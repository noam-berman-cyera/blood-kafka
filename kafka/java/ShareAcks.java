import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import org.apache.kafka.clients.consumer.AcknowledgeType;
import org.apache.kafka.clients.consumer.internals.Acknowledgements;
import org.apache.kafka.common.TopicIdPartition;
import org.apache.kafka.common.Uuid;

/** Prints what share_acks_tests.blood expects: ranges, and the order of partitions in a HashMap. */
public class ShareAcks {
    static String ranges(int first, int... types) {
        Acknowledgements a = Acknowledgements.empty();
        for (int i = 0; i < types.length; i++) {
            if (types[i] == 0) a.addGap(first + i); else a.add(first + i, AcknowledgeType.forId((byte) types[i]));
        }
        List<String> out = new ArrayList<>();
        a.getAcknowledgementBatches().forEach(b -> out.add(b.firstOffset() + "-" + b.lastOffset() + ":" + b.acknowledgeTypes()));
        return String.join(" ", out);
    }

    public static void main(String[] args) {
        System.out.println(ranges(5, 1, 1, 1));
        System.out.println(ranges(5, 1, 2, 1));
        System.out.println(ranges(0, 2, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 3));
        System.out.println(ranges(0, 2, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 3, 3));
        Map<TopicIdPartition, Integer> map = new HashMap<>();
        String[] topics = {"orders", "a", "orders", "payments", "a"};
        int[] partitions = {0, 3, 1, 0, 0};
        for (int i = 0; i < topics.length; i++) map.put(new TopicIdPartition(new Uuid(1, 2), partitions[i], topics[i]), i);
        List<String> out = new ArrayList<>();
        map.keySet().forEach(t -> out.add(t.topic() + "-" + t.partition()));
        System.out.println(String.join(" ", out));
    }
}
