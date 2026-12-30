import java.io.*;
import java.net.*;
import java.nio.ByteBuffer;
import org.apache.kafka.common.protocol.*;
import org.apache.kafka.common.record.internal.*;
import org.apache.kafka.common.requests.*;

/**
 * Stands between a client and a broker and prints every request as one line: connection, time, api, version, fields.
 * Proxy.java <listen port> <broker host> <broker port>
 */
public class Proxy {
    static int connections = 0;

    public static void main(String[] args) throws Exception {
        try (ServerSocket server = new ServerSocket(Integer.parseInt(args[0]))) {
            System.out.println("ready");
            while (true) {
                Socket client = server.accept();
                Socket broker = new Socket(args[1], Integer.parseInt(args[2]));
                client.setTcpNoDelay(true);
                broker.setTcpNoDelay(true);
                int id = ++connections;
                new Thread(() -> pump(id, client, broker, true)).start();
                new Thread(() -> pump(id, broker, client, false)).start();
            }
        }
    }

    static void pump(int id, Socket from, Socket to, boolean print) {
        try (from; to) {
            DataInputStream in = new DataInputStream(new BufferedInputStream(from.getInputStream()));
            DataOutputStream out = new DataOutputStream(new BufferedOutputStream(to.getOutputStream()));
            while (true) {
                byte[] frame = new byte[in.readInt()];
                in.readFully(frame);
                if (print) System.out.println(id + "\t" + System.currentTimeMillis() + "\t" + shown(frame));
                out.writeInt(frame.length);
                out.write(frame);
                out.flush();
            }
        } catch (IOException e) {
            if (print) System.out.println(id + "\t" + System.currentTimeMillis() + "\tclosed");
        }
    }

    static String shown(byte[] frame) {
        ByteBuffer buffer = ByteBuffer.wrap(frame);
        try {
            RequestHeader header = RequestHeader.parse(buffer);
            AbstractRequest request = AbstractRequest.parseRequest(header.apiKey(), header.apiVersion(), new ByteBufferAccessor(buffer)).request;
            return header.apiKey() + "\tv" + header.apiVersion() + "\t" + header.clientId() + "\t" + request.data() + batches(request);
        } catch (RuntimeException e) {
            return "unreadable " + e;
        }
    }

    static String batches(AbstractRequest request) {
        if (!(request instanceof ProduceRequest produce)) return "";
        StringBuilder out = new StringBuilder();
        for (var topic : produce.data().topicData())
            for (var partition : topic.partitionData())
                for (var batch : ((MemoryRecords) partition.records()).batches()) {
                    int count = 0;
                    for (var ignored : batch) count++;
                    out.append(" batch(p").append(partition.index()).append(" count=").append(count).append(" codec=").append(batch.compressionType())
                        .append(" producerId=").append(batch.producerId()).append(" producerEpoch=").append(batch.producerEpoch()).append(" sequence=").append(batch.baseSequence())
                        .append(" transactional=").append(batch.isTransactional()).append(" leaderEpoch=").append(batch.partitionLeaderEpoch()).append(')');
                }
        return out.toString();
    }
}
