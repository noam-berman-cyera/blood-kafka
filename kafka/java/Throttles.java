import org.apache.kafka.common.message.ResponseHeaderData;
import org.apache.kafka.common.protocol.ApiKeys;
import org.apache.kafka.common.protocol.ApiMessage;
import org.apache.kafka.common.protocol.ByteBufferAccessor;
import org.apache.kafka.common.protocol.ObjectSerializationCache;
import org.apache.kafka.common.requests.AbstractResponse;

import java.nio.ByteBuffer;
import java.util.HexFormat;

/** Prints an answer of every kind and version that asks for a wait of 12345 ms, the version of its header, and for how long Java's client then waits. */
public class Throttles {
    public static void main(String[] args) throws Exception {
        for (ApiKeys key : ApiKeys.clientApis()) for (short version : key.allVersions()) {
            ApiMessage body = key.messageType.newResponse();
            try {
                body.getClass().getMethod("setThrottleTimeMs", int.class).invoke(body, 12345);
            } catch (NoSuchMethodException e) {
                // This kind never asks for a wait.
            }
            ByteBuffer frame;
            try {
                frame = write(new ResponseHeaderData().setCorrelationId(7), key.responseHeaderVersion(version), body, version);
            } catch (Exception e) {
                System.err.println(key + " " + version + ": " + e);
                continue;
            }
            byte[] bytes = new byte[frame.remaining()];
            frame.duplicate().get(bytes);
            frame.position(key.responseHeaderVersion(version) >= 1 ? 5 : 4);
            AbstractResponse answer = AbstractResponse.parseResponse(key, new ByteBufferAccessor(frame), version);
            int waits = answer.shouldClientThrottle(version) ? answer.throttleTimeMs() : 0;
            System.out.println(key.id + " " + version + " " + key.responseHeaderVersion(version) + " " + waits + " " + HexFormat.of().formatHex(bytes));
        }
    }

    static ByteBuffer write(ApiMessage header, short headerVersion, ApiMessage body, short version) {
        ObjectSerializationCache cache = new ObjectSerializationCache();
        ByteBuffer out = ByteBuffer.allocate(header.size(cache, headerVersion) + body.size(cache, version));
        ByteBufferAccessor to = new ByteBufferAccessor(out);
        header.write(to, cache, headerVersion);
        body.write(to, cache, version);
        out.flip();
        return out;
    }
}
