import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.net.InetSocketAddress;
import java.net.Socket;
import java.nio.ByteBuffer;
import java.util.HashSet;
import org.apache.kafka.common.message.ApiVersionsRequestData;
import org.apache.kafka.common.message.ApiVersionsResponseData;
import org.apache.kafka.common.message.RequestHeaderData;
import org.apache.kafka.common.message.ResponseHeaderData;
import org.apache.kafka.common.protocol.ByteBufferAccessor;
import org.apache.kafka.common.protocol.Errors;
import org.apache.kafka.common.protocol.MessageUtil;
import org.apache.kafka.common.protocol.types.RawTaggedField;

import static org.apache.kafka.common.protocol.ApiKeys.API_VERSIONS;
import static org.apache.kafka.common.protocol.Errors.*;

/** Local Kafka 4.4.0 broker probe. One connection includes fallback and recovery. */
public final class ApiVersionsProbe {
    private final DataInputStream in;
    private final DataOutputStream out;
    private final int max;
    private int correlation = -124200;

    private ApiVersionsProbe(Socket socket, int max) throws Exception {
        in = new DataInputStream(socket.getInputStream());
        out = new DataOutputStream(socket.getOutputStream());
        this.max = max;
    }

    private static ApiVersionsRequestData identity(String cluster, int node) {
        return new ApiVersionsRequestData().setClientSoftwareName("sdk-probe")
                .setClientSoftwareVersion("4.4.0").setClusterId(cluster).setNodeId(node);
    }

    private static void require(boolean ok, String detail) {
        if (!ok) throw new AssertionError(detail);
    }

    private void check(String label, int version, ApiVersionsRequestData body, Errors error) throws Exception {
        int id = ++correlation;
        var header = new RequestHeaderData().setRequestApiKey(API_VERSIONS.id)
                .setRequestApiVersion((short) version).setCorrelationId(id).setClientId("kip1242");
        if (label.equals("tagged")) {
            header.unknownTaggedFields().add(new RawTaggedField(43, new byte[]{1, 2}));
            body.unknownTaggedFields().add(new RawTaggedField(77, new byte[]{3, 4, 5}));
        }
        // Version 6 is deliberately unsupported. Only its header claims v6.
        short schema = (short) Math.min(5, version);
        byte[] h = MessageUtil.toByteBufferAccessor(header, API_VERSIONS.requestHeaderVersion(schema)).buffer().array();
        byte[] b = MessageUtil.toByteBufferAccessor(body, schema).buffer().array();
        out.writeInt(h.length + b.length);
        out.write(h);
        out.write(b);
        out.flush();

        int length = in.readInt();
        require(length >= 6 && length <= 1_048_576, label + " invalid frame length " + length);
        byte[] bytes = new byte[length];
        in.readFully(bytes);
        var wire = new ByteBufferAccessor(ByteBuffer.wrap(bytes));
        short reply = error == UNSUPPORTED_VERSION ? 0 : schema;
        var rh = new ResponseHeaderData(wire, API_VERSIONS.responseHeaderVersion(reply));
        require(rh.correlationId() == id, label + " bad correlation");
        var data = new ApiVersionsResponseData(wire, reply);
        require(!wire.buffer().hasRemaining() && data.unknownTaggedFields().isEmpty(),
                label + " trailing bytes or unexpected response tags");
        require(data.errorCode() == error.code(), label + " expected " + error + " got " + data.errorCode());
        require(data.throttleTimeMs() == 0, label + " unexpected throttle");
        var seen = new HashSet<Short>();
        for (var key : data.apiKeys()) {
            require(seen.add(key.apiKey()) && key.minVersion() >= 0 && key.minVersion() <= key.maxVersion()
                    && key.unknownTaggedFields().isEmpty(), label + " invalid key " + key);
        }
        var av = data.apiKeys().find(API_VERSIONS.id);
        if (error == NONE || error == UNSUPPORTED_VERSION) {
            require(av != null && av.minVersion() == 0 && av.maxVersion() == max, label + " bad range " + av);
            require((error == NONE || max == 4) ? seen.size() > 1 : seen.size() == 1, label + " incorrect key set " + seen);
        } else {
            require(seen.isEmpty(), label + " unexpected keys " + seen);
        }
        System.out.printf("%s id=%d v%d->v%d error=%d keys=%d range=%s%n",
                label, id, version, reply, data.errorCode(), seen.size(), av == null ? "-" : "0-" + max);
    }

    private void run(String cluster, int node) throws Exception {
        check("bootstrap", 5, identity(null, -1), max == 4 ? UNSUPPORTED_VERSION : NONE);
        if (max == 5) {
            check("exact", 5, identity(cluster, node), NONE);
            check("tagged", 5, identity(cluster, node), NONE);
            check("cluster-only", 5, identity(cluster, -1), INVALID_REQUEST);
            check("node-only", 5, identity(null, node), INVALID_REQUEST);
            check("wrong-cluster", 5, identity(cluster + "X", node), REBOOTSTRAP_REQUIRED);
            check("wrong-node", 5, identity(cluster, node ^ 1), REBOOTSTRAP_REQUIRED);
            check("negative-node", 5, identity(cluster, -2), REBOOTSTRAP_REQUIRED);
            check("empty-cluster", 5, identity("", node), REBOOTSTRAP_REQUIRED);
            check("bad-name", 5, identity(cluster, node).setClientSoftwareName("bad_name"), INVALID_REQUEST);
            check("bad-version-first", 5, identity(cluster, node ^ 1).setClientSoftwareVersion("1."), INVALID_REQUEST);
        }
        check("unsupported", 6, identity(null, -1), UNSUPPORTED_VERSION);
        check("retry", 4, identity(null, -1), NONE);
    }

    public static void main(String[] args) throws Exception {
        if (args.length < 3 || args.length > 4 || !args[0].matches("127[.]0[.]0[.]1:[0-9]+")
                || (args.length == 4 && !args[3].equals("legacy"))) {
            throw new IllegalArgumentException("127.0.0.1:port cluster-id node-id [legacy]");
        }
        try (var socket = new Socket()) {
            socket.connect(new InetSocketAddress("127.0.0.1", Integer.parseInt(args[0].split(":")[1])), 5000);
            socket.setSoTimeout(5000);
            socket.setTcpNoDelay(true);
            new ApiVersionsProbe(socket, args.length == 4 ? 4 : 5).run(args[1], Integer.parseInt(args[2]));
        }
    }
}
