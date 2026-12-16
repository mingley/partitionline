import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.net.Socket;
import java.nio.ByteBuffer;
import java.util.Arrays;
import org.apache.kafka.common.message.DescribeClusterRequestData;
import org.apache.kafka.common.message.DescribeClusterResponseData;
import org.apache.kafka.common.message.RequestHeaderData;
import org.apache.kafka.common.message.ResponseHeaderData;
import org.apache.kafka.common.protocol.Errors;
import org.apache.kafka.common.protocol.Message;
import org.apache.kafka.common.protocol.MessageUtil;
import org.apache.kafka.common.protocol.ByteBufferAccessor;

final class DiscoveryOracle {
    static byte[] encode(Message message, short version) {
        ByteBuffer b = MessageUtil.toByteBufferAccessor(message, version).buffer();
        byte[] encoded = new byte[b.remaining()];
        b.get(encoded);
        return encoded;
    }
    public static void main(String[] args) throws Exception {
        int port = Integer.parseInt(args[0]), count = 0;
        try (Socket socket = new Socket("127.0.0.1", port)) {
            socket.setSoTimeout(3000);
            DataInputStream in = new DataInputStream(socket.getInputStream());
            DataOutputStream out = new DataOutputStream(socket.getOutputStream());
            for (short version = 0; version <= 2; version++) {
                for (byte endpoint : new byte[] {1, 2, 99, -1}) {
                    if (version == 0 && endpoint != 1) continue;
                    for (boolean includeOps : new boolean[] {false, true}) {
                        for (boolean fenced : new boolean[] {false, true}) {
                            if (version < 2 && fenced) continue;
                            int cid = -3000 - count;
                            RequestHeaderData requestHeader = new RequestHeaderData().setRequestApiKey((short) 60)
                                .setRequestApiVersion(version).setCorrelationId(cid).setClientId("oracle-ordinary");
                            DescribeClusterRequestData requestBody = new DescribeClusterRequestData()
                                .setIncludeClusterAuthorizedOperations(includeOps).setEndpointType(endpoint)
                                .setIncludeFencedBrokers(fenced);
                            byte[] header = encode(requestHeader, (short) 2);
                            byte[] bytes = encode(requestBody, version);
                            out.writeInt(header.length + bytes.length); out.write(header); out.write(bytes); out.flush();
                            int len = in.readInt();
                            if (len > 4096 || len < 5) throw new AssertionError("response length " + len);
                            byte[] answer = in.readNBytes(len);
                            ResponseHeaderData responseHeader = new ResponseHeaderData().setCorrelationId(cid);
                            DescribeClusterResponseData expected = new DescribeClusterResponseData();
                            if (endpoint == 1) {
                                expected.setClusterId("oracle-rf1").setControllerId(11);
                                expected.brokers().add(new DescribeClusterResponseData.DescribeClusterBroker()
                                    .setBrokerId(11).setHost("127.0.0.1").setPort(port));
                                if (includeOps) expected.setClusterAuthorizedOperations(8096);
                            } else if (endpoint == 2) {
                                expected.setErrorCode(Errors.MISMATCHED_ENDPOINT_TYPE.code())
                                    .setErrorMessage("The request was sent to an endpoint of type BROKER, but we wanted an endpoint of type CONTROLLER");
                            } else {
                                expected.setErrorCode(Errors.UNSUPPORTED_ENDPOINT_TYPE.code())
                                    .setErrorMessage("Unsupported endpoint type " + endpoint);
                            }
                            byte[] wantedHeader = encode(responseHeader, (short) 1);
                            byte[] wantedBody = encode(expected, version);
                            byte[] full = ByteBuffer.allocate(wantedHeader.length + wantedBody.length)
                                .put(wantedHeader).put(wantedBody).array();
                            if (!Arrays.equals(answer, full)) throw new AssertionError(version + "/" + endpoint + " @" + Arrays.mismatch(answer, full));
                            ByteBufferAccessor read = new ByteBufferAccessor(ByteBuffer.wrap(answer));
                            ResponseHeaderData hdr = new ResponseHeaderData(read, (short) 1);
                            DescribeClusterResponseData body = new DescribeClusterResponseData(read, version);
                            if (read.buffer().hasRemaining() || !hdr.equals(responseHeader) || !body.equals(expected)) {
                                throw new AssertionError("failed independent Java decoder");
                            }
                            count++;
                        }
                    }
                }
            }
        }
        if (count != 26) throw new AssertionError(count);
        System.out.println(args[1] + " key 60 v0-2 generated header/body and decoder matches " + count + "/" + count);
    }
}
