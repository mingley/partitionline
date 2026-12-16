import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.net.Socket;
import java.nio.ByteBuffer;
import java.util.Collections;
import java.util.List;
import java.util.TreeMap;
import java.util.stream.Collectors;
import org.apache.kafka.common.IsolationLevel;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.message.ListOffsetsRequestData.ListOffsetsPartition;
import org.apache.kafka.common.message.ListOffsetsRequestData.ListOffsetsTopic;
import org.apache.kafka.common.protocol.ApiKeys;
import org.apache.kafka.common.protocol.Errors;
import org.apache.kafka.common.requests.AbstractResponse;
import org.apache.kafka.common.requests.ListOffsetsRequest;
import org.apache.kafka.common.requests.ListOffsetsResponse;
import org.apache.kafka.common.requests.RequestHeader;

/** Fresh local RF1 topic, start offset 0, one or two partitions, no open transactions. */
public final class ListOffsetsProbe {
    private record Case(String name, List<ListOffsetsTopic> blocks) {}

    private static ListOffsetsPartition p(int index, long selector) {
        return new ListOffsetsPartition().setPartitionIndex(index).setTimestamp(selector);
    }

    private static ListOffsetsTopic block(String topic, ListOffsetsPartition... parts) {
        return new ListOffsetsTopic().setName(topic).setPartitions(List.of(parts));
    }

    private static List<Case> cases(String t) {
        String other = t + "-absent";
        return List.of(
            new Case("earliest", List.of(block(t, p(0, -2)))),
            new Case("latest", List.of(block(t, p(0, -1)))),
            new Case("same", List.of(block(t, p(0, -1), p(0, -1)))),
            new Case("bounds", List.of(block(t, p(0, -2), p(0, -1)))),
            new Case("fragments", List.of(block(t, p(1, -1)), block(t, p(0, -1)))),
            new Case("overlap", List.of(block(t, p(0, -2), p(1, -1)), block(t, p(0, -1)))),
            new Case("empty-fragment", List.of(block(t), block(t, p(0, -1)))),
            new Case("unsupported", List.of(block(t, p(0, -3), p(99, -3), p(98, -1)))),
            new Case("duplicate-over-unsupported", List.of(block(t, p(0, -1), p(0, -3)))),
            new Case("duplicate-over-missing", List.of(block(t, p(99, -1), p(99, -2), p(0, -1)))),
            new Case("separate-topics", List.of(block(t, p(0, -1)), block(other, p(0, -1)))),
            new Case("split-missing", List.of(block(other, p(0, -1)), block(t, p(0, -1)),
                                                block(other, p(0, -3)))),
            new Case("many-fragments", Collections.nCopies(17, block(t, p(0, -1)))),
            new Case("many-rows", List.of(new ListOffsetsTopic().setName(t)
                .setPartitions(Collections.nCopies(17, p(0, -2))))));
    }

    private static String query(ListOffsetsRequest request) {
        return request.topics().stream().map(t -> t.name() + t.partitions().stream()
            .map(p -> p.partitionIndex() + ":" + p.timestamp())
            .collect(Collectors.joining(",", "[", "]"))).collect(Collectors.joining("|"));
    }

    // Apache ReplicaManager.fetchOffset gives duplicates priority over unsupported selectors
    // and validates selectors before partition lookup. Results are keyed by TopicPartition.
    private static String expected(ListOffsetsRequest request, String topic, long[] ends) {
        var groups = new TreeMap<String, TreeMap<Integer, String>>();
        for (var t : request.topics()) {
            for (var p : t.partitions()) {
                int i = p.partitionIndex();
                Errors error;
                if (request.duplicatePartitions().contains(new TopicPartition(t.name(), i)))
                    error = Errors.INVALID_REQUEST;
                else if (p.timestamp() == -3) error = Errors.UNSUPPORTED_VERSION;
                else if (!t.name().equals(topic) || i >= ends.length) error = Errors.UNKNOWN_TOPIC_OR_PARTITION;
                else error = Errors.NONE;
                long offset = error != Errors.NONE ? -1 : p.timestamp() == -2 ? 0 : ends[i];
                groups.computeIfAbsent(t.name(), ignored -> new TreeMap<>())
                    .put(i, i + ":" + error.code() + ":-1:" + offset);
            }
        }
        return groups.entrySet().stream().map(e -> e.getKey() + "[" +
            e.getValue().values().stream().sorted().collect(Collectors.joining(",")) + "]")
            .sorted().collect(Collectors.joining("|"));
    }

    // Sort for comparison, but retain repeated blocks, repeated rows and empty blocks.
    private static String observed(ListOffsetsResponse response) {
        return response.topics().stream().map(t -> t.name() + t.partitions().stream()
            .map(p -> p.partitionIndex() + ":" + p.errorCode() + ":" + p.timestamp() + ":" + p.offset())
            .sorted().collect(Collectors.joining(",", "[", "]"))).sorted().collect(Collectors.joining("|"));
    }

    private static ListOffsetsResponse exchange(DataInputStream in, DataOutputStream out,
                                                 ListOffsetsRequest request, int id) throws IOException {
        var header = new RequestHeader(ApiKeys.LIST_OFFSETS, request.version(), "offset-probe", id);
        ByteBuffer bytes = request.serializeWithHeader(header);
        out.writeInt(bytes.remaining());
        out.write(bytes.array(), bytes.arrayOffset() + bytes.position(), bytes.remaining());
        out.flush();
        int length = in.readInt();
        if (length < 8 || length > 1024 * 1024) throw new IOException("bad frame size " + length);
        var frame = ByteBuffer.allocate(length);
        in.readFully(frame.array());
        // Kafka's parser validates the response correlation ID and the version-specific header.
        var response = (ListOffsetsResponse) AbstractResponse.parseResponse(frame, header);
        if (frame.hasRemaining()) throw new IOException("trailing response bytes for " + id);
        return response;
    }

    public static void main(String[] args) throws IOException {
        if ((args.length != 3 && args.length != 4) || !args[0].matches("127[.]0[.]0[.]1:[0-9]+")
                || !args[1].matches("[A-Za-z0-9._-]{1,230}"))
            throw new IllegalArgumentException("127.0.0.1:PORT TOPIC P0_END [P1_END]");
        long[] ends = new long[args.length - 2];
        for (int i = 0; i < ends.length; i++) {
            ends[i] = Long.parseLong(args[i + 2]);
            if (ends[i] < 0) throw new IllegalArgumentException("negative end offset");
        }
        int id = 0, failures = 0;
        try (var socket = new Socket()) {
            socket.connect(new InetSocketAddress("127.0.0.1", Integer.parseInt(args[0].split(":")[1])), 5000);
            socket.setSoTimeout(5000);
            var in = new DataInputStream(socket.getInputStream());
            var out = new DataOutputStream(socket.getOutputStream());
            System.out.println("version\tisolation\tid\tcase\trequest[p:selector]\texpected[p:error:ts:offset]"
                + "\tobserved[p:error:ts:offset]\tthrottle_ms\tstatus");
            for (short version = 1; version <= 3; version++) {
                for (var isolation : List.of(IsolationLevel.READ_UNCOMMITTED, IsolationLevel.READ_COMMITTED)) {
                    if (version == 1 && isolation == IsolationLevel.READ_COMMITTED) continue;
                    for (var test : cases(args[1])) {
                        var request = ListOffsetsRequest.Builder.forConsumer(true, isolation)
                            .setTargetTimes(test.blocks()).build(version);
                        var response = exchange(in, out, request, ++id);
                        var want = expected(request, args[1], ends);
                        var got = observed(response);
                        boolean pass = got.equals(want) && response.throttleTimeMs() == 0;
                        if (!pass) failures++;
                        System.out.printf("%d\t%s\t%d\t%s\t%s\t%s\t%s\t%d\t%s%n",
                            version, isolation, id, test.name(), query(request), want, got,
                            response.throttleTimeMs(), pass ? "PASS" : "FAIL");
                    }
                }
            }
        }
        if (failures != 0) throw new AssertionError(failures + " of " + id + " cases failed");
    }
}
