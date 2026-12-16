import java.nio.ByteBuffer;
import java.util.HexFormat;
import java.util.LinkedHashMap;
import java.util.Optional;

import org.apache.kafka.common.IsolationLevel;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.Uuid;
import org.apache.kafka.common.protocol.ApiKeys;
import org.apache.kafka.common.requests.FetchRequest;
import org.apache.kafka.common.requests.RequestHeader;

/** Serialize the same ordered keys as an ordinary Java consumer. */
public final class SplitFetch {
    public static void main(String[] args) {
        for (int phase = 0; phase < 3; ++phase) {
            for (short version = 4; version <= 6; ++version) {
                for (var level : new IsolationLevel[] {
                        IsolationLevel.READ_UNCOMMITTED, IsolationLevel.READ_COMMITTED}) {
                    for (int[] keys : new int[][] {{0, 1}, {1, 0}, {0, 2}, {2, 0}}) {
                        var parts = new LinkedHashMap<TopicPartition, FetchRequest.PartitionData>();
                        var data = new FetchRequest.PartitionData(
                            Uuid.ZERO_UUID, 0, -1, 1048576, Optional.empty());
                        parts.put(new TopicPartition("alpha", keys[0]), data);
                        parts.put(new TopicPartition("bravo", 0), data);
                        parts.put(new TopicPartition("alpha", keys[1]), data);
                        var request = FetchRequest.Builder
                            .forConsumer(version, phase == 0 ? 80 : 0, 1, parts)
                            .isolationLevel(level)
                            .setMaxBytes(phase == 2 ? 1 : 1048576)
                            .build(version);
                        var header = new RequestHeader(ApiKeys.FETCH, version, null, 99);
                        var body = request.serializeWithHeader(header);
                        var frame = ByteBuffer.allocate(4 + body.remaining());
                        frame.putInt(body.remaining()).put(body);
                        System.out.println(HexFormat.of().formatHex(frame.array()));
                    }
                }
            }
        }
    }
}
