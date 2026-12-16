import java.io.BufferedReader;
import java.io.InputStreamReader;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.ListConsumerGroupOffsetsOptions;
import org.apache.kafka.clients.admin.ListConsumerGroupOffsetsSpec;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.common.TopicPartition;

public final class BatchAdmin {
    private static final String TOPIC = "bench-offset";
    private static final int PARTITIONS = 16;

    public static void main(String[] args) throws Exception {
        if (args.length != 2 || !args[0].matches("127[.]0[.]0[.]1:[0-9]+")
                || !List.of("seed", "read").contains(args[1])) {
            throw new IllegalArgumentException("BatchAdmin 127.0.0.1:port seed|read");
        }
        var expected = new LinkedHashMap<String, Map<TopicPartition, OffsetAndMetadata>>();
        var groups = new LinkedHashMap<String, ListConsumerGroupOffsetsSpec>();
        for (int g = 0; g < 4; g++) {
            var offsets = new LinkedHashMap<TopicPartition, OffsetAndMetadata>();
            for (int p = 0; p < PARTITIONS; p++) {
                offsets.put(new TopicPartition(TOPIC, p),
                        new OffsetAndMetadata(1000L + 100 * g + p, Optional.of(7), "check"));
            }
            expected.put("bench-" + g, offsets);
            groups.put("bench-" + g, new ListConsumerGroupOffsetsSpec());
        }
        try (var admin = Admin.create(Map.of("bootstrap.servers", args[0]))) {
            if (args[1].equals("seed")) {
                admin.createTopics(List.of(new NewTopic(TOPIC, PARTITIONS, (short) 1))).all().get();
                for (var group : expected.entrySet()) {
                    admin.alterConsumerGroupOffsets(group.getKey(), group.getValue()).all().get();
                }
                return;
            }
            var options = new ListConsumerGroupOffsetsOptions().requireStable(false);
            var input = new BufferedReader(new InputStreamReader(System.in));
            String line;
            while ((line = input.readLine()) != null) {
                if (!line.equals("go")) throw new IllegalArgumentException("expected go");
                long start = System.nanoTime();
                var actual = admin.listConsumerGroupOffsets(groups, options).all().get();
                // Map equality checks every key. Values include offset, metadata and leader epoch.
                if (!expected.equals(actual)) throw new AssertionError("unexpected offsets " + actual);
                System.out.println(System.nanoTime() - start);
            }
        }
    }
}
