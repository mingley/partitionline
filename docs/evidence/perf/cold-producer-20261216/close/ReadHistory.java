import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;

import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;

/** Independent visibility check for native_ordinary_transaction_history on a new topic. */
public final class ReadHistory {
    public static void main(String[] args) {
        var tp = new TopicPartition(args[1], 0);
        for (var isolation : List.of("read_committed", "read_uncommitted")) {
            var cfg = Map.<String, Object>of("bootstrap.servers", args[0],
                "enable.auto.commit", false, "allow.auto.create.topics", false,
                "auto.offset.reset", "none", "isolation.level", isolation);
            try (var consumer = new KafkaConsumer<>(cfg,
                    new ByteArrayDeserializer(), new ByteArrayDeserializer())) {
                consumer.assign(List.of(tp));
                consumer.seek(tp, 0);
                long end = consumer.endOffsets(List.of(tp)).get(tp);
                long deadline = System.nanoTime() + Duration.ofSeconds(15).toNanos();
                var rows = new ArrayList<String>();
                while (consumer.position(tp) < end) {
                    if (System.nanoTime() >= deadline) throw new AssertionError("readback timeout");
                    for (var row : consumer.poll(Duration.ofMillis(100))) {
                        if (row.key() != null) throw new AssertionError("unexpected key");
                        rows.add(row.offset() + "=" + new String(row.value(), StandardCharsets.UTF_8));
                    }
                }
                var expected = isolation.equals("read_committed")
                    ? List.of("0=R0", "1=R1", "5=R2") : List.of("0=R0", "1=R1", "3=RA", "5=R2");
                System.out.println(tp + " " + isolation + " " + rows + " end=" + end);
                if (end != 7 || !rows.equals(expected)) throw new AssertionError("unexpected history");
            }
        }
    }
}
