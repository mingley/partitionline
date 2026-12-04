import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Properties;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;

public final class TransactionWindow {
    public static void main(String[] args) {
        Properties props = new Properties();
        props.setProperty("bootstrap.servers", args[0]);
        props.setProperty("isolation.level", args[2]);
        props.setProperty("enable.auto.commit", "false");
        props.setProperty("max.poll.records", "2");
        props.setProperty("fetch.max.wait.ms", "20");
        var partition = new TopicPartition(args[1], 0);
        var expected = List.of(args).subList(4, args.length);
        long end = Long.parseLong(args[3]);
        try (var reader = new KafkaConsumer<byte[],byte[]>(props, new ByteArrayDeserializer(), new ByteArrayDeserializer())) {
            reader.assign(List.of(partition));
            reader.seek(partition, 0L);
            var bounds = reader.endOffsets(List.of(partition), Duration.ofSeconds(10));
            if (bounds.get(partition) != end) throw new AssertionError(bounds);
            var actual = new ArrayList<String>();
            long deadline = System.nanoTime() + Duration.ofSeconds(10).toNanos();
            while (reader.position(partition) < end) {
                for (var r : reader.poll(Duration.ofMillis(250))) {
                    if (r.partition() != 0) throw new AssertionError(r.partition());
                    actual.add(r.offset() + "=" + new String(r.value(), StandardCharsets.UTF_8));
                }
                if (System.nanoTime() > deadline) throw new AssertionError(actual);
            }
            if (!actual.equals(expected) || !reader.poll(Duration.ofMillis(150)).isEmpty()) throw new AssertionError(actual);
            if (reader.position(partition) != end) throw new AssertionError(reader.position(partition));
            System.out.println("{\"end\":" + end + ",\"verified\":" + actual.size() + "}");
        }
    }
}
