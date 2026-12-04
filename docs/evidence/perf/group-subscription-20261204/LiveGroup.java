import java.io.BufferedReader;
import java.io.InputStreamReader;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.Arrays;
import java.util.List;
import java.util.Properties;
import org.apache.kafka.clients.consumer.CooperativeStickyAssignor;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;

public final class LiveGroup {
    static void drain(KafkaConsumer<byte[], byte[]> consumer, String topic) {
        long[] next = new long[4];
        while (Arrays.stream(next).anyMatch(offset -> offset < 4)) {
            for (var record : consumer.poll(Duration.ofMillis(25))) {
                int p = record.partition();
                long offset = next[p];
                String key = p + "/" + offset;
                String value = topic + "/" + key;
                if (!topic.equals(record.topic()) || record.offset() != offset || offset >= 4
                        || !Arrays.equals(record.key(), key.getBytes(StandardCharsets.UTF_8))
                        || !Arrays.equals(record.value(), value.getBytes(StandardCharsets.UTF_8))
                        || record.headers().iterator().hasNext()) {
                    throw new AssertionError("record topic, partition, offset, key, value or headers differ");
                }
                next[p]++;
            }
        }
        consumer.commitSync();
    }

    public static void main(String[] args) throws Exception {
        Properties config = new Properties();
        config.put("bootstrap.servers", args[0]);
        config.put("group.id", args[1]);
        config.put("group.protocol", "classic");
        config.put("partition.assignment.strategy", CooperativeStickyAssignor.class.getName());
        config.put("auto.offset.reset", "earliest");
        config.put("enable.auto.commit", "false");
        config.put("session.timeout.ms", "10000");
        config.put("heartbeat.interval.ms", "1000");
        config.put("max.poll.records", "8");
        config.put("fetch.max.wait.ms", "25");
        try (var consumer = new KafkaConsumer<>(config, new ByteArrayDeserializer(), new ByteArrayDeserializer())) {
            consumer.subscribe(List.of("owned-a"));
            drain(consumer, "owned-a");
            int first = consumer.groupMetadata().generationId();
            consumer.enforceRebalance();
            while (consumer.groupMetadata().generationId() <= first) {
                if (!consumer.poll(Duration.ofMillis(25)).isEmpty()) throw new AssertionError("redelivery");
            }
            System.out.println("OWN " + first + " " + consumer.groupMetadata().generationId());
            if (!"extend".equals(new BufferedReader(new InputStreamReader(System.in)).readLine())) {
                throw new AssertionError("expected external ownership check");
            }
            consumer.subscribe(List.of("owned-a", "owned-b"));
            drain(consumer, "owned-b");
            if (consumer.assignment().size() != 8) throw new AssertionError("incomplete assignment");
        }
        System.out.println("DONE");
    }
}
