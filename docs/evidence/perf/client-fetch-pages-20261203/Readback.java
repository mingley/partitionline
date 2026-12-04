import java.io.BufferedReader;
import java.io.InputStreamReader;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.Arrays;
import java.util.List;
import java.util.Properties;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;

/** Verify a single-partition history through the Apache Kafka Java consumer. */
public final class Readback {
    private static void scan(String address, String topic, int count, int page, int limit) {
        var props = new Properties();
        props.put("bootstrap.servers", address);
        props.put("client.id", "client-readback");
        props.put("group.id", "client-readback");
        props.put("enable.auto.commit", "false");
        props.put("isolation.level", "read_uncommitted");
        props.put("check.crcs", "true");
        props.put("fetch.max.wait.ms", "10");
        props.put("fetch.min.bytes", "1");
        props.put("fetch.max.bytes", Integer.toString(page));
        props.put("max.partition.fetch.bytes", Integer.toString(page));
        props.put("max.poll.records", Integer.toString(limit));
        var tp = new TopicPartition(topic, 0);
        var assignment = List.of(tp);
        var timeout = Duration.ofSeconds(5);
        var expected = new byte[count][];
        for (int i = 0; i < count; i++)
            expected[i] = Integer.toString(i).getBytes(StandardCharsets.US_ASCII);
        String row;
        try (var client = new KafkaConsumer<byte[], byte[]>(
                props, new ByteArrayDeserializer(), new ByteArrayDeserializer())) {
            if (client.beginningOffsets(assignment, timeout).get(tp) != 0L ||
                client.endOffsets(assignment, timeout).get(tp) != (long) count)
                throw new IllegalStateException("unexpected watermarks");
            long[] pollNs = new long[count + 1024];
            int[] pollRecords = new int[pollNs.length];
            int seen = 0, polls = 0;
            long first = -1;
            long start = System.nanoTime();
            client.assign(assignment);
            client.seek(tp, 0L);
            long assigned = System.nanoTime() - start;
            while (seen < count) {
                long poll = System.nanoTime();
                var records = client.poll(timeout);
                long returned = System.nanoTime();
                pollNs[polls] = returned - poll;
                pollRecords[polls++] = records.count();
                if (!records.isEmpty() && first < 0) first = returned - start;
                for (var r : records) {
                    if (r.partition() != 0 || r.offset() != seen ||
                        !Arrays.equals(r.value(), expected[seen]))
                        throw new IllegalStateException("wrong record at " + seen);
                    seen++;
                }
                if (returned - start > 20_000_000_000L)
                    throw new IllegalStateException("scan timed out at " + seen);
            }
            long elapsed = System.nanoTime() - start;
            row = String.format(java.util.Locale.ROOT, "{\"records\":%d,\"scan_ns\":%d,\"first_ns\":%d,\"assign_ns\":%d,\"poll_ns\":%s,\"poll_records\":%s}",
                    seen, elapsed, first, assigned, Arrays.toString(Arrays.copyOf(pollNs, polls)),
                    Arrays.toString(Arrays.copyOf(pollRecords, polls)));
        }
        System.out.println(row);
    }

    public static void main(String[] args) throws Exception {
        try (var input = new BufferedReader(new InputStreamReader(System.in, StandardCharsets.US_ASCII))) {
            for (String line; (line = input.readLine()) != null;) {
                var parts = line.split(" ");
                if (parts.length != 4) throw new IllegalArgumentException("expected topic, count, Fetch bytes, poll limit");
                scan(args[0], parts[0], Integer.parseInt(parts[1]), Integer.parseInt(parts[2]), Integer.parseInt(parts[3]));
            }
        }
    }
}
