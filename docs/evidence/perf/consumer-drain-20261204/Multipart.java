import java.io.BufferedReader;
import java.io.InputStreamReader;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Properties;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;

/** Checked 32-partition catch-up through the public Apache Kafka Java consumer. */
public final class Multipart {
    static final int PARTITIONS = 32;

    static void scan(String address, String topic, int count, int page, int limit) {
        if (count <= 0 || count % PARTITIONS != 0) throw new IllegalArgumentException("partition count");
        int depth = count / PARTITIONS;
        var props = new Properties();
        props.put("bootstrap.servers", address);
        props.put("client.id", "multipart-readback");
        props.put("group.id", "multipart-readback");
        props.put("enable.auto.commit", "false");
        props.put("isolation.level", "read_uncommitted");
        props.put("check.crcs", "true");
        props.put("fetch.max.wait.ms", "10");
        props.put("fetch.min.bytes", "1");
        props.put("fetch.max.bytes", Integer.toString(page));
        props.put("max.partition.fetch.bytes", Integer.toString(page));
        props.put("max.poll.records", Integer.toString(limit));
        var parts = new ArrayList<TopicPartition>(PARTITIONS);
        for (int p = 0; p < PARTITIONS; ++p) parts.add(new TopicPartition(topic, p));
        var expected = new byte[count][];
        for (int i = 0; i < count; ++i) expected[i] = Integer.toString(i).getBytes(StandardCharsets.US_ASCII);
        var timeout = Duration.ofSeconds(5);
        String row;
        try (var reader = new KafkaConsumer<byte[], byte[]>(props, new ByteArrayDeserializer(), new ByteArrayDeserializer())) {
            var low = reader.beginningOffsets(parts, timeout);
            var high = reader.endOffsets(parts, timeout);
            for (var tp : parts) {
                if (low.get(tp) != 0L || high.get(tp) != (long)depth) throw new IllegalStateException("watermarks " + tp);
            }
            var cursors = new int[PARTITIONS];
            var times = new long[count + 1024];
            var sizes = new int[times.length];
            int seen = 0, polls = 0;
            long first = 0, start = System.nanoTime();
            reader.assign(parts);
            for (var tp : parts) reader.seek(tp, 0L);
            long assigned = System.nanoTime() - start;
            while (seen < count) {
                long poll = System.nanoTime();
                var records = reader.poll(timeout);
                long returned = System.nanoTime();
                times[polls] = returned - poll;
                sizes[polls++] = records.count();
                if (!records.isEmpty() && first == 0) first = returned - start;
                for (var rec : records) {
                    int p = rec.partition();
                    if (!topic.equals(rec.topic()) || p < 0 || p >= PARTITIONS || cursors[p] >= depth
                            || rec.offset() != cursors[p] || !Arrays.equals(rec.value(), expected[p * depth + cursors[p]]))
                        throw new IllegalStateException("offset or value in partition " + p);
                    cursors[p]++;
                    seen++;
                }
                if (returned - start > 20_000_000_000L) throw new IllegalStateException("scan timed out");
            }
            long elapsed = System.nanoTime() - start;
            for (int cursor : cursors) if (cursor != depth) throw new IllegalStateException("short partition");
            row = String.format(java.util.Locale.ROOT, "{\"records\":%d,\"scan_ns\":%d,\"first_ns\":%d,\"assign_ns\":%d,\"poll_ns\":%s,\"poll_records\":%s}",
                    seen, elapsed, first, assigned, Arrays.toString(Arrays.copyOf(times, polls)), Arrays.toString(Arrays.copyOf(sizes, polls)));
        }
        System.out.println(row);
    }

    public static void main(String[] args) throws Exception {
        try (var in = new BufferedReader(new InputStreamReader(System.in, StandardCharsets.US_ASCII))) {
            for (String line; (line = in.readLine()) != null;) {
                var fields = line.split(" ");
                if (fields.length != 4) throw new IllegalArgumentException("expected topic count page cap");
                scan(args[0], fields[0], Integer.parseInt(fields[1]), Integer.parseInt(fields[2]), Integer.parseInt(fields[3]));
            }
        }
    }
}
