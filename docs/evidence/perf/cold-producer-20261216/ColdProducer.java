import java.nio.ByteBuffer;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.locks.LockSupport;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;
import org.apache.kafka.common.serialization.ByteArraySerializer;

/** Use a fresh, empty, one-partition topic per invocation of write. */
public final class ColdProducer {
    private record Receipt(int id, long offset, long start, long end) {}

    private static byte[] payload(int trial, int id) {
        return ByteBuffer.allocate(128).putInt(trial).putInt(id).array();
    }

    private static void write(String address, String topic, int n, int trials) throws Exception {
        if (n < 1 || trials < 1) throw new IllegalArgumentException("Expected positive N and trials");
        var config = Map.<String, Object>ofEntries(
            Map.entry("bootstrap.servers", address),
            Map.entry("acks", "all"),
            Map.entry("enable.idempotence", false),
            Map.entry("max.in.flight.requests.per.connection", 1),
            Map.entry("retries", Integer.MAX_VALUE),
            Map.entry("delivery.timeout.ms", 30000),
            Map.entry("request.timeout.ms", 30000),
            Map.entry("max.block.ms", 60000),
            Map.entry("compression.type", "none"),
            Map.entry("batch.size", 16384),
            Map.entry("linger.ms", 0));
        System.out.println("trial,id,offset,start_ns,end_ns,release_ns,done_ns");
        try (var workers = Executors.newFixedThreadPool(n)) {
            long base = 0;
            for (int trial = 0; trial < trials; trial++) {
                if (trial == 12) base = System.nanoTime();
                long due = trial < 12 ? System.nanoTime() : base + (trial - 12) * 40_000_000L;
                long left;
                while ((left = due - System.nanoTime()) > 0) LockSupport.parkNanos(left);
                long[] origin = new long[1];
                var rows = new ArrayList<Receipt>();
                try (var producer = new KafkaProducer<>(config,
                        new ByteArraySerializer(), new ByteArraySerializer())) {
                    var gate = new CyclicBarrier(n, () -> origin[0] = System.nanoTime());
                    var pending = new ArrayList<Future<Receipt>>();
                    for (int i = 0; i < n; i++) {
                        final int id = i;
                        var record = new ProducerRecord<byte[], byte[]>(topic, 0, null, payload(trial, id));
                        pending.add(workers.submit(() -> {
                            gate.await(20, TimeUnit.SECONDS);
                            long start = System.nanoTime() - origin[0];
                            var ack = producer.send(record).get(35, TimeUnit.SECONDS);
                            long end = System.nanoTime() - origin[0];
                            if (!topic.equals(ack.topic()) || ack.partition() != 0)
                                throw new IllegalStateException("Unexpected receipt " + ack);
                            return new Receipt(id, ack.offset(), start, end);
                        }));
                    }
                    for (var future : pending) rows.add(future.get());
                    var retries = producer.metrics().entrySet().stream()
                        .filter(m -> m.getKey().group().equals("producer-metrics")
                                  && m.getKey().name().equals("record-retry-total"))
                        .findFirst().orElseThrow().getValue().metricValue();
                    if (((Number) retries).doubleValue() != 0)
                        throw new IllegalStateException("trial " + trial + " retries " + retries);
                    var offsets = new HashSet<Long>();
                    long first = (long) trial * n;
                    for (var row : rows) {
                        if (row.offset < first || row.offset >= first + n || !offsets.add(row.offset))
                            throw new IllegalStateException("Unexpected offset " + row.offset);
                    }
                }
                long done = System.nanoTime() - due;
                long release = origin[0] - due;
                for (var row : rows) {
                    System.out.println(trial + "," + row.id + "," + row.offset + "," + row.start
                            + "," + row.end + "," + release + "," + done);
                }
            }
        }
    }

    private static void read(String address, String topic) {
        var config = Map.<String, Object>of("bootstrap.servers", address, "enable.auto.commit", false,
            "allow.auto.create.topics", false, "auto.offset.reset", "none");
        try (var consumer = new KafkaConsumer<>(config, new ByteArrayDeserializer(), new ByteArrayDeserializer())) {
            var tp = new TopicPartition(topic, 0);
            var partitions = List.of(tp);
            consumer.assign(partitions);
            long limit = consumer.endOffsets(partitions, Duration.ofSeconds(10)).get(tp);
            if (limit <= 0 || consumer.beginningOffsets(partitions, Duration.ofSeconds(10)).get(tp) != 0)
                throw new IllegalStateException("Expected a fresh nonempty topic");
            consumer.seek(tp, 0);
            long next = 0;
            var seen = new HashSet<Long>();
            long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(30);
            System.out.println("offset,trial,id");
            while (next < limit) {
                if (System.nanoTime() - deadline >= 0) throw new IllegalStateException("Read timeout at " + next);
                for (var record : consumer.poll(Duration.ofSeconds(1))) {
                    byte[] bytes = record.value();
                    if (record.offset() != next || next >= limit || record.key() != null
                            || bytes == null || bytes.length != 128)
                        throw new IllegalStateException("Invalid record at " + next);
                    var buffer = ByteBuffer.wrap(bytes);
                    int trial = buffer.getInt();
                    int id = buffer.getInt();
                    if (trial < 0 || id < 0 || !seen.add(buffer.getLong(0))
                            || !Arrays.equals(bytes, payload(trial, id)))
                        throw new IllegalStateException("Invalid payload at " + next);
                    System.out.println(next + "," + trial + "," + id);
                    next++;
                }
            }
        }
    }

    public static void main(String[] args) throws Exception {
        if (args.length == 5 && args[0].equals("write"))
            write(args[1], args[2], Integer.parseInt(args[3]), Integer.parseInt(args[4]));
        else if (args.length == 3 && args[0].equals("read"))
            read(args[1], args[2]);
        else throw new IllegalArgumentException("write address topic N trials | read address topic");
    }
}
