import java.io.BufferedReader;
import java.io.InputStreamReader;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Properties;
import java.util.concurrent.TimeUnit;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.AlterConfigOp;
import org.apache.kafka.clients.admin.ConfigEntry;
import org.apache.kafka.common.config.ConfigResource;
import org.apache.kafka.clients.admin.ListShareGroupOffsetsSpec;
import org.apache.kafka.clients.consumer.AcknowledgeType;
import org.apache.kafka.clients.consumer.KafkaShareConsumer;
import org.apache.kafka.common.TopicPartition;

public final class ShareReader {
    public static void main(String[] args) throws Exception {
        Properties p = new Properties();
        p.put("bootstrap.servers", args[0]);
        p.put("default.api.timeout.ms", "15000");
        p.put("request.timeout.ms", "15000");
        String group = args[1];
        String topic = args[2];
        if (args[3].equals("setup")) {
            try (var admin = Admin.create(p)) {
                var resource = new ConfigResource(ConfigResource.Type.GROUP, group);
                var change = new AlterConfigOp(new ConfigEntry("share.auto.offset.reset", "earliest"), AlterConfigOp.OpType.SET);
                admin.incrementalAlterConfigs(Map.of(resource, List.of(change))).all().get(15, TimeUnit.SECONDS);
            }
            return;
        }
        if (args[3].equals("offset")) {
            try (var admin = Admin.create(p)) {
                var part = new TopicPartition(topic, 0);
                var spec = new ListShareGroupOffsetsSpec().topicPartitions(List.of(part));
                var all = admin.listShareGroupOffsets(Map.of(group, spec)).all().get(15, TimeUnit.SECONDS);
                System.out.println(all.get(group).get(part).startOffset());
            }
            return;
        }
        long stamp = Long.parseLong(args[3]);
        p.put("group.id", group);
        p.put("key.deserializer", "org.apache.kafka.common.serialization.ByteArrayDeserializer");
        p.put("value.deserializer", "org.apache.kafka.common.serialization.ByteArrayDeserializer");
        p.put("share.acknowledgement.mode", "explicit");
        p.put("share.acquire.mode", "record_limit");
        p.put("max.poll.records", "4096");
        p.put("fetch.max.wait.ms", "50");
        p.put("fetch.min.bytes", "1");
        p.put("fetch.max.bytes", "16777216");
        p.put("max.partition.fetch.bytes", "16777216");
        byte[] prefix = "share-check:".getBytes(StandardCharsets.US_ASCII);
        try (var consumer = new KafkaShareConsumer<byte[],byte[]>(p);
             var input = new BufferedReader(new InputStreamReader(System.in))) {
            consumer.subscribe(List.of(topic));
            System.out.println("READY");
            for (String command; (command = input.readLine()) != null;) {
                String[] fields = command.split(" ");
                long start = Long.parseLong(fields[0]);
                int count = Integer.parseInt(fields[1]);
                boolean[] seen = new boolean[count];
                int verified = 0, batches = 0;
                long began = System.nanoTime(), ackTime = 0;
                while (verified < count) {
                    if (System.nanoTime() - began >= 15_000_000_000L) throw new AssertionError("poll deadline");
                    var records = consumer.poll(Duration.ofMillis(50));
                    if (records.isEmpty()) continue;
                    for (var record : records) {
                        int index = Math.toIntExact(record.offset() - start);
                        if (seen[index]) throw new AssertionError("duplicate offset");
                        seen[index] = true;
                        byte[] key = ByteBuffer.allocate(8).putLong(record.offset()).array();
                        byte[] value = ByteBuffer.allocate(prefix.length + 8).put(prefix).put(key).array();
                        if (!record.topic().equals(topic) || record.partition() != 0 || !Arrays.equals(record.key(), key)
                                || !Arrays.equals(record.value(), value) || record.timestamp() != stamp + record.offset()
                                || record.deliveryCount().orElse((short) -1) != 1) throw new AssertionError("wrong record");
                    }
                    long ack = System.nanoTime();
                    for (var record : records) consumer.acknowledge(record, AcknowledgeType.ACCEPT);
                    var result = consumer.commitSync(Duration.ofSeconds(15));
                    if (result.size() != 1 || result.values().stream().anyMatch(Optional::isPresent))
                        throw new AssertionError("unconfirmed acknowledgement " + result);
                    ackTime += System.nanoTime() - ack;
                    verified += records.count();
                    batches++;
                }
                for (boolean present : seen) if (!present) throw new AssertionError("missing offset");
                long elapsed = System.nanoTime() - began;
                System.out.printf("OK %d %d %d %d%n", verified, batches, ackTime, elapsed);
                System.out.flush();
            }
        }
    }
}
