import java.time.Duration;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import java.util.concurrent.TimeUnit;
import org.apache.kafka.clients.admin.Admin;

/** Exercise the public Java Admin API and verify the listener's identity. */
public final class Discovery {
    static void check(Admin admin, String address, String cluster, int node) throws Exception {
        var result = admin.describeCluster();
        var id = result.clusterId().get(5, TimeUnit.SECONDS);
        var nodes = result.nodes().get(5, TimeUnit.SECONDS);
        var controller = result.controller().get(5, TimeUnit.SECONDS);
        var broker = nodes.iterator().next();
        if (nodes.size() != 1 || broker.id() != node || controller.id() != node
                || !(broker.host() + ":" + broker.port()).equals(address) || !cluster.equals(id)) {
            throw new AssertionError("wrong identity " + id + " " + nodes + " " + controller);
        }
    }

    public static void main(String[] args) throws Exception {
        String address = args[0];
        int node = Integer.parseInt(args[2]);
        if (!address.matches("127[.]0[.]0[.]1:[0-9]+")) throw new IllegalArgumentException(address);
        String topic = "identity-probe";
        try (var admin = Admin.create(Map.of("bootstrap.servers", address, "client.id", "verify-admin"))) {
            check(admin, address, args[1], node);
            admin.createTopics(List.of(new NewTopic(topic, 1, (short) 1))).all().get(10, TimeUnit.SECONDS);
        }
        byte[] expected = {0, 1, -1, 42};
        try (var writer = new KafkaProducer<>(Map.<String, Object>of(
                "bootstrap.servers", address, "client.id", "verify-producer", "acks", "1",
                "enable.idempotence", false, "max.block.ms", 5000),
                new ByteArraySerializer(), new ByteArraySerializer())) {
            var result = writer.send(new ProducerRecord<>(topic, 0, null, expected)).get(10, TimeUnit.SECONDS);
            if (result.offset() != 0 || result.partition() != 0) throw new AssertionError(result);
        }
        try (var reader = new KafkaConsumer<>(Map.<String, Object>of(
                "bootstrap.servers", address, "client.id", "verify-consumer", "enable.auto.commit", false),
                new ByteArrayDeserializer(), new ByteArrayDeserializer())) {
            var tp = new TopicPartition(topic, 0);
            reader.assign(List.of(tp));
            reader.seek(tp, 0);
            var records = reader.poll(Duration.ofSeconds(10));
            if (records.count() != 1) throw new AssertionError(records.count());
            var record = records.iterator().next();
            if (!record.topic().equals(topic) || record.partition() != 0 || record.offset() != 0
                    || record.key() != null || !Arrays.equals(record.value(), expected)) {
                throw new AssertionError(record);
            }
        }
        System.out.println("verified cluster, topic, ack and assigned read at offset 0");
    }
}
