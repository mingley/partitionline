import java.io.*;
import java.nio.ByteBuffer;
import java.nio.file.*;
import java.util.*;
import org.apache.kafka.clients.consumer.ConsumerPartitionAssignor.Subscription;
import org.apache.kafka.clients.consumer.internals.ConsumerProtocol;
import org.apache.kafka.common.TopicPartition;

public final class EncodeSubscription {
    record Fixture(Subscription value, ByteBuffer expected) {}
    public static void main(String[] args) throws Exception {
        Path directory = Path.of(args[0]);
        Map<String, Fixture> cases = new HashMap<>();
        for (String line : Files.readAllLines(directory.resolve("cases.tsv"))) {
            String[] fields = line.split("\\t");
            String name = fields[0], shape = fields[1];
            int count = Integer.parseInt(fields[2]), topics = Integer.parseInt(fields[3]);
            int perTopic = (count + topics - 1) / topics;
            List<String> names = new ArrayList<>();
            for (int i = 0; i < topics; i++) names.add(String.format(Locale.ROOT, "g%05d", i));
            List<TopicPartition> owned = new ArrayList<>(count);
            for (int i = 0; i < count; i++) {
                int rank = switch (shape) {
                    case "ordered" -> i;
                    case "reverse" -> count - 1 - i;
                    case "shuffle", "duplicates" -> (4051 * i + 11) % count;
                    default -> throw new IllegalArgumentException(shape);
                };
                int part = rank % perTopic;
                owned.add(new TopicPartition(names.get(rank / perTopic), shape.equals("duplicates") ? part / 2 : part));
            }
            Collections.reverse(names);
            Subscription sub = new Subscription(names, null, owned, 7, Optional.of("rack-a"));
            ByteBuffer expected = ByteBuffer.wrap(Files.readAllBytes(directory.resolve(name + ".bin")));
            if (!ConsumerProtocol.serializeSubscription(sub).equals(expected)) throw new IOException("wire mismatch: " + name);
            cases.put(name, new Fixture(sub, expected));
        }
        System.out.println("ready");
        BufferedReader input = new BufferedReader(new InputStreamReader(System.in));
        for (String line; (line = input.readLine()) != null;) {
            String[] fields = line.split(" ");
            Fixture fixture = cases.get(fields[0]);
            StringJoiner times = new StringJoiner(",");
            int count = Integer.parseInt(fields[1]);
            for (int i = 0; i < count; i++) {
                long start = System.nanoTime();
                ByteBuffer bytes = ConsumerProtocol.serializeSubscription(fixture.value);
                long elapsed = System.nanoTime() - start;
                if (!bytes.equals(fixture.expected)) throw new IOException("wire mismatch: " + fields[0]);
                times.add(Long.toString(elapsed));
            }
            System.out.println(times);
        }
    }
}
