import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HexFormat;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.TreeMap;
import java.util.stream.Collectors;
import org.apache.kafka.clients.consumer.ConsumerPartitionAssignor.Subscription;
import org.apache.kafka.clients.consumer.CooperativeStickyAssignor;
import org.apache.kafka.clients.consumer.internals.ConsumerProtocol;
import org.apache.kafka.common.Node;
import org.apache.kafka.common.PartitionInfo;
import org.apache.kafka.common.TopicPartition;

public final class StickyReplay {
  public static void main(String[] args) {
    var subs = new LinkedHashMap<String, Subscription>();
    for (int i = 0; i < args.length; i += 2) {
      var bytes = ByteBuffer.wrap(HexFormat.of().parseHex(args[i + 1]));
      subs.put(args[i], ConsumerProtocol.deserializeSubscription(bytes));
      if (bytes.hasRemaining()) throw new AssertionError("trailing subscription bytes");
    }
    var leader = new Node(1, "localhost", 9092);
    var nodes = new Node[] {leader};
    var topics = new TreeMap<String, List<PartitionInfo>>();
    for (String topic : List.of("owned-a", "owned-b")) {
      var parts = new ArrayList<PartitionInfo>();
      for (int p = 0; p < 4; p++) parts.add(new PartitionInfo(topic, p, leader, nodes, nodes));
      topics.put(topic, parts);
    }
    var assignment = new CooperativeStickyAssignor().assignPartitions(topics, subs);
    for (var e : new TreeMap<>(assignment).entrySet()) {
      var owned =
          e.getValue().stream()
              .sorted(
                  Comparator.comparing(TopicPartition::topic)
                      .thenComparingInt(TopicPartition::partition))
              .map(v -> v.topic() + ":" + v.partition())
              .collect(Collectors.joining(","));
      System.out.println(e.getKey() + "\t" + owned);
    }
  }
}
