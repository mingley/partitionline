import java.io.*;
import java.nio.charset.StandardCharsets;
import java.util.*;
import org.apache.kafka.clients.consumer.ConsumerPartitionAssignor.Subscription;
import org.apache.kafka.clients.consumer.CooperativeStickyAssignor;
import org.apache.kafka.common.*;

public final class AssignmentBench {
  record Work(int members, int topics, int per, String style) {}

  static class Case {
    final Work w;
    final Map<String, Subscription> subs = new LinkedHashMap<>();
    final Map<String, List<PartitionInfo>> parts = new LinkedHashMap<>();
    final CooperativeStickyAssignor assignor = new CooperativeStickyAssignor();

    Case(Work w) {
      this.w = w;
      var node = new Node(1, "127.0.0.1", 9092);
      var nodes = new Node[] {node};
      var owned = new ArrayList<List<TopicPartition>>();
      for (int m = 0; m < w.members(); m++) owned.add(new ArrayList<>());
      for (int t = 0; t < w.topics(); t++) {
        String topic = "t" + t;
        var infos = new ArrayList<PartitionInfo>();
        for (int p = 0; p < w.per(); p++) {
          infos.add(new PartitionInfo(topic, p, node, nodes, nodes));
          int m = w.style().equals("special") ? (t == 0 ? 1 : 0) : (p + t) % w.members();
          if (!w.style().equals("empty")) owned.get(m).add(new TopicPartition(topic, p));
        }
        parts.put(topic, infos);
      }
      for (int m = 0; m < w.members(); m++) {
        var topics = new ArrayList<String>();
        for (int t = 0; t < w.topics(); t++)
          if (!w.style().equals("special") || m == 0 || t == 0) topics.add("t" + t);
        int gen = w.style().equals("empty") ? -1 : 7;
        subs.put(
            String.format(Locale.ROOT, "m%02d", m),
            new Subscription(topics, null, owned.get(m), gen, Optional.empty()));
      }
    }

    void run() {
      long start = System.nanoTime();
      var map = assignor.assignPartitions(parts, subs);
      long ns = System.nanoTime() - start;
      char[] vector = new char[w.topics() * w.per()];
      Arrays.fill(vector, '-');
      if (!map.keySet().equals(subs.keySet())) throw new AssertionError("member set");
      for (var entry : map.entrySet()) {
        int m = Integer.parseInt(entry.getKey().substring(1));
        for (var tp : entry.getValue()) {
          int t = Integer.parseInt(tp.topic().substring(1)),
              p = tp.partition(),
              index = t * w.per() + p;
          if (!subs.get(entry.getKey()).topics().contains(tp.topic())
              || p < 0
              || p >= w.per()
              || vector[index] != '-')
            throw new AssertionError("invalid, ineligible or duplicate partition");
          vector[index] = (char) ('A' + m);
        }
      }
      System.out.println(ns + "\t" + new String(vector));
    }
  }

  public static void main(String[] args) throws Exception {
    var cases =
        Map.of(
            "one",
            new Case(new Work(16, 1, 8192, "stripe")),
            "steady",
            new Case(new Work(16, 8, 1024, "stripe")),
            "cold",
            new Case(new Work(16, 8, 1024, "empty")),
            "restricted",
            new Case(new Work(2, 2, 4096, "special")),
            "singleton",
            new Case(new Work(1, 8, 1024, "stripe")));
    var in = new BufferedReader(new InputStreamReader(System.in, StandardCharsets.UTF_8));
    System.out.println("READY");
    for (String s; (s = in.readLine()) != null; ) cases.get(s).run();
  }
}
