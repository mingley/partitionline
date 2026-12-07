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

public final class TransferMember {
  public static void main(String[] args) throws Exception {
    var config = new Properties();
    config.put("bootstrap.servers", args[0]);
    config.put("group.id", args[1]);
    config.put("client.id", "paired-java");
    config.put("group.protocol", "classic");
    config.put("partition.assignment.strategy", CooperativeStickyAssignor.class.getName());
    config.put("auto.offset.reset", "earliest");
    config.put("enable.auto.commit", "false");
    config.put("session.timeout.ms", "10000");
    config.put("heartbeat.interval.ms", "1000");
    config.put("fetch.max.wait.ms", "25");
    config.put("max.poll.records", "8");
    var input = new BufferedReader(new InputStreamReader(System.in, StandardCharsets.UTF_8));
    int count = 0;
    try (var consumer =
        new KafkaConsumer<>(config, new ByteArrayDeserializer(), new ByteArrayDeserializer())) {
      System.out.println("READY");
      if ("java-first".equals(args[2])) {
        consumer.subscribe(List.of("owned-b"));
        while (!input.ready()) {
          if (!consumer.poll(Duration.ofMillis(25)).isEmpty()) {
            throw new AssertionError("unexpected record on empty initial Java topic");
          }
        }
      }
      if (!"start".equals(input.readLine())) throw new AssertionError("expected start");
      consumer.subscribe(List.of("owned-a"));
      var next = new long[] {4, 4, 4, 4};
      while (true) {
        var records = consumer.poll(Duration.ofMillis(25));
        for (var record : records) {
          int p = record.partition();
          long n = next[p];
          String key = p + "/" + n;
          if (!record.topic().equals("owned-a")
              || record.offset() != n
              || n >= 6
              || !Arrays.equals(record.key(), key.getBytes(StandardCharsets.UTF_8))
              || !Arrays.equals(record.value(), ("owned-a/" + key).getBytes(StandardCharsets.UTF_8))
              || record.headers().iterator().hasNext()) {
            throw new AssertionError(
                "incorrect key, value, headers, partition or offset " + p + "/" + record.offset());
          }
          next[p]++;
          count++;
        }
        if (!records.isEmpty()) consumer.commitSync();
        if (input.ready()) {
          if (!"finish".equals(input.readLine())) throw new AssertionError("expected finish");
          break;
        }
      }
    }
    System.out.println("DONE " + count);
  }
}
