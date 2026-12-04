import java.io.BufferedReader;
import java.io.InputStreamReader;
import java.util.Properties;
import java.util.concurrent.TimeUnit;
import org.apache.kafka.clients.admin.Admin;

public final class OffsetRead {
    public static void main(String[] args) throws Exception {
        Properties p = new Properties();
        p.put("bootstrap.servers", args[0]);
        boolean earlyStudy = Boolean.getBoolean("partitionline.earlyStudyTimeouts");
        p.put("default.api.timeout.ms", earlyStudy ? "10000" : "30000");
        p.put("request.timeout.ms", earlyStudy ? "8000" : "30000");
        try (Admin admin = Admin.create(p);
             BufferedReader lines = new BufferedReader(new InputStreamReader(System.in))) {
            for (String line; (line = lines.readLine()) != null;) {
                String[] cmd = line.split(" ");
                int count = Integer.parseInt(cmd[1]);
                long start = System.nanoTime();
                try {
                    var rows = admin.listConsumerGroupOffsets(cmd[0])
                            .partitionsToOffsetAndMetadata().get(earlyStudy ? 11 : 30, TimeUnit.SECONDS);
                    long received = System.nanoTime();
                    if (rows.size() != count) throw new AssertionError("row count");
                    for (var e : rows.entrySet()) {
                        int i = e.getKey().partition();
                        var md = e.getValue();
                        if (i < 0 || i >= count || !e.getKey().topic().equals("pl-offset-study")
                            || md.offset() != 40000L + 3L * i || md.leaderEpoch().orElse(-1) != 2+i%7
                            || !md.metadata().equals("meta-"+i+"-"+"x".repeat(32)+"\0"))
                            throw new AssertionError("offset, epoch or metadata");
                    }
                    long end = System.nanoTime();
                    System.out.printf("OK %d %d %d%n",count,received-start,end-start);
                } catch (Exception | AssertionError error) {
                    System.out.println("ERR "+error);
                }
                System.out.flush();
            }
        }
    }
}
