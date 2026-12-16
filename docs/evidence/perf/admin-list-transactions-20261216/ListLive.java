import java.io.BufferedReader;
import java.io.InputStreamReader;
import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.Map;
import org.apache.kafka.clients.admin.Admin;

/** Each line gives the warm call count and interval in ns on a fresh Admin. */
public final class ListLive {
    public static void main(String[] args) throws Exception {
        if (args.length != 1 || !args[0].matches("(127[.]0[.]0[.]1|localhost):[0-9]+")) {
            throw new IllegalArgumentException("ListLive 127.0.0.1:port");
        }
        var config = Map.<String, Object>of(
            "bootstrap.servers", args[0],
            "security.protocol", "PLAINTEXT",
            "request.timeout.ms", 30_000,
            "default.api.timeout.ms", 30_000);
        var input = new BufferedReader(new InputStreamReader(System.in, StandardCharsets.US_ASCII));
        String line;
        while ((line = input.readLine()) != null) {
            String[] fields = line.split(" ");
            int count = Integer.parseInt(fields[0]);
            long interval = Long.parseLong(fields[1]);
            if (count < 0 || interval < 0) throw new IllegalArgumentException("negative parameter");
            long[] times = new long[Math.addExact(Math.multiplyExact(count, 2), 3)];
            long start = System.nanoTime();
            try (var admin = Admin.create(config)) {
                times[0] = System.nanoTime() - start;
                start = System.nanoTime();
                var first = admin.listTransactions().all().get();
                times[1] = System.nanoTime() - start;
                if (!first.isEmpty()) throw new AssertionError("unexpected transactions " + first);
                long due = System.nanoTime();
                for (int i = 1; i <= count; i++) {
                    due += interval;
                    if (interval != 0) {
                        long remaining;
                        while ((remaining = due - System.nanoTime()) > 0) {
                            java.util.concurrent.locks.LockSupport.parkNanos(remaining);
                        }
                    }
                    start = System.nanoTime();
                    var rows = admin.listTransactions().all().get();
                    times[2 * i + 1] = System.nanoTime() - start;
                    times[2 * i] = interval == 0 ? 0 : start - due;
                    if (!rows.isEmpty()) throw new AssertionError("unexpected transactions " + rows);
                }
                start = System.nanoTime();
            }
            times[times.length - 1] = System.nanoTime() - start;
            System.out.println(Arrays.toString(times));
            System.out.flush();
        }
    }
}
