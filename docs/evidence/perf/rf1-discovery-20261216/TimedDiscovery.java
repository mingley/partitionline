import java.util.Map;
import java.util.concurrent.locks.LockSupport;
import org.apache.kafka.clients.admin.Admin;

/** Each observation constructs a fresh Java client in a warm JVM. */
public final class TimedDiscovery {
    private static final int[][] ORDERS = {
        {0,1,2}, {2,1,0}, {1,2,0}, {0,2,1}, {2,0,1}, {1,0,2}
    };
    private static final String[] LABELS = {"before", "after", "apache"};

    public static void main(String[] args) throws Exception {
        String cluster = args[3];
        int node = Integer.parseInt(args[4]);
        for (int i = 0; i < 3; i++) {
            if (!args[i].matches("127[.]0[.]0[.]1:[0-9]+")) throw new IllegalArgumentException();
        }
        long origin = System.nanoTime();
        System.out.println("phase,block,slot,peer,sample,scheduled_ns,start_ns,verified_ns,closed_ns");
        boolean grid = args.length == 6;
        String[] phases = grid ? new String[]{"warmup", "100", "200", "300", "400"}
                               : new String[]{"warmup", "paced", "serial"};
        if (grid && "descending".equals(args[5])) {
            phases = new String[]{"warmup", "400", "300", "200", "100"};
        }
        for (String phase : phases) {
            boolean warm = phase.equals("warmup");
            int blocks = grid ? (warm ? 6 : 12) : (warm ? 3 : 24);
            int samples = grid ? 60 : 10;
            long spacing = phase.equals("paced") ? 40_000_000L : 0;
            if (grid && !warm) spacing = 1_000_000_000L / Integer.parseInt(phase);
            for (int block = 0; block < blocks; block++) {
                for (int slot = 0; slot < 3; slot++) {
                    int peer = ORDERS[block % ORDERS.length][slot];
                    String address = args[peer];
                    var config = Map.<String, Object>of("bootstrap.servers", address,
                                                       "client.id", "discovery");
                    StringBuilder rows = new StringBuilder();
                    long first = System.nanoTime() - origin;
                    for (int i = 0; i < samples; i++) {
                        long due = first + spacing * i;
                        long left;
                        while ((left = due - (System.nanoTime() - origin)) > 0) {
                            LockSupport.parkNanos(left);
                        }
                        long start = System.nanoTime() - origin;
                        if (spacing == 0) due = start;
                        long verified;
                        try (var admin = Admin.create(config)) {
                            Discovery.check(admin, address, cluster, node);
                            verified = System.nanoTime() - origin;
                        }
                        long closed = System.nanoTime() - origin;
                        rows.append(phase).append(',').append(block).append(',').append(slot)
                            .append(',').append(LABELS[peer]).append(',').append(i).append(',')
                            .append(due).append(',').append(start).append(',').append(verified)
                            .append(',').append(closed).append('\n');
                    }
                    System.out.print(rows);
                }
            }
        }
    }
}
