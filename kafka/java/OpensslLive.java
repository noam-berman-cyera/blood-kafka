import java.nio.file.Files;
import java.nio.file.Path;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;
import org.apache.kafka.clients.admin.Admin;

/** Connects with the Java client as each case of openssl_live.sh says, and prints how it ended. */
public class OpensslLive {
    public static void main(String[] args) throws Exception {
        List<String> cases = Files.readAllLines(Path.of("/work/cases.txt"));
        try (var pool = Executors.newFixedThreadPool(8)) {
            List<Future<String>> all = cases.stream().map(line -> pool.submit(() -> run(args[0], line.split(" ")))).collect(Collectors.toList());
            for (int i = 0; i < all.size(); i++) System.out.println(cases.get(i).split(" ")[0] + "|" + all.get(i).get());
        }
        System.exit(0);
    }

    static String run(String broker, String[] one) throws Exception {
        Map<String, Object> configs = new LinkedHashMap<>();
        for (String line : Files.readAllLines(Path.of("/work/cases/" + one[0]))) {
            int at = line.indexOf('=');
            if (at > 0) configs.put(line.substring(0, at), line.substring(at + 1));
        }
        configs.put("bootstrap.servers", broker + ":" + one[1]);
        configs.put("default.api.timeout.ms", 6000);
        configs.put("request.timeout.ms", 3000);
        try (Admin admin = Admin.create(configs)) {
            int brokers = admin.describeCluster().nodes().get(20, TimeUnit.SECONDS).size();
            String how = admin.metrics().keySet().stream().filter(m -> m.name().equals("connections") && m.tags().containsKey("protocol"))
                .map(m -> m.tags().get("protocol") + " " + m.tags().get("cipher")).distinct().collect(Collectors.joining(","));
            return "ok " + brokers + " broker, " + how;
        } catch (ExecutionException e) {
            return chain(e.getCause());
        } catch (Exception e) {
            return "does not start: " + chain(e);
        }
    }

    static String chain(Throwable e) {
        StringBuilder all = new StringBuilder();
        for (Throwable t = e; t != null; t = t.getCause()) all.append(all.length() == 0 ? "" : " < ").append(t.getClass().getSimpleName()).append(": ").append(t.getMessage());
        return all.toString().replace('\n', ' ');
    }
}
