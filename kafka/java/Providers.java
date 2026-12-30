import java.io.PrintStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.*;
import java.util.*;
import org.apache.kafka.common.config.*;

/**
 * What Kafka's own config providers make of the cases in `testdata/provider_cases.txt`: Providers.java <that file>.
 * Each line is a list of settings, `name=value` with tabs between. DIR stands for a folder with the same files that
 * `config_providers_tests.blood` makes. Prints each case with the values or the error.
 * The environment has to hold KAFKA_ONE=eins, KAFKA_TWO=zwei and OTHER=drei.
 */
public class Providers {
    static class Free extends AbstractConfig {
        Free(Map<String, Object> given) { super(new ConfigDef(), given, false); }
    }

    public static void main(String[] args) throws Exception {
        Path dir = Files.createTempDirectory("providers").toRealPath();
        Files.write(dir.resolve("a.properties"), Files.readAllBytes(Path.of(args[0]).resolveSibling("provider_file.txt")));
        Files.createDirectory(dir.resolve("sub"));
        Files.writeString(dir.resolve("sub/word"), "in a file\n");
        Files.writeString(dir.resolve("outside"), "out");
        Files.createDirectory(dir.resolve("sub/folder"));
        Files.write(dir.resolve("sub/bytes"), new byte[] {(byte) 0xff, 0x41});
        PrintStream out = new PrintStream(System.out, true, StandardCharsets.UTF_8);
        for (String line : Files.readAllLines(Path.of(args[0]))) {
            Map<String, Object> given = new LinkedHashMap<>();
            for (String one : line.split("\t")) given.put(one.substring(0, one.indexOf('=')), one.substring(one.indexOf('=') + 1).replace("DIR", dir.toString()));
            String answer;
            try {
                Map<String, Object> made = new Free(given).originals();
                List<String> all = new ArrayList<>();
                for (String name : given.keySet()) if (!name.startsWith("config.providers")) all.add(name + "=" + made.get(name));
                answer = "ok " + String.join("\t", all);
            } catch (Exception e) {
                answer = e.getClass().getSimpleName() + ": " + e.getMessage();
            }
            String shown = answer.replace("\\", "\\\\").replace("\n", "\\n").replace("\r", "\\r").replace("\f", "\\f").replace(dir.toString(), "DIR");
            out.println(line + " -> " + shown);
        }
    }
}
