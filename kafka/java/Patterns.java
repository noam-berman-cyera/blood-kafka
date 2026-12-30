import java.nio.file.*;
import java.util.*;
import java.util.regex.*;

/** What Java's patterns match: reads the patterns, each after a mark and a space, and prints them with what they match. */
public class Patterns {
    static final String[] NAMES = {"", "a", "b", "ab", "abc", "aab", "abab", "A", "AB", "orders", "orders-1", "orders-22", "Orders", "my.topic", "my_topic", "my-topic",
        "my.topic.v2", "x-y", "x.y", "xy", "__consumer_offsets", "test", "test1", "test-1", "atest", "-", ".", "_", "0", "9", "12", "a-b.c_d", "aaa", "aaab", "z", "k8s.log", "aa", "a1", "1a", "foo.bar", "foobar"};

    public static void main(String[] args) throws Exception {
        System.out.println(String.join(" ", NAMES));
        for (String line : Files.readAllLines(Path.of(args[0]))) {
            StringBuilder out = new StringBuilder();
            try {
                Pattern p = Pattern.compile(line.substring(2));
                for (String name : NAMES) out.append(p.matcher(name).matches() ? '1' : '0');
            } catch (PatternSyntaxException e) {
                out.append('!');
            }
            System.out.println(line.charAt(0) + "\t" + line.substring(2) + "\t" + out);
        }
    }
}
