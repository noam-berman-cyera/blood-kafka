import java.io.*;
import java.nio.charset.StandardCharsets;
import java.nio.file.*;
import java.security.*;
import java.security.cert.X509Certificate;
import java.util.*;
import javax.net.ssl.*;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.common.security.ssl.DefaultSslEngineFactory;

/**
 * Which certificates the Java client trusts, for trust stores of all its kinds. The stores that are
 * printed hold certificates only: the keys of these are gone when the program ends.
 */
public class SecurityStores {
    static final Path DIR = Path.of("/tmp/blood-kafka-stores");

    public static void main(String[] args) throws Exception {
        System.setOut(new PrintStream(new FileOutputStream(FileDescriptor.out), true, "UTF-8"));
        Files.createDirectories(DIR);
        for (String name : List.of("one", "two")) {
            keytool("-genkeypair", "-alias", name, "-dname", "CN=" + name, "-keyalg", "EC", "-groupname", "secp256r1", "-ext", "bc:c", "-validity", "36500", "-keystore", at("keys"), "-storepass", "throwaway");
            keytool("-exportcert", "-rfc", "-alias", name, "-file", at(name + ".pem"), "-keystore", at("keys"), "-storepass", "throwaway");
        }
        String one = Files.readString(DIR.resolve("one.pem")), two = Files.readString(DIR.resolve("two.pem"));

        for (String type : List.of("JKS", "PKCS12", "JCEKS")) {
            for (String name : List.of("one", "two"))
                keytool("-importcert", "-noprompt", "-alias", name, "-file", at(name + ".pem"), "-storetype", type, "-keystore", at(type), "-storepass", "throwaway");
            file(type);
        }
        keytool("-J-Dkeystore.pkcs12.legacy", "-importcert", "-noprompt", "-alias", "one", "-file", at("one.pem"), "-storetype", "PKCS12", "-keystore", at("legacy"), "-storepass", "throwaway");
        file("legacy");
        keytool("-J-Dkeystore.pkcs12.certProtectionAlgorithm=PBEWithSHA1AndRC2_128", "-importcert", "-noprompt", "-alias", "one", "-file", at("one.pem"), "-storetype", "PKCS12", "-keystore", at("rc2-128"), "-storepass", "throwaway");
        file("rc2-128");
        keytool("-J-Dkeystore.pkcs12.certProtectionAlgorithm=PBEWithHmacSHA512AndAES_128", "-importcert", "-noprompt", "-alias", "one", "-file", at("one.pem"), "-storetype", "PKCS12", "-keystore", at("sha512"), "-storepass", "throwaway");
        file("sha512");
        keytool("-J-Dkeystore.pkcs12.certProtectionAlgorithm=PBEWithSHA1AndDESede", "-importcert", "-noprompt", "-alias", "one", "-file", at("one.pem"), "-storetype", "PKCS12", "-keystore", at("des"), "-storepass", "throwaway");
        file("des");
        keytool("-J-Dkeystore.pkcs12.certProtectionAlgorithm=NONE", "-J-Dkeystore.pkcs12.macAlgorithm=NONE", "-importcert", "-noprompt", "-alias", "one", "-file", at("one.pem"), "-storetype", "PKCS12", "-keystore", at("open"), "-storepass", "throwaway");
        file("open");
        byte[] cut = Files.readAllBytes(DIR.resolve("JKS"));
        Files.write(DIR.resolve("cut"), Arrays.copyOf(cut, cut.length - 100));
        file("cut");
        Files.writeString(DIR.resolve("text"), "no store");
        file("text");

        for (String name : List.of("JKS", "PKCS12", "JCEKS", "legacy", "rc2-128", "sha512", "des", "open", "cut", "text", "nowhere"))
            for (String type : List.of("JKS", "PKCS12", "JCEKS"))
                for (String password : new String[] {"throwaway", "wrong", null})
                    trust(name + " as " + type, "type", type, "location", at(name), "password", password);
        trust("lower case", "type", "jks", "location", at("JKS"), "password", "throwaway");
        trust("other type", "type", "BKS", "location", at("JKS"), "password", "throwaway");
        trust("empty password", "type", "JKS", "location", at("JKS"), "password", "");

        file("one.pem");
        List<String> texts = List.of(one, one + two, one.trim(), "subject=a-b\n" + one + "-- more --\n" + two, one.replace("\n", " "), one.replace("\n", "\r\n"), one.replace("BEGIN CERT", "BEGIN TRUSTED CERT").replace("END CERT", "END TRUSTED CERT"),
            "", "nothing", one.replace("CERTIFICATE", "PUBLIC KEY"), one.replace("M", "*"), one + two.replace("M", "*"), one.replace("-----\nMII", "-----\nName: value\nMII"), one.replace("-----\nMII", "-----\nMI"), one.split("-----END")[0], one.replace("-----END", "-----END "));
        for (int i = 0; i < texts.size(); i++) {
            trust("text " + i, "type", "PEM", "certificates", texts.get(i));
            Files.writeString(DIR.resolve("pem"), texts.get(i));
            trust("pem " + i, "type", "PEM", "location", at("pem"), "text", texts.get(i));
        }
        trust("nothing set", "type", "JKS");
        trust("certificates as jks", "type", "JKS", "certificates", one);
        trust("certificates and location", "type", "PEM", "certificates", one, "location", at("one.pem"));
        trust("certificates and password", "type", "PEM", "certificates", one, "password", "x");
        trust("pem and password", "type", "PEM", "location", at("one.pem"), "password", "x");
        trust("password only", "type", "JKS", "password", "x");
        trust("no pem", "type", "PEM", "location", at("nowhere"));
        trust("pem as jks", "type", "JKS", "location", at("one.pem"));
        System.exit(0);
    }

    static String at(String name) { return DIR.resolve(name).toString(); }

    static void keytool(String... args) throws Exception {
        List<String> all = new ArrayList<>(List.of("keytool"));
        all.addAll(List.of(args));
        Process p = new ProcessBuilder(all).redirectErrorStream(true).start();
        String out = new String(p.getInputStream().readAllBytes(), StandardCharsets.UTF_8);
        if (p.waitFor() != 0) throw new IOException(out);
    }

    static void file(String name) throws Exception {
        row("file", at(name), HexFormat.of().formatHex(Files.readAllBytes(DIR.resolve(name))));
    }

    static void row(Object... cells) {
        System.out.println(String.join("\t", Arrays.stream(cells).map(c -> String.valueOf(c).replace("\\", "\\\\").replace("\n", "\\x0a").replace("\r", "\\x0d")).toList()));
    }

    /** `pairs`: what follows `ssl.truststore.`, and `text` for the content of the file. */
    static void trust(String name, String... pairs) throws Exception {
        List<Object> cells = new ArrayList<>(List.of("trust", name, pairs.length / 2));
        Map<String, Object> props = new HashMap<>(Map.of("bootstrap.servers", "localhost:1", "key.serializer", "org.apache.kafka.common.serialization.StringSerializer", "value.serializer", "org.apache.kafka.common.serialization.StringSerializer"));
        for (int i = 0; i < pairs.length; i += 2) {
            cells.add(pairs[i]);
            cells.add(pairs[i + 1] == null ? "none" : pairs[i + 1]);
            if (pairs[i + 1] != null && !pairs[i].equals("text")) props.put("ssl.truststore." + pairs[i], pairs[i + 1]);
        }
        try (DefaultSslEngineFactory factory = new DefaultSslEngineFactory()) {
            factory.configure(new ProducerConfig(props).values());
            KeyStore store = factory.truststore();
            if (store == null) {
                cells.add("system");
            } else {
                TrustManagerFactory all = TrustManagerFactory.getInstance("PKIX");
                all.init(store);
                List<String> found = new ArrayList<>();
                for (X509Certificate c : ((X509TrustManager) all.getTrustManagers()[0]).getAcceptedIssuers())
                    found.add(HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(c.getEncoded())).substring(0, 16));
                Collections.sort(found);
                cells.add("ok");
                cells.add(String.join(" ", found));
            }
        } catch (Exception e) {
            cells.add(e.getClass().getSimpleName());
            cells.add(String.valueOf(e.getMessage()));
            Throwable cause = e.getCause();
            cells.add(cause == null ? "" : cause.toString());
        }
        row(cells.toArray());
    }
}
