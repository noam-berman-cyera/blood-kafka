import java.io.ByteArrayInputStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.KeyStore;
import java.security.MessageDigest;
import java.security.cert.Certificate;
import java.util.ArrayList;
import java.util.HexFormat;
import java.util.List;

/** Makes key stores with keytool and prints what Java finds in each: kafka/testdata/security_keys.txt. The keys are for this file only. */
public class SecurityKeys {
    static final Path DIR = Path.of("/tmp/keys");

    public static void main(String[] args) throws Exception {
        Files.createDirectories(DIR);
        for (String name : List.of("root", "middle", "own"))
            keytool("throwaway", "-genkeypair", "-alias", name, "-keyalg", "EC", "-groupname", "secp256r1", "-dname", "CN=" + name, "-validity", "9000",
                "-ext", "bc=" + (name.equals("own") ? "ca:false" : "ca:true"), "-keystore", at("made"), "-storetype", "PKCS12");
        for (String[] pair : new String[][] {{"middle", "root", "ca:true"}, {"own", "middle", "ca:false"}}) {
            keytool("throwaway", "-certreq", "-alias", pair[0], "-keystore", at("made"), "-file", at("req"));
            keytool("throwaway", "-gencert", "-alias", pair[1], "-keystore", at("made"), "-infile", at("req"), "-outfile", at("crt"), "-validity", "9000", "-ext", "bc=" + pair[2]);
            keytool("throwaway", "-importcert", "-noprompt", "-alias", pair[0], "-keystore", at("made"), "-file", at("crt"));
        }
        convert("own", "PKCS12", "throwaway");
        convert("own", "JKS", "different");
        for (String name : List.of("root", "own")) convertInto("two", name);
        for (String[] one : new String[][] {{"PKCS12", "PKCS12", "throwaway"}, {"JKS", "JKS", "different"}, {"two", "PKCS12", "throwaway"}}) {
            byte[] bytes = Files.readAllBytes(DIR.resolve(one[0]));
            for (String[] words : new String[][] {{"throwaway", one[2]}, {"other-one", one[2]}, {"throwaway", "other-one"}})
                System.out.println(String.join("\t", "key", one[0], one[1], words[0], words[1], HexFormat.of().formatHex(bytes), found(one[1], bytes, words[0], words[1])));
        }
    }

    static String found(String type, byte[] bytes, String password, String keyPassword) {
        try {
            KeyStore store = KeyStore.getInstance(type);
            store.load(new ByteArrayInputStream(bytes), password.toCharArray());
            List<String> all = new ArrayList<>();
            for (String alias : java.util.Collections.list(store.aliases())) {
                if (!store.isKeyEntry(alias)) continue;
                all.add("key " + print(store.getKey(alias, keyPassword.toCharArray()).getEncoded()));
                for (Certificate c : store.getCertificateChain(alias)) all.add(print(c.getEncoded()));
            }
            return String.join(" ", all);
        } catch (Exception e) {
            return e.getClass().getSimpleName();
        }
    }

    static String print(byte[] bytes) throws Exception {
        return HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(bytes), 0, 8);
    }

    static String at(String name) { return DIR.resolve(name).toString(); }

    static void convert(String alias, String type, String keyPassword) throws Exception {
        keytool(null, "-importkeystore", "-srckeystore", at("made"), "-srcstorepass", "throwaway", "-srcalias", alias, "-destkeystore", at(type), "-deststoretype", type,
            "-deststorepass", "throwaway", "-destkeypass", keyPassword);
    }

    static void convertInto(String file, String alias) throws Exception {
        keytool(null, "-importkeystore", "-srckeystore", at("made"), "-srcstorepass", "throwaway", "-srcalias", alias, "-destkeystore", at(file), "-deststoretype", "PKCS12", "-deststorepass", "throwaway");
    }

    static void keytool(String password, String... args) throws Exception {
        List<String> all = new ArrayList<>(List.of("keytool"));
        all.addAll(List.of(args));
        if (password != null) all.addAll(List.of("-storepass", password));
        Process p = new ProcessBuilder(all).redirectErrorStream(true).start();
        String said = new String(p.getInputStream().readAllBytes());
        if (p.waitFor() != 0) throw new IllegalStateException(said);
    }
}
