import com.sun.net.httpserver.HttpServer;
import java.io.*;
import java.lang.reflect.*;
import java.math.BigInteger;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.nio.file.*;
import java.security.*;
import java.security.spec.*;
import java.util.*;
import java.util.concurrent.ExecutionException;
import javax.crypto.*;
import javax.crypto.spec.PBEKeySpec;
import javax.security.auth.callback.Callback;
import javax.security.auth.login.AppConfigurationEntry;
import javax.security.auth.login.AppConfigurationEntry.LoginModuleControlFlag;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.common.config.types.Password;
import org.apache.kafka.common.security.auth.SaslExtensionsCallback;
import org.apache.kafka.common.security.oauthbearer.*;
import org.apache.kafka.common.security.oauthbearer.internals.expiring.*;
import org.apache.kafka.common.security.oauthbearer.internals.secured.*;
import org.apache.kafka.common.security.oauthbearer.internals.unsecured.*;
import org.apache.kafka.common.utils.*;

/**
 * What the Java client does with the tokens of OAUTHBEARER: `read` prints how it checks them, `make`
 * how it gets them, `time` when it gets the next, `sign` what
 * it signs to get one. No key and no token is printed: a token is its parts, and the keys come from
 * numbers that both sides count from the same words.
 */
public class SecurityTokens {
    static final long NOW = 1_700_000_000_123L;
    static final String MODULE = "org.apache.kafka.common.security.oauthbearer.OAuthBearerLoginModule";

    public static void main(String[] args) throws Exception {
        System.setOut(new PrintStream(new FileOutputStream(FileDescriptor.out), true, "UTF-8"));
        // The endpoint's thread would keep a failed program alive.
        Thread.setDefaultUncaughtExceptionHandler((thread, e) -> {
            e.printStackTrace();
            System.exit(1);
        });
        run(args[0]);
        System.exit(0);
    }

    static void run(String mode) throws Exception {
        switch (mode) {
            case "read" -> read();
            case "make" -> make();
            case "time" -> time();
            case "sign" -> sign();
            default -> throw new IllegalArgumentException(mode);
        }
    }

    static String line(Object text) {
        StringBuilder out = new StringBuilder();
        String.valueOf(text).codePoints().forEach(c -> {
            if (c == '\\') out.append("\\\\");
            else if (c < 0x20 || c == 0x7f) out.append(String.format("\\x%02x", c));
            else out.appendCodePoint(c);
        });
        return out.toString();
    }

    static void row(Object... cells) {
        System.out.println(String.join("\t", Arrays.stream(cells).map(SecurityTokens::line).toList()));
    }

    static String kind(Throwable e) { return e.getClass().getSimpleName(); }

    static String text(OAuthBearerToken token) {
        return token.principalName() + " " + new TreeSet<>(token.scope()) + " " + token.lifetimeMs() + " " + token.startTimeMs();
    }

    static String part(String json) { return Base64.getUrlEncoder().withoutPadding().encodeToString(json.getBytes(StandardCharsets.UTF_8)); }

    /** A token as text: header and claims decoded, the signature in hex. */
    static String parts(String token) {
        String[] parts = token.split("\\.", -1);
        Base64.Decoder decoder = Base64.getUrlDecoder();
        return new String(decoder.decode(parts[0]), StandardCharsets.UTF_8) + "." + new String(decoder.decode(parts[1]), StandardCharsets.UTF_8) + "." + HexFormat.of().formatHex(decoder.decode(parts[2]));
    }

    static List<AppConfigurationEntry> module(Map<String, String> options) {
        return List.of(new AppConfigurationEntry(MODULE, LoginModuleControlFlag.REQUIRED, options));
    }

    static void read() throws Exception {
        for (String claims : List.of(
                "{\"sub\":\"me\",\"exp\":1700000000}", "{\"sub\":\"me\",\"exp\":1700000000,\"iat\":1600000000,\"scope\":\"a b\"}", "{\"sub\":\" me \",\"exp\":17.9e2,\"iat\":1.5,\"scope\":[\"a\",\" b \"]}",
                "{\"sub\":\"me\",\"exp\":5,\"scope\":[1,true,null,2.50,{\"a\":1},\"x\"]}", "{\"sub\":\"me\",\"exp\":5,\"scope\":[\"a\",\"a \"]}", "{\"sub\":\"me\",\"exp\":5,\"scope\":[\"a\",\"\"]}", "{\"sub\":\"me\",\"exp\":5,\"scope\":\" \"}",
                "{\"sub\":\"me\",\"exp\":5,\"scope\":7}", "{\"sub\":\"me\",\"exp\":5,\"scope\":null}", "{\"sub\":\"me\",\"exp\":5,\"scope\":[]}", "{\"sub\":\"me\"}", "{\"exp\":5}", "{\"sub\":\"\",\"exp\":5}", "{\"sub\":\"  \",\"exp\":5}", "{\"sub\":null,\"exp\":5}",
                "{\"sub\":\"me\",\"exp\":-1}", "{\"sub\":\"me\",\"exp\":5,\"iat\":-1}", "{\"sub\":\"me\",\"exp\":9223372036854775807}", "{\"sub\":\"me\",\"exp\":92233720368547758070}", "{\"sub\":\"me\",\"exp\":1e300}", "{\"sub\":\"me\",\"exp\":0}",
                "{\"sub\":\"a\",\"sub\":\"b\",\"exp\":5}", "{\"sub\":\"me\",\"exp\":5} trailing", "[1]", "3", "{", "", " ", "{\"sub\":\"\\u00fc\\u4e2d\\n\",\"exp\":5}", "{\"sub\":\"me\",\"exp\":5,}", "{'sub':'me'}", "{\"sub\":\"me\",\"exp\":\"5\"}", "{\"sub\":3,\"exp\":5}", "{\"sub\":true,\"exp\":5}"))
            check(part("{\"alg\":\"RS256\"}") + "." + part(claims) + ".c2ln", claims);
        String good = part("{\"alg\":\"RS256\"}") + "." + part("{\"sub\":\"me\",\"exp\":5}");
        for (String token : List.of("", " ", "a", "a.b", "a.b.c", "..", "a..c", ".b.c", "a.b.c.d", good + ".", good + ". ", good + ".x..", " " + good + ".x ", good + "=.x", good + "==.x", good + "===.x", good + "+.x", "%%%." + good.split("\\.")[1] + ".x", "a.a.a", "a.ab.a", "a.!!.a"))
            check(token, token.replace(good, "GOOD").replace(good.split("\\.")[1], "CLAIMS"));
        ClientJwtValidator other = new ClientJwtValidator();
        other.configure(Map.of("sasl.oauthbearer.scope.claim.name", " roles ", "oauthbearer.sasl.oauthbearer.sub.claim.name", "client", "sasl.oauthbearer.sub.claim.name", "sub"), "OAUTHBEARER", List.of());
        String renamed = "{\"sub\":\"me\",\"client\":\"it\",\"exp\":5,\"roles\":[\"r\"],\"scope\":\"s\"}";
        row("renamed", renamed, text(other.validate("a." + part(renamed) + ".x")));
        for (double x : new double[] {0, -0.0, 1, 1.5, 0.001, 0.00099, 1234567, 9999999, 1e7, 12345678.9, 1.7e9, 1700000000.123, 1e21, 1e-5, 123456789012345680.0, 1.7976931348623157e308, -2.5, 100, 2e-3, 1e23})
            row("double", Double.doubleToLongBits(x), x);
    }

    static void check(String token, String what) {
        ClientJwtValidator validator = new ClientJwtValidator();
        validator.configure(Map.of("sasl.oauthbearer.scope.claim.name", "scope", "sasl.oauthbearer.sub.claim.name", "sub"), "OAUTHBEARER", List.of());
        try {
            row("read", what, "ok", text(validator.validate(token)));
        } catch (Exception e) {
            row("read", what, kind(e), e.getMessage());
        }
    }

    static Time at(long ms) {
        return new Time() {
            public long milliseconds() { return ms; }
            public long nanoseconds() { return ms * 1_000_000; }
            public void sleep(long n) { }
        };
    }

    static void unsecured(String... options) throws Exception {
        Map<String, String> all = new LinkedHashMap<>();
        for (int i = 0; i < options.length; i += 2) all.put((options[i].startsWith("!") ? "" : "unsecuredLogin") + options[i].replace("!", ""), options[i + 1]);
        List<Object> cells = new ArrayList<>(List.of("unsecured", all.size()));
        all.forEach((k, v) -> { cells.add(k); cells.add(v); });
        try {
            var handler = new OAuthBearerUnsecuredLoginCallbackHandler();
            Method m = handler.getClass().getDeclaredMethod("time", Time.class);
            m.setAccessible(true);
            m.invoke(handler, at(NOW));
            handler.configure(Map.of(), "OAUTHBEARER", module(all));
            var callback = new OAuthBearerTokenCallback();
            handler.handle(new Callback[] {callback});
            if (callback.token() == null) {
                cells.add("none");
            } else {
                var extensions = new SaslExtensionsCallback();
                handler.handle(new Callback[] {extensions});
                cells.addAll(List.of("ok", parts(callback.token().value()), text(callback.token()), new TreeMap<>(extensions.extensions().map())));
            }
        } catch (Exception e) {
            cells.addAll(List.of(e.getCause() == null ? kind(e) : kind(e.getCause()), e.getMessage()));
        }
        row(cells.toArray());
    }

    /** What the client would send, taken from the request that arrived. */
    static final String TOKEN = part("{\"alg\":\"RS256\"}") + "." + part("{\"sub\":\"me\",\"exp\":1700000000,\"scope\":\"s\"}") + ".c2ln";
    static final List<String> asked = Collections.synchronizedList(new ArrayList<>());
    static int status;
    static String body;

    static void listen() throws Exception {
        HttpServer server = HttpServer.create(new InetSocketAddress("127.0.0.1", 8123), 0);
        server.createContext("/", exchange -> {
            StringBuilder got = new StringBuilder(exchange.getRequestMethod() + " " + exchange.getRequestURI() + "\n");
            new TreeMap<>(exchange.getRequestHeaders()).forEach((k, v) -> got.append(k).append(": ").append(String.join(", ", v)).append("\n"));
            got.append("\n").append(new String(exchange.getRequestBody().readAllBytes(), StandardCharsets.UTF_8));
            asked.add(got.toString());
            byte[] out = body.getBytes(StandardCharsets.UTF_8);
            exchange.sendResponseHeaders(status, out.length == 0 ? -1 : out.length);
            if (out.length > 0) exchange.getResponseBody().write(out);
            exchange.close();
        });
        server.start();
    }

    static Map<String, Object> configs(String... pairs) {
        Map<String, Object> all = new HashMap<>();
        for (int i = 0; i < pairs.length; i += 2) all.put(pairs[i], pairs[i + 1]);
        return all;
    }

    /** The values as the client's own configuration gives them: with defaults, types and hidden passwords. */
    static Map<String, Object> parsed(Map<String, Object> given) {
        Map<String, Object> props = new HashMap<>(given);
        props.put("bootstrap.servers", "localhost:1");
        props.put("key.serializer", "org.apache.kafka.common.serialization.StringSerializer");
        props.put("value.serializer", "org.apache.kafka.common.serialization.StringSerializer");
        return new HashMap<>(new ProducerConfig(props).values());
    }

    static void retrieve(String name, Map<String, String> options, String... pairs) throws Exception {
        asked.clear();
        Map<String, Object> given = configs(pairs);
        List<Object> cells = new ArrayList<>(List.of("retrieve", name, status, body.replace(TOKEN, "TOKEN"), options.size(), given.size()));
        options.forEach((k, v) -> { cells.add(k); cells.add(v); });
        new TreeMap<>(given).forEach((k, v) -> { cells.add(k); cells.add(v); });
        try {
            var handler = new OAuthBearerLoginCallbackHandler();
            Map<String, Object> all = parsed(given);
            given.forEach((k, v) -> { if (k.startsWith("oauthbearer.")) all.put(k, v); });
            handler.configure(all, "OAUTHBEARER", module(options));
            var callback = new OAuthBearerTokenCallback();
            handler.handle(new Callback[] {callback});
            var extensions = new SaslExtensionsCallback();
            handler.handle(new Callback[] {extensions});
            if (callback.errorCode() != null) cells.addAll(List.of("error", callback.errorCode() + " " + callback.errorDescription()));
            else cells.addAll(List.of("ok", callback.token().value().replace(TOKEN, "TOKEN") + " " + text(callback.token()) + " " + new TreeMap<>(extensions.extensions().map())));
        } catch (Exception e) {
            cells.addAll(List.of(kind(e), String.valueOf(e.getMessage())));
        }
        cells.add(asked.size());
        cells.add(asked.isEmpty() ? "" : asked.get(0));
        row(cells.toArray());
    }

    static void make() throws Exception {
        unsecured();
        unsecured("StringClaim_sub", "me");
        unsecured("StringClaim_sub", "me", "LifetimeSeconds", "60");
        unsecured("StringClaim_sub", "me", "LifetimeSeconds", "0");
        unsecured("StringClaim_sub", "me", "LifetimeSeconds", "-5");
        unsecured("StringClaim_sub", "me", "LifetimeSeconds", "sixty");
        unsecured("StringClaim_sub", "me", "LifetimeSeconds", " 60");
        unsecured("StringClaim_user", "it", "PrincipalClaimName", " user ");
        unsecured("StringClaim_sub", "me", "PrincipalClaimName", "user");
        unsecured("PrincipalClaimName", "user");
        unsecured("!other", "x");
        unsecured("StringClaim_sub", " ");
        unsecured("StringClaim_sub", "\u00fc\u4e2d");
        unsecured("StringClaim_sub", "say \"hi\"");
        unsecured("StringClaim_sub", "back\\slash");
        unsecured("StringClaim_sub", "new\nline");
        unsecured("NumberClaim_sub", "5");
        unsecured("NumberClaim_sub", "five");
        unsecured("ListClaim_sub", ",a,b");
        unsecured("StringClaim_iat", "5");
        unsecured("NumberClaim_exp", "5");
        unsecured("ListClaim_exp", ",5");
        unsecured("StringClaim_", "x");
        unsecured("Extension_a", "x");
        unsecured("StringClaim_sub", "me", "Extension_a", "x");
        unsecured("StringClaim_sub", "me", "Extension_auth", "x");
        unsecured("StringClaim_sub", "me", "Extension_a1", "x");
        for (String list : List.of(",a,b", "|a|b", " a b", ",a", ",", "", "a", ",,", ",a,", ",a,,b", ",,a", ",a,b,,", "xaxb", "..a", "[a[b", "^a^b", "\\a\\b", "$a$b", "(a(b", "{a{b", "*a", "\"a\"b", ", a , a ", "\u4e2da\u4e2db"))
            if (!list.startsWith("*")) unsecured("StringClaim_sub", "me", "ScopeClaimName", "roles", "ListClaim_roles", list);
        unsecured("StringClaim_scope", " one two ", "StringClaim_sub", "me");
        unsecured("NumberClaim_scope", "1e3", "StringClaim_sub", "me");
        unsecured("StringClaim_sub", "me", "NumberClaim_n", " 12.50 ");

        listen();

        String token = TOKEN;
        String url = "http://127.0.0.1:8123/token?x=1";
        String endpoint = "sasl.oauthbearer.token.endpoint.url", id = "sasl.oauthbearer.client.credentials.client.id", secret = "sasl.oauthbearer.client.credentials.client.secret";
        String scope = "sasl.oauthbearer.scope", encode = "sasl.oauthbearer.header.urlencode";
        String most = "sasl.login.retry.backoff.max.ms", backoff = "sasl.login.retry.backoff.ms";
        String good = "{\"access_token\":\"" + token + "\"}";
        Map<String, String> none = Map.of();

        status = 200;
        body = good;
        retrieve("url not allowed", none, endpoint, url, id, "client", secret, "hidden");
        System.setProperty("org.apache.kafka.sasl.oauthbearer.allowed.urls", "x, " + String.join(",", url, "ftp://a/b", "HTTP://127.0.0.1:8123/up", "file:/nowhere/token", "file:/tmp", "http:", "http://127.0.0.1:1/closed", "htt p://x"));
        for (String bad : new String[] {null, "", " ", "abc", "ftp://a/b", "gopher://x", "http:", ":x", "htt p://x", "file:/nowhere/token", "file:/tmp", "url:" + url})
            retrieve("url " + bad, none, bad == null ? new String[] {id, "client", secret, "hidden"} : new String[] {endpoint, bad, id, "client", secret, "hidden"});
        retrieve("plain", none, endpoint, url, id, "client", secret, "hidden");
        retrieve("upper case", none, endpoint, "HTTP://127.0.0.1:8123/up", id, "client", secret, "hidden");
        retrieve("url with spaces", none, endpoint, " " + url + " ", id, "client", secret, "hidden");
        retrieve("scope", none, endpoint, url, id, " client ", secret, " hid den ", scope, " a b&c ");
        retrieve("encoded", none, endpoint, url, id, "cli ent:\u00fc", secret, "h+i/d=~*-_.", scope, "a b&c", encode, "true");
        retrieve("prefixed", none, endpoint, url, id, "client", "oauthbearer." + id, "first", secret, "hidden");
        retrieve("no id", none, endpoint, url, secret, "hidden");
        retrieve("no secret", none, endpoint, url, id, "client");
        retrieve("blank id", none, endpoint, url, id, " ", secret, "hidden");
        retrieve("blank secret", none, endpoint, url, id, "client", secret, " ");
        retrieve("options", Map.of("clientId", "from-options"), endpoint, url, secret, "hidden");
        retrieve("old options", new TreeMap<>(Map.of("clientId", "from-options", "clientSecret", "their-secret", "scope", "their scope", "extension_a", "b", "extension_c", "d")), endpoint, url);
        retrieve("configs before options", new TreeMap<>(Map.of("clientId", "from-options", "scope", "their scope")), endpoint, url, id, "client", secret, "hidden", scope, "mine");
        retrieve("wrong extension", new TreeMap<>(Map.of("extension_auth", "b")), endpoint, url, id, "client", secret, "hidden");
        retrieve("backoff too long", none, endpoint, url, id, "client", secret, "hidden", backoff, "500", most, "100");
        for (String answer : List.of("{\"id_token\":\"" + token + "\"}", "{\"access_token\":\" " + token + " \",\"id_token\":\"x\"}", "{\"access_token\":\"\",\"id_token\":\"" + token + "\"}", "{\"access_token\":5}", "{\"other\":1}", "[]", "\"x\"",
                "{\"access_token\":\"a.b\"}", "{\"access_token\":\"a.b.c\"}", "{\"error\":\"" + "e".repeat(1100) + "\"}", "{\"access_token\":\"a.b.c\"} more")) {
            body = answer;
            retrieve("answer", none, endpoint, url, id, "client", secret, "hidden");
        }
        body = good;
        status = 201;
        retrieve("created", none, endpoint, url, id, "client", secret, "hidden");
        for (int code : new int[] {202, 400, 401, 402, 403, 404, 405, 406, 407, 408, 409, 410, 411, 412, 413, 414, 415, 416, 429, 500, 501, 502, 503, 505}) {
            status = code;
            body = "{\"error\":\"invalid_client\",\"error_description\":\"no such client\"}";
            retrieve("status", none, endpoint, url, id, "client", secret, "hidden", most, "0", backoff, "0");
        }
        status = 400;
        for (String answer : List.of("", " ", "{\"error\":\"x\"}", "{\"errorCode\":\"E1\",\"errorSummary\":\"sum\"}", "{\"errorCode\":7}", "{\"a\":1}", "not json", "{\"error\":{\"a\":\"\u00fc\"},\"error_description\":[1, 2]}", "[1]", "{\"error\":null}")) {
            body = answer;
            retrieve("reason", none, endpoint, url, id, "client", secret, "hidden");
        }
        status = 200;
        body = "";
        retrieve("empty", none, endpoint, url, id, "client", secret, "hidden", most, "0", backoff, "0");
        status = 500;
        body = "first";
        retrieve("twice", none, endpoint, url, id, "client", secret, "hidden", most, "150", backoff, "100");
        retrieve("closed", none, endpoint, "http://127.0.0.1:1/closed", id, "client", secret, "hidden", most, "0", backoff, "0");
    }

    static final Path DIR = Path.of("/tmp/blood-kafka-security");

    static String keyFile(String name, String content) throws Exception {
        Files.createDirectories(DIR);
        Path path = DIR.resolve(name);
        Files.writeString(path, content);
        return path.toString();
    }

    /** A file that the client reads. Its content is a row, for the same file on the other side. */
    static String file(String name, String content) throws Exception {
        String path = keyFile(name, content);
        row("file", path, content);
        return path;
    }

    /** Bytes that anybody can count: SHA-256 of `words` and a number. */
    static byte[] counted(String words, int size) throws Exception {
        byte[] all = new byte[size];
        for (int i = 0; i * 32 < size; i++)
            System.arraycopy(MessageDigest.getInstance("SHA-256").digest((words + " " + i).getBytes(StandardCharsets.UTF_8)), 0, all, i * 32, Math.min(32, size - i * 32));
        return all;
    }

    /** The first prime that is good for RSA after the number that `words` count. The row says how far it is. */
    static BigInteger prime(String words, int bits, BigInteger e) throws Exception {
        BigInteger start = new BigInteger(1, counted(words, bits / 8)).setBit(bits - 1).setBit(bits - 2).setBit(0);
        BigInteger p = start;
        while (!p.isProbablePrime(100) || p.mod(e).equals(BigInteger.ONE)) p = p.add(BigInteger.TWO);
        row("prime", words, bits, p.subtract(start));
        return p;
    }

    static PrivateKey rsa(String words, int bits) throws Exception {
        BigInteger e = BigInteger.valueOf(65537), one = BigInteger.ONE;
        BigInteger p = prime(words + " p", bits / 2, e), q = prime(words + " q", bits / 2, e);
        BigInteger d = e.modInverse(p.subtract(one).multiply(q.subtract(one)));
        return KeyFactory.getInstance("RSA").generatePrivate(new RSAPrivateCrtKeySpec(p.multiply(q), e, d, p, q, d.mod(p.subtract(one)), d.mod(q.subtract(one)), q.modInverse(p)));
    }

    static PrivateKey curve(String words, String name, int size) throws Exception {
        AlgorithmParameters parameters = AlgorithmParameters.getInstance("EC");
        parameters.init(new ECGenParameterSpec(name));
        return KeyFactory.getInstance("EC").generatePrivate(new ECPrivateKeySpec(new BigInteger(1, counted(words, size)), parameters.getParameterSpec(ECParameterSpec.class)));
    }

    static String pem(String kind, byte[] der) {
        return "-----BEGIN " + kind + "-----\n" + Base64.getMimeEncoder(64, new byte[] {'\n'}).encodeToString(der) + "\n-----END " + kind + "-----\n";
    }

    static byte[] der(int tag, byte[]... parts) {
        int size = Arrays.stream(parts).mapToInt(b -> b.length).sum();
        byte[] head = size < 128 ? new byte[] {(byte) tag, (byte) size} : size < 256 ? new byte[] {(byte) tag, (byte) 0x81, (byte) size} : new byte[] {(byte) tag, (byte) 0x82, (byte) (size >> 8), (byte) size};
        byte[] all = Arrays.copyOf(head, head.length + size);
        int at = head.length;
        for (byte[] part : parts) {
            System.arraycopy(part, 0, all, at, part.length);
            at += part.length;
        }
        return all;
    }

    /** An EncryptedPrivateKeyInfo with PBES2, whose name `EncryptedPrivateKeyInfo` does not take. */
    static byte[] envelope(byte[] parameters, byte[] data) {
        byte[] pbes2 = {0x06, 0x09, 0x2a, (byte) 0x86, 0x48, (byte) 0x86, (byte) 0xf7, 0x0d, 0x01, 0x05, 0x0d};
        return der(0x30, der(0x30, pbes2, parameters), der(0x04, data));
    }

    static String locked(PrivateKey key, String algorithm, String password) throws Exception {
        Cipher cipher = Cipher.getInstance(algorithm);
        cipher.init(Cipher.ENCRYPT_MODE, SecretKeyFactory.getInstance(algorithm).generateSecret(new PBEKeySpec(password.toCharArray())));
        return pem("ENCRYPTED PRIVATE KEY", envelope(cipher.getParameters().getEncoded(), cipher.doFinal(key.getEncoded())));
    }

    /** The token request with an assertion that is made at NOW. `bearer`: the assertion is the grant. */
    static void asserted(String name, boolean bearer, String... pairs) throws Exception {
        asked.clear();
        Map<String, Object> given = configs(pairs);
        given.put("sasl.oauthbearer.token.endpoint.url", "http://127.0.0.1:8123/token");
        List<Object> cells = new ArrayList<>(List.of("asserted", name, bearer, given.size()));
        new TreeMap<>(given).forEach((k, v) -> { cells.add(k); cells.add(v); });
        try (JwtRetriever retriever = bearer ? new JwtBearerJwtRetriever(at(NOW)) : new ClientCredentialsJwtRetriever(at(NOW))) {
            retriever.configure(parsed(given), "OAUTHBEARER", module(Map.of()));
            retriever.retrieve();
            String[] parts = asked.get(0).split("(?<=assertion=)(?=ey)|(?<=ey[^&]{9,9999})(?=&)", 3);
            cells.addAll(List.of("ok", parts[0], parts(parts[1]), parts.length > 2 ? parts[2] : ""));
        } catch (Exception e) {
            cells.addAll(List.of(kind(e), String.valueOf(e.getMessage())));
        }
        row(cells.toArray());
    }

    static void sign() throws Exception {
        listen();
        status = 200;
        body = "{\"access_token\":\"x\"}";
        PrivateKey one = rsa("blood", 2048), onCurve = curve("blood p256", "secp256r1", 32);
        String key = keyFile("rsa.pem", pem("PRIVATE KEY", one.getEncoded()));
        String big = keyFile("rsa3072.pem", pem("PRIVATE KEY", rsa("blood bigger", 3072).getEncoded()));
        String p256 = keyFile("p256.pem", pem("PRIVATE KEY", onCurve.getEncoded()));
        String p384 = keyFile("p384.pem", pem("PRIVATE KEY", curve("blood p384", "secp384r1", 48).getEncoded()));
        String locked = keyFile("locked.pem", locked(one, "PBEWithHmacSHA256AndAES_256", "throwaway"));
        String locked1 = keyFile("locked1.pem", locked(one, "PBEWithHmacSHA1AndAES_128", "throwaway"));
        String locked512 = keyFile("locked512.pem", locked(onCurve, "PBEWithHmacSHA512AndAES_256", "throwaway"));
        String broken = keyFile("broken.pem", "-----BEGIN PRIVATE KEY-----\nAAAA\n-----END PRIVATE KEY-----\n");
        String token = part("{\"alg\":\"none\"}") + "." + part("{\"sub\":\"me\"}") + ".c2ln";
        String assertion = keyFile("assertion", " " + token + "\n");
        String wrong = file("wrong", "a.b");
        String simple = file("simple.json", "{\"header\":{\"kid\":\"k1\",\"typ\":\"ignored\"},\"payload\":{\"aud\":\"them\",\"iss\":\"us\",\"exp\":5}}");
        String full = file("full.json", "{\"payload\":{\"aud\":[\"a\",\"b\"],\"n\":1.50,\"big\":123456789012345678901234567890,\"yes\":true,\"none\":null,\"text\":\"\\u00fc \\\"q\\\" \\\\ / \\n\\u0001\\u007f\",\"in\":{\"z\":1,\"a\":{\"y\":[1,{\"x\":2}]}},\"client_id\":\"c\",\"scope\":\"s\",\"tenant\":\"t\",\"region\":\"r\",\"role\":\"o\",\"team\":\"m\",\"amr\":\"p\",\"azp\":\"q\"},\"other\":1} trailing");
        String empty = file("empty.json", "{}"), list = file("list.json", "[]"), notJson = file("not.json", "{"), text = file("text.json", "{\"header\":\"x\"}");
        String files = "org.apache.kafka.sasl.oauthbearer.allowed.files", p = "sasl.oauthbearer.assertion.", id = "sasl.oauthbearer.client.credentials.client.id", scope = "sasl.oauthbearer.scope";
        String keyFile = p + "private.key.file", iss = p + "claim.iss", algorithm = p + "algorithm";
        System.setProperty("org.apache.kafka.sasl.oauthbearer.allowed.urls", "http://127.0.0.1:8123/token");
        asserted("not allowed", false, iss, "us", keyFile, key);
        System.setProperty(files, String.join(",", key, big, p256, p384, locked, locked1, locked512, broken, assertion, wrong, simple, full, empty, list, notJson, text));
        for (boolean bearer : new boolean[] {false, true}) {
            asserted("rsa", bearer, iss, "us", keyFile, key);
            asserted("all claims", bearer, iss, " us ", p + "claim.aud", "them", p + "claim.sub", "me", keyFile, key, scope, " a b&c ", id, "cli ent", p + "claim.exp.seconds", "60", p + "claim.nbf.seconds", "0");
            asserted("file", bearer, p + "file", assertion, scope, "s");
            asserted("file and claims", bearer, p + "file", assertion, iss, "us", keyFile, "/nowhere");
            asserted("wrong file", bearer, p + "file", wrong);
            asserted("no file", bearer, p + "file", "/nowhere");
            asserted("directory", bearer, p + "file", "/tmp");
            asserted("no key", bearer, iss, "us");
            asserted("no key file", bearer, iss, "us", keyFile, "/nowhere");
            asserted("blank iss", bearer, iss, " ", keyFile, key);
        }
        asserted("rsa 3072", true, iss, "us", keyFile, big);
        asserted("lower case", true, iss, "us", keyFile, key, algorithm, "rs256");
        asserted("other algorithm", true, iss, "us", keyFile, key, algorithm, "HS256");
        asserted("broken key", true, iss, "us", keyFile, broken);
        asserted("wrong key", true, iss, "us", keyFile, p256);
        asserted("ec", true, iss, "us", keyFile, p256, algorithm, "ES256");
        asserted("ec with p384", true, iss, "us", keyFile, p384, algorithm, "ES256");
        asserted("ec with rsa", true, iss, "us", keyFile, key, algorithm, "ES256");
        asserted("locked", true, iss, "us", keyFile, locked, keyFile.replace("key.file", "key.passphrase"), "throwaway");
        asserted("locked sha1", true, iss, "us", keyFile, locked1, keyFile.replace("key.file", "key.passphrase"), " throwaway ");
        asserted("locked ec", true, iss, "us", keyFile, locked512, algorithm, "ES256", keyFile.replace("key.file", "key.passphrase"), "throwaway");
        asserted("passphrase not ascii", true, iss, "us", keyFile, locked, keyFile.replace("key.file", "key.passphrase"), "\u00fcmlaut");
        asserted("wrong passphrase", true, iss, "us", keyFile, locked, keyFile.replace("key.file", "key.passphrase"), "wrong");
        asserted("no passphrase", true, iss, "us", keyFile, locked);
        asserted("blank passphrase", true, iss, "us", keyFile, locked, keyFile.replace("key.file", "key.passphrase"), " ");
        asserted("passphrase for nothing", true, iss, "us", keyFile, key, keyFile.replace("key.file", "key.passphrase"), "throwaway");
        asserted("no claims", true, keyFile, key);
        for (String template : List.of(simple, full, empty, list, notJson, text)) {
            asserted("template " + template, true, keyFile, key, p + "template.file", template);
            asserted("template and claims " + template, true, keyFile, key, p + "template.file", template, iss, "mine", p + "claim.sub", "me");
        }
        asserted("jti", true, iss, "us", keyFile, key, p + "claim.jti.include", "true");
    }

    static Object call(Object on, String name, Class<?> type, Object argument) throws Exception {
        Method m = ExpiringCredentialRefreshingLogin.class.getDeclaredMethod(name, type);
        m.setAccessible(true);
        return m.invoke(on, argument);
    }

    static void time() throws Exception {
        Random random = new Random(5);
        Field rng = ExpiringCredentialRefreshingLogin.class.getDeclaredField("RNG");
        rng.setAccessible(true);
        long[] lives = {0, 1, 500, 59_000, 60_000, 360_000, 360_001, 400_000, 1_000_000, 3_600_000, 86_400_000};
        for (int i = 0; i < 400; i++) {
            Long start = i % 7 == 0 ? null : Long.valueOf(NOW - random.nextLong(5_000_000));
            long expires = NOW + (i % 11 == 0 ? -1 : lives[random.nextInt(lives.length)] + random.nextInt(3));
            double factor = random.nextInt(2) == 0 ? 0.8 : 0.5 + random.nextDouble() / 2, jitter = random.nextInt(2) == 0 ? 0.05 : random.nextDouble() / 4;
            short period = (short) (random.nextInt(2) == 0 ? 60 : random.nextInt(900)), buffer = (short) (random.nextInt(2) == 0 ? 300 : random.nextInt(3600));
            ExpiringCredential credential = new ExpiringCredential() {
                public String principalName() { return "me"; }
                public Long startTimeMs() { return start; }
                public long expireTimeMs() { return expires; }
                public Long absoluteLastRefreshTimeMs() { return null; }
            };
            var config = new ExpiringCredentialRefreshConfig(Map.of("sasl.login.refresh.window.factor", factor, "sasl.login.refresh.window.jitter", jitter,
                "sasl.login.refresh.min.period.seconds", period, "sasl.login.refresh.buffer.seconds", buffer), true);
            var login = new ExpiringCredentialRefreshingLogin("x", new javax.security.auth.login.Configuration() {
                public AppConfigurationEntry[] getAppConfigurationEntry(String name) { return null; }
            }, config, new OAuthBearerUnsecuredLoginCallbackHandler(), SecurityTokens.class) {
                public ExpiringCredential expiringCredential() { return credential; }
            };
            Field f = ExpiringCredentialRefreshingLogin.class.getDeclaredField("expiringCredential");
            f.setAccessible(true);
            f.set(login, credential);
            ((Random) rng.get(null)).setSeed(i);
            double draw = new Random(i).nextDouble();
            Long next = (Long) call(login, "refreshMs", long.class, NOW);
            row("refresh", start == null ? "none" : start, expires, factor, jitter, period, buffer, draw, next < NOW ? NOW + 10_000 : next);
        }

        // Each attempt takes `cost` ms and fails, the last of them for good when `stop` is not 0.
        for (long[] c : new long[][] {{100, 10_000, 0, 0}, {100, 10_000, 30, 0}, {100, 1000, 0, 0}, {1000, 1000, 0, 0}, {0, 0, 0, 0}, {0, 10, 1, 0}, {100, 10_000, 0, 3}, {100, 10_000, 0, 1}, {7, 100, 50, 0}, {3, 2, 0, 0}, {-1, 5, 0, 0}, {1, -5, 0, 0}}) {
            long[] now = {NOW};
            List<Object> waits = new ArrayList<>();
            Time clock = new Time() {
                public long milliseconds() { return now[0]; }
                public long nanoseconds() { return now[0] * 1_000_000; }
                public void sleep(long ms) { waits.add(ms); now[0] += ms; }
            };
            int[] attempts = {0};
            String end;
            try {
                end = new Retry<String>(clock, c[0], c[1]).execute(() -> {
                    now[0] += c[2];
                    attempts[0]++;
                    if (attempts[0] == c[3]) throw new UnretryableException(new IOException("stop " + attempts[0]));
                    throw new ExecutionException(new IOException("attempt " + attempts[0]));
                });
            } catch (ExecutionException e) {
                Throwable cause = e.getCause() instanceof UnretryableException ? e.getCause().getCause() : e.getCause();
                end = cause.getMessage();
            } catch (IllegalArgumentException e) {
                end = e.getMessage();
            }
            row("retry", c[0], c[1], c[2], c[3], attempts[0], waits, end);
        }
    }
}
