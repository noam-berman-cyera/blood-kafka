import com.sun.net.httpserver.HttpHandler;
import com.sun.net.httpserver.HttpServer;
import com.sun.net.httpserver.HttpsConfigurator;
import com.sun.net.httpserver.HttpsParameters;
import com.sun.net.httpserver.HttpsServer;
import java.io.FileInputStream;
import java.net.InetSocketAddress;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.KeyPair;
import java.security.KeyPairGenerator;
import java.security.KeyStore;
import java.security.Signature;
import java.security.interfaces.RSAPublicKey;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Base64;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import javax.net.ssl.KeyManagerFactory;
import javax.net.ssl.SSLContext;
import javax.net.ssl.SSLParameters;
import javax.net.ssl.TrustManagerFactory;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.ScramCredentialInfo;
import org.apache.kafka.clients.admin.ScramMechanism;
import org.apache.kafka.clients.admin.UserScramCredentialAlteration;
import org.apache.kafka.clients.admin.UserScramCredentialUpsertion;
import org.apache.kafka.common.security.token.delegation.DelegationToken;

/** Makes the cases of security_live.sh, connects with the Java client as each says, and answers for tokens. */
public class SecurityLive {
    static final String MODULES = "org.apache.kafka.common.security.";
    static final List<String> CASES = new ArrayList<>(), RESULTS = new ArrayList<>();
    static String broker, own, secret, wrong;

    public static void main(String[] args) {
        try {
            compare(args);
        } catch (Throwable e) {
            e.printStackTrace();
            System.exit(1);
        }
    }

    static void compare(String[] args) throws Exception {
        broker = args[0];
        own = args[1];
        secret = Files.readString(Path.of("/keys/secret"));
        wrong = System.getenv("WRONG");
        answerForTokens();
        Files.writeString(Path.of("/work/keys/token"), token());
        publishKey();
        while (!Files.exists(Path.of("/work/broker-runs"))) Thread.sleep(200);
        System.setProperty("org.apache.kafka.sasl.oauthbearer.allowed.urls", "file:/keys/token,http://" + own + ":29297/token,https://" + own + ":29299/token,https://" + own + ":29291/token,http://" + own + ":29297/refused");
        System.setProperty("org.apache.kafka.sasl.oauthbearer.allowed.files", "/keys/token");

        DelegationToken delegated;
        try (Admin admin = Admin.create(new LinkedHashMap<>(Map.of("bootstrap.servers", broker + ":29292", "security.protocol", "SASL_PLAINTEXT", "sasl.mechanism", "PLAIN", "sasl.jaas.config", password("plain.Plain", "alice", secret, ""))))) {
            // One request may change a user only once.
            for (ScramMechanism m : List.of(ScramMechanism.SCRAM_SHA_256, ScramMechanism.SCRAM_SHA_512)) {
                List<UserScramCredentialAlteration> all = new ArrayList<>();
                for (String user : List.of("bob", "b,o=b")) all.add(new UserScramCredentialUpsertion(user, new ScramCredentialInfo(m, 5000), secret));
                admin.alterUserScramCredentials(all).all().get();
            }
            delegated = admin.createDelegationToken().delegationToken().get();
        }
        Thread.sleep(1000);

        String[] scram = {"SCRAM-SHA-256", "SCRAM-SHA-512"};
        String pem = "ssl.truststore.type=PEM\nssl.truststore.location=/keys/ca.pem";
        String p12 = "ssl.truststore.type=PKCS12\nssl.truststore.location=/keys/trust.p12\nssl.truststore.password=" + secret;
        String jks = "ssl.truststore.type=JKS\nssl.truststore.location=/keys/trust.jks\nssl.truststore.password=" + secret;
        for (String how : List.of("once", "again")) {
            sasl("plain-" + how, 29292, how, "PLAIN", password("plain.Plain", "alice", secret, ""), "");
            sasl("bearer-" + how, 29292, how, "OAUTHBEARER", MODULES + "oauthbearer.OAuthBearerLoginModule required unsecuredLoginStringClaim_sub=\"carol\";", "");
            for (String m : scram) {
                sasl(m + "-" + how, 29292, how, m, password("scram.Scram", "bob", secret, ""), "");
                sasl(m + "-odd-name-" + how, 29292, how, m, password("scram.Scram", "b,o=b", secret, ""), "");
                sasl(m + "-token-" + how, 29292, how, m, password("scram.Scram", delegated.tokenInfo().tokenId(), delegated.hmacAsBase64String(), " tokenauth=\"true\""), "");
            }
        }
        sasl("plain-wrong", 29292, "once", "PLAIN", password("plain.Plain", "alice", wrong, ""), "");
        for (String m : scram) {
            sasl(m + "-wrong", 29292, "once", m, password("scram.Scram", "bob", wrong, ""), "");
            sasl(m + "-unknown", 29292, "once", m, password("scram.Scram", "nobody", secret, ""), "");
        }
        signed("bearer-file", MODULES + "oauthbearer.OAuthBearerLoginModule required;",
            source("file:/keys/token") + "\nsasl.oauthbearer.jwt.retriever.class=org.apache.kafka.common.security.oauthbearer.FileJwtRetriever");
        String client = MODULES + "oauthbearer.OAuthBearerLoginModule required clientId=\"me\" clientSecret=\"" + secret + "\"";
        signed("bearer-http", client + ";", source("http://" + own + ":29297/token"));
        signed("bearer-https", client + " ssl.truststore.type=\"PEM\" ssl.truststore.location=\"/keys/ca.pem\";", source("https://" + own + ":29299/token"));
        signed("bearer-https-not-trusted", client + " ssl.truststore.type=\"PEM\" ssl.truststore.location=\"/keys/other.pem\";", source("https://" + own + ":29299/token"));
        String mutual = client + " ssl.truststore.type=\"PEM\" ssl.truststore.location=\"/keys/ca.pem\"";
        signed("bearer-https-own-certificate", mutual + " ssl.keystore.type=\"PKCS12\" ssl.keystore.location=\"/keys/signed.p12\" ssl.keystore.password=\"" + secret + "\";", source("https://" + own + ":29291/token"));
        signed("bearer-https-no-certificate", mutual + ";", source("https://" + own + ":29291/token"));
        signed("bearer-refused", client + ";", source("http://" + own + ":29297/refused"));

        for (String[] store : new String[][] {{"pem", pem}, {"p12", p12}, {"jks", jks}}) {
            run("tls-plain-" + store[0], 29293, "again", "security.protocol=SASL_SSL\nsasl.mechanism=PLAIN\nsasl.jaas.config=" + password("plain.Plain", "alice", secret, "") + "\n" + store[1]);
            run("tls-scram-" + store[0], 29293, "once", "security.protocol=SASL_SSL\nsasl.mechanism=SCRAM-SHA-512\nsasl.jaas.config=" + password("scram.Scram", "bob", secret, "") + "\n" + store[1]);
        }
        run("tls-scram-wrong", 29293, "once", "security.protocol=SASL_SSL\nsasl.mechanism=SCRAM-SHA-512\nsasl.jaas.config=" + password("scram.Scram", "bob", wrong, "") + "\n" + pem);
        run("tls-other-authority", 29293, "once", "security.protocol=SSL\nssl.truststore.type=PEM\nssl.truststore.location=/keys/other.pem");
        run("tls-own-certificate", 29294, "once", "security.protocol=SSL\nssl.truststore.type=PEM\nssl.truststore.location=/keys/own.pem");
        run("tls-own-authority", 29290, "once", "security.protocol=SSL\nssl.truststore.type=PEM\nssl.truststore.location=/keys/self.pem");
        run("tls-own-not-trusted", 29294, "once", "security.protocol=SSL\n" + pem);
        run("tls-old", 29295, "once", "security.protocol=SSL\n" + pem);
        run("tls-wants-certificate", 29296, "once", "security.protocol=SSL\n" + pem);
        run("tls-other-name", 29298, "once", "security.protocol=SSL\nssl.truststore.type=PEM\nssl.truststore.location=/keys/other.pem");
        run("tls-to-clear", 29292, "once", "security.protocol=SSL\n" + pem);
        run("tls-system", 29293, "once", "security.protocol=SSL");

        Files.write(Path.of("/work/cases.txt"), CASES);
        Files.write(Path.of("/work/java.tmp"), RESULTS);
        Files.move(Path.of("/work/java.tmp"), Path.of("/work/java.txt"));
        // The other client still needs the tokens.
        Thread.sleep(600_000);
        System.exit(0);
    }

    static String password(String module, String user, String password, String more) {
        return MODULES + module + "LoginModule required username=\"" + user + "\" password=\"" + password + "\"" + more + ";";
    }

    static String source(String url) {
        return "sasl.login.callback.handler.class=" + MODULES + "oauthbearer.OAuthBearerLoginCallbackHandler\nsasl.oauthbearer.token.endpoint.url=" + url + "\n-Dorg.apache.kafka.sasl.oauthbearer.allowed.urls=" + url + "\n-Dorg.apache.kafka.sasl.oauthbearer.allowed.files=/keys/token";
    }

    static void sasl(String name, int port, String how, String mechanism, String jaas, String more) throws Exception {
        run(name, port, how, "security.protocol=SASL_PLAINTEXT\nsasl.mechanism=" + mechanism + "\nsasl.jaas.config=" + jaas + "\n" + more);
    }

    static void signed(String name, String jaas, String more) throws Exception {
        run(name, 29293, "again", "security.protocol=SASL_SSL\nssl.truststore.type=PEM\nssl.truststore.location=/keys/ca.pem\nsasl.mechanism=OAUTHBEARER\nsasl.jaas.config=" + jaas + "\n" + more);
    }

    static void run(String name, int port, String how, String configs) throws Exception {
        CASES.add(name + " " + port + " " + how);
        Files.writeString(Path.of("/work/cases/" + name), configs + "\n");
        Map<String, Object> all = new LinkedHashMap<>();
        for (String line : configs.split("\n")) {
            int at = line.indexOf('=');
            if (at > 0 && !line.startsWith("-D")) all.put(line.substring(0, at), line.substring(at + 1));
        }
        all.put("bootstrap.servers", broker + ":" + port);
        all.put("default.api.timeout.ms", 8000);
        all.put("request.timeout.ms", 4000);
        String end;
        try (Admin admin = Admin.create(all)) {
            end = "ok " + admin.describeCluster().nodes().get(20, TimeUnit.SECONDS).size() + " broker";
        } catch (ExecutionException e) {
            end = chain(e.getCause());
        } catch (Exception e) {
            end = "at start: " + chain(e);
        }
        RESULTS.add(name + ": " + end);
    }

    static String chain(Throwable e) {
        StringBuilder out = new StringBuilder();
        for (Throwable t = e; t != null && t != t.getCause(); t = t.getCause()) out.append(out.length() == 0 ? "" : " <- ").append(t.getClass().getSimpleName()).append(": ").append(t.getMessage());
        return out.toString().replace("\n", " ");
    }

    static KeyPair pair;

    static String token() throws Exception {
        long now = System.currentTimeMillis() / 1000;
        String signed = text("{\"alg\":\"RS256\",\"kid\":\"live\"}".getBytes()) + "."
            + text(("{\"iss\":\"live\",\"aud\":\"kafka\",\"sub\":\"dave\",\"scope\":\"x\",\"iat\":" + now + ",\"exp\":" + (now + 3600) + "}").getBytes());
        Signature s = Signature.getInstance("SHA256withRSA");
        s.initSign(pair.getPrivate());
        s.update(signed.getBytes());
        return signed + "." + text(s.sign());
    }

    static String text(byte[] bytes) {
        return Base64.getUrlEncoder().withoutPadding().encodeToString(bytes);
    }

    static void publishKey() throws Exception {
        RSAPublicKey key = (RSAPublicKey) pair.getPublic();
        byte[] n = key.getModulus().toByteArray();
        Files.writeString(Path.of("/work/keys/jwks.tmp"), "{\"keys\":[{\"kty\":\"RSA\",\"alg\":\"RS256\",\"use\":\"sig\",\"kid\":\"live\",\"n\":\"" + text(Arrays.copyOfRange(n, 1, n.length))
            + "\",\"e\":\"" + text(key.getPublicExponent().toByteArray()) + "\"}]}");
        Files.move(Path.of("/work/keys/jwks.tmp"), Path.of("/work/keys/jwks.json"));
    }

    static void answerForTokens() throws Exception {
        KeyPairGenerator g = KeyPairGenerator.getInstance("RSA");
        g.initialize(2048);
        pair = g.generateKeyPair();
        byte[] answer = ("{\"access_token\":\"" + token() + "\"}").getBytes();
        HttpHandler good = x -> {
            x.getRequestBody().readAllBytes();
            x.sendResponseHeaders(200, answer.length);
            x.getResponseBody().write(answer);
            x.close();
        };
        HttpServer clear = HttpServer.create(new InetSocketAddress(29297), 0);
        clear.createContext("/token", good);
        clear.createContext("/refused", x -> {
            byte[] body = "{\"error\":\"invalid_client\",\"error_description\":\"no\"}".getBytes();
            x.getRequestBody().readAllBytes();
            x.sendResponseHeaders(401, body.length);
            x.getResponseBody().write(body);
            x.close();
        });
        clear.start();
        KeyStore keys = KeyStore.getInstance("PKCS12");
        keys.load(new FileInputStream("/keys/signed.p12"), secret.toCharArray());
        KeyManagerFactory k = KeyManagerFactory.getInstance("SunX509");
        k.init(keys, secret.toCharArray());
        SSLContext context = SSLContext.getInstance("TLS");
        context.init(k.getKeyManagers(), null, null);
        HttpsServer safe = HttpsServer.create(new InetSocketAddress(29299), 0);
        safe.setHttpsConfigurator(new HttpsConfigurator(context));
        safe.createContext("/token", good);
        safe.start();
        KeyStore trusted = KeyStore.getInstance("PKCS12");
        trusted.load(new FileInputStream("/keys/trust.p12"), secret.toCharArray());
        TrustManagerFactory t = TrustManagerFactory.getInstance("PKIX");
        t.init(trusted);
        SSLContext both = SSLContext.getInstance("TLS");
        both.init(k.getKeyManagers(), t.getTrustManagers(), null);
        HttpsServer mutual = HttpsServer.create(new InetSocketAddress(29291), 0);
        mutual.setHttpsConfigurator(new HttpsConfigurator(both) {
            @Override
            public void configure(HttpsParameters p) {
                SSLParameters s = both.getDefaultSSLParameters();
                s.setProtocols(new String[] {"TLSv1.2"});
                s.setNeedClientAuth(true);
                p.setSSLParameters(s);
            }
        });
        mutual.createContext("/token", good);
        mutual.start();
    }
}
