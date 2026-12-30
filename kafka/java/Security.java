import java.io.*;
import java.lang.reflect.Field;
import java.nio.ByteBuffer;
import java.nio.channels.*;
import java.nio.charset.StandardCharsets;
import java.security.Principal;
import java.security.SecureRandom;
import java.util.*;
import java.util.function.Supplier;
import javax.security.auth.Subject;
import org.apache.kafka.common.config.types.Password;
import org.apache.kafka.common.message.*;
import org.apache.kafka.common.network.*;
import org.apache.kafka.common.protocol.*;
import org.apache.kafka.common.requests.*;
import org.apache.kafka.common.security.JaasContext;
import org.apache.kafka.common.security.auth.*;
import org.apache.kafka.common.security.authenticator.*;
import org.apache.kafka.common.security.oauthbearer.OAuthBearerToken;
import org.apache.kafka.common.security.oauthbearer.internals.OAuthBearerSaslClientCallbackHandler;
import org.apache.kafka.common.security.scram.internals.*;
import org.apache.kafka.common.utils.*;
import org.apache.kafka.common.utils.internals.*;

/**
 * What the Java client does with SASL: `jaas` prints how it reads login modules, `sasl` whole
 * handshakes against scripted brokers. Everything here is throwaway text.
 */
public class Security {
    static final long NOW_NS = 5_000_000_000L;
    static final byte[] NONCE = HexFormat.of().parseHex("02a1b2c3d4e5f60718293a4b5c6d7e8f90");

    public static void main(String[] args) throws Exception {
        System.setOut(new PrintStream(new FileOutputStream(FileDescriptor.out), true, "UTF-8"));
        switch (args[0]) {
            case "jaas" -> jaas();
            case "sasl" -> sasl();
            default -> throw new IllegalArgumentException(args[0]);
        }
    }

    /** One line of text whatever it holds. */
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
        System.out.println(String.join("\t", Arrays.stream(cells).map(Security::line).toList()));
    }

    static String kind(Throwable e) { return e.getClass().getSimpleName(); }

    static void jaas() {
        String plain = "org.apache.kafka.common.security.plain.PlainLoginModule";
        for (String text : List.of(
                plain + " required username=\"alice\" password=\"alice-secret\";",
                plain + " REQUIRED\n  username='al ice'\n  password=\"it's\" ;",
                plain + " Optional a=b-c d_e=f$g;", plain + " requisite;", plain + " sufficient x=\"\";",
                "", "   ", "// only a comment", ";", plain, plain + " ", plain + ";", plain + " 12;", plain + " needed;", plain + " \"required\";",
                plain + " required", plain + " required username", plain + " required username;", plain + " required username=;",
                plain + " required username= ", plain + " required username=12;", plain + " required port=\"12\" 7=8;", plain + " required 7;",
                plain + " required username=\"alice\"", plain + " required username=\"alice\" password=\"b\"",
                plain + " required username=\"alice\"; extra", plain + " required; " + plain + " required;",
                plain + " required; " + plain + " required; " + plain + " optional;",
                plain + " required /* a\n * comment */ username=\"a\" // tail\n password=\"b\";", plain + " required / username=x;\n;",
                plain + " required username=\"a\\\"b\\\\c\\n\\t\\101\\7\\400\\q\\b\\f\\v\\a\\r\";", plain + " required username=\"never closed;", plain + " required username=\"broken\nline\";",
                plain + " required username=alice@example;", plain + " required username=-abc;", plain + " required username=a-b.c9;", plain + " required username=-5;", plain + " required username=.5;",
                plain + " required username=\u00fcser\u4e2d\ud83d\ude00;", plain + " required username=\u0085x;", plain + " required a=1b;", plain + " required a==b;", plain + " required a=\"1\" a=\"2\";",
                plain + " required a:b;", "\"" + plain + "\" required;", "-x required;", "5 required;", "/* open", plain + " required /* open", "'' required;",
                "com.sun.security.auth.module.JndiLoginModule required;", "com.sun.security.auth.module.LdapLoginModule required;", "\" com.sun.security.auth.module.LdapLoginModule \" required;",
                "com.example.Mine required;")) {
            try {
                var one = JaasContext.loadClientContext(Map.of("sasl.jaas.config", new Password(text))).configurationEntries().get(0);
                row("jaas", text, "ok", one.getLoginModuleName(), one.getControlFlag().toString().replaceAll(".*: ", ""), new TreeMap<>(one.getOptions()));
            } catch (Exception e) {
                row("jaas", text, kind(e), e.getMessage());
            }
        }
        for (String[] property : new String[][] {
                {"org.apache.kafka.allowed.login.modules", plain}, {"org.apache.kafka.allowed.login.modules", " a , b "},
                {"org.apache.kafka.disallowed.login.modules", "x, " + plain}, {"org.apache.kafka.disallowed.login.modules", ""}}) {
            System.setProperty(property[0], property[1]);
            for (String module : List.of(plain, "com.sun.security.auth.module.JndiLoginModule")) {
                try {
                    JaasContext.loadClientContext(Map.of("sasl.jaas.config", new Password(module + " required;")));
                    row("allowed", property[0], property[1], module, "ok");
                } catch (Exception e) {
                    row("allowed", property[0], property[1], module, kind(e), e.getMessage());
                }
            }
            System.clearProperty(property[0]);
        }
        try {
            JaasContext.loadClientContext(Map.of());
        } catch (Exception e) {
            row("absent", kind(e), e.getMessage());
        }
        try {
            LoginManager.acquireLoginManager(JaasContext.loadClientContext(Map.of("sasl.jaas.config", new Password("com.example.Mine required;"))),
                "PLAIN", DefaultLogin.class, Map.of());
        } catch (Exception e) {
            row("missing", kind(e), e);
        }
    }

    /** A connection whose other end is a list of answers. */
    static class Scripted implements TransportLayer {
        final ByteArrayOutputStream sent = new ByteArrayOutputStream();
        ByteBuffer received = ByteBuffer.allocate(0);

        public boolean ready() { return true; }
        public boolean finishConnect() { return true; }
        public void disconnect() { }
        public boolean isConnected() { return true; }
        public SocketChannel socketChannel() { return null; }
        public SelectionKey selectionKey() { return null; }
        public void handshake() { }
        public Principal peerPrincipal() { return null; }
        public void addInterestOps(int ops) { }
        public void removeInterestOps(int ops) { }
        public boolean isMute() { return false; }
        public boolean hasBytesBuffered() { return false; }
        public boolean hasPendingWrites() { return false; }
        public long transferFrom(FileChannel file, long position, long count) { throw new UnsupportedOperationException(); }
        public boolean isOpen() { return true; }
        public void close() { }
        public int read(ByteBuffer into) {
            int n = Math.min(into.remaining(), received.remaining());
            for (int i = 0; i < n; i++) into.put(received.get());
            return n;
        }
        public long read(ByteBuffer[] into) { return read(into, 0, into.length); }
        public long read(ByteBuffer[] into, int from, int count) {
            long n = 0;
            for (int i = from; i < from + count; i++) n += read(into[i]);
            return n;
        }
        public int write(ByteBuffer from) {
            int n = from.remaining();
            while (from.hasRemaining()) sent.write(from.get());
            return n;
        }
        public long write(ByteBuffer[] from) { return write(from, 0, from.length); }
        public long write(ByteBuffer[] from, int first, int count) {
            long n = 0;
            for (int i = first; i < first + count; i++) n += write(from[i]);
            return n;
        }

        String take() {
            String hex = HexFormat.of().formatHex(sent.toByteArray());
            sent.reset();
            return hex;
        }
    }

    static final Time STILL = new Time() {
        public long milliseconds() { return NOW_NS / 1_000_000; }
        public long nanoseconds() { return NOW_NS; }
        public void sleep(long ms) { }
    };

    record Token(String value, long lifetimeMs) implements OAuthBearerToken {
        public Set<String> scope() { return Set.of(); }
        public String principalName() { return "me"; }
        public Long startTimeMs() { return null; }
    }

    static Object field(Object of, String name) throws Exception {
        Field f = (of instanceof Class<?> c ? c : of.getClass()).getDeclaredField(name);
        f.setAccessible(true);
        return f.get(of instanceof Class<?> ? null : of);
    }

    /** What a broker says: the body of an answer, of which the frame is made from the request before it. */
    interface Answer { byte[] to(Case at) throws Exception; }

    static class Case {
        final String mechanism;
        final Subject subject = new Subject();
        final Scripted wire = new Scripted();
        final List<Object> cells = new ArrayList<>();
        short authenticate, handshake;
        int correlation;
        String nonce, first;

        Case(String mechanism) { this.mechanism = mechanism; }

        byte[] frame(ApiKeys api, short version, int correlation, Message body) {
            var header = new ResponseHeader(correlation, api.responseHeaderVersion(version));
            ByteBuffer out = MessageUtil.toByteBufferAccessor(body, version).buffer();
            ByteBuffer head = MessageUtil.toByteBufferAccessor(header.data(), header.headerVersion()).buffer();
            byte[] all = new byte[head.remaining() + out.remaining()];
            int n = head.remaining();
            head.get(all, 0, n);
            out.get(all, n, out.remaining());
            return all;
        }

        byte[] answer(ApiKeys api, short version, Message body) { return frame(api, version, correlation, body); }

        byte[] shaken(Errors error, String... enabled) {
            return answer(ApiKeys.SASL_HANDSHAKE, handshake, new SaslHandshakeResponseData().setErrorCode(error.code()).setMechanisms(List.of(enabled)));
        }

        byte[] token(byte[] data, long lifetime) {
            if (authenticate < 0) return data;
            var body = new SaslAuthenticateResponseData().setAuthBytes(data);
            if (authenticate >= 1) body.setSessionLifetimeMs(lifetime);
            return answer(ApiKeys.SASL_AUTHENTICATE, authenticate, body);
        }

        byte[] refused(short code, String why) {
            return answer(ApiKeys.SASL_AUTHENTICATE, authenticate, new SaslAuthenticateResponseData().setErrorCode(code).setErrorMessage(why));
        }

        byte[] scram(String password, byte[] salt, int iterations, boolean honest) throws Exception {
            var mechanism = ScramMechanism.forMechanismName(this.mechanism);
            var f = new ScramFormatter(mechanism);
            var server = new ScramMessages.ServerFirstMessage(nonce, "server", salt, iterations);
            var client = new ScramMessages.ClientFirstMessage(first.getBytes(StandardCharsets.UTF_8));
            var last = new ScramMessages.ClientFinalMessage("n,,".getBytes(), nonce + "server");
            byte[] salted = f.saltedPassword(password, salt, iterations);
            byte[] signature = f.serverSignature(f.serverKey(salted), client, server, last);
            if (!honest) signature[3] ^= 1;
            return new ScramMessages.ServerFinalMessage(null, signature).toBytes();
        }
    }

    static Answer shaken = at -> at.shaken(Errors.NONE, at.mechanism);

    static void run(String name, String mechanism, String login, int authenticate, int handshake, boolean again, Answer... answers) throws Exception {
        Case at = new Case(mechanism);
        at.authenticate = (short) authenticate;
        at.handshake = (short) Math.max(handshake, 0);
        var versions = new ApiVersionsResponseData.ApiVersionCollection();
        if (authenticate >= 0) versions.add(new ApiVersionsResponseData.ApiVersion().setApiKey((short) 36).setMinVersion((short) 0).setMaxVersion((short) authenticate));
        if (handshake >= 0) versions.add(new ApiVersionsResponseData.ApiVersion().setApiKey((short) 17).setMinVersion((short) 0).setMaxVersion((short) handshake));
        at.authenticate = (short) Math.min(authenticate, 2);
        at.handshake = (short) Math.min(at.handshake, 1);

        Map<String, Object> configs = new HashMap<>();
        configs.put("client.id", "blood");
        AuthenticateCallbackHandler handler;
        if (mechanism.equals("OAUTHBEARER")) {
            for (String word : login.split(" ")) {
                String[] parts = word.split("=", 2);
                if (parts[0].equals("token")) at.subject.getPrivateCredentials().add(new Token(parts[1].split("@")[0], Long.parseLong(parts[1].split("@")[1])));
                if (parts[0].equals("extension")) at.subject.getPublicCredentials().add(new SaslExtensions(Map.of(parts[1].split(":", 2)[0], parts[1].split(":", 2)[1])));
            }
            handler = new OAuthBearerSaslClientCallbackHandler();
        } else {
            var context = JaasContext.loadClientContext(Map.of("sasl.jaas.config", new Password(login)));
            var manager = LoginManager.acquireLoginManager(context, mechanism, DefaultLogin.class, Map.of());
            at.subject.getPublicCredentials().addAll(manager.subject().getPublicCredentials());
            at.subject.getPrivateCredentials().addAll(manager.subject().getPrivateCredentials());
            handler = new SaslClientCallbackHandler();
        }
        handler.configure(configs, mechanism, List.of());
        ((Random) field(SaslClientAuthenticator.class, "RNG")).setSeed(name.hashCode());
        double draw = new Random(name.hashCode()).nextDouble();
        List<Object> cells = at.cells;
        cells.addAll(List.of("sasl", name, mechanism, login, authenticate, handshake, again ? "again" : "first", draw));
        try {
            Supplier<SaslClientAuthenticator> make = () -> new SaslClientAuthenticator(configs, handler, "0", at.subject, "kafka", "localhost", mechanism, at.wire, STILL, new LogContext());
            var one = make.get();
            Object client = field(one, "saslClient");
            if (client instanceof ScramSaslClient) {
                Field f = ScramFormatter.class.getDeclaredField("random");
                f.setAccessible(true);
                f.set(field(client, "formatter"), new SecureRandom() {
                    @Override public void nextBytes(byte[] into) { System.arraycopy(NONCE, 0, into, 0, into.length); }
                });
            }
            at.correlation = SaslClientAuthenticator.MIN_RESERVED_CORRELATION_ID;
            if (again) {
                var before = make.get();
                Object info = field(before, "reauthInfo");
                Field f = info.getClass().getDeclaredField("apiVersionsResponseReceivedFromBroker");
                f.setAccessible(true);
                f.set(info, new ApiVersionsResponse(new ApiVersionsResponseData().setApiKeys(versions)));
                one.reauthenticate(new ReauthenticationContext(before, null, NOW_NS - 1_234_567_890L));
            } else {
                one.authenticate();
                at.wire.take();
                feed(at, at.frame(ApiKeys.API_VERSIONS, (short) 0, at.correlation++, new ApiVersionsResponseData().setApiKeys(versions)));
                one.authenticate();
            }
            cells.add(">" + sent(at, client));
            for (Answer answer : answers) {
                byte[] frame = answer.to(at);
                cells.add("<" + HexFormat.of().formatHex(frame));
                feed(at, frame);
                one.authenticate();
                one.pollResponseReceivedDuringReauthentication().ifPresent(other -> cells.add("?" + HexFormat.of().formatHex(Utils.toArray(other.payload()))));
                String bytes = sent(at, client);
                if (!bytes.isEmpty()) { cells.add(">" + bytes); at.correlation++; }
                if (one.complete()) {
                    Long at2 = one.clientSessionReauthenticationTimeNanos();
                    cells.add("=" + (at2 == null ? "none" : (at2 - NOW_NS) / 1_000_000) + (again ? " " + one.reauthenticationLatencyMs() : ""));
                }
            }
        } catch (Throwable e) {
            StringBuilder why = new StringBuilder("!" + kind(e) + " " + e.getMessage());
            if (e.getMessage() != null && e.getMessage().startsWith("Failed to configure"))
                for (Throwable c = e.getCause(); c != null; c = c.getCause()) why.append(" | ").append(kind(c)).append(" ").append(c.getMessage());
            cells.add(why);
        }
        row(cells.toArray());
    }

    static void feed(Case at, byte[] frame) {
        at.wire.received = ByteBuffer.allocate(frame.length + 4).putInt(frame.length).put(frame).flip();
    }

    static String sent(Case at, Object client) throws Exception {
        if (client instanceof ScramSaslClient && field(client, "clientFirstMessage") != null) {
            at.nonce = (String) field(client, "clientNonce");
            at.first = new String(((ScramMessages.ClientFirstMessage) field(client, "clientFirstMessage")).toBytes(), StandardCharsets.UTF_8);
        }
        return at.wire.take();
    }

    static Answer token(String text) { return token(text, 0); }
    static Answer token(String text, long lifetime) { return at -> at.token(text.replace("NONCE", at.nonce == null ? "" : at.nonce).getBytes(StandardCharsets.UTF_8), lifetime); }

    static void sasl() throws Exception {
        Class.forName("org.apache.kafka.common.security.oauthbearer.OAuthBearerLoginModule"); // Registers the mechanism.
        String plain = "org.apache.kafka.common.security.plain.PlainLoginModule required ";
        String scram = "org.apache.kafka.common.security.scram.ScramLoginModule required ";
        String alice = "username=\"alice\" password=\"alice-secret\";";
        byte[] salt = "a salt of bytes".getBytes();
        String salt64 = Base64.getEncoder().encodeToString(salt);

        for (int[] v : new int[][] {{2, 1}, {1, 1}, {0, 1}, {-1, 0}, {-1, -1}, {9, 9}})
            run("plain " + v[0] + "." + v[1], "PLAIN", plain + alice, v[0], v[1], false, shaken, token(""));
        run("plain unicode", "PLAIN", plain + "username=\"\u00fcser,=\" password=\"p\u4e2d\ud83d\ude00 \\\"q\";", 2, 1, false, shaken, token(""));
        run("plain session", "PLAIN", plain + "username=\"u\" password=\"p\";", 2, 1, false, shaken, token("", 3_600_000));
        run("plain empty name", "PLAIN", plain + "username=\"\" password=\"p\";", 2, 1, false, shaken, token(""));
        run("plain empty password", "PLAIN", plain + "username=\"u\" password=\"\";", 2, 1, false, shaken, token(""));
        run("plain no name", "PLAIN", plain + "password=\"p\";", 2, 1, false, shaken);
        run("plain no password", "PLAIN", plain + "username=\"u\";", 2, 1, false, shaken);
        run("plain by scram's module", "PLAIN", scram + alice, 2, 1, false, shaken, token(""));
        run("plain refused", "PLAIN", plain + alice, 2, 1, false, shaken, at -> at.refused((short) 58, "Authentication failed: Invalid username or password"));
        run("plain refused, no text", "PLAIN", plain + alice, 2, 1, false, shaken, at -> at.refused((short) 58, null));
        run("plain refused, unknown code", "PLAIN", plain + alice, 2, 1, false, shaken, at -> at.refused((short) 999, null));
        run("plain refused, other code", "PLAIN", plain + alice, 2, 1, false, shaken, at -> at.refused((short) 34, "wrong state"));
        run("mechanism off", "PLAIN", plain + alice, 2, 1, false, at -> at.shaken(Errors.UNSUPPORTED_SASL_MECHANISM, "SCRAM-SHA-256", "GSSAPI"));
        run("mechanism off, none on", "PLAIN", plain + alice, 2, 1, false, at -> at.shaken(Errors.UNSUPPORTED_SASL_MECHANISM));
        run("handshake in a wrong state", "PLAIN", plain + alice, 2, 1, false, at -> at.shaken(Errors.ILLEGAL_SASL_STATE, "PLAIN"));
        run("handshake with another error", "PLAIN", plain + alice, 2, 1, false, at -> at.shaken(Errors.NOT_CONTROLLER, "PLAIN"));
        run("handshake answer too short", "PLAIN", plain + alice, 2, 1, false, at -> new byte[] {0, 0});
        run("handshake answer cut", "PLAIN", plain + alice, 2, 1, false, at -> Arrays.copyOf(at.shaken(Errors.NONE, "PLAIN"), 8));
        run("handshake answer of another request", "PLAIN", plain + alice, 2, 1, false, at -> { at.correlation = 7; return at.shaken(Errors.NONE, "PLAIN"); });
        run("handshake answer of another reserved request", "PLAIN", plain + alice, 2, 1, false, at -> { at.correlation += 2; return at.shaken(Errors.NONE, "PLAIN"); });
        run("token answer cut", "PLAIN", plain + alice, 2, 1, false, shaken, at -> Arrays.copyOf(at.token(new byte[0], 0), 6));
        run("again", "PLAIN", plain + alice, 2, 1, true, shaken, token("", 90_000));
        run("again with an answer in between", "PLAIN", plain + alice, 2, 1, true, at -> HexFormat.of().parseHex("0000002a00000001"), shaken, at -> HexFormat.of().parseHex("0000002b0102"), token("", 1));
        run("again with old versions", "PLAIN", plain + alice, 0, 1, true, shaken, token(""));

        for (String mechanism : List.of("SCRAM-SHA-256", "SCRAM-SHA-512")) {
            Answer first = at -> at.token(new ScramMessages.ServerFirstMessage(at.nonce, "server", salt, 4096).toBytes(), 0);
            for (int v : new int[] {2, 1, 0, -1})
                run(mechanism + " " + v, mechanism, scram + alice, v, 1, false, shaken, first, at -> at.token(at.scram("alice-secret", salt, 4096, true), 60_000));
            run(mechanism + " by token", mechanism, scram + "tokenauth=\"TRUE\" " + alice, 2, 1, false, shaken, first, at -> at.token(at.scram("alice-secret", salt, 4096, true), 0));
            run(mechanism + " odd tokenauth", mechanism, scram + "tokenauth=\"yes\" " + alice, 2, 1, false, shaken);
            run(mechanism + " odd name", mechanism, scram + "username=\"a=b,c=2C\u00fc\" password=\"p\u4e2d\";", 2, 1, false, shaken, first);
            run(mechanism + " again", mechanism, scram + alice, 2, 1, true, shaken, first, at -> at.token(at.scram("alice-secret", salt, 4096, true), 7));
            run(mechanism + " many iterations", mechanism, scram + alice, 2, 1, false, shaken, at -> at.token(new ScramMessages.ServerFirstMessage(at.nonce, "server", salt, 10_000).toBytes(), 0),
                at -> at.token(at.scram("alice-secret", salt, 10_000, true), 0));
            run(mechanism + " wrong signature", mechanism, scram + alice, 2, 1, false, shaken, first, at -> at.token(at.scram("alice-secret", salt, 4096, false), 0));
            run(mechanism + " error at the end", mechanism, scram + alice, 2, 1, false, shaken, first, token("e=invalid-proof"));
            for (String last : List.of("e=", "e=a,b", "e=a=b", "v=AAAA", "v=AAA", "v=", "v=AAAA,x=1", "v=AAAA,x1=1", "v=AAAA,x=", "x", "", "v=AA==", "v=AB==", "m=1,v=AAAA"))
                run(mechanism + " end " + last, mechanism, scram + alice, 2, 1, false, shaken, first, token(last));
            for (String start : List.of("r=NONCEx,s=" + salt64 + ",i=4096,ext=1", "m=must,r=NONCEx,s=" + salt64 + ",i=4096", "r=NONCE,s=" + salt64 + ",i=04096", "r=NONCEx,s=,i=4096",
                    "r=other,s=" + salt64 + ",i=4096", "r=NONCEx,s=" + salt64 + ",i=4095", "r=NONCEx,s=" + salt64 + ",i=0", "r=NONCEx,s=" + salt64 + ",i=99999999999", "r=NONCEx,s=" + salt64 + ",i=-5",
                    "r=NONCEx,s=abc,i=4096", "r=NONCEx,s=ab=c,i=4096", "r=NONCEx,s=" + salt64 + ",i=", "r=NONCE x,s=" + salt64 + ",i=4096", "", "e=other-error", "r=,s=AAAA,i=4096", "r=NONCEx,s=AAAA,i=4096,", "r=NONCEx,s=AAAA,i=4096,1=2",
                    "m=,r=NONCEx,s=AAAA,i=4096", "r=NONCEx,s=AAAA,i=4096,a=b=c", "r=NONCEx,i=4096,s=AAAA", "\u00fc", "r=NONCEx,s=AAAA,i=4096\n", "r=NONCEx,s=AAAA,i=4096,a=\u00fc", "r=NONCEx,s=AB==,i=4096"))
                run(mechanism + " start " + start, mechanism, scram + alice, 2, 1, false, shaken, token(start));
            run(mechanism + " no name", mechanism, scram + "password=\"p\";", 2, 1, false, shaken);
            run(mechanism + " empty name", mechanism, scram + "username=\"\" password=\"p\";", 2, 1, false, shaken);
            run(mechanism + " no password", mechanism, scram + "username=\"u\";", 2, 1, false, shaken, first);
            run(mechanism + " empty password", mechanism, scram + "username=\"u\" password=\"\";", 2, 1, false, shaken, first);
            run(mechanism + " bad utf-8", mechanism, scram + alice, 2, 1, false, shaken, at -> at.token(new byte[] {'r', '=', (byte) 0xe4, (byte) 0xb8, 'x', (byte) 0xff}, 0));
        }

        run("bearer", "OAUTHBEARER", "token=a.b.c@5", 2, 1, false, shaken, token("", 1_000_000));
        run("bearer without header", "OAUTHBEARER", "token=a.b.c@5", -1, 1, false, shaken, token(""));
        run("bearer again", "OAUTHBEARER", "token=a.b.c@5", 2, 1, true, shaken, token("", 1_000));
        run("bearer extension", "OAUTHBEARER", "token=a.b.c@5 extension=logicalCluster:lkc-1", 2, 1, false, shaken, token(""));
        for (String extension : List.of("auth:x", "a1:x", ":x", "a:", "a:\u00fc", "a:b=c", "a_b:c"))
            run("bearer extension " + extension, "OAUTHBEARER", "token=a.b.c@5 extension=" + extension, 2, 1, false, shaken, token(""));
        run("bearer refused", "OAUTHBEARER", "token=a.b.c@5", 2, 1, false, shaken, token("{\"status\":\"invalid_token\"}"), at -> at.refused((short) 58, "{\"status\":\"invalid_token\"}"));
        run("bearer refused, then taken", "OAUTHBEARER", "token=a.b.c@5", 2, 1, false, shaken, token("{\"status\":\"invalid_token\"}"), token(""));
        run("bearer without a token", "OAUTHBEARER", "", 2, 1, false, shaken);
    }
}
