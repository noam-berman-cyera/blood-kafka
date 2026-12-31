# kafka

A Kafka client for [Blood](https://github.com/anomalyco/blood) that behaves like `org.apache.kafka:kafka-clients` 4.4.0 (released October 22, 2026). To a broker and to a user it should be the same client; inside it is ordinary Blood.

State: messages, record batches, configs, errors, connections, serializers, assignors and all four clients work. The table at the end says how far each part is.

## Rules

1. The reference is the 4.4.0 source, then its docs. Nothing about its behaviour is written from memory.
2. Names stay: operations, configs, errors and metrics are called what Java calls them.
3. Protocol logic does no I/O and reads no clock. It gets events and the time, and returns what to send. That makes timeouts, retries and rebalances testable without a broker or a sleep.
4. Messages are generated from Kafka's own definition files. Generated files are committed and never edited.
5. A part that is missing or differs is in the parity table with the reason.

## Modules

| Module | What it does | Knows |
| --- | --- | --- |
| `gen/` | Reads Kafka's message files, writes `messages/` | nothing |
| `messages/` | Generated requests and responses, every version | `wire` |
| `wire` | Integers, varints, strings, tagged fields | nothing |
| `records` | Record batches, headers, checksums, compression | `wire` |
| `config` | Every config with its type, default and validation | nothing |
| `errors` | Every error with its code, and whether it is retriable or fatal | nothing |
| `net` | One connection: TCP, TLS, SASL, framing | `wire`, `messages` |
| `cluster` | Connections to all brokers, version negotiation, metadata, backoff | `net`, `messages` |
| `producer` | Partitioning, batching, idempotence, transactions | `cluster`, `records` |
| `consumer` | Fetching, offsets, the classic and consumer group protocols, assignors | `cluster`, `records` |
| `share` | Share groups and acknowledgements | `cluster`, `records` |
| `admin` | Admin operations | `cluster` |
| `metrics` | Sensors, metric names and tags, telemetry | nothing |

## How a client runs

Each client has one background thread, as in Java. It owns the sockets and is the only one that waits on them (`std.sync.IoSlot`). Three things are kept apart:

- The client's logic, for example `kafka.producer.Producer`: plain data and functions. `step(cluster, now)` decides what to send and says how long it can wait; `handle(cluster, done, now)` takes an answer. It has no sockets, no clock and no lock.
- `kafka.cluster.Cluster` decides about connections, versions, requests in flight and metadata, also without sockets. `kafka.net.Network` does what it decided, over real sockets or over `kafka.memory.Broker`.
- The core is the logic behind one short lock. Callers add their records to batches themselves, so a full buffer or an unknown topic stops the caller and not the thread. The thread takes the same lock for each round, never while it waits for the network.

A caller that has to wait notes the number of the last change, lets go of the lock and sleeps until there is a newer one.

The thread belongs to a layer: it starts when the `provide` block opens and is stopped and joined when the block ends, so `close()` cannot be forgotten.

```blood
provide { kafka.Producer.Live([("bootstrap.servers", "localhost:9092")]) } {
    let sent = kafka.Producer.send(kafka.record("orders", id, amount)?)?
    let where = sent.get()?
}
```

`Sent` is linear: the program asks what became of the record or says `forget`. A program that sends many records gives them an inbox instead (`send_into`, `next_delivery`), which returns the outcomes in the order in which Java would run the callbacks. Blood can store only functions that capture nothing, so there are no callbacks.

An interceptor or a partitioner is a layer around the producer. `..` leaves the other operations as they are:

```blood
layer Traced: kafka.Producer needs { kafka.Producer } {
    fn send(record: kafka.Record) -> kafka.Sent fails { kafka.Error } { kafka.Producer.send(traced(record))? }
    ..
}
```

## How Java maps to Blood

| Java | Here |
| --- | --- |
| `KafkaProducer`, thread safe | `shareable service Producer` |
| `KafkaConsumer`, throws when two threads use it | `service Consumer`, not shareable, so parallel use does not compile |
| `wakeup()`, the one consumer call other threads may make | A `Wakeup` handle that can be given to another thread |
| `Future<RecordMetadata>`, `Callback` | A linear `Sent`, or an inbox, see above |
| Exceptions | `fails { .. }` with Java's names; `is_retriable` and Kafka's code on each |
| `Properties` | The same keys and text values, checked at start; a bad one fails with `ConfigException` |
| `Serializer<T>`, `Deserializer<T>` | Traits, chosen by type instead of by class name. `null` is `Option`; `List<T>` and `Void` are `kafka.List<T>` and `()` |
| `Partitioner`, interceptors | A layer around the client |
| Assignors | The service `kafka.assign.Assignors`; a layer replaces the default |
| `MockProducer`, `MockConsumer`, `MockShareConsumer` | `.Memory` layers over one in-memory broker |
| Metrics reporter | None: the program reads `metrics()`, which has the same names, groups and tags |

Configs that name a Java class cannot load one. The names of Kafka's own classes are accepted and select the same behaviour; any other name is a `ConfigException` that says which layer to provide.

`kafka.Host` is one name for all that a client needs from the machine: network, clock, files, random numbers and the log. A program that provides its own `std.Log` in a block inside it, around the client, gets the lines that Java's client writes about its connections. That layer cannot keep state, because the client's thread uses it.

`kafka.net.Guard` holds the login and the trusted certificates of a client. Every connection asks it for its TLS session and its SASL exchange, so `Network` does not know the mechanisms.

## What Blood already has

gzip, zstd, CRC32C, SHA, HMAC and PBKDF2 are in `std`; `lz4`, `snappy` and `tls` are Blood packages. `std.sim` has a simulated network and clock. Compressed bytes will differ from Java's, since the compressors differ; what must match is that each side reads the other's.

## What Blood makes impossible today

From Blood's own list of what its TLS does not do (`pkg/tls/tls-audit-onboarding.md`) and the interfaces of `std.sys.Net`:

| Kafka feature | Why not |
| --- | --- |
| Client certificates (`ssl.keystore.*`, `ssl.key.password`) | Blood's TLS client cannot present one. With OpenSSL it works, see below |
| TLS 1.2 (`ssl.protocol`, `ssl.enabled.protocols`) | TLS 1.3 only; a broker that offers only 1.2 is out of reach. With OpenSSL it works |
| Turning off host name checks (`ssl.endpoint.identification.algorithm=`) | Blood always checks. With OpenSSL it works |
| A broker whose own certificate is marked as an authority (`CA:TRUE`) | Blood refuses it, and so does `openssl/` here |
| Kerberos (`GSSAPI`, `sasl.kerberos.*`) | No Kerberos library, and Java calls the system's `kinit` |
| `send.buffer.bytes`, `receive.buffer.bytes`, TCP keepalive | No socket option calls |
| `client.dns.lookup=resolve_canonical_bootstrap_servers_only` | `std.sys.Dns` finds addresses for a name, not the name of an address |

These settings must fail at start with the reason, never be ignored. The buffer sizes are the exception: they are hints, so they give a warning. Blood calls its TLS and cryptography unaudited.

## Another TLS: OpenSSL

`kafka.security.Engine` is the service through which a client gets another TLS than Blood's. Its default, `BloodTls`, stands for Blood's own, and then nothing changes: the settings above fail at start as before, and no C library is linked, so macOS works as before. `openssl/` is a package of its own with a layer for Linux, a prototype. Its README says how to choose it, what the configs do and where it comes from.

- `Engine` works on bytes, not on sockets, so `Network` and the sessions of SASL are the same with both.
- It cannot be `tls.Tls`, the interface of Blood for this: that has no place for a client certificate, a version or an unchecked name, and it returns a session of Blood's own.
- A client asks for the name of the engine once, when it is made, and never falls back: when OpenSSL fails, the client fails.
- A layer of `Engine` can have no state, because the threads of a client use it.
- The certificate and the key are read in Blood (`security_identity.blood`), so passwords do not reach C. The key does. `Identity` has no text form, and what C reports about a key is a number.
- The metrics `connections` by cipher have the version that was agreed on, `TLSv1.2` or `TLSv1.3`.
- A function that lists by hand what a client needs now also lists `kafka.security.Engine`. `kafka.Host` includes it.

Still impossible with it: tokens of `OAUTHBEARER` from an https endpoint go over Blood's TLS, for which the client warns; Kerberos; versions before TLS 1.2; a store with several private keys; JCEKS keys.

## Parity

Done means tested against a real broker and compared with the Java client.

| Part | Scope in 4.4.0 | State |
| --- | --- | --- |
| Protocol messages | The 80 APIs in the protocol guide | Done: every version reads and writes the same bytes as Java |
| Record batches | Current format, the older ones for reading, control batches | Done, both ways against Java |
| Compression | gzip, snappy, lz4, zstd, with levels | Done. Blood's lz4 and zstd have one strength, so `compression.lz4.level` and `compression.zstd.level` change nothing |
| Configs | Every config of the four kinds of client: 335 definitions | Done. 2,918 settings compared with Java: 127 differ, each listed with its reason in `testdata/config_differences.txt` |
| Errors | Every protocol error and client exception | Done, compared with Java's tables |
| Connections | Version negotiation, backoff, DNS lookup modes, rebootstrap, idle close, looking for the first addresses at the start or later | Works except `client.dns.lookup=resolve_canonical_bootstrap_servers_only`. Tested against a broker, also when it is paused or restarted while records are sent. Idle close and rebootstrap are tested without sockets, with a pretended clock |
| Security: `SSL` | TLS 1.3, truststores | Works. `java/security_live.sh` connects both clients in 42 ways to one broker: 26 connect with both, 14 fail with both, 2 differ: a broker that speaks only TLS 1.2, and a broker whose own certificate is marked as an authority, which Blood's TLS refuses. PEM, PKCS12 and JKS truststores |
| Security: client certificates, TLS 1.2 | PEM, PKCS12 and JKS key stores | Only with OpenSSL, on Linux, see above. `java/openssl_live.sh` connects both clients in 56 ways to one broker, and all end the same; a producer and a consumer with a client certificate then carry the same records as Java reads, over TLS 1.2 and 1.3. This ran on Linux (Ubuntu 26.04, arm64, OpenSSL 3.5.5), and with the same results on macOS with OpenSSL 3.5.9 in a copy of the package. Other distributions, x86-64 and connections that stay open for hours are not tried |
| Security: Kerberos | | Impossible today, see above |
| Security: `PLAIN`, `SCRAM-SHA-256`, `SCRAM-SHA-512`, delegation tokens | | Works, in the same comparison, also with delegation tokens that the broker gave out to Java's admin client and with a second login on the same connection |
| Security: `OAUTHBEARER` | Token endpoint, assertions, refresh, re-authentication | Works. `java/secure_clients.sh` lets the producer send and the consumer read for 14 seconds at a broker that ends every session after 4 seconds: no connection is lost, and Java and Blood read every record, with `PLAIN` and with tokens that last 8 seconds. Signing assertions with RSA does not take the same time for every key, which a listener could use |
| Producer | Partitioners with adaptive and rack-aware choice, batching, `flush`, idempotence | Works. The Java consumer reads what it wrote, in all five codecs. The choice of partition is compared with Java's. Differs: callers that wait for buffer memory are not served strictly in the order they came; a producer without a `client.id` is always `producer-1` |
| Transactions | All operations | Works, compared by reading with Java's `read_committed`. Java 4.4.0 has no public call for two-phase commit, so there is none here |
| Consumer, classic group protocol | Range, round robin, sticky and cooperative sticky assignors; static members | Works. `java/consumer_compare.py` runs 41 scripts and groups of two members with both clients: 72 of 72 comparisons are the same, also with a Java member and a Blood member in one group |
| Consumer, new group protocol | Heartbeats, server-side assignors, pattern subscription | Works, in the same comparison |
| Consumer, positions | Commits, seeks, offsets by time, pause, `read_committed`, truncation, fetch from followers | Works, in the same comparison, except truncation after a new leader and reading from the closest replica: these need more than one broker and are tested without one |
| Share consumer | Both acknowledgement and acquire modes, renewal | Works. `java/share_compare.sh` takes 12 scenarios with both clients: what a program sees is the same (136 lines), and so are the requests, apart from those whose number depends on time |
| Admin | Every operation of `Admin`, from brokers or from controllers | Works. `java/admin_compare.sh` runs 305 cases with both clients against one broker: 304 answers are the same, errors and texts included. The other is a broker config for a name that is not a number: Java throws `NumberFormatException`, here that key fails with `IllegalArgument`. See below for what differs and what one broker cannot show |
| Assignors | Range, round robin, sticky, cooperative sticky | Done, 12,000 rebalances compared with Java |
| Interceptors | | Layers, see above |
| Serializers | Every built-in serializer | Done, 4,255 cases compared with Java. Text is always UTF-8: `serializer.encoding` and `deserializer.encoding` do not exist, another encoding is a type of your own |
| Metrics | Names, groups, tags and values | Works for all four clients: 923 names in 10 states of a client and 180 runs of the statistics are the same as in Java, and `java/metrics.sh`, `java/share_metrics.sh` and `java/consumer_metrics.sh` find the same names after the same steps against a broker. For the consumer, 10 cases with both group protocols, the values that time does not decide are the same too. `metrics()` answers with a copy, not a live view; own metrics get their values from `record_metric`, since a callback cannot be stored |
| Telemetry | Client metrics pushed to the broker | Works for all four clients: 150 runs are the same as in Java up to the compression, and a real broker gets the same metrics from both, in as many pushes give or take one. When a session of TLS with SASL ends while a fetch waits and a push is behind it, the broker closes the connection and gets no more pushes; that happens to Java by chance as well. With one broker, the first question about telemetry goes over the first connection in Java and over the broker's own connection here |
| In-memory layers | Producer, consumer, share consumer, admin | Work over the same `kafka.memory.Broker`, so a test can use them together: `Producer.Memory`, `Consumer.Memory`, `ShareConsumer.Memory`, `Admin.Memory`. It has groups of both protocols, share groups and transactions. Members of both protocols cannot be in one group there. For admin it knows topics, partitions and offsets; it answers other operations like a broker that is too old for them |
| `config.providers` | The three that Kafka brings: environment, file, directory | Done, 104 cases compared with Java. The program calls `kafka.config.resolve(settings)`, where Java does it inside the client: then a client needs no access to the environment. Providers of your own are code that runs before the client is made |
| JMX, `metric.reporters` and other classes by name | Java-only mechanisms | Not here: `metrics()` gives the values, layers take the place of the other classes. A class name that Blood cannot follow fails at the start and says what to do instead |

### Admin in detail

Differs from Java:

- Keys that an answer leaves out fail here. Java leaves some of them waiting for ever (`alterPartitionReassignments`, `alterClientQuotas`).
- An empty transactional id fails its key. In Java it ends the admin thread.
- `describeProducers` with a given broker always asks that broker.
- Requests with a single key to one broker go one after another, not side by side.
- The client ends with its `provide` block; there is no `close(timeout)`.

Only tested against a played broker, because one plain broker cannot do it: delegation tokens that are really given out, topologies of streams groups, voters that are really added or removed, moves between brokers.

### Consumer in detail

Differs from Java:

- Connections go on working between two polls. The classic protocol in Java uses the network only while the program is in a call, telemetry included.
- The listener, the callbacks of commits and interceptors are services that the program provides. Interceptors see bytes, not typed values.
- A listener can commit, seek and pause. That it cannot poll, subscribe or close is checked by the compiler.
- The callback of a `commit_async` runs in the next `poll`, `commit_sync` or `close`, not in the next `commit_async`.
- A damaged record in a batch fails at the first record of the batch.
- The end of the `provide` block closes a consumer that the program did not close, without its callbacks.
- If a callback fails while a consumer of the classic protocol closes, the last automatic commit still goes out. Java skips it.
- Some patterns of `java.util.regex` are refused with the reason, for example classes in classes, `\p{..}` with rarer names and characters outside ASCII. The ones that are accepted match as in Java (153 patterns with 41 names).

### Share consumer in detail

Differs from Java:

- What became of acknowledgements comes through an inbox (`watch_commits`, `committed`), with the same contents and in the same order as Java's callback.
- The types already keep a consumer from being used by two threads, so there is no check for it.
- If a node's session is removed while acknowledgements for it wait, they are refused. Java sends them with the old epoch.
- Damage in the middle of a compressed batch fails once, not once for each record that is left.
- An error, or the end of a pause, wakes a waiting `poll` at once. In Java that can take until its next turn.

Not tested against a broker, because there is only one in a test: a new leader, a lost session and a fenced member.

## How it is compared with Java

- Waiting when a broker asks for it: `java/Throttles.java` writes an answer of every kind and version, and a test compares for how long both clients wait.
- Rules without a network (messages, record batches, configs, errors, partitions, assignors, serializers): a Java program in `java/` prints what the Java client does with many inputs, into `testdata/`, and a Blood test compares.
- Traffic: `java/traffic.sh` lets both clients do the same steps against one throwaway broker. `java/Proxy.java` stands in between and prints every request with Java's own classes. Ids that the broker gives, times and correlation ids are left out. The order of partitions inside a request is left out too, because Java takes it from a hash table and it changes from run to run.
- Records: the Java consumer reads what the Blood producer wrote.

## Licence

Kafka is Apache 2.0. The message files and anything derived from its source keep its licence and notice, next to the files.
