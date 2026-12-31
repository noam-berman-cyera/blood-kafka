# kafka

A Kafka client for [Blood](https://github.com/anomalyco/blood) that behaves like `org.apache.kafka:kafka-clients` 4.4.0 (released October 22, 2026). It can do what the Java client can, and to a broker it is the same client. A program sees an API made for Blood.

State: messages, record batches, configs, errors, connections, serializers, assignors and all four clients work. The table at the end says how far each part is.

## Rules

1. The reference is the 4.4.0 source, then its docs. Nothing about its behaviour is written from memory.
2. Configs, errors and metrics have the names that Java gives them. Calls have them too, unless Blood has a better way to say it.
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
provide { kafka.Producer.Live(kafka.Producer.Config { bootstrap_servers: ["localhost:9092"] }) } {
    let where = kafka.Producer.write(kafka.record("orders", id, amount)?)?
}
```

## The API

**Settings are types.** `Producer.Config`, `Consumer.Config`, `ShareConsumer.Config` and `admin.Config` have a field for each setting, with Kafka's name and default: `linger_ms: 10`. `security` takes the place of `ssl.*` and `sasl.*`, and `properties` takes the settings that have no field. A mistake in a name or a type does not compile. What excludes each other is one enum, such as `security: .SaslTls { .. }`, and passwords are `std.Redacted`. `Config.of(pairs)` takes the names and texts of Kafka, for settings from a file. Both go through the same checks at the start.

**Sending.** `write` sends a record and waits. `send` gives a `Sent`, which is linear: the program asks what became of the record or says `forget`. For many records there is an inbox: `inbox.send(record, tag)` and `inbox.next(wait_ms)`, which gives the outcomes in the order in which Java would run the callbacks. Blood can store only functions that capture nothing, so there are no callbacks.

**Blocks instead of pairs of calls.** `Producer.transaction { => .. }` commits at the end of the block and aborts when it fails. `Consumer.each<K, V> { r => .. }` polls until the block fails or a `Waker` ends it, and commits as the settings say. The calls that they are made of are there too.

**One layer for everything around a client.** What Java has interceptors, partitioners, rebalance listeners and commit callbacks for is a layer around the client. `..` leaves the other operations as they are:

```blood
layer Traced: kafka.Producer needs { kafka.Producer } {
    fn send(record: kafka.Record) -> kafka.Sent fails { kafka.Error } { kafka.Producer.send(record.clone().with_header("trace", "7"))? }
    ..
}

layer Reports: kafka.Consumer needs { kafka.Consumer, std.sys.Stdio } {
    fn rebalanced(change: kafka.consumer.Change) -> bool fails { kafka.Error } {
        if change is .Assigned { partitions } { std.sys.Stdio.eprintln("got $partitions") }
        true
    }
    ..
}
```

**Records that cannot be read** are in the error: `e.bad_record()` has the place and the bytes, and `Consumer.skip(bad)` goes on after it.

**Admin** answers with `Results`, one result for each topic, group or partition: `get(key)?`, `check()?` for "all or the first error", `failed()`. Inputs are lists of pairs. Operations that Java has once for each type of group are here once.

**Tests** provide `kafka.memory.Cluster` and the `.Memory` layer of each client. They share the cluster, and `Cluster.fail_next` lets a request go wrong.

## How Java maps to Blood

| Java | Here |
| --- | --- |
| `KafkaProducer`, thread safe | `shareable service Producer` |
| `KafkaConsumer`, throws when two threads use it | `service Consumer`, not shareable, so parallel use does not compile |
| `wakeup()`, the one consumer call other threads may make | `Consumer.waker()`, a handle that can be given to another thread |
| `Future<RecordMetadata>`, `Callback` | A linear `Sent`, or an `Inbox` |
| `commitSync()`, `commitAsync()` | `commit()`, `commit_later()`; `commit_offsets` and `commit_offsets_later` for offsets of your own |
| Overloads with a `Duration` | A last argument `wait_ms` with a default |
| Exceptions | `fails { .. }` with Java's names; `is_retriable` and Kafka's code on each |
| `Properties` | `Config` with typed fields, or `Config.of` with the same keys and texts. A bad value fails at the start with `ConfigException` |
| `Serializer<T>`, `Deserializer<T>` | Traits, chosen by type instead of by class name. `null` is `Option`; `List<T>` and `Void` are `kafka.List<T>` and `()` |
| `Partitioner`, interceptors, `ConsumerRebalanceListener`, `OffsetCommitCallback` | A layer around the client |
| `AcknowledgementCommitCallback` | `watch_commits` and `take_committed` |
| Assignors of your own | `Consumer.LiveWithAssignors` with a layer of `kafka.assign.Assignors` |
| `KafkaFuture` for each key | `kafka.admin.Results` |
| `listConsumerGroups`, `listClientMetricsResources`, `deleteShareGroups` and the like | `list_groups` with `protocols`, `list_config_resources([.ClientMetrics])`, `delete_groups` |
| `MockProducer`, `MockConsumer`, `MockShareConsumer` | `.Memory` layers over one `kafka.memory.Cluster` |
| Metrics reporter | None: the program reads `metrics()`, which has the same names, groups and tags |

Configs that name a Java class cannot load one. The names of Kafka's own classes are accepted and select the same behaviour; any other name is a `ConfigException` that says which layer to provide.

`kafka.Host` is one name for all that a client needs from the machine: network, clock, files, random numbers and the log. A program that provides its own `std.Log` in a block inside it, around the client, gets the lines that Java's client writes about its connections. That layer cannot keep state, because the client's thread uses it.

`kafka.net.Guard` holds the login and the trusted certificates of a client. Every connection asks it for its TLS session and its SASL exchange, so `Network` does not know the mechanisms.

## What Blood already has

gzip, zstd, CRC32C, SHA, HMAC and PBKDF2 are in `std`; `lz4`, `snappy` and `tls` are Blood packages. `std.sim` has a simulated network and clock. Compressed bytes will differ from Java's, since the compressors differ; what must match is that each side reads the other's.

## What Blood makes impossible today

From the interfaces of `std.sys`:

| Kafka feature | Why not |
| --- | --- |
| Kerberos (`GSSAPI`, `sasl.kerberos.*`) | No Kerberos library, and Java calls the system's `kinit` |
| `send.buffer.bytes`, `receive.buffer.bytes`, TCP keepalive | No socket option calls |
| `client.dns.lookup=resolve_canonical_bootstrap_servers_only` | `std.sys.Dns` finds addresses for a name, not the name of an address |

These settings must fail at start with the reason, never be ignored. The buffer sizes are the exception: they are hints, so they give a warning. Blood calls its cryptography, which SCRAM and the reading of key stores use, unaudited.

## TLS: OpenSSL

The client uses OpenSSL and not Blood's own TLS, which cannot present a client certificate, speaks only TLS 1.3 and always checks the name of the host. The price is C code: every program with this client needs `allow_ffi: true` for it, and OpenSSL to build and to run. `openssl/README.md` says how, what the configs do and where the code comes from.

`kafka.security.Engine` is the service between the client and OpenSSL. `kafka.openssl.Live` is its default; tests put another one there.

- `Engine` works on bytes, not on sockets, so `Network` and the sessions of SASL are the same with and without TLS.
- It cannot be `tls.Tls`, the interface of Blood for this: that has no place for a client certificate, a version or an unchecked name, and it returns a session of Blood's own.
- For the token endpoint `security_endpoint.blood` makes `http.ClientTls` of it, which the HTTP client of Blood takes.
- A layer of `Engine` can have no state, because the threads of a client use it.
- The certificate and the key are read in Blood (`security_identity.blood`), so passwords do not reach C. The key does. `Identity` has no text form, and what C reports about a key is a number.
- The metrics `connections` by cipher have the version that was agreed on, `TLSv1.2` or `TLSv1.3`.
- `kafka.Host` has `Engine` but not the C functions, `kafka.openssl.Sys`: otherwise every function that needs `kafka.Host` would have to be in a package that declares C code.

Still impossible: versions before TLS 1.2; a store with several private keys; JCEKS keys.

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
| Security: `SSL` | TLS 1.2 and 1.3, client certificates, truststores and key stores in PEM, PKCS12 and JKS | Works. `java/openssl_live.sh` connects both clients in 60 ways to one broker: 59 end the same, and one differs: a broker whose certificate is signed with SHA-1, which is refused here. A producer and a consumer with a client certificate then carry the same records as Java reads, over TLS 1.2 and 1.3. This ran on macOS (arm64, OpenSSL 4.1.1) and on Linux (Ubuntu 26.04, arm64, OpenSSL 3.5.5). `java/security_live.sh` connects both in 44 more ways, most with SASL: 29 connect with both, 15 fail with both. Other distributions, x86-64 and connections that stay open for hours are not tried |
| Security: Kerberos | | Impossible today, see above |
| Security: `PLAIN`, `SCRAM-SHA-256`, `SCRAM-SHA-512`, delegation tokens | | Works, in the same comparison, also with delegation tokens that the broker gave out to Java's admin client and with a second login on the same connection |
| Security: `OAUTHBEARER` | Token endpoint, also over https with TLS 1.2 and a client certificate, assertions, refresh, re-authentication | Works. `java/secure_clients.sh` lets the producer send and the consumer read for 14 seconds at a broker that ends every session after 4 seconds: no connection is lost, and Java and Blood read every record, with `PLAIN` and with tokens that last 8 seconds. Signing assertions with RSA does not take the same time for every key, which a listener could use |
| Producer | Partitioners with adaptive and rack-aware choice, batching, `flush`, idempotence | Works. The Java consumer reads what it wrote, in all five codecs. The choice of partition is compared with Java's. Differs: callers that wait for buffer memory are not served strictly in the order they came; a producer without a `client.id` is always `producer-1` |
| Transactions | All operations | Works, compared by reading with Java's `read_committed`. Java 4.4.0 has no public call for two-phase commit, so there is none here |
| Consumer, classic group protocol | Range, round robin, sticky and cooperative sticky assignors; static members | Works. `java/consumer_compare.py` runs 41 scripts and groups of two members with both clients: 72 of 72 comparisons are the same, also with a Java member and a Blood member in one group |
| Consumer, new group protocol | Heartbeats, server-side assignors, pattern subscription | Works, in the same comparison |
| Consumer, positions | Commits, seeks, offsets by time, pause, `read_committed`, truncation, fetch from followers | Works, in the same comparison, except truncation after a new leader and reading from the closest replica: these need more than one broker and are tested without one |
| Share consumer | Both acknowledgement and acquire modes, renewal | Works. `java/share_compare.sh` takes 12 scenarios with both clients: what a program sees is the same (136 lines), and so are the requests, apart from those whose number depends on time |
| Admin | Every operation of `Admin`, from brokers or from controllers | Works. `java/admin_compare.sh` runs 304 cases with both clients against one broker: the answers are the same, errors and texts included. A broker has a number here, so the config of a broker called `word`, for which Java throws `NumberFormatException`, cannot be written. See below for what differs and what one broker cannot show |
| Assignors | Range, round robin, sticky, cooperative sticky | Done, 12,000 rebalances compared with Java |
| Interceptors | | Layers, see above |
| Serializers | Every built-in serializer | Done, 4,255 cases compared with Java. Text is always UTF-8: `serializer.encoding` and `deserializer.encoding` do not exist, another encoding is a type of your own |
| Metrics | Names, groups, tags and values | Works for all four clients: 923 names in 10 states of a client and 180 runs of the statistics are the same as in Java, and `java/metrics.sh`, `java/share_metrics.sh` and `java/consumer_metrics.sh` find the same names after the same steps against a broker. For the consumer, 10 cases with both group protocols, the values that time does not decide are the same too. `metrics()` answers with a copy, not a live view; own metrics get their values from `record_metric`, since a callback cannot be stored |
| Telemetry | Client metrics pushed to the broker | Works for all four clients: 150 runs are the same as in Java up to the compression, and a real broker gets the same metrics from both, in as many pushes give or take one. When a session of TLS with SASL ends while a fetch waits and a push is behind it, the broker closes the connection and gets no more pushes; that happens to Java by chance as well. With one broker, the first question about telemetry goes over the first connection in Java and over the broker's own connection here |
| In-memory layers | Producer, consumer, share consumer, admin | Work over the same `kafka.memory.Cluster`, so a test can use them together: `Producer.Memory`, `Consumer.Memory`, `ShareConsumer.Memory`, `admin.Memory`. It has groups of both protocols, share groups and transactions. Members of both protocols cannot be in one group there. For admin it knows topics, partitions and offsets; it answers other operations like a broker that is too old for them |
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
- Listeners, the callbacks of commits and interceptors are the functions `rebalanced`, `commit_ended` and `intercept` of a layer. `intercept` sees bytes, not typed values.
- Inside `rebalanced` and `commit_ended` a program can commit, seek and pause. To poll, subscribe, assign or close there fails with `IllegalState`.
- `commit_ended` for a `commit_later` runs in the next `poll`, `commit` or `close`, not in the next `commit_later`.
- A damaged record in a batch fails at the first record of the batch.
- The end of the `provide` block closes a consumer that the program did not close, without its callbacks.
- If a callback fails while a consumer of the classic protocol closes, the last automatic commit still goes out. Java skips it.
- Some patterns of `java.util.regex` are refused with the reason, for example classes in classes, `\p{..}` with rarer names and characters outside ASCII. The ones that are accepted match as in Java (153 patterns with 41 names).

### Share consumer in detail

Differs from Java:

- What became of acknowledgements comes from `take_committed` after `watch_commits`, with the same contents and in the same order as Java's callback.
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
