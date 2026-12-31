# blood-kafka

A Kafka client for [Blood](https://github.com/anomalyco/blood): producer, transactions, consumer (classic and new group protocol), share consumer and admin. To a broker and to a user it behaves like the Java client `kafka-clients` 4.4.0, with the same configs, errors, metrics and requests. Inside it is ordinary Blood: services and layers, typed failures and generated messages.

**Early work.** Blood itself is pre-alpha, and it calls its own cryptography unaudited. Do not use this in production.

## Use

TLS is OpenSSL, so building needs a C compiler and OpenSSL 3 or 4, also when you use no TLS:

- Linux: `clang` and `libssl-dev` on Ubuntu
- macOS with Apple silicon: `brew install openssl`. Macs with an Intel processor are not covered

The package of your program allows the C code:

```blood
Dep { name: "kafka", allow_ffi: true, caps: [.Clock, .Fs, .Net, .Process, .Random, .Scheduler] }
```

```blood
provide { kafka.Producer.Live([("bootstrap.servers", "localhost:9092")]) } {
    let sent = kafka.Producer.send(kafka.record("orders", "key", "value")?)?
    let where = sent.get()?
}
```

A `main` that starts a client needs `kafka.security.Engine` beside `std.sys.Host`, `std.Log` and `std.sys.Threads`, as in [`examples/main.blood`](examples/main.blood). It stands for the TLS of the client.

## Examples

Each file in [`examples`](examples) shows one thing and runs by itself:

| Example | What it shows |
| --- | --- |
| [`hello`](examples/hello.blood) | Write three records, read them back |
| [`typed`](examples/typed.blood) | Your own type as a value, and going on after a record that cannot be read |
| [`many`](examples/many.blood) | 10,000 records without waiting for each: an inbox, batches and compression |
| [`layers`](examples/layers.blood) | Headers, your own partitioner and interceptors as layers around the client |
| [`failures`](examples/failures.blood) | What failures look like, and whether trying again can help |
| [`transactions`](examples/transactions.blood) | Read, write and commit in one transaction, each record exactly once |
| [`group`](examples/group.blood) | Two members share a topic, commit their work and hear about their partitions |
| [`positions`](examples/positions.blood) | Seek by offset and by time, pause, resume, lag |
| [`pattern`](examples/pattern.blood) | Every topic that matches a pattern, also later ones |
| [`shutdown`](examples/shutdown.blood) | Stop a waiting consumer from another thread, and leave the group |
| [`share`](examples/share.blood) | A share group as a queue: done, again, no good |
| [`admin`](examples/admin.blood) | Topics, settings, the lag of a group, moving a group |
| [`metrics`](examples/metrics.blood) | The client's metrics and your own |
| [`secure`](examples/secure.blood) | TLS and SASL, with the password from the environment |
| [`ship_tests`](examples/ship_tests.blood) | Tests without a broker, also for an answer that gets lost |

They need Blood 0.0.26 and a broker, for example `docker run -d -p 9092:9092 apache/kafka:4.4.0`. Each makes its own topic and deletes it at the end.

```sh
blood run examples -- transactions localhost:9092
blood test examples
```

## Test your program

Every client also has a `.Memory` layer over a broker in memory, `kafka.memory.Broker`, for tests without Kafka.

## State

[`kafka/DESIGN.md`](kafka/DESIGN.md) says for each part how far it is, how it was compared with Java, and what differs. The main limits:

- TLS is 1.2 and 1.3, with client certificates. A broker certificate signed with SHA-1 is refused, which Java accepts. [`kafka/openssl`](kafka/openssl) says what the configs do.
- Kerberos and `client.dns.lookup=resolve_canonical_bootstrap_servers_only` do not work, and fail at the start.
- What needs more than one broker (a new leader, reading from the closest replica) is only tested without a real broker.
- Speed and memory have not been measured.

## Test this client

```sh
blood test kafka
```

The scripts in `kafka/java` run the same steps with the Java client and with this one against a throwaway broker, and show where they differ. They need Docker, Python 3, a folder with `kafka-clients-4.4.0.jar` and the jars it depends on, and the comparison program:

```sh
blood build kafka/compare -o build/compare
sh kafka/java/traffic.sh <folder of jars> build/compare
```

After a change to `kafka/definitions`, write the messages again:

```sh
blood build kafka/gen -o build/gen
build/gen generate kafka/definitions kafka/messages
```

## Licence

[Apache License 2.0](LICENSE). Parts are derived from Apache Kafka, see [NOTICE](NOTICE). [`kafka/openssl`](kafka/openssl) is derived from Blood and has its [MIT License](kafka/openssl/LICENSE).
