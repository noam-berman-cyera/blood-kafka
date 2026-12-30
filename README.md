# blood-kafka

A Kafka client for [Blood](https://github.com/anomalyco/blood): producer, transactions, consumer (classic and new group protocol), share consumer and admin. To a broker and to a user it behaves like the Java client `kafka-clients` 4.4.0, with the same configs, errors, metrics and requests. Inside it is ordinary Blood: services and layers, typed failures and generated messages.

**Early work.** Blood itself is pre-alpha, and it calls its own TLS and cryptography unaudited. Do not use this in production.

## Use

```blood
provide { kafka.Producer.Live([("bootstrap.servers", "localhost:9092")]) } {
    let sent = kafka.Producer.send(kafka.record("orders", "key", "value")?)?
    let where = sent.get()?
}
```

[`example/main.blood`](example/main.blood) writes three records and reads them back:

```sh
blood build example -o build/example
build/example localhost:9092 orders
```

Every client also has a `.Memory` layer over a broker in memory, `kafka.memory.Broker`, for tests without Kafka.

## State

[`kafka/DESIGN.md`](kafka/DESIGN.md) says for each part how far it is, how it was compared with Java, and what differs. The main limits:

- Blood cannot do client certificates, TLS 1.2, turning off host name checks, Kerberos or `client.dns.lookup=resolve_canonical_bootstrap_servers_only`. These settings fail at the start.
- What needs more than one broker (a new leader, reading from the closest replica) is only tested without a real broker.
- Speed and memory have not been measured.

## Test

Blood 0.0.26 is needed.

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

[Apache License 2.0](LICENSE). Parts are derived from Apache Kafka, see [NOTICE](NOTICE).
