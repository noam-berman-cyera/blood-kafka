# OpenSSL for the Kafka client

A prototype. It lets the Kafka client use OpenSSL 3 for its TLS on Linux, for what Blood's own TLS cannot do: present a client certificate, and speak TLS 1.2.

## Choosing it

Blood's own TLS stays the default. A program chooses OpenSSL by providing it around its clients:

```blood
provide { kafka.openssl.Sys, kafka.openssl.Live } {
    provide { kafka.Producer.Live(settings) } { .. }
}
```

`kafka.Host` includes Blood's TLS, so a program that provides `kafka.Host` itself puts OpenSSL inside it, not around it.

Its package then needs `Dep { name: "kafka.openssl", allow_ffi: true, caps: [..] }`; `compare/package.blood` is an example. The build needs a C compiler and the headers of OpenSSL (`libssl-dev` on Ubuntu), the machine that runs the program needs `libssl.so.3` and `libcrypto.so.3`.

A client asks for its TLS once, when it is made. If OpenSSL cannot do what the configs say, or a connection fails, the client fails with the reason. It never goes on with Blood's TLS or without any.

## What the configs do with it

| Config | |
| --- | --- |
| `ssl.keystore.*`, `ssl.key.password` | PEM, JKS and PKCS12, from a file or, for PEM, in the config itself. A store with several private keys is refused, since the client cannot choose between them; JCEKS is not read |
| `ssl.enabled.protocols`, `ssl.protocol` | `TLSv1.2` and `TLSv1.3`, with Java's rules. Older versions are refused |
| `ssl.cipher.suites` | By the names of Java. By default only suites with authenticated encryption and forward secrecy; those with CBC only when named |
| `ssl.endpoint.identification.algorithm` | `https`, or empty for no check of the name |
| `ssl.truststore.*` | As with Blood's TLS |

What differs from Java:

- A key that does not belong to its certificate fails when the client is made. Java finds out during the handshake.
- RSA keys under 2048 bits are refused, on both sides. Java takes them from 1024.
- A broker whose own certificate is marked as an authority (`CA:TRUE`) is refused, as with Blood's TLS.
- The token endpoint of `OAUTHBEARER` is still reached with Blood's TLS. The client warns about it when it starts.

The password of a store or a key is used in Blood and never reaches C. The private key does, and stays in memory as long as the client. Neither is in an error or a log.

## What was changed

`tls_shim.c`, `sys.blood` and `live.blood` are derived from `pkg/tls/openssl` of [Blood](https://github.com/anomalyco/blood) at commit `8cb5656`, under the MIT License in `LICENSE`.

- It provides `kafka.security.Engine` instead of `tls.Tls`, whose interface has no place for a client certificate or a version.
- Client certificate, its chain and its key. As in Java it is shown only when the broker names an authority that signed one of the chain, or names none.
- TLS 1.2 besides 1.3, without renegotiation.
- The caller chooses versions and suites, and can turn off the check of the host name.
- P-521, for keys and for signatures.
- No state in the layer, so that the threads of a client reach it: connections are in checked boxes of `std.hot`, and the process has one OpenSSL library context.
- Removed: ALPN, the choice of signature schemes, key updates by the caller. The write key of TLS 1.3 still changes after 8,388,608 records.
- All C symbols begin with `kafka_tls_`, so that a program can also link Blood's package.

## Tests

`openssl_tests.blood` connects OpenSSL to Blood's own TLS server in memory. `../java/openssl_live.sh <jars> <empty folder> <built kafka_compare_openssl.main>` connects this client and Java's to one broker with TLS 1.2 and 1.3, with and without client certificates, and compares how each case ends.
