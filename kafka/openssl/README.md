# The TLS of the Kafka client: OpenSSL

The client uses OpenSSL for every connection with TLS, to brokers and to the token endpoint of `OAUTHBEARER`, on Linux and on macOS. There is no other TLS in it to fall back to: if OpenSSL cannot do what the configs say, or a connection fails, the client fails with the reason.

The C code runs with all rights of the process, like any native code.

## What a program needs

Its package says `Dep { name: "kafka", allow_ffi: true, caps: [..] }`, and its `main` lists `kafka.security.Engine` in `needs`. A program that provides `kafka.Host` itself writes `provide { kafka.openssl.Sys, kafka.Host }`.

| | To build | To run |
| --- | --- | --- |
| Linux | A C compiler and the headers of OpenSSL, `libssl-dev` on Ubuntu | `libssl.so.3` and `libcrypto.so.3` |
| macOS with Apple silicon | A C compiler and `brew install openssl` | The same version from Homebrew |

A Mac with an Intel processor is not covered: Homebrew has another folder there, which `kafka/package.blood` does not name.

## What the configs do

| Config | |
| --- | --- |
| `ssl.keystore.*`, `ssl.key.password` | PEM, JKS and PKCS12, from a file or, for PEM, in the config itself. A store with several private keys is refused, since the client cannot choose between them; JCEKS is not read |
| `ssl.enabled.protocols`, `ssl.protocol` | `TLSv1.2` and `TLSv1.3`, with Java's rules. Older versions are refused |
| `ssl.cipher.suites` | By the names of Java. By default only suites with authenticated encryption and forward secrecy; those with CBC only when named |
| `ssl.endpoint.identification.algorithm` | `https`, or empty for no check of the name |
| `ssl.truststore.*` | PEM, JKS and PKCS12. Without one, the certificates that the machine trusts |
| `ssl.*` in `sasl.jaas.config` | For the token endpoint: truststore, key store and `ssl.protocol`. As in Java, the others change nothing there |

What differs from Java:

- A key that does not belong to its certificate fails when the client is made. Java finds out during the handshake.
- A certificate that is signed with SHA-1 is refused, since such a signature can be forged. Java takes one from an authority of your own truststore.

As in Java, RSA keys work from 1024 bits, and a broker may use a certificate that is marked as an authority (`CA:TRUE`).

The password of a store or a key is used in Blood and never reaches C. The private key does, and stays in memory as long as the client. Neither is in an error or a log.

## What was changed

`tls_shim.c`, `sys.blood` and `live.blood` are derived from `pkg/tls/openssl` of [Blood](https://github.com/anomalyco/blood) at commit `8cb5656`, under the MIT License in `LICENSE`.

- It works with OpenSSL 3 and 4.
- It provides `kafka.security.Engine` instead of `tls.Tls`, whose interface has no place for a client certificate or a version.
- Client certificate, its chain and its key. As in Java it is shown only when the broker names an authority that signed one of the chain, or names none.
- TLS 1.2 besides 1.3, without renegotiation.
- The caller chooses versions and suites, and can turn off the check of the host name.
- P-521, for keys and for signatures.
- Security level 1 of OpenSSL instead of 2, and a server may have a certificate marked as an authority, both as in Java.
- No state in the layer, so that the threads of a client reach it: connections are in checked boxes of `std.hot`, and the process has one OpenSSL library context.
- Removed: ALPN, the choice of signature schemes, key updates by the caller. The write key of TLS 1.3 still changes after 8,388,608 records.
- All C symbols begin with `kafka_tls_`, so that a program can also link Blood's package.

## Tests

`openssl_tests.blood` connects OpenSSL to Blood's own TLS server in memory. `../java/openssl_live.sh <jars> <empty folder> <built kafka_compare.main>` connects this client and Java's to one broker with TLS 1.2 and 1.3, with and without client certificates, and compares how each case ends.
