/* Derived from pkg/tls/openssl/tls_shim.c of Blood (MIT License, Copyright (c) 2026 Anomaly, see
 * LICENSE). Changed for the Kafka client: README.md lists what.
 *
 * Minimal C11 memory-BIO shim (OpenSSL 3.0+, TLS 1.2 and TLS 1.3 client only).
 *
 * Isolation and ownership properties:
 * - Suppresses implicit OpenSSL config loading via OPENSSL_init_crypto(OPENSSL_INIT_NO_LOAD_CONFIG)
 *   before creating any context (OpenSSL 3.0's SSL_CTX_new_ex otherwise opens OPENSSL_CONF or the
 *   system openssl.cnf on first init). Never calls OPENSSL_init_ssl, OSSL_LIB_CTX_load_config,
 *   SSL_CTX_set_default_verify_paths, or X509_STORE_set_default_paths*.
 * - Creates one OSSL_LIB_CTX for the process with only the "default" provider loaded, and one
 *   SSL_CTX per connection with an explicit X509_STORE populated solely by add_anchor.
 * - Returns opaque heap pointers owned exclusively by live.blood's checked boxes, which give a
 *   connection to one caller at a time.
 * - Never retains borrowed caller slice pointers past return, never prints, and never aborts/exits.
 * - Clears the thread-local OpenSSL error queue on entry and calls ERR_clear_error followed by
 *   OPENSSL_thread_stop_ex on every exit path that touches a non-default OSSL_LIB_CTX so persistent
 *   worker threads may safely outlive a provider scope.
 */

#ifndef _POSIX_C_SOURCE
#define _POSIX_C_SOURCE 200809L
#endif

#include <limits.h>
#include <stddef.h>
#include <stdint.h>
#include <stdlib.h>
#include <string.h>
#include <time.h>

#include <openssl/asn1.h>
#include <openssl/bio.h>
#include <openssl/crypto.h>
#include <openssl/err.h>
#include <openssl/evp.h>
#include <openssl/objects.h>
#include <openssl/opensslv.h>
#include <openssl/provider.h>
#include <openssl/ssl.h>
#include <openssl/x509.h>
#include <openssl/x509_vfy.h>
#include <openssl/x509v3.h>

#if !defined(OPENSSL_VERSION_NUMBER) || OPENSSL_VERSION_NUMBER < 0x30000000L
#error "kafka/openssl requires OpenSSL 3.0 or newer"
#endif
#ifndef OPENSSL_THREADS
#error "kafka/openssl requires OpenSSL built with OPENSSL_THREADS"
#endif

enum {
    STATUS_OK = 0,
    STATUS_NEED_MORE = 1,
    STATUS_ESTABLISHED = 2,
    STATUS_DATA = 3,
    STATUS_HANDLED = 4,
    STATUS_PEER_CLOSED = 5,
    STATUS_SHUTDOWN_SENT = 6,

    STATUS_ERR_INVALID_ARG = -1,
    STATUS_ERR_NOMEM = -2,
    STATUS_ERR_STATE = -5,
    STATUS_ERR_BUF_TOO_SMALL = -6,
    STATUS_ERR_TLS = -7
};

enum {
    NAME_KIND_DNS = 0,
    NAME_KIND_IP4 = 1,
    NAME_KIND_IP6 = 2
};

enum {
    ERR_KIND_NONE = 0,
    ERR_KIND_CERT = 1,
    ERR_KIND_ALERT = 2,
    ERR_KIND_PROTOCOL = 3,
    ERR_KIND_TRUNCATED = 4,
    ERR_KIND_IDENTITY = 5,
    ERR_KIND_CIPHER = 6
};

/* What is wrong with the certificate or the key of the client. */
enum {
    IDENTITY_BAD_CERT = 0,
    IDENTITY_BAD_KEY = 1,
    IDENTITY_MISMATCH = 2,
    IDENTITY_REFUSED = 3
};

/* What became of the certificate of the client. */
enum {
    CERT_USE_NOT_ASKED = 0,
    CERT_USE_NONE = 1,
    CERT_USE_WITHHELD = 2,
    CERT_USE_SENT = 3
};

enum {
    SPEAKS_TLS12 = 1,
    SPEAKS_TLS13 = 2
};

enum {
    PHASE_CLIENT_HELLO = 0,
    PHASE_SERVER_HELLO = 1,
    PHASE_ENCRYPTED_EXTENSIONS = 2,
    PHASE_CERTIFICATE = 3,
    PHASE_CERTIFICATE_VERIFY = 4,
    PHASE_FINISHED = 5,
    PHASE_CONNECTED = 6
};

enum {
    CERT_BAD_ENCODING = 0,
    CERT_NOT_VERSION3 = 1,
    CERT_UNSUPPORTED_KEY = 2,
    CERT_UNSUPPORTED_SIGNATURE = 3,
    CERT_BAD_SIGNATURE = 4,
    CERT_NOT_YET_VALID = 5,
    CERT_EXPIRED = 6,
    CERT_UNKNOWN_ISSUER = 7,
    CERT_NOT_CA = 8,
    CERT_CA_AS_LEAF = 9,
    CERT_PATH_LEN_EXCEEDED = 10,
    CERT_CHAIN_TOO_DEEP = 11,
    CERT_KEY_USAGE = 12,
    CERT_EXTENDED_KEY_USAGE = 13,
    CERT_UNKNOWN_CRITICAL_EXT = 14,
    CERT_NAME_MISMATCH = 15,
    CERT_NAME_CONSTRAINTS = 16
};

enum {
    RULE_BAD_RECORD = 0,
    RULE_RECORD_OVERFLOW = 1,
    RULE_BAD_RECORD_MAC = 2,
    RULE_SEQ_OVERFLOW = 3,
    RULE_UNEXPECTED_MESSAGE = 4,
    RULE_DECODE = 5,
    RULE_ILLEGAL_PARAMETER = 6,
    RULE_VERSION_DOWNGRADE = 7,
    RULE_UNSUPPORTED_EXTENSION = 8,
    RULE_MISSING_EXTENSION = 9,
    RULE_NO_APPLICATION_PROTOCOL = 10,
    RULE_NO_COMMON_SUITE = 11,
    RULE_NO_COMMON_SIGNATURE = 12,
    RULE_NO_COMMON_GROUP = 13,
    RULE_BAD_KEY_SHARE = 14,
    RULE_BAD_SIGNATURE_SCHEME = 15,
    RULE_BAD_CERTIFICATE_VERIFY = 16,
    RULE_BAD_FINISHED = 17,
    RULE_CHAIN_TOO_LARGE = 18,
    RULE_RENEGOTIATION = 19,
    RULE_BAD_CHANGE_CIPHER_SPEC = 20,
    RULE_INTERNAL_ERROR = 21
};

enum {
    STATE_INIT = 0,
    STATE_HANDSHAKING = 1,
    STATE_ESTABLISHED = 2,
    STATE_CLOSED = 3,
    STATE_FAILED = 4
};

#define MAX_PLAIN_RECORD 16384u
#define MAX_WRITE_CHUNK (MAX_PLAIN_RECORD * 64u)
#define MAX_DNS_LEN 253u
#define MAX_CERT_LIST_BYTES 65536L
/* Matches pkg/tls X509_MAX_DEPTH = 8 (1 leaf + up to 7 intermediates below the anchor). */
#define MAX_VERIFY_DEPTH 7
#define MAX_SIG_ALG_DER_DEPTH 8u
/* Matches pkg/tls HS_MAX_IDLE = 32 (consecutive zero-data records or messages). */
#define MAX_IDLE_RECORDS 32u
#define MAX_CIPHER_LIST 4096u
#define MAX_CIPHER_NAME 64u

static const char TLS13_CIPHERSUITES[] =
    "TLS_AES_128_GCM_SHA256:TLS_AES_256_GCM_SHA384:TLS_CHACHA20_POLY1305_SHA256";
/* Only authenticated encryption with forward secrecy, unless the caller names other suites. */
static const char TLS12_CIPHERS[] =
    "ECDHE+AESGCM:ECDHE+CHACHA20:DHE+AESGCM:DHE+CHACHA20:!aNULL:!PSK:!SRP";
static const char TLS13_GROUPS[] = "X25519:P-256:P-384:P-521";
/* tls.SIG_SCHEMES and P-521, then tls.SIG_CERT_ONLY (RFC 8446 section 4.2.3): with TLS 1.3 OpenSSL takes
 * RSASSA-PKCS1-v1_5 for certificates only, with TLS 1.2 also for the key exchange. */
#define SIGALGS \
    "ecdsa_secp256r1_sha256:ecdsa_secp384r1_sha384:ecdsa_secp521r1_sha512:ed25519:" \
    "rsa_pss_rsae_sha256:rsa_pss_rsae_sha384:rsa_pss_rsae_sha512:" \
    "rsa_pss_pss_sha256:rsa_pss_pss_sha384:rsa_pss_pss_sha512:" \
    "rsa_pkcs1_sha256:rsa_pkcs1_sha384:rsa_pkcs1_sha512"

typedef struct {
    uint32_t kind;
    uint32_t code;
    uint32_t phase;
    uint32_t depth;
} raw_error;

typedef struct {
    uint64_t consumed;
    uint64_t tx_pending;
    uint64_t reserved;
    uint32_t verified_count;
    uint32_t chain_len;
    uint32_t version;
    uint32_t cipher_len;
} raw_step_out;

typedef struct {
    uint64_t consumed;
    uint64_t plain_len;
    uint64_t tx_pending;
    uint32_t has_pending;
    uint32_t peer_closed;
} raw_open_out;

_Static_assert(sizeof(void *) <= sizeof(uint64_t), "opaque handle fits in u64");
_Static_assert(sizeof(raw_error) == 16u, "raw_error ABI size");
_Static_assert(sizeof(raw_step_out) == 40u, "raw_step_out ABI size");
_Static_assert(offsetof(raw_step_out, version) == 32u, "raw_step_out version offset");
_Static_assert(sizeof(raw_open_out) == 32u, "raw_open_out ABI size");

typedef struct kafka_tls_ctx {
    OSSL_LIB_CTX *libctx;
    OSSL_PROVIDER *default_prov;
} kafka_tls_ctx;

typedef struct kafka_tls_conn {
    OSSL_LIB_CTX *libctx; /* borrowed from owning kafka_tls_ctx; outlives this connection */
    SSL_CTX *ssl_ctx;
    SSL *ssl;
    BIO *rbio; /* owned by ssl once SSL_set_bio runs */
    BIO *wbio; /* owned by ssl once SSL_set_bio runs */
    uint64_t rotate_after;
    uint64_t sealed; /* records since the write key was last changed */
    int verify_err;
    uint8_t cert_use;
    uint8_t verify_depth;
    uint8_t saw_cert_msg;
    uint8_t bad_cert_der;
    uint8_t bad_cert_depth;
    uint8_t rx_alert_seen;
    uint8_t rx_alert_code;
    uint8_t saw_app_data;
    uint8_t saw_rx_record;
    uint8_t rx_hs_msgs; /* saturated at MAX_IDLE_RECORDS + 1u */
    uint8_t idle;
    uint8_t peer_closed;
    uint8_t state;
} kafka_tls_conn;

static void leave_libctx(OSSL_LIB_CTX *libctx) {
    ERR_clear_error();
    if (libctx != NULL) OPENSSL_thread_stop_ex(libctx);
}

static void set_proto_err(raw_error *err, uint32_t rule, uint32_t phase) {
    if (err == NULL) return;
    err->kind = ERR_KIND_PROTOCOL;
    err->code = rule;
    err->phase = phase;
    err->depth = 0u;
}

static void set_cert_err(raw_error *err, uint32_t fault, uint32_t depth) {
    if (err == NULL) return;
    err->kind = ERR_KIND_CERT;
    err->code = fault;
    err->phase = PHASE_CERTIFICATE;
    err->depth = depth > 255u ? 255u : depth;
}

static void set_alert_err(raw_error *err, uint8_t code, uint32_t phase) {
    if (err == NULL) return;
    err->kind = ERR_KIND_ALERT;
    err->code = (uint32_t)code;
    err->phase = phase;
    err->depth = 0u;
}

static void clear_err(raw_error *err) {
    if (err != NULL) memset(err, 0, sizeof(*err));
}

static void ctx_destroy(kafka_tls_ctx *ctx) {
    if (ctx == NULL) return;
    /* Stop per-thread state (such as DRBGs) while the provider is still loaded, then again
     * right before freeing libctx in case unloading touched thread-local state. */
    leave_libctx(ctx->libctx);
    if (ctx->default_prov != NULL) (void)OSSL_PROVIDER_unload(ctx->default_prov);
    if (ctx->libctx != NULL) {
        leave_libctx(ctx->libctx);
        OSSL_LIB_CTX_free(ctx->libctx);
    }
    ERR_clear_error();
    OPENSSL_cleanse(ctx, sizeof(*ctx));
    free(ctx);
}

static void conn_destroy(kafka_tls_conn *c) {
    if (c == NULL) return;
    if (c->wbio != NULL) (void)BIO_reset(c->wbio);
    if (c->ssl != NULL) SSL_free(c->ssl);
    if (c->ssl_ctx != NULL) SSL_CTX_free(c->ssl_ctx);
    OPENSSL_cleanse(c, sizeof(*c));
    free(c);
}

static int fits_time_t(int64_t secs, time_t *out) {
    const int is_unsigned = ((time_t)-1 > (time_t)0);
    if (is_unsigned && secs < 0) return 0;
    if (sizeof(time_t) < sizeof(int64_t)) {
        if (sizeof(time_t) != 4u) return 0;
        if (is_unsigned) {
            if (secs > (int64_t)UINT32_MAX) return 0;
        } else if (secs < (int64_t)INT32_MIN || secs > (int64_t)INT32_MAX) {
            return 0;
        }
    }
    *out = (time_t)secs;
    return 1;
}

/* Universal tag forms in DER matching pkg/tls der_universal_ok (X.690 sections 8.1.2 and 10.2). */
static int der_universal_ok(uint8_t tag) {
    if ((tag & 0xc0u) != 0u) return 1;
    int constructed = (tag & 0x20u) != 0u;
    switch (tag & 0x1fu) {
        case 0u:
        case 15u:
            return 0; /* BER end-of-contents and reserved */
        case 8u:
        case 11u:
        case 16u:
        case 17u:
        case 29u:
            return constructed; /* EXTERNAL, EMBEDDED PDV, SEQUENCE, SET, CHARACTER STRING */
        default:
            return !constructed;
    }
}

/* Reads one strict DER TLV header matching pkg/tls DerReader.next (X.690 sections 8.1.2, 8.1.3,
 * and 10.1): single-octet valid tag, definite shortest-form length of at most 4 octets, and
 * in-bounds body. */
static int der_read_tlv(const uint8_t *buf, size_t end, size_t *at, uint8_t *tag_out,
                        size_t *body_start, size_t *body_end) {
    size_t pos = *at;
    if (pos > end || end - pos < 2u) return 0;
    uint8_t tag = buf[pos];
    if ((tag & 0x1fu) == 0x1fu || !der_universal_ok(tag)) return 0;
    uint8_t first = buf[pos + 1u];
    if (first == 0x80u || first == 0xffu) return 0;
    size_t count = 0u;
    size_t len = (size_t)first;
    if (first > 0x80u) {
        count = (size_t)(first & 0x7fu);
        if (count > 4u || end - (pos + 2u) < count || buf[pos + 2u] == 0x00u) return 0;
        len = 0u;
        for (size_t i = 0u; i < count; i++) {
            len = (len << 8) | (size_t)buf[pos + 2u + i];
        }
        if (len < 0x80u) return 0;
    }
    size_t start = pos + 2u + count;
    if (len > end - start) return 0;
    *tag_out = tag;
    *body_start = start;
    *body_end = start + len;
    *at = start + len;
    return 1;
}

static int der_expect_tlv(const uint8_t *buf, size_t end, size_t *at, uint8_t want_tag,
                          size_t *body_start, size_t *body_end) {
    size_t pos = *at;
    uint8_t tag = 0u;
    if (!der_read_tlv(buf, end, &pos, &tag, body_start, body_end) || tag != want_tag) return 0;
    *at = pos;
    return 1;
}

/* Checks primitive DER BIT STRING contents matching pkg/tls der_bits (X.690 sections 8.6, 11.2). */
static int der_check_bit_string(const uint8_t *body, size_t len) {
    if (len == 0u) return 0;
    uint8_t unused = body[0];
    if (unused > 7u) return 0;
    if (len == 1u) return unused == 0u;
    if (unused > 0u) {
        uint8_t mask = (uint8_t)((1u << unused) - 1u);
        if ((body[len - 1u] & mask) != 0u) return 0;
    }
    return 1;
}

/* Checks one framed TLV inside signatureAlgorithm parameters (at most MAX_SIG_ALG_DER_DEPTH nested
 * constructed levels, covering RSASSA-PSS parameters). */
static int der_check_param_tlv(const uint8_t *buf, uint8_t tag, size_t start, size_t end,
                               unsigned int depth) {
    size_t len = end - start;
    if ((tag & 0x20u) != 0u) {
        if (depth >= MAX_SIG_ALG_DER_DEPTH) return 0;
        size_t pos = start;
        while (pos < end) {
            uint8_t ctag = 0u;
            size_t cs = 0u;
            size_t ce = 0u;
            if (!der_read_tlv(buf, end, &pos, &ctag, &cs, &ce)) return 0;
            if (!der_check_param_tlv(buf, ctag, cs, ce, depth + 1u)) return 0;
        }
        return 1;
    }
    if (tag == 0x03u) return der_check_bit_string(buf + start, len);
    if (tag == 0x05u) return len == 0u;
    if (tag == 0x06u) return len >= 1u;
    return 1;
}

/* Checks RFC 5280 AlgorithmIdentifier ::= SEQUENCE { algorithm OID, parameters ANY OPTIONAL }. */
static int der_check_sig_alg(const uint8_t *buf, size_t start, size_t end) {
    size_t pos = start;
    size_t oid_s = 0u;
    size_t oid_e = 0u;
    if (!der_expect_tlv(buf, end, &pos, 0x06u, &oid_s, &oid_e) || oid_e == oid_s) return 0;
    if (pos == end) return 1;
    uint8_t ptag = 0u;
    size_t ps = 0u;
    size_t pe = 0u;
    if (!der_read_tlv(buf, end, &pos, &ptag, &ps, &pe) || pos != end) return 0;
    return der_check_param_tlv(buf, ptag, ps, pe, 0u);
}

/* Checks strict DER Certificate outer framing (SEQUENCE { SEQUENCE, SEQUENCE, BIT STRING }, no
 * trailing bytes, matching pkg/tls x509_tbs_span), signatureAlgorithm TLVs, and signatureValue
 * BIT STRING unused bits (non-empty with zero unused bits, matching pkg/tls x509_read). Does not
 * check full TBSCertificate DER; OpenSSL preserves raw TBSCertificate bytes in X509_CINF's cached
 * encoding while re-encoding the outer envelope in i2d_X509, keeping TrustStore.is_denied keys
 * consistent between wire bytes and i2d_X509 output. */
static int cert_has_strict_der_envelope(const uint8_t *der, size_t der_len) {
    if (der == NULL || der_len == 0u || (uint64_t)der_len > (uint64_t)UINT32_MAX) return 0;
    size_t top = 0u;
    size_t outer_pos = 0u;
    size_t outer_end = 0u;
    if (!der_expect_tlv(der, der_len, &top, 0x30u, &outer_pos, &outer_end) || top != der_len) {
        return 0;
    }
    size_t tbs_s = 0u;
    size_t tbs_e = 0u;
    size_t alg_s = 0u;
    size_t alg_e = 0u;
    size_t sig_s = 0u;
    size_t sig_e = 0u;
    if (!der_expect_tlv(der, outer_end, &outer_pos, 0x30u, &tbs_s, &tbs_e)) return 0;
    if (!der_expect_tlv(der, outer_end, &outer_pos, 0x30u, &alg_s, &alg_e)) return 0;
    if (!der_check_sig_alg(der, alg_s, alg_e)) return 0;
    if (!der_expect_tlv(der, outer_end, &outer_pos, 0x03u, &sig_s, &sig_e)) return 0;
    if (sig_e - sig_s < 2u || der[sig_s] != 0x00u) return 0;
    return outer_pos == outer_end;
}

static size_t read_be24(const uint8_t *p) {
    return ((size_t)p[0] << 16) | ((size_t)p[1] << 8) | (size_t)p[2];
}

/* Checks strict DER outer framing, signatureAlgorithm TLVs, and BIT STRING unused bits on every
 * entry of a reassembled Certificate handshake message (RFC 8446 section 4.4.2, or RFC 5246 section
 * 7.4.2, which has neither a context nor extensions). Returns 1 when well-formed and every entry passes, or 0 with *bad_idx set to the first failing entry index
 * (clamped to 255). */
static int check_cert_msg(const uint8_t *msg, size_t len, int is_tls13, uint8_t *bad_idx) {
    *bad_idx = 0u;
    if (msg == NULL || len < 4u || msg[0] != SSL3_MT_CERTIFICATE) return 0;
    if (read_be24(msg + 1u) != len - 4u) return 0;
    size_t pos = 4u;
    if (is_tls13) {
        if (len - pos < 1u) return 0;
        size_t ctx_len = (size_t)msg[pos++];
        if (ctx_len > len - pos) return 0;
        pos += ctx_len;
    }
    if (len - pos < 3u) return 0;
    size_t list_len = read_be24(msg + pos);
    pos += 3u;
    if (list_len != len - pos || list_len == 0u) return 0;
    uint8_t idx = 0u;
    while (pos < len) {
        *bad_idx = idx;
        if (len - pos < 3u) return 0;
        size_t cert_len = read_be24(msg + pos);
        pos += 3u;
        if (cert_len == 0u || cert_len > len - pos) return 0;
        if (!cert_has_strict_der_envelope(msg + pos, cert_len)) return 0;
        pos += cert_len;
        if (is_tls13) {
            if (len - pos < 2u) return 0;
            size_t ext_len = ((size_t)msg[pos] << 8) | (size_t)msg[pos + 1u];
            pos += 2u;
            if (ext_len > len - pos) return 0;
            pos += ext_len;
        }
        if (idx < 255u) idx++;
    }
    *bad_idx = 0u;
    return 1;
}

/* Returns X509_V_OK iff cert has valid extensions and basicConstraints CA:TRUE. */
static int check_issuer_ca(X509 *cert) {
    if (cert == NULL) return X509_V_ERR_INVALID_CA;
    int is_ca = X509_check_ca(cert);
    uint32_t ex_flags = X509_get_extension_flags(cert);
    if ((ex_flags & EXFLAG_INVALID) != 0u) return X509_V_ERR_INVALID_EXTENSION;
    if (is_ca != 1 || (ex_flags & EXFLAG_CA) == 0u) return X509_V_ERR_INVALID_CA;
    return X509_V_OK;
}

/* Requires strict DER peer Certificate framing and basicConstraints CA:TRUE on issuers
 * (depth >= 1), recording failure code and depth. Never turns failed preverify_ok into success. */
static int verify_record_cb(int preverify_ok, X509_STORE_CTX *xctx) {
    if (xctx == NULL) return 0;
    int idx = SSL_get_ex_data_X509_STORE_CTX_idx();
    SSL *ssl = (idx >= 0) ? (SSL *)X509_STORE_CTX_get_ex_data(xctx, idx) : NULL;
    kafka_tls_conn *c = (ssl != NULL) ? (kafka_tls_conn *)SSL_get_app_data(ssl) : NULL;
    if (c == NULL) return 0;
    if (!c->saw_cert_msg || c->bad_cert_der) {
        X509_STORE_CTX_set_error(xctx, X509_V_ERR_INVALID_EXTENSION);
        X509_STORE_CTX_set_error_depth(xctx, (int)c->bad_cert_depth);
        c->verify_err = X509_V_ERR_INVALID_EXTENSION;
        c->verify_depth = c->bad_cert_depth;
        return 0;
    }
    int depth = X509_STORE_CTX_get_error_depth(xctx);
    if (preverify_ok && depth >= 1) {
        int verr = check_issuer_ca(X509_STORE_CTX_get_current_cert(xctx));
        if (verr != X509_V_OK) {
            X509_STORE_CTX_set_error(xctx, verr);
            preverify_ok = 0;
        }
    }
    if (!preverify_ok) {
        c->verify_err = X509_STORE_CTX_get_error(xctx);
        c->verify_depth = (depth < 0) ? 0u : (depth > 255 ? 255u : (uint8_t)depth);
    }
    return preverify_ok;
}

static void info_alert_cb(const SSL *ssl, int where, int ret) {
    if ((where & SSL_CB_READ_ALERT) != SSL_CB_READ_ALERT || ssl == NULL) return;
    kafka_tls_conn *c = (kafka_tls_conn *)SSL_get_app_data(ssl);
    if (c == NULL) return;
    int level = (ret >> 8) & 0xff;
    int desc = ret & 0xff;
    if (level == SSL3_AL_FATAL ||
        (desc != SSL_AD_CLOSE_NOTIFY && desc != SSL_AD_USER_CANCELLED)) {
        c->rx_alert_seen = 1u;
        c->rx_alert_code = (uint8_t)desc;
    }
}

/* Checks outer framing, signatureAlgorithm TLVs, and BIT STRING unused bits on reassembled inbound
 * handshake Certificate messages, and observes inbound post-handshake TLS 1.3 records (marking
 * application-data records so empty ones report STATUS_DATA) and complete handshake messages. */
static void msg_record_cb(int write_p, int version, int content_type,
                          const void *buf, size_t len, SSL *ssl, void *arg) {
    (void)version;
    (void)arg;
    if (write_p != 0 || buf == NULL || ssl == NULL || len == 0u) return;
    kafka_tls_conn *c = (kafka_tls_conn *)SSL_get_app_data(ssl);
    if (c == NULL) return;
    const uint8_t *bytes = (const uint8_t *)buf;
    if (c->state == STATE_HANDSHAKING) {
        if (content_type == SSL3_RT_HANDSHAKE && bytes[0] == SSL3_MT_CERTIFICATE) {
            c->saw_cert_msg = 1u;
            if (c->bad_cert_der) return;
            uint8_t bad_idx = 0u;
            if (!check_cert_msg(bytes, len, SSL_version(ssl) == TLS1_3_VERSION, &bad_idx)) {
                c->bad_cert_der = 1u;
                c->bad_cert_depth = bad_idx;
            }
        }
        return;
    }
    if (c->state != STATE_ESTABLISHED) return;
    if (content_type == SSL3_RT_INNER_CONTENT_TYPE && len == 1u) {
        c->saw_rx_record = 1u;
        if (bytes[0] == SSL3_RT_APPLICATION_DATA) c->saw_app_data = 1u;
    } else if (content_type == SSL3_RT_HANDSHAKE) {
        if (c->rx_hs_msgs <= MAX_IDLE_RECORDS) c->rx_hs_msgs++;
    }
}

static int is_accepted(const STACK_OF(X509_NAME) *authorities, const X509 *cert) {
    const X509_NAME *issuer = X509_get_issuer_name(cert);
    for (int i = 0; i < sk_X509_NAME_num(authorities); i++) {
        if (X509_NAME_cmp(sk_X509_NAME_value(authorities, i), issuer) == 0) return 1;
    }
    return 0;
}

/* The server asks for a certificate. As in Java, the client presents its own only when the server
 * names an authority that signed one of its chain, or names none at all. */
static int client_cert_cb(SSL *ssl, void *arg) {
    kafka_tls_conn *c = (kafka_tls_conn *)arg;
    const X509 *own = SSL_get_certificate(ssl);
    if (own == NULL) {
        c->cert_use = CERT_USE_NONE;
        return 1;
    }
    const STACK_OF(X509_NAME) *authorities = SSL_get0_peer_CA_list(ssl);
    int accepted = authorities == NULL || sk_X509_NAME_num(authorities) <= 0 || is_accepted(authorities, own);
    STACK_OF(X509) *above = NULL;
    if (!accepted && SSL_get0_chain_certs(ssl, &above) == 1 && above != NULL) {
        for (int i = 0; !accepted && i < sk_X509_num(above); i++) accepted = is_accepted(authorities, sk_X509_value(above, i));
    }
    if (!accepted) SSL_certs_clear(ssl);
    c->cert_use = accepted ? CERT_USE_SENT : CERT_USE_WITHHELD;
    return 1;
}

static int charge_idle(kafka_tls_conn *c, uint32_t count, raw_error *err) {
    if (count > MAX_IDLE_RECORDS || (uint32_t)c->idle > MAX_IDLE_RECORDS - count) {
        (void)BIO_reset(c->wbio);
        c->state = STATE_FAILED;
        set_proto_err(err, RULE_UNEXPECTED_MESSAGE, PHASE_CONNECTED);
        return 0;
    }
    c->idle = (uint8_t)((uint32_t)c->idle + count);
    return 1;
}

static uint32_t current_phase(const kafka_tls_conn *c, uint32_t fallback) {
    if (c->state == STATE_ESTABLISHED) return PHASE_CONNECTED;
    switch (SSL_get_state(c->ssl)) {
        case TLS_ST_BEFORE:
        case TLS_ST_CW_CLNT_HELLO:
            return PHASE_CLIENT_HELLO;
        case TLS_ST_CR_SRVR_HELLO:
        case TLS_ST_CR_CHANGE:
        case TLS_ST_CW_CHANGE:
            return PHASE_SERVER_HELLO;
        case TLS_ST_CR_ENCRYPTED_EXTENSIONS:
            return PHASE_ENCRYPTED_EXTENSIONS;
        case TLS_ST_CR_CERT_REQ:
        case TLS_ST_CR_CERT:
        case TLS_ST_CR_CERT_STATUS:
            return PHASE_CERTIFICATE;
        case TLS_ST_CR_KEY_EXCH:
        case TLS_ST_CR_SRVR_DONE:
        case TLS_ST_CR_CERT_VRFY:
            return PHASE_CERTIFICATE_VERIFY;
        case TLS_ST_CR_FINISHED:
        case TLS_ST_CW_CERT:
        case TLS_ST_CW_KEY_EXCH:
        case TLS_ST_CW_CERT_VRFY:
        case TLS_ST_CW_FINISHED:
            return PHASE_FINISHED;
        case TLS_ST_OK:
        case TLS_ST_CR_SESSION_TICKET:
        case TLS_ST_CR_KEY_UPDATE:
        case TLS_ST_CW_KEY_UPDATE:
            return PHASE_CONNECTED;
        default:
            return fallback;
    }
}

static void map_verify_error(long vr, uint32_t depth, raw_error *err) {
    switch (vr) {
        case X509_V_ERR_CERT_NOT_YET_VALID:
            set_cert_err(err, CERT_NOT_YET_VALID, depth); return;
        case X509_V_ERR_CERT_HAS_EXPIRED:
            set_cert_err(err, CERT_EXPIRED, depth); return;
        case X509_V_ERR_HOSTNAME_MISMATCH:
        case X509_V_ERR_IP_ADDRESS_MISMATCH:
            set_cert_err(err, CERT_NAME_MISMATCH, depth); return;
        case X509_V_ERR_UNABLE_TO_GET_ISSUER_CERT:
        case X509_V_ERR_UNABLE_TO_GET_ISSUER_CERT_LOCALLY:
        case X509_V_ERR_UNABLE_TO_VERIFY_LEAF_SIGNATURE:
        case X509_V_ERR_DEPTH_ZERO_SELF_SIGNED_CERT:
        case X509_V_ERR_SELF_SIGNED_CERT_IN_CHAIN:
        case X509_V_ERR_CERT_UNTRUSTED:
        case X509_V_ERR_CERT_REJECTED:
        case X509_V_ERR_CERT_REVOKED:
        case X509_V_ERR_SUBJECT_ISSUER_MISMATCH:
        case X509_V_ERR_AKID_SKID_MISMATCH:
        case X509_V_ERR_AKID_ISSUER_SERIAL_MISMATCH:
        case X509_V_ERR_NO_ISSUER_PUBLIC_KEY:
            set_cert_err(err, CERT_UNKNOWN_ISSUER, depth); return;
        case X509_V_ERR_CERT_SIGNATURE_FAILURE:
        case X509_V_ERR_UNABLE_TO_DECRYPT_CERT_SIGNATURE:
            set_cert_err(err, CERT_BAD_SIGNATURE, depth); return;
        case X509_V_ERR_UNSUPPORTED_SIGNATURE_ALGORITHM:
        case X509_V_ERR_SIGNATURE_ALGORITHM_MISMATCH:
        case X509_V_ERR_SIGNATURE_ALGORITHM_INCONSISTENCY:
        case X509_V_ERR_CA_MD_TOO_WEAK:
            set_cert_err(err, CERT_UNSUPPORTED_SIGNATURE, depth); return;
        case X509_V_ERR_UNABLE_TO_DECODE_ISSUER_PUBLIC_KEY:
        case X509_V_ERR_EE_KEY_TOO_SMALL:
        case X509_V_ERR_CA_KEY_TOO_SMALL:
        case X509_V_ERR_EC_KEY_EXPLICIT_PARAMS:
            set_cert_err(err, CERT_UNSUPPORTED_KEY, depth); return;
        case X509_V_ERR_INVALID_CA:
        case X509_V_ERR_PATHLEN_INVALID_FOR_NON_CA:
        case X509_V_ERR_CA_BCONS_NOT_CRITICAL:
            set_cert_err(err, CERT_NOT_CA, depth); return;
        case X509_V_ERR_INVALID_NON_CA:
            set_cert_err(err, CERT_CA_AS_LEAF, depth); return;
        case X509_V_ERR_PATH_LENGTH_EXCEEDED:
        case X509_V_ERR_PROXY_PATH_LENGTH_EXCEEDED:
            set_cert_err(err, CERT_PATH_LEN_EXCEEDED, depth); return;
        case X509_V_ERR_CERT_CHAIN_TOO_LONG:
            set_cert_err(err, CERT_CHAIN_TOO_DEEP, depth); return;
        case X509_V_ERR_KEYUSAGE_NO_CERTSIGN:
        case X509_V_ERR_KEYUSAGE_NO_DIGITAL_SIGNATURE:
        case X509_V_ERR_PATHLEN_WITHOUT_KU_KEY_CERT_SIGN:
        case X509_V_ERR_KU_KEY_CERT_SIGN_INVALID_FOR_NON_CA:
        case X509_V_ERR_CA_CERT_MISSING_KEY_USAGE:
            set_cert_err(err, CERT_KEY_USAGE, depth); return;
        case X509_V_ERR_INVALID_PURPOSE:
            set_cert_err(err, CERT_EXTENDED_KEY_USAGE, depth); return;
        case X509_V_ERR_UNHANDLED_CRITICAL_EXTENSION:
            set_cert_err(err, CERT_UNKNOWN_CRITICAL_EXT, depth); return;
        case X509_V_ERR_PERMITTED_VIOLATION:
        case X509_V_ERR_EXCLUDED_VIOLATION:
        case X509_V_ERR_SUBTREE_MINMAX:
        case X509_V_ERR_UNSUPPORTED_CONSTRAINT_TYPE:
        case X509_V_ERR_UNSUPPORTED_CONSTRAINT_SYNTAX:
        case X509_V_ERR_UNSUPPORTED_NAME_SYNTAX:
            set_cert_err(err, CERT_NAME_CONSTRAINTS, depth); return;
        case X509_V_ERR_EXTENSIONS_REQUIRE_VERSION_3:
            set_cert_err(err, CERT_NOT_VERSION3, depth); return;
        case X509_V_ERR_OUT_OF_MEM:
        case X509_V_ERR_INVALID_CALL:
        case X509_V_ERR_STORE_LOOKUP:
            set_proto_err(err, RULE_INTERNAL_ERROR, PHASE_CERTIFICATE); return;
        case X509_V_ERR_INVALID_EXTENSION:
        default:
            set_cert_err(err, CERT_BAD_ENCODING, depth); return;
    }
}

static uint32_t map_ssl_reason(int reason, uint32_t phase) {
    switch (reason) {
        case SSL_R_DECRYPTION_FAILED:
        case SSL_R_DECRYPTION_FAILED_OR_BAD_RECORD_MAC:
            return RULE_BAD_RECORD_MAC;
        case SSL_R_PACKET_LENGTH_TOO_LONG:
        case SSL_R_ENCRYPTED_LENGTH_TOO_LONG:
        case SSL_R_DATA_LENGTH_TOO_LONG:
            return RULE_RECORD_OVERFLOW;
        case SSL_R_BAD_RECORD_TYPE:
        case SSL_R_RECORD_LENGTH_MISMATCH:
        case SSL_R_UNEXPECTED_RECORD:
            return RULE_BAD_RECORD;
        case SSL_R_BAD_CHANGE_CIPHER_SPEC:
        case SSL_R_UNEXPECTED_CCS_MESSAGE:
            return RULE_BAD_CHANGE_CIPHER_SPEC;
        case SSL_R_UNEXPECTED_MESSAGE:
        case SSL_R_TOO_MANY_KEY_UPDATES:
        case SSL_R_TOO_MANY_WARN_ALERTS:
        case SSL_R_RECORD_TOO_SMALL:
            return RULE_UNEXPECTED_MESSAGE;
        case SSL_R_BAD_PACKET:
        case SSL_R_BAD_PACKET_LENGTH:
        case SSL_R_BAD_LENGTH:
        case SSL_R_LENGTH_MISMATCH:
        case SSL_R_BAD_DIGEST_LENGTH:
            return RULE_DECODE;
        case SSL_R_UNSUPPORTED_PROTOCOL:
        case SSL_R_VERSION_TOO_LOW:
        case SSL_R_VERSION_TOO_HIGH:
        case SSL_R_WRONG_VERSION_NUMBER:
        case SSL_R_NO_PROTOCOLS_AVAILABLE:
        case SSL_R_INAPPROPRIATE_FALLBACK:
            return RULE_VERSION_DOWNGRADE;
        case SSL_R_UNSOLICITED_EXTENSION:
            return RULE_UNSUPPORTED_EXTENSION;
        case SSL_R_MISSING_SIGALGS_EXTENSION:
        case SSL_R_MISSING_SUPPORTED_GROUPS_EXTENSION:
            return RULE_MISSING_EXTENSION;
        case SSL_R_NO_APPLICATION_PROTOCOL:
            return RULE_NO_APPLICATION_PROTOCOL;
        case SSL_R_NO_SHARED_CIPHER:
        case SSL_R_NO_CIPHERS_AVAILABLE:
            return RULE_NO_COMMON_SUITE;
        case SSL_R_NO_SHARED_SIGNATURE_ALGORITHMS:
        case SSL_R_NO_SUITABLE_SIGNATURE_ALGORITHM:
            return RULE_NO_COMMON_SIGNATURE;
        case SSL_R_NO_SHARED_GROUPS:
        case SSL_R_NO_SUITABLE_KEY_SHARE:
            return RULE_NO_COMMON_GROUP;
        case SSL_R_BAD_KEY_SHARE:
            return RULE_BAD_KEY_SHARE;
        case SSL_R_WRONG_SIGNATURE_TYPE:
            return RULE_BAD_SIGNATURE_SCHEME;
        case SSL_R_BAD_SIGNATURE:
            return RULE_BAD_CERTIFICATE_VERIFY;
        case SSL_R_DIGEST_CHECK_FAILED:
            return RULE_BAD_FINISHED;
        case SSL_R_EXCESSIVE_MESSAGE_SIZE:
            return (phase == PHASE_CERTIFICATE) ? RULE_CHAIN_TOO_LARGE : RULE_DECODE;
        case SSL_R_BAD_EXTENSION:
        case SSL_R_INVALID_ALERT:
            return RULE_ILLEGAL_PARAMETER;
        case SSL_R_RENEGOTIATE_EXT_TOO_LONG:
        case SSL_R_RENEGOTIATION_ENCODING_ERR:
        case SSL_R_RENEGOTIATION_MISMATCH:
        case SSL_R_UNSAFE_LEGACY_RENEGOTIATION_DISABLED:
        case SSL_R_NO_RENEGOTIATION:
        case SSL_R_POST_HANDSHAKE_AUTH_ENCODING_ERR:
            return RULE_RENEGOTIATION;
        default:
            return RULE_INTERNAL_ERROR;
    }
}

static void capture_ssl_error(const kafka_tls_conn *c, int ssl_err,
                              uint32_t fallback, raw_error *err) {
    uint32_t phase = current_phase(c, fallback);
    int ssl_reason = 0;
    unsigned long code = 0;
    while ((code = ERR_get_error()) != 0u) {
        if (ERR_GET_LIB(code) == ERR_LIB_SSL) {
            int r = ERR_GET_REASON(code);
            if (r == SSL_R_CERTIFICATE_VERIFY_FAILED ||
                (ssl_reason == 0 && r != SSL_R_MISSING_FATAL)) {
                ssl_reason = r;
            }
        }
    }
    if (c->rx_alert_seen) {
        set_alert_err(err, c->rx_alert_code, phase);
        return;
    }
    if (ssl_err == SSL_ERROR_ZERO_RETURN) {
        if ((SSL_get_shutdown(c->ssl) & SSL_RECEIVED_SHUTDOWN) != 0) {
            set_alert_err(err, (uint8_t)SSL_AD_CLOSE_NOTIFY, phase);
        } else if (err != NULL) {
            err->kind = ERR_KIND_TRUNCATED;
            err->code = 0u;
            err->phase = phase;
            err->depth = 0u;
        }
        return;
    }
    long vr = SSL_get_verify_result(c->ssl);
    if (c->state != STATE_ESTABLISHED && vr != X509_V_OK &&
        (ssl_reason == SSL_R_CERTIFICATE_VERIFY_FAILED || c->verify_err != X509_V_OK)) {
        uint32_t depth = (c->verify_err == vr) ? (uint32_t)c->verify_depth : 0u;
        map_verify_error(vr, depth, err);
        return;
    }
    if (ssl_reason >= SSL_AD_REASON_OFFSET && ssl_reason <= SSL_AD_REASON_OFFSET + 255) {
        set_alert_err(err, (uint8_t)(ssl_reason - SSL_AD_REASON_OFFSET), phase);
        return;
    }
    set_proto_err(err, map_ssl_reason(ssl_reason, phase), phase);
}

static int extract_peer_info(kafka_tls_conn *c, uint8_t *cipher_out, size_t cipher_cap,
                             raw_step_out *out, raw_error *err) {
    int version = SSL_version(c->ssl);
    if (version != TLS1_3_VERSION && version != TLS1_2_VERSION) {
        set_proto_err(err, RULE_VERSION_DOWNGRADE, PHASE_SERVER_HELLO);
        return 0;
    }
    if (!c->saw_cert_msg || c->bad_cert_der) {
        set_cert_err(err, CERT_BAD_ENCODING, (uint32_t)c->bad_cert_depth);
        return 0;
    }
    long vr = SSL_get_verify_result(c->ssl);
    if (vr != X509_V_OK) {
        map_verify_error(vr, (uint32_t)c->verify_depth, err);
        return 0;
    }
    STACK_OF(X509) *chain = SSL_get0_verified_chain(c->ssl);
    int count = (chain != NULL) ? sk_X509_num(chain) : 0;
    if (count <= 0) {
        set_cert_err(err, CERT_UNKNOWN_ISSUER, 0u);
        return 0;
    }
    /* pkg/tls PeerInfo.chain_len excludes the signing anchor; a pinned leaf has length 1. */
    int chain_len = (count == 1) ? 1 : (count - 1);
    if (chain_len > 255 || count > 256) {
        set_cert_err(err, CERT_CHAIN_TOO_DEEP, 255u);
        return 0;
    }
    X509 *leaf = sk_X509_value(chain, 0);
    if (leaf == NULL) {
        set_cert_err(err, CERT_UNKNOWN_ISSUER, 0u);
        return 0;
    }
    /* Match pkg/tls: reject any CA certificate as the leaf, including a pinned anchor.
     * X509_check_ca returns 0 for CA:TRUE when keyUsage omits keyCertSign, so also check
     * EXFLAG_CA (and EXFLAG_INVALID) via X509_get_extension_flags. */
    int is_ca = X509_check_ca(leaf);
    uint32_t ex_flags = X509_get_extension_flags(leaf);
    if ((ex_flags & EXFLAG_INVALID) != 0u) {
        set_cert_err(err, CERT_BAD_ENCODING, 0u);
        return 0;
    }
    if (is_ca != 0 || (ex_flags & EXFLAG_CA) != 0u) {
        set_cert_err(err, CERT_CA_AS_LEAF, 0u);
        return 0;
    }
    const SSL_CIPHER *cipher = SSL_get_current_cipher(c->ssl);
    const char *cipher_name = (cipher != NULL) ? SSL_CIPHER_standard_name(cipher) : NULL;
    size_t cipher_len = (cipher_name != NULL) ? strlen(cipher_name) : 0u;
    if (cipher_len == 0u || cipher_out == NULL || cipher_len > cipher_cap) {
        set_proto_err(err, RULE_INTERNAL_ERROR, PHASE_SERVER_HELLO);
        return 0;
    }
    memcpy(cipher_out, cipher_name, cipher_len);
    out->verified_count = (uint32_t)count;
    out->chain_len = (uint32_t)chain_len;
    out->version = (uint32_t)version;
    out->cipher_len = (uint32_t)cipher_len;
    return 1;
}

static int ssl_write_all(kafka_tls_conn *c, const uint8_t *data, size_t len, raw_error *err) {
    size_t off = 0u;
    while (off < len) {
        size_t chunk = len - off;
        if (chunk > MAX_WRITE_CHUNK) chunk = MAX_WRITE_CHUNK;
        size_t written = 0u;
        ERR_clear_error();
        uint64_t records = (uint64_t)((chunk + MAX_PLAIN_RECORD - 1u) / MAX_PLAIN_RECORD);
        if (SSL_version(c->ssl) == TLS1_3_VERSION && c->sealed > 0u && c->sealed + records > c->rotate_after) {
            if (SSL_key_update(c->ssl, SSL_KEY_UPDATE_NOT_REQUESTED) != 1) {
                capture_ssl_error(c, SSL_ERROR_SSL, PHASE_CONNECTED, err);
                c->state = STATE_FAILED;
                return 0;
            }
            c->sealed = 0u;
        }
        c->sealed += records;
        int wr = SSL_write_ex(c->ssl, data + off, chunk, &written);
        if (wr != 1 || written != chunk) {
            int se = SSL_get_error(c->ssl, wr);
            capture_ssl_error(c, se, PHASE_CONNECTED, err);
            c->state = STATE_FAILED;
            return 0;
        }
        off += written;
    }
    return 1;
}

static kafka_tls_ctx *ctx_new(void) {
    if (OPENSSL_init_crypto(OPENSSL_INIT_NO_LOAD_CONFIG, NULL) != 1) {
        ERR_clear_error();
        return NULL;
    }
    ERR_clear_error();
    kafka_tls_ctx *ctx = calloc(1u, sizeof(*ctx));
    if (ctx == NULL) {
        ERR_clear_error();
        return NULL;
    }
    ctx->libctx = OSSL_LIB_CTX_new();
    if (ctx->libctx == NULL) {
        ctx_destroy(ctx);
        return NULL;
    }
    ctx->default_prov = OSSL_PROVIDER_load(ctx->libctx, "default");
    if (ctx->default_prov == NULL) {
        ctx_destroy(ctx);
        return NULL;
    }
    leave_libctx(ctx->libctx);
    return ctx;
}

static CRYPTO_ONCE ctx_once = CRYPTO_ONCE_STATIC_INIT;
static kafka_tls_ctx *ctx_of_process;

static void make_ctx(void) {
    ctx_of_process = ctx_new();
}

/* One for the process, made on first use and never freed: connections of any thread borrow it. */
kafka_tls_ctx *kafka_tls_ctx_shared(void) {
    if (CRYPTO_THREAD_run_once(&ctx_once, make_ctx) != 1) return NULL;
    return ctx_of_process;
}

static int configure_server_name(SSL *ssl, X509_VERIFY_PARAM *param,
                                 uint32_t name_kind, const uint8_t *name, size_t name_len,
                                 int check_name) {
    if (name == NULL) return 0;
    X509_VERIFY_PARAM_set_hostflags(
        param, X509_CHECK_FLAG_NEVER_CHECK_SUBJECT | X509_CHECK_FLAG_NO_PARTIAL_WILDCARDS);
    if (name_kind == NAME_KIND_DNS) {
        if (name_len == 0u || name_len > MAX_DNS_LEN) return 0;
        char host[MAX_DNS_LEN + 1u];
        memcpy(host, name, name_len);
        host[name_len] = '\0';
        int ok = (SSL_set_tlsext_host_name(ssl, host) == 1 &&
                  (!check_name || X509_VERIFY_PARAM_set1_host(param, host, name_len) == 1));
        OPENSSL_cleanse(host, name_len + 1u);
        return ok;
    }
    /* RFC 6066: never send SNI for IP literals. */
    if (name_kind == NAME_KIND_IP4 && name_len == 4u) {
        return !check_name || X509_VERIFY_PARAM_set1_ip(param, name, 4u) == 1;
    }
    if (name_kind == NAME_KIND_IP6 && name_len == 16u) {
        return !check_name || X509_VERIFY_PARAM_set1_ip(param, name, 16u) == 1;
    }
    return 0;
}

static void set_cipher_err(raw_error *err, uint32_t index) {
    if (err == NULL) return;
    err->kind = ERR_KIND_CIPHER;
    err->code = index;
    err->phase = PHASE_CLIENT_HELLO;
    err->depth = 0u;
}

static int append_name(char *list, const char *name) {
    size_t have = strlen(list);
    size_t more = strlen(name);
    if (have + more + 2u > MAX_CIPHER_LIST) return 0;
    if (have > 0u) list[have++] = ':';
    memcpy(list + have, name, more + 1u);
    return 1;
}

static int offers(SSL_CTX *ssl_ctx, const char *standard_name) {
    int found = 0;
    SSL *probe = SSL_new(ssl_ctx);
    STACK_OF(SSL_CIPHER) *all = (probe != NULL) ? SSL_get1_supported_ciphers(probe) : NULL;
    for (int i = 0; !found && i < sk_SSL_CIPHER_num(all); i++) {
        const char *name = SSL_CIPHER_standard_name(sk_SSL_CIPHER_value(all, i));
        found = name != NULL && strcmp(name, standard_name) == 0;
    }
    sk_SSL_CIPHER_free(all);
    SSL_free(probe);
    return found;
}

/* Sets the versions and the suites. `names` has the names of the IANA with a comma after each, as
 * Java has them; none: the suites of this package. A version without any named suite is not
 * offered, as in Java. */
static int configure_versions(SSL_CTX *ssl_ctx, uint32_t speaks, const uint8_t *names,
                              size_t names_len, raw_error *err) {
    char old_list[MAX_CIPHER_LIST] = "";
    char new_list[MAX_CIPHER_LIST] = "";
    uint32_t index = 0u;
    for (size_t at = 0u; at < names_len; index++) {
        size_t end = at;
        while (end < names_len && names[end] != ',') end++;
        char name[MAX_CIPHER_NAME + 1u];
        if (end == at || end - at > MAX_CIPHER_NAME) { set_cipher_err(err, index); return 0; }
        memcpy(name, names + at, end - at);
        name[end - at] = '\0';
        at = end + 1u;
        int is_new = strcmp(name, "TLS_AES_128_GCM_SHA256") == 0 ||
                     strcmp(name, "TLS_AES_256_GCM_SHA384") == 0 ||
                     strcmp(name, "TLS_CHACHA20_POLY1305_SHA256") == 0;
        const char *own_name = is_new ? name : OPENSSL_cipher_name(name);
        if (own_name == NULL || strcmp(own_name, "(NONE)") == 0 ||
            (!is_new && strncmp(own_name, "TLS_", 4u) == 0) ||
            !append_name(is_new ? new_list : old_list, own_name)) {
            set_cipher_err(err, index);
            return 0;
        }
    }
    if (names_len > 0u) {
        if (old_list[0] == '\0') speaks &= ~(uint32_t)SPEAKS_TLS12;
        if (new_list[0] == '\0') speaks &= ~(uint32_t)SPEAKS_TLS13;
    }
    if ((speaks & (SPEAKS_TLS12 | SPEAKS_TLS13)) == 0u) {
        set_proto_err(err, RULE_NO_COMMON_SUITE, PHASE_CLIENT_HELLO);
        return 0;
    }
    int lowest = (speaks & SPEAKS_TLS12) != 0u ? TLS1_2_VERSION : TLS1_3_VERSION;
    int highest = (speaks & SPEAKS_TLS13) != 0u ? TLS1_3_VERSION : TLS1_2_VERSION;
    if (SSL_CTX_set_min_proto_version(ssl_ctx, lowest) != 1 ||
        SSL_CTX_set_max_proto_version(ssl_ctx, highest) != 1 ||
        SSL_CTX_set_ciphersuites(ssl_ctx, new_list[0] != '\0' ? new_list : TLS13_CIPHERSUITES) != 1) {
        return 0;
    }
    if (SSL_CTX_set_cipher_list(ssl_ctx, old_list[0] != '\0' ? old_list : TLS12_CIPHERS) != 1) {
        if (old_list[0] != '\0') set_cipher_err(err, 0u);
        return 0;
    }
    /* OpenSSL leaves out in silence what its security level does not allow. */
    index = 0u;
    for (size_t at = 0u; at < names_len; index++) {
        size_t end = at;
        while (end < names_len && names[end] != ',') end++;
        char name[MAX_CIPHER_NAME + 1u];
        memcpy(name, names + at, end - at);
        name[end - at] = '\0';
        at = end + 1u;
        int is_new = strstr(name, "_WITH_") == NULL;
        if ((speaks & (is_new ? SPEAKS_TLS13 : SPEAKS_TLS12)) == 0u) continue;
        if (!offers(ssl_ctx, name)) { set_cipher_err(err, index); return 0; }
    }
    return 1;
}

kafka_tls_conn *kafka_tls_conn_new(kafka_tls_ctx *ctx,
                                   uint32_t name_kind, const uint8_t *name, size_t name_len,
                                   uint32_t check_name, uint32_t speaks,
                                   const uint8_t *ciphers, size_t ciphers_len,
                                   uint64_t rotate_after,
                                   int64_t now_secs, raw_error *err) {
    clear_err(err);
    if (ctx == NULL || ctx->libctx == NULL) {
        set_proto_err(err, RULE_INTERNAL_ERROR, PHASE_CLIENT_HELLO);
        return NULL;
    }
    time_t check_time = 0;
    if (name == NULL || (ciphers_len > 0u && ciphers == NULL) || rotate_after == 0u ||
        !fits_time_t(now_secs, &check_time)) {
        set_proto_err(err, RULE_ILLEGAL_PARAMETER, PHASE_CLIENT_HELLO);
        return NULL;
    }

    OSSL_LIB_CTX *libctx = ctx->libctx;
    ERR_clear_error();
    uint32_t fail_rule = RULE_INTERNAL_ERROR;
    kafka_tls_conn *c = calloc(1u, sizeof(*c));
    if (c == NULL) goto fail;
    c->libctx = libctx;
    c->verify_err = X509_V_OK;
    c->state = STATE_INIT;

    c->rotate_after = rotate_after;

    c->ssl_ctx = SSL_CTX_new_ex(libctx, NULL, TLS_client_method());
    if (c->ssl_ctx == NULL) goto fail;
    if (SSL_CTX_get_security_level(c->ssl_ctx) < 2) {
        SSL_CTX_set_security_level(c->ssl_ctx, 2);
    }
    if (!configure_versions(c->ssl_ctx, speaks, ciphers, ciphers_len, err) ||
        SSL_CTX_set1_groups_list(c->ssl_ctx, TLS13_GROUPS) != 1 ||
        SSL_CTX_set1_sigalgs_list(c->ssl_ctx, SIGALGS) != 1) {
        goto fail;
    }
    (void)SSL_CTX_set_options(c->ssl_ctx, SSL_OP_NO_RENEGOTIATION | SSL_OP_NO_COMPRESSION);
    /* Java presents the chain of the key store and nothing else. */
    (void)SSL_CTX_set_mode(c->ssl_ctx, SSL_MODE_NO_AUTO_CHAIN);
    /* No session caching or resumption; TLS 1.3 NewSessionTicket records are discarded. */
    (void)SSL_CTX_set_session_cache_mode(c->ssl_ctx, SSL_SESS_CACHE_OFF);
    (void)SSL_CTX_set_options(c->ssl_ctx, SSL_OP_NO_TICKET);
#ifdef SSL_OP_NO_RX_CERTIFICATE_COMPRESSION
    /* Keep inbound server certificates uncompressed (RFC 8879) so msg_record_cb sees type 11. */
    (void)SSL_CTX_set_options(c->ssl_ctx, SSL_OP_NO_RX_CERTIFICATE_COMPRESSION);
#endif
    (void)SSL_CTX_clear_mode(c->ssl_ctx, SSL_MODE_ENABLE_PARTIAL_WRITE);
    (void)SSL_CTX_set_max_cert_list(c->ssl_ctx, MAX_CERT_LIST_BYTES);
    SSL_CTX_set_verify(c->ssl_ctx, SSL_VERIFY_PEER, verify_record_cb);
    SSL_CTX_set_verify_depth(c->ssl_ctx, MAX_VERIFY_DEPTH);

    c->ssl = SSL_new(c->ssl_ctx);
    if (c->ssl == NULL || SSL_set_app_data(c->ssl, c) != 1) goto fail;
    SSL_set_info_callback(c->ssl, info_alert_cb);
    SSL_set_msg_callback(c->ssl, msg_record_cb);
    SSL_set_cert_cb(c->ssl, client_cert_cb, c);
    SSL_set_connect_state(c->ssl);

    X509_VERIFY_PARAM *param = SSL_get0_param(c->ssl);
    if (param == NULL || !configure_server_name(c->ssl, param, name_kind, name, name_len, check_name != 0u)) {
        fail_rule = RULE_ILLEGAL_PARAMETER;
        goto fail;
    }
    X509_VERIFY_PARAM_set_time(param, check_time);
    if (X509_VERIFY_PARAM_set_flags(
            param, X509_V_FLAG_USE_CHECK_TIME | X509_V_FLAG_PARTIAL_CHAIN |
                   X509_V_FLAG_TRUSTED_FIRST) != 1) {
        goto fail;
    }

    BIO *rbio = BIO_new(BIO_s_mem());
    BIO *wbio = BIO_new(BIO_s_mem());
    if (rbio == NULL || wbio == NULL) {
        BIO_free(rbio);
        BIO_free(wbio);
        goto fail;
    }
    (void)BIO_set_mem_eof_return(rbio, -1);
    SSL_set_bio(c->ssl, rbio, wbio);
    c->rbio = rbio;
    c->wbio = wbio;

    leave_libctx(libctx);
    return c;

fail:
    if (err != NULL && err->kind == ERR_KIND_NONE) set_proto_err(err, fail_rule, PHASE_CLIENT_HELLO);
    conn_destroy(c);
    leave_libctx(libctx);
    return NULL;
}

int32_t kafka_tls_conn_add_anchor(kafka_tls_conn *c,
                                  const uint8_t *der, size_t der_len, raw_error *err) {
    clear_err(err);
    if (c == NULL) {
        set_proto_err(err, RULE_INTERNAL_ERROR, PHASE_CLIENT_HELLO);
        return STATUS_ERR_INVALID_ARG;
    }
    if (der == NULL || der_len == 0u || der_len > (size_t)LONG_MAX) {
        set_cert_err(err, CERT_BAD_ENCODING, 0u);
        return STATUS_ERR_INVALID_ARG;
    }
    ERR_clear_error();
    int32_t rc = STATUS_OK;
    if (c->state != STATE_INIT) {
        set_proto_err(err, RULE_INTERNAL_ERROR, PHASE_CLIENT_HELLO);
        rc = STATUS_ERR_STATE;
        goto done;
    }
    if (!cert_has_strict_der_envelope(der, der_len)) {
        set_cert_err(err, CERT_BAD_ENCODING, 0u);
        rc = STATUS_ERR_TLS;
        goto done;
    }
    X509 *cert = X509_new_ex(c->libctx, NULL);
    if (cert == NULL) {
        set_proto_err(err, RULE_INTERNAL_ERROR, PHASE_CLIENT_HELLO);
        rc = STATUS_ERR_NOMEM;
        goto done;
    }
    const unsigned char *p = der;
    if (d2i_X509(&cert, &p, (long)der_len) == NULL || p != der + der_len) {
        X509_free(cert);
        set_cert_err(err, CERT_BAD_ENCODING, 0u);
        rc = STATUS_ERR_TLS;
        goto done;
    }
    X509_STORE *store = SSL_CTX_get_cert_store(c->ssl_ctx);
    if (store == NULL) {
        X509_free(cert);
        set_proto_err(err, RULE_INTERNAL_ERROR, PHASE_CLIENT_HELLO);
        rc = STATUS_ERR_TLS;
        goto done;
    }
    if (X509_STORE_add_cert(store, cert) != 1) {
        unsigned long e = ERR_peek_last_error();
        if (ERR_GET_LIB(e) != ERR_LIB_X509 ||
            ERR_GET_REASON(e) != X509_R_CERT_ALREADY_IN_HASH_TABLE) {
            X509_free(cert);
            set_proto_err(err, RULE_INTERNAL_ERROR, PHASE_CLIENT_HELLO);
            rc = STATUS_ERR_TLS;
            goto done;
        }
    }
    X509_free(cert);

done:
    leave_libctx(c->libctx);
    return rc;
}

static int32_t identity_err(raw_error *err, uint32_t fault) {
    if (err != NULL) {
        err->kind = ERR_KIND_IDENTITY;
        err->code = fault;
        err->phase = PHASE_CLIENT_HELLO;
        err->depth = 0u;
    }
    return STATUS_ERR_TLS;
}

/* The next certificate of the client: its own first, then those above it. */
int32_t kafka_tls_conn_add_own_cert(kafka_tls_conn *c, const uint8_t *der, size_t der_len,
                                    raw_error *err) {
    clear_err(err);
    if (c == NULL || der == NULL || der_len == 0u || der_len > (size_t)LONG_MAX ||
        c->state != STATE_INIT) {
        set_proto_err(err, RULE_INTERNAL_ERROR, PHASE_CLIENT_HELLO);
        return STATUS_ERR_INVALID_ARG;
    }
    ERR_clear_error();
    int32_t rc = STATUS_OK;
    const unsigned char *p = der;
    X509 *cert = X509_new_ex(c->libctx, NULL);
    if (cert == NULL || d2i_X509(&cert, &p, (long)der_len) == NULL || p != der + der_len) {
        rc = identity_err(err, IDENTITY_BAD_CERT);
    } else {
        int ok = (SSL_get_certificate(c->ssl) == NULL) ? SSL_use_certificate(c->ssl, cert)
                                                       : (int)SSL_add1_chain_cert(c->ssl, cert);
        if (ok != 1) rc = identity_err(err, IDENTITY_REFUSED);
    }
    X509_free(cert);
    leave_libctx(c->libctx);
    return rc;
}

/* The key of the first certificate, as PKCS #8 without encryption. */
int32_t kafka_tls_conn_set_own_key(kafka_tls_conn *c, const uint8_t *der, size_t der_len,
                                   raw_error *err) {
    clear_err(err);
    if (c == NULL || der == NULL || der_len == 0u || der_len > (size_t)LONG_MAX ||
        c->state != STATE_INIT) {
        set_proto_err(err, RULE_INTERNAL_ERROR, PHASE_CLIENT_HELLO);
        return STATUS_ERR_INVALID_ARG;
    }
    ERR_clear_error();
    int32_t rc = STATUS_OK;
    const unsigned char *p = der;
    PKCS8_PRIV_KEY_INFO *info = d2i_PKCS8_PRIV_KEY_INFO(NULL, &p, (long)der_len);
    EVP_PKEY *key = (info != NULL) ? EVP_PKCS82PKEY_ex(info, c->libctx, NULL) : NULL;
    X509 *own = SSL_get_certificate(c->ssl);
    if (key == NULL) {
        rc = identity_err(err, IDENTITY_BAD_KEY);
    } else if (own == NULL || X509_check_private_key(own, key) != 1) {
        rc = identity_err(err, IDENTITY_MISMATCH);
    } else if (SSL_use_PrivateKey(c->ssl, key) != 1) {
        rc = identity_err(err, IDENTITY_REFUSED);
    }
    EVP_PKEY_free(key);
    PKCS8_PRIV_KEY_INFO_free(info);
    leave_libctx(c->libctx);
    return rc;
}

uint32_t kafka_tls_conn_cert_use(kafka_tls_conn *c) {
    return (c == NULL) ? CERT_USE_NOT_ASKED : c->cert_use;
}

/* Feeds at most one caller-framed record (or offending 5-byte header) and runs SSL_do_handshake. */
int32_t kafka_tls_conn_step(kafka_tls_conn *c,
                            const uint8_t *rec, size_t rec_len,
                            uint8_t *cipher_out, size_t cipher_cap,
                            raw_step_out *out, raw_error *err) {
    clear_err(err);
    if (c == NULL || out == NULL || (rec_len > 0u && rec == NULL) ||
        (cipher_cap > 0u && cipher_out == NULL)) {
        set_proto_err(err, RULE_INTERNAL_ERROR, PHASE_CLIENT_HELLO);
        return STATUS_ERR_INVALID_ARG;
    }
    memset(out, 0, sizeof(*out));
    ERR_clear_error();
    int32_t rc = STATUS_NEED_MORE;
    if (c->state == STATE_INIT) {
        c->state = STATE_HANDSHAKING;
    } else if (c->state != STATE_HANDSHAKING) {
        set_proto_err(err, RULE_INTERNAL_ERROR,
                      c->state == STATE_ESTABLISHED ? PHASE_CONNECTED : PHASE_CLIENT_HELLO);
        rc = STATUS_ERR_STATE;
        goto done;
    }

    if (rec_len > 0u) {
        size_t written = 0u;
        if (BIO_write_ex(c->rbio, rec, rec_len, &written) != 1 || written != rec_len) {
            out->consumed = (uint64_t)written;
            set_proto_err(err, RULE_INTERNAL_ERROR, current_phase(c, PHASE_SERVER_HELLO));
            c->state = STATE_FAILED;
            rc = STATUS_ERR_TLS;
            goto finish;
        }
        out->consumed = (uint64_t)written;
    }

    ERR_clear_error();
    int hr = SSL_do_handshake(c->ssl);
    if (hr == 1) {
        if (!extract_peer_info(c, cipher_out, cipher_cap, out, err)) {
            (void)BIO_reset(c->wbio);
            c->state = STATE_FAILED;
            rc = STATUS_ERR_TLS;
        } else {
            c->state = STATE_ESTABLISHED;
            /* Leave wbio buffered so the caller checks the deny set before draining. */
            rc = STATUS_ESTABLISHED;
        }
    } else {
        int se = SSL_get_error(c->ssl, hr);
        if (se == SSL_ERROR_WANT_READ) {
            if (err != NULL) err->phase = current_phase(c, PHASE_SERVER_HELLO);
            rc = STATUS_NEED_MORE;
        } else if (se == SSL_ERROR_WANT_WRITE) {
            (void)BIO_reset(c->wbio);
            c->state = STATE_FAILED;
            set_proto_err(err, RULE_INTERNAL_ERROR, current_phase(c, PHASE_FINISHED));
            rc = STATUS_ERR_TLS;
        } else {
            capture_ssl_error(c, se, PHASE_SERVER_HELLO, err);
            c->state = STATE_FAILED;
            rc = STATUS_ERR_TLS;
        }
    }

finish:
    out->tx_pending = (uint64_t)BIO_ctrl_pending(c->wbio);

done:
    leave_libctx(c->libctx);
    return rc;
}

int32_t kafka_tls_conn_chain_cert(kafka_tls_conn *c, uint32_t index,
                                  uint8_t *out, size_t out_cap, uint64_t *need_len) {
    if (c == NULL || need_len == NULL || (out_cap > 0u && out == NULL)) {
        return STATUS_ERR_INVALID_ARG;
    }
    *need_len = 0u;
    ERR_clear_error();
    int32_t rc = STATUS_OK;
    if (c->state != STATE_ESTABLISHED) { rc = STATUS_ERR_STATE; goto done; }
    STACK_OF(X509) *chain = SSL_get0_verified_chain(c->ssl);
    int count = (chain != NULL) ? sk_X509_num(chain) : 0;
    if (count <= 0 || index >= (uint32_t)count) { rc = STATUS_ERR_INVALID_ARG; goto done; }
    const X509 *cert = sk_X509_value(chain, (int)index);
    if (cert == NULL) { rc = STATUS_ERR_TLS; goto done; }
    int n = i2d_X509(cert, NULL);
    if (n <= 0) { rc = STATUS_ERR_TLS; goto done; }
    *need_len = (uint64_t)n;
    if (out_cap < (size_t)n) { rc = STATUS_ERR_BUF_TOO_SMALL; goto done; }
    unsigned char *p = out;
    int w = i2d_X509(cert, &p);
    rc = (w == n) ? STATUS_OK : STATUS_ERR_TLS;

done:
    leave_libctx(c->libctx);
    return rc;
}

/* Feeds at most one caller-framed record (or offending 5-byte header) unless data is buffered. */
int32_t kafka_tls_conn_open_record(kafka_tls_conn *c,
                                   const uint8_t *rec, size_t rec_len,
                                   uint8_t *plain_out, size_t plain_cap,
                                   raw_open_out *out, raw_error *err) {
    clear_err(err);
    if (c == NULL || out == NULL || plain_out == NULL || plain_cap == 0u ||
        (rec_len > 0u && rec == NULL)) {
        set_proto_err(err, RULE_INTERNAL_ERROR, PHASE_CONNECTED);
        return STATUS_ERR_INVALID_ARG;
    }
    memset(out, 0, sizeof(*out));
    ERR_clear_error();
    int32_t rc = STATUS_OK;
    if (c->state != STATE_ESTABLISHED) {
        set_proto_err(err, RULE_INTERNAL_ERROR, PHASE_CONNECTED);
        rc = STATUS_ERR_STATE;
        goto done;
    }

    size_t wbio_before = BIO_ctrl_pending(c->wbio);
    int had_buffered = (SSL_has_pending(c->ssl) != 0) || (BIO_ctrl_pending(c->rbio) > 0u);
    size_t fed = 0u;
    if (!had_buffered) {
        if (c->peer_closed) {
            rc = STATUS_PEER_CLOSED;
            goto finish;
        }
        if (rec_len == 0u) {
            rc = STATUS_NEED_MORE;
            goto finish;
        }
        size_t written = 0u;
        if (BIO_write_ex(c->rbio, rec, rec_len, &written) != 1 || written != rec_len) {
            out->consumed = (uint64_t)written;
            set_proto_err(err, RULE_INTERNAL_ERROR, PHASE_CONNECTED);
            c->state = STATE_FAILED;
            rc = STATUS_ERR_TLS;
            goto finish;
        }
        fed = written;
        out->consumed = (uint64_t)fed;
    }

    size_t read_cap = (plain_cap < MAX_PLAIN_RECORD) ? plain_cap : MAX_PLAIN_RECORD;
    size_t read_n = 0u;
    c->saw_app_data = 0u;
    c->saw_rx_record = 0u;
    c->rx_hs_msgs = 0u;
    ERR_clear_error();
    int rr = SSL_read_ex(c->ssl, plain_out, read_cap, &read_n);
    if (rr == 1) {
        if (c->rx_hs_msgs > 0u && !charge_idle(c, (uint32_t)c->rx_hs_msgs, err)) {
            OPENSSL_cleanse(plain_out, read_cap);
            rc = STATUS_ERR_TLS;
        } else if (read_n > 0u) {
            c->idle = 0u;
            out->plain_len = (uint64_t)read_n;
            rc = STATUS_DATA;
        } else if (!charge_idle(c, 1u, err)) {
            OPENSSL_cleanse(plain_out, read_cap);
            rc = STATUS_ERR_TLS;
        } else {
            out->plain_len = 0u;
            rc = STATUS_DATA;
        }
    } else {
        int se = SSL_get_error(c->ssl, rr);
        OPENSSL_cleanse(plain_out, read_cap);
        if (se == SSL_ERROR_ZERO_RETURN) {
            c->peer_closed = 1u;
            rc = STATUS_PEER_CLOSED;
        } else if (se == SSL_ERROR_WANT_READ || se == SSL_ERROR_WANT_WRITE) {
            if (c->saw_rx_record) {
                uint32_t charge = (c->rx_hs_msgs > 0u) ? (uint32_t)c->rx_hs_msgs : 1u;
                if (!charge_idle(c, charge, err)) rc = STATUS_ERR_TLS;
            }
            int kut = (rc == STATUS_OK) ? SSL_get_key_update_type(c->ssl) : SSL_KEY_UPDATE_NONE;
            if (kut != SSL_KEY_UPDATE_NONE) {
                /* OpenSSL queues a peer-requested KeyUpdate until the next write; flush now. */
                ERR_clear_error();
                int kr = SSL_key_update(c->ssl, kut);
                int hr = (kr == 1) ? SSL_do_handshake(c->ssl) : 0;
                if (kr != 1 || hr != 1) {
                    int ke = SSL_get_error(c->ssl, kr == 1 ? hr : kr);
                    capture_ssl_error(c, ke, PHASE_CONNECTED, err);
                    c->state = STATE_FAILED;
                    rc = STATUS_ERR_TLS;
                }
            }
            if (rc == STATUS_OK) {
                int rbio_empty = (BIO_ctrl_pending(c->rbio) == 0u);
                int drained_buf = had_buffered && SSL_has_pending(c->ssl) == 0 && rbio_empty;
                if (se == SSL_ERROR_WANT_READ && read_n == 0u && c->saw_app_data && rbio_empty) {
                    out->plain_len = 0u;
                    rc = STATUS_DATA;
                } else if (fed > 0u || BIO_ctrl_pending(c->wbio) > wbio_before || drained_buf) {
                    rc = STATUS_HANDLED;
                } else {
                    rc = STATUS_NEED_MORE;
                }
            }
        } else {
            capture_ssl_error(c, se, PHASE_CONNECTED, err);
            c->state = STATE_FAILED;
            rc = STATUS_ERR_TLS;
        }
    }

finish:
    out->tx_pending = (uint64_t)BIO_ctrl_pending(c->wbio);
    out->has_pending = (SSL_has_pending(c->ssl) != 0 || BIO_ctrl_pending(c->rbio) > 0u) ? 1u : 0u;
    out->peer_closed = c->peer_closed;

done:
    leave_libctx(c->libctx);
    return rc;
}

int32_t kafka_tls_conn_seal_pair(kafka_tls_conn *c,
                                 const uint8_t *head, size_t head_len,
                                 const uint8_t *body, size_t body_len,
                                 uint64_t *tx_pending, raw_error *err) {
    clear_err(err);
    if (c == NULL || tx_pending == NULL || (head_len > 0u && head == NULL) ||
        (body_len > 0u && body == NULL)) {
        set_proto_err(err, RULE_INTERNAL_ERROR, PHASE_CONNECTED);
        return STATUS_ERR_INVALID_ARG;
    }
    *tx_pending = 0u;
    ERR_clear_error();
    int32_t rc = STATUS_OK;
    if (c->state != STATE_ESTABLISHED) {
        set_proto_err(err, RULE_INTERNAL_ERROR, PHASE_CONNECTED);
        rc = STATUS_ERR_STATE;
        goto done;
    }
    int ok = 1;
    if (head_len > 0u && body_len > 0u &&
        head_len <= MAX_PLAIN_RECORD && body_len <= MAX_PLAIN_RECORD - head_len) {
        uint8_t combined[MAX_PLAIN_RECORD];
        size_t total = head_len + body_len;
        memcpy(combined, head, head_len);
        memcpy(combined + head_len, body, body_len);
        ok = ssl_write_all(c, combined, total, err);
        OPENSSL_cleanse(combined, total);
    } else {
        if (head_len > 0u) ok = ssl_write_all(c, head, head_len, err);
        if (ok && body_len > 0u) ok = ssl_write_all(c, body, body_len, err);
    }
    if (ok && (head_len > 0u || body_len > 0u)) c->idle = 0u;
    *tx_pending = (uint64_t)BIO_ctrl_pending(c->wbio);
    rc = ok ? STATUS_OK : STATUS_ERR_TLS;

done:
    leave_libctx(c->libctx);
    return rc;
}

int32_t kafka_tls_conn_take_tx(kafka_tls_conn *c,
                               uint8_t *out, size_t out_cap,
                               uint64_t *read_out, uint64_t *rem_out) {
    if (c == NULL || read_out == NULL || rem_out == NULL || (out_cap > 0u && out == NULL)) {
        return STATUS_ERR_INVALID_ARG;
    }
    *read_out = 0u;
    *rem_out = 0u;
    ERR_clear_error();
    int32_t rc = STATUS_OK;
    size_t pending = BIO_ctrl_pending(c->wbio);
    if (pending > 0u && out_cap > 0u) {
        size_t want = (pending < out_cap) ? pending : out_cap;
        size_t got = 0u;
        if (BIO_read_ex(c->wbio, out, want, &got) != 1) {
            rc = STATUS_ERR_TLS;
            goto done;
        }
        *read_out = (uint64_t)got;
    }
    *rem_out = (uint64_t)BIO_ctrl_pending(c->wbio);

done:
    leave_libctx(c->libctx);
    return rc;
}

int32_t kafka_tls_conn_shutdown(kafka_tls_conn *c, uint64_t *tx_pending) {
    if (c == NULL || tx_pending == NULL) return STATUS_ERR_INVALID_ARG;
    *tx_pending = 0u;
    ERR_clear_error();
    int32_t rc = STATUS_OK;
    if (c->state != STATE_ESTABLISHED) goto done;
    int sr = SSL_shutdown(c->ssl);
    if (sr >= 0 && (SSL_get_shutdown(c->ssl) & SSL_SENT_SHUTDOWN) != 0) {
        c->state = STATE_CLOSED;
        *tx_pending = (uint64_t)BIO_ctrl_pending(c->wbio);
        rc = STATUS_SHUTDOWN_SENT;
    } else {
        c->state = STATE_FAILED;
    }

done:
    leave_libctx(c->libctx);
    return rc;
}

void kafka_tls_conn_free(kafka_tls_conn *c) {
    if (c == NULL) return;
    OSSL_LIB_CTX *libctx = c->libctx;
    ERR_clear_error();
    conn_destroy(c);
    leave_libctx(libctx);
}
