/* TLS preference config boundaries, without a network or TLS context. */
#include "endpoint_internal.h"
#include "endpoint_offer_expect.h"
#include "test_support.h"

#include <stdlib.h>
#include <string.h>

static int failures;

/* Historical endpoint config ending at done_wait_exact. Keep this
 * independent of the current sizeof so a padding regression cannot hide. */
typedef struct endpoint_cfg_through_done_wait {
    uint32_t struct_size;
    moq_bytes_t url;
    moq_transport_protocol_t protocol;
    moq_transport_backend_t backend;
    moq_version_offer_t versions;
    moq_bytes_t sni;
    moq_bytes_t ca_file;
    bool insecure_skip_verify;
    moq_bytes_t wt_path;
    moq_perspective_t perspective;
    const moq_alloc_t *alloc;
    uint32_t wt_profile;
    uint64_t handshake_timeout_us;
    const moq_auth_token_t *setup_auth_tokens;
    size_t setup_auth_token_count;
    moq_tls_certificate_verify_fn verify_certificate;
    void *verify_certificate_ctx;
    uint32_t uri_mode;
    moq_version_t preferred_version;
    moq_uri_accept_fn accept_uri;
    void *accept_uri_ctx;
    uint64_t send_queue_cap_bytes;
    uint32_t idle_timeout_ms;
    uint64_t done_wait_timeout_us;
    bool done_wait_exact;
} endpoint_cfg_through_done_wait_t;

_Static_assert(offsetof(moq_endpoint_cfg_t, has_preferred_tls_group) >=
               sizeof(endpoint_cfg_through_done_wait_t), "presence past old sizeof");
_Static_assert(offsetof(moq_endpoint_cfg_t, preferred_tls_group) >=
               sizeof(endpoint_cfg_through_done_wait_t), "value past old sizeof");
_Static_assert(offsetof(endpoint_cfg_through_done_wait_t, send_queue_cap_bytes) ==
               offsetof(moq_endpoint_cfg_t, send_queue_cap_bytes), "old queue offset");
_Static_assert(offsetof(endpoint_cfg_through_done_wait_t, idle_timeout_ms) ==
               offsetof(moq_endpoint_cfg_t, idle_timeout_ms), "old idle timeout offset");
_Static_assert(offsetof(endpoint_cfg_through_done_wait_t, done_wait_timeout_us) ==
               offsetof(moq_endpoint_cfg_t, done_wait_timeout_us), "old done wait offset");
_Static_assert(offsetof(endpoint_cfg_through_done_wait_t, done_wait_exact) ==
               offsetof(moq_endpoint_cfg_t, done_wait_exact), "old done wait exact offset");

/* The end of the last historical field: the bytes from here to the old
 * sizeof are that layout's tail padding. */
#define OLD_FIELDS_END (offsetof(endpoint_cfg_through_done_wait_t, done_wait_exact) + \
                        sizeof(bool))

static moq_endpoint_cfg_t config(void)
{
    static const uint8_t url[] = "moqt://example.com/media";
    moq_endpoint_cfg_t cfg;
    moq_endpoint_cfg_init_sized(&cfg, sizeof cfg);
    cfg.url = (moq_bytes_t){url, sizeof url - 1};
    return cfg;
}

static void check_absent(const moq_endpoint_cfg_t *cfg)
{
    moq_endpoint_resolved_t resolved;
    MOQ_TEST_CHECK_EQ_INT(moq_endpoint_resolve_cfg(cfg, &resolved), MOQ_OK);
    MOQ_TEST_CHECK_EQ_U64(resolved.preferred_tls_group, 0);
}

int main(void)
{
    moq_endpoint_cfg_t cfg = config();
    MOQ_TEST_CHECK(!cfg.has_preferred_tls_group);
    MOQ_TEST_CHECK_EQ_U64(cfg.preferred_tls_group, 0);
    MOQ_TEST_CHECK_EQ_U64(MOQ_TLS_GROUP_X25519, UINT16_C(0x001d));
    MOQ_TEST_CHECK_EQ_U64(MOQ_TLS_GROUP_SECP256R1, UINT16_C(0x0017));
    check_absent(&cfg);
    cfg.preferred_tls_group = UINT16_MAX; /* false ignores any value */
    check_absent(&cfg);

    endpoint_cfg_through_done_wait_t old;
    memset(&old, 0xff, sizeof old);
    moq_endpoint_cfg_init_sized((moq_endpoint_cfg_t *)(void *)&old, sizeof old);
    old.url = config().url;
    MOQ_TEST_CHECK_EQ_U64(old.struct_size, sizeof old);
    check_absent((const moq_endpoint_cfg_t *)(const void *)&old);

    const size_t pair_end = offsetof(moq_endpoint_cfg_t, preferred_tls_group) +
                            sizeof(cfg.preferred_tls_group);
    /* Actual short allocations: the whole pair must be covered before even
     * the poisoned bool is read. ASan/UBSan exercise these same cases. */
    for (size_t n = MOQ_ENDPOINT_CFG_V0_SIZE; n < pair_end; ++n) {
        /* Earlier optional fields are complete or zero; no unrelated policy
         * is selected by a prefix ending inside an older field. Everything
         * past the old fields is poisoned, the old tail padding included. */
        moq_endpoint_cfg_t base = config();
        uint8_t *raw = malloc(n);
        MOQ_TEST_CHECK(raw != NULL);
        if (!raw) continue;
        memcpy(raw, &base, n);
        uint32_t stamp = (uint32_t)n;
        memcpy(raw, &stamp, sizeof stamp);
        if (n > OLD_FIELDS_END)
            memset(raw + OLD_FIELDS_END, 0xff, n - OLD_FIELDS_END);
        check_absent((const moq_endpoint_cfg_t *)(const void *)raw);
        free(raw);
    }

    /* The pointer-only initializer neither writes the tail nor publishes it. */
    memset(&cfg, 0xff, sizeof cfg);
    moq_endpoint_cfg_init(&cfg);
    moq_endpoint_cfg_t base = config();
    cfg.url = base.url;
    MOQ_TEST_CHECK_EQ_U64(cfg.struct_size, MOQ_ENDPOINT_CFG_V0_SIZE);
    check_absent(&cfg);
    for (size_t i = MOQ_ENDPOINT_CFG_V0_SIZE; i < sizeof cfg; ++i)
        MOQ_TEST_CHECK(((const uint8_t *)&cfg)[i] == 0xff);

    /* Sized initialization stays inside every caller's actual byte capacity. */
    for (size_t n = 0; n <= sizeof cfg + 4; ++n) {
        uint8_t *raw = malloc(n + 16);
        MOQ_TEST_CHECK(raw != NULL);
        if (!raw) continue;
        memset(raw, 0xa5, n + 16);
        moq_endpoint_cfg_init_sized((moq_endpoint_cfg_t *)(void *)raw, n);
        size_t written = n < sizeof cfg ? n : sizeof cfg;
        for (size_t i = written; i < n + 16; ++i)
            MOQ_TEST_CHECK(raw[i] == 0xa5);
        if (n >= sizeof(uint32_t)) {
            uint32_t stamp;
            memcpy(&stamp, raw, sizeof stamp);
            MOQ_TEST_CHECK_EQ_U64(stamp, written);
        }
        free(raw);
    }

    cfg = config();
    cfg.struct_size = (uint32_t)pair_end;
    cfg.has_preferred_tls_group = true;
    moq_endpoint_resolved_t resolved;
    MOQ_TEST_CHECK_EQ_INT(moq_endpoint_resolve_cfg(&cfg, &resolved), MOQ_ERR_INVAL);
    const uint16_t groups[] = {MOQ_TLS_GROUP_X25519, MOQ_TLS_GROUP_SECP256R1,
                                UINT16_C(0xfeab), UINT16_MAX};
    for (size_t i = 0; i < sizeof groups / sizeof groups[0]; ++i) {
        cfg.preferred_tls_group = groups[i];
#if defined(PICOQUIC_KEY_EXCHANGE_PREFERENCE_VERSION) && \
    PICOQUIC_KEY_EXCHANGE_PREFERENCE_VERSION >= 1
        MOQ_TEST_CHECK_EQ_INT(moq_endpoint_resolve_cfg(&cfg, &resolved), MOQ_OK);
        MOQ_TEST_CHECK_EQ_U64(resolved.preferred_tls_group, groups[i]);
#else
        MOQ_TEST_CHECK_EQ_INT(moq_endpoint_resolve_cfg(&cfg, &resolved), MOQ_ERR_UNSUPPORTED);
#endif
    }
    const moq_transport_backend_t backends[] = {
        MOQ_TRANSPORT_BACKEND_MVFST, MOQ_TRANSPORT_BACKEND_MSQUIC,
        MOQ_TRANSPORT_BACKEND_PROXYGEN, MOQ_TRANSPORT_BACKEND_WTQUIC_NETWORK,
        MOQ_TRANSPORT_BACKEND_WTQUIC_MSQUIC
    };
    const bool built[] = {
#ifdef MOQ_SERVICE_HAVE_MVFST_MANAGED
        true,
#else
        false,
#endif
#ifdef MOQ_SERVICE_HAVE_MSQUIC_MANAGED
        true,
#else
        false,
#endif
#ifdef MOQ_SERVICE_HAVE_PROXYGEN_WT_MANAGED
        true,
#else
        false,
#endif
#ifdef MOQ_SERVICE_HAVE_WTQUIC_NETWORK_MANAGED
        true,
#else
        false,
#endif
#ifdef MOQ_SERVICE_HAVE_WTQUIC_MSQUIC_MANAGED
        true
#else
        false
#endif
    };
    for (size_t i = 0; i < sizeof backends / sizeof backends[0]; ++i) {
        cfg.backend = backends[i];
        cfg.protocol = i < 2 ? MOQ_TRANSPORT_PROTOCOL_RAW_QUIC
                             : MOQ_TRANSPORT_PROTOCOL_WEBTRANSPORT;
        cfg.has_preferred_tls_group = false;
        MOQ_TEST_CHECK_EQ_INT(moq_endpoint_resolve_cfg(&cfg, &resolved),
                              built[i] ? MOQ_OK : MOQ_ERR_UNSUPPORTED);
        cfg.has_preferred_tls_group = true;
        MOQ_TEST_CHECK_EQ_INT(moq_endpoint_resolve_cfg(&cfg, &resolved), MOQ_ERR_UNSUPPORTED);
        cfg.preferred_tls_group = 0;
        MOQ_TEST_CHECK_EQ_INT(moq_endpoint_resolve_cfg(&cfg, &resolved), MOQ_ERR_INVAL);
        cfg.preferred_tls_group = MOQ_TLS_GROUP_X25519;
    }
    MOQ_TEST_PASS("endpoint_tls_group_cfg");
    return failures != 0;
}
