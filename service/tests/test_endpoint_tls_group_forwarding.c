/* The production connect path with typed facade/TLS recorders. No sockets,
 * threads, provider-private layouts or shipping test exports are involved. */
#if defined(__linux__) && !defined(_POSIX_C_SOURCE)
#define _POSIX_C_SOURCE 200809L
#endif
#include <picoquic.h>

/* Exercise both public-header capabilities independently of the provider this
 * test links. The legacy variant must contain no reference to the new setter. */
#undef PICOQUIC_KEY_EXCHANGE_PREFERENCE_VERSION
#if MOQ_TEST_TLS_PREFERENCE_AVAILABLE
#define PICOQUIC_KEY_EXCHANGE_PREFERENCE_VERSION 1
#endif
int moq_test_set_group_preference(picoquic_quic_t *, uint16_t);
void moq_test_set_handshake_timeout(picoquic_quic_t *, uint64_t);

#define picoquic_set_key_exchange_preference moq_test_set_group_preference
#define picoquic_set_default_handshake_timeout moq_test_set_handshake_timeout
#define moq_pq_threaded_create moq_test_pq_create
#define moq_pico_wt_managed_create moq_test_wt_create
#define moq_picoquic_set_cert_verifier moq_test_set_verifier
#define moq_picoquic_set_cert_verify_callback moq_test_set_cert_callback
#define moq_picoquic_ca_file_loadable moq_test_ca_loadable
#include "../src/endpoint.c"

#include <stdio.h>
#include <stdlib.h>

static unsigned failures, allocations, live, raw_creates, wt_creates;
static unsigned group_calls, timeout_calls, verifier_calls, ca_calls;
static uint16_t group_arg, provider_first_group;
static int group_result, verifier_result;
static moq_result_t callback_result;
static max_align_t quic_token;
static picoquic_quic_t *const test_quic = (picoquic_quic_t *)(void *)&quic_token;

#define CHECK(condition) do { if (!(condition)) { \
    fprintf(stderr, "FAIL line %d: %s\n", __LINE__, #condition); ++failures; \
} } while (0)

int moq_test_set_group_preference(picoquic_quic_t *quic, uint16_t group)
{
    CHECK(quic == test_quic);
    CHECK(timeout_calls == 0 && verifier_calls == 0);
    ++group_calls;
    group_arg = group;
    if (group_result == 0) provider_first_group = group;
    return group_result;
}

void moq_test_set_handshake_timeout(picoquic_quic_t *quic, uint64_t timeout_us)
{
    CHECK(quic == test_quic && timeout_us == 1000000);
    ++timeout_calls;
}

int moq_test_ca_loadable(const char *path)
{
    CHECK(path == NULL);
    ++ca_calls;
    return 1;
}

int moq_test_set_verifier(picoquic_quic_t *quic, const char *path)
{
    CHECK(quic == test_quic && path == NULL);
    ++verifier_calls;
    return verifier_result;
}

moq_result_t moq_test_set_cert_callback(picoquic_quic_t *quic,
                                      moq_picoquic_cert_verify_fn fn, void *ctx)
{
    CHECK(quic == test_quic && fn != NULL && ctx != NULL);
    ++verifier_calls;
    return callback_result;
}

/* The facade reports the same generic hook refusal as the real adapters;
 * a successful hook reaches a distinct later factory failure. Neither path
 * publishes a facade, so the endpoint must settle all of its own ownership. */
static moq_result_t configure(int (*hook)(picoquic_quic_t *, void *), void *ctx)
{
    CHECK(hook != NULL && ctx != NULL);
    if (!hook || !ctx) return MOQ_ERR_INTERNAL;
    return hook(test_quic, ctx) != 0 ? MOQ_ERR_INTERNAL : MOQ_ERR_NOMEM;
}

#ifdef MOQ_SERVICE_HAVE_PQ_THREADED
moq_result_t moq_test_pq_create(const moq_pq_threaded_cfg_t *cfg,
                               moq_pq_threaded_t **out)
{
    ++raw_creates;
    CHECK(cfg->keep_alive_interval_ms == 15000 && cfg->alpn_count > 0);
    *out = NULL;
    return configure(cfg->configure_quic, cfg->configure_quic_ctx);
}
#endif
#ifdef MOQ_SERVICE_HAVE_PICO_WT_MANAGED
moq_result_t moq_test_wt_create(const moq_pico_wt_managed_cfg_t *cfg,
                               moq_pico_wt_managed_t **out)
{
    ++wt_creates;
    CHECK(cfg->keep_alive_interval_ms == 15000 && cfg->wt_protocols != NULL);
    *out = NULL;
    return configure(cfg->configure_quic, cfg->configure_quic_ctx);
}
#endif

static void *record_alloc(size_t size, void *ctx)
{
    (void)ctx;
    ++allocations;
    max_align_t *ptr = malloc(sizeof(*ptr) + size);
    if (!ptr) return NULL;
    memcpy(ptr, &size, sizeof size);
    ++live;
    return ptr + 1;
}

static void record_free(void *ptr, size_t size, void *ctx)
{
    (void)ctx;
    CHECK(ptr != NULL && live > 0);
    if (!ptr) return;
    max_align_t *base = (max_align_t *)ptr - 1;
    size_t original;
    memcpy(&original, base, sizeof original);
    CHECK(original == size);
    --live;
    free(base);
}

static void *record_realloc(void *ptr, size_t old, size_t size, void *ctx)
{
    (void)ptr; (void)old; (void)size; (void)ctx;
    CHECK(false);
    return NULL;
}

static void reset(void)
{
    CHECK(live == 0);
    allocations = raw_creates = wt_creates = 0;
    group_calls = timeout_calls = verifier_calls = ca_calls = 0;
    group_arg = 0;
    provider_first_group = MOQ_TLS_GROUP_SECP256R1;
    group_result = verifier_result = 0;
    callback_result = MOQ_OK;
}

static moq_endpoint_cfg_t config(moq_transport_protocol_t protocol)
{
    static const moq_alloc_t allocator = {
        .alloc = record_alloc, .realloc = record_realloc, .free = record_free
    };
    const char *url = protocol == MOQ_TRANSPORT_PROTOCOL_RAW_QUIC
        ? "moqt://example.com/media" : "https://example.com/media";
    moq_endpoint_cfg_t cfg;
    moq_endpoint_cfg_init_sized(&cfg, sizeof cfg);
    cfg.url = (moq_bytes_t){(const uint8_t *)url, strlen(url)};
    cfg.alloc = &allocator;
    cfg.protocol = protocol;
    cfg.insecure_skip_verify = true;
    cfg.handshake_timeout_us = 1000000;
    return cfg;
}

#if MOQ_TEST_TLS_PREFERENCE_AVAILABLE && defined(MOQ_SERVICE_HAVE_PICOQUIC_CERT_CALLBACK)
static moq_tls_certificate_verdict_t trust(void *ctx, moq_bytes_t name,
                                           const moq_bytes_t *certs, size_t count)
{
    (void)ctx; (void)name; (void)certs; (void)count;
    CHECK(false); /* install only; no TLS exchange in this fixture */
    return MOQ_TLS_CERTIFICATE_REJECT;
}
#endif

static void connect_expect(const moq_endpoint_cfg_t *cfg, moq_result_t result,
                            bool reached_factory)
{
    moq_endpoint_t *out = (moq_endpoint_t *)(void *)&quic_token;
    CHECK(moq_endpoint_connect(cfg, &out) == result);
    CHECK(out == NULL && live == 0);
    CHECK(raw_creates + wt_creates == (reached_factory ? 1u : 0u));
    if (!reached_factory)
        CHECK(allocations == 0 && group_calls == 0 && timeout_calls == 0 &&
              verifier_calls == 0 && ca_calls == 0);
}

static void check_protocol(moq_transport_protocol_t protocol)
{
    moq_endpoint_cfg_t cfg = config(protocol);
    reset();
    connect_expect(&cfg, MOQ_ERR_NOMEM, true);
    CHECK(group_calls == 0 && timeout_calls == 1 && verifier_calls == 0);

    reset();
    cfg.preferred_tls_group = UINT16_MAX;
    connect_expect(&cfg, MOQ_ERR_NOMEM, true); /* false ignores the ID */
    CHECK(group_calls == 0 && provider_first_group == MOQ_TLS_GROUP_SECP256R1);

    /* All incomplete pair sizes ignore even an invalid bool representation. */
    const size_t start = offsetof(moq_endpoint_cfg_t, has_preferred_tls_group);
    const size_t end = offsetof(moq_endpoint_cfg_t, preferred_tls_group) + sizeof(uint16_t);
    for (size_t n = start; n < end; ++n) {
        reset();
        cfg = config(protocol);
        memset((uint8_t *)&cfg + start, 0xff, sizeof cfg - start);
        cfg.struct_size = (uint32_t)n;
        connect_expect(&cfg, MOQ_ERR_NOMEM, true);
        CHECK(group_calls == 0);
    }

    reset();
    cfg = config(protocol);
    cfg.has_preferred_tls_group = true;
    connect_expect(&cfg, MOQ_ERR_INVAL, false);

    const uint16_t groups[] = {MOQ_TLS_GROUP_X25519, MOQ_TLS_GROUP_SECP256R1,
                                UINT16_C(0xfeab), UINT16_MAX};
    for (size_t i = 0; i < sizeof groups / sizeof groups[0]; ++i) {
        reset();
        cfg.preferred_tls_group = groups[i];
#if MOQ_TEST_TLS_PREFERENCE_AVAILABLE
        connect_expect(&cfg, MOQ_ERR_NOMEM, true);
        CHECK(group_calls == 1 && group_arg == groups[i]);
        CHECK(provider_first_group == groups[i] && timeout_calls == 1);
        CHECK((protocol == MOQ_TRANSPORT_PROTOCOL_RAW_QUIC ? raw_creates : wt_creates) == 1);

        reset();
        group_result = -1;
        connect_expect(&cfg, MOQ_ERR_UNSUPPORTED, true);
        CHECK(group_calls == 1 && group_arg == groups[i]);
        CHECK(provider_first_group == MOQ_TLS_GROUP_SECP256R1);
        CHECK(timeout_calls == 0 && verifier_calls == 0);
#else
        connect_expect(&cfg, MOQ_ERR_UNSUPPORTED, false);
#endif
    }

#if MOQ_TEST_TLS_PREFERENCE_AVAILABLE
    /* Verified mode still applies the same group policy before trust. A trust
     * install failure retains its existing generic factory result. */
    reset();
    cfg.insecure_skip_verify = false;
    verifier_result = -1;
    connect_expect(&cfg, MOQ_ERR_INTERNAL, true);
    CHECK(group_calls == 1 && verifier_calls == 1 && timeout_calls == 1);
    reset();
    group_result = -1;
    connect_expect(&cfg, MOQ_ERR_UNSUPPORTED, true);
    CHECK(group_calls == 1 && verifier_calls == 0 && timeout_calls == 0);
#ifdef MOQ_SERVICE_HAVE_PICOQUIC_CERT_CALLBACK
    reset();
    cfg.verify_certificate = trust;
    cfg.verify_certificate_ctx = &quic_token;
    callback_result = MOQ_ERR_NOMEM;
    connect_expect(&cfg, MOQ_ERR_INTERNAL, true);
    CHECK(group_calls == 1 && verifier_calls == 1 && timeout_calls == 1);
#endif
#endif

    /* A refused backend policy never allocates or reaches any TLS/facade
     * recorder. The backend may be built; it still cannot honour selection. */
    const moq_transport_backend_t backends[] = {
        MOQ_TRANSPORT_BACKEND_MVFST, MOQ_TRANSPORT_BACKEND_MSQUIC,
        MOQ_TRANSPORT_BACKEND_PROXYGEN, MOQ_TRANSPORT_BACKEND_WTQUIC_NETWORK,
        MOQ_TRANSPORT_BACKEND_WTQUIC_MSQUIC
    };
    for (size_t i = 0; i < sizeof backends / sizeof backends[0]; ++i) {
        reset();
        cfg = config(protocol);
        cfg.handshake_timeout_us = 0;
        cfg.backend = backends[i];
        cfg.has_preferred_tls_group = true;
        cfg.preferred_tls_group = MOQ_TLS_GROUP_X25519;
        connect_expect(&cfg, MOQ_ERR_UNSUPPORTED, false);
    }
}

int main(void)
{
#ifdef MOQ_SERVICE_HAVE_PQ_THREADED
    check_protocol(MOQ_TRANSPORT_PROTOCOL_RAW_QUIC);
#endif
#ifdef MOQ_SERVICE_HAVE_PICO_WT_MANAGED
    check_protocol(MOQ_TRANSPORT_PROTOCOL_WEBTRANSPORT);
#endif
    if (!failures) puts("PASS: endpoint_tls_group_forwarding");
    return failures != 0;
}
