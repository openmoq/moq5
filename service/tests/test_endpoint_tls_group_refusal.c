/* A synchronous group refusal through the real managed factories. The hook
 * runs before any connection, DNS lookup or network thread is started. */
#include "endpoint_internal.h"
#include "test_support.h"

#include <picoquic.h>
#include <stdlib.h>
#include <string.h>

static int failures;
static unsigned allocations, live, setter_calls;

int moq_test_refuse_group_preference(picoquic_quic_t *quic, uint16_t group);
int moq_test_refuse_group_preference(picoquic_quic_t *quic, uint16_t group)
{
    MOQ_TEST_CHECK(quic != NULL);
    MOQ_TEST_CHECK_EQ_U64(group, MOQ_TLS_GROUP_X25519);
    ++setter_calls;
    return -1;
}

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
    MOQ_TEST_CHECK(ptr != NULL && live > 0);
    if (!ptr) return;
    max_align_t *base = (max_align_t *)ptr - 1;
    size_t original;
    memcpy(&original, base, sizeof original);
    MOQ_TEST_CHECK_EQ_SIZE(original, size);
    --live;
    free(base);
}

static void *record_realloc(void *ptr, size_t old, size_t size, void *ctx)
{
    (void)ctx;
    if (!ptr) return record_alloc(size, ctx);
    if (!size) { record_free(ptr, old, ctx); return NULL; }
    max_align_t *base = (max_align_t *)ptr - 1;
    size_t original;
    memcpy(&original, base, sizeof original);
    MOQ_TEST_CHECK_EQ_SIZE(original, old);
    max_align_t *next = realloc(base, sizeof(*base) + size);
    if (!next) return NULL;
    memcpy(next, &size, sizeof size);
    return next + 1;
}

static void check_refusal(const char *url, moq_transport_protocol_t protocol)
{
    const moq_alloc_t allocator = {
        .alloc = record_alloc, .realloc = record_realloc, .free = record_free
    };
    moq_endpoint_cfg_t cfg;
    moq_endpoint_cfg_init_sized(&cfg, sizeof cfg);
    cfg.url = (moq_bytes_t){(const uint8_t *)url, strlen(url)};
    cfg.alloc = &allocator;
    cfg.protocol = protocol;
    cfg.insecure_skip_verify = true;
    cfg.has_preferred_tls_group = true;
    cfg.preferred_tls_group = MOQ_TLS_GROUP_X25519;
    /* Also give connect an owned token copy to settle on factory failure. */
    static const uint8_t token[] = {1, 2, 3};
    const moq_auth_token_t auth = {
        .token_type = 1, .token_value = {token, sizeof token}
    };
    cfg.setup_auth_tokens = &auth;
    cfg.setup_auth_token_count = 1;
    allocations = setter_calls = 0;
    MOQ_TEST_CHECK_EQ_U64(live, 0);
    moq_endpoint_t *out = NULL;
    MOQ_TEST_CHECK_EQ_INT(moq_endpoint_connect(&cfg, &out), MOQ_ERR_UNSUPPORTED);
    MOQ_TEST_CHECK(out == NULL);
    MOQ_TEST_CHECK_EQ_U64(live, 0);
#if defined(PICOQUIC_KEY_EXCHANGE_PREFERENCE_VERSION) && \
    PICOQUIC_KEY_EXCHANGE_PREFERENCE_VERSION >= 1
    /* Prove this was a hook refusal after allocation, not an earlier reject. */
    MOQ_TEST_CHECK_EQ_U64(setter_calls, 1);
    MOQ_TEST_CHECK(allocations > 0);
#else
    /* No call or allocation against an unmodified older provider. */
    MOQ_TEST_CHECK_EQ_U64(setter_calls, 0);
    MOQ_TEST_CHECK_EQ_U64(allocations, 0);
#endif
}

int main(void)
{
#ifdef MOQ_SERVICE_HAVE_PQ_THREADED
    check_refusal("moqt://unresolved.invalid/media", MOQ_TRANSPORT_PROTOCOL_RAW_QUIC);
#endif
#ifdef MOQ_SERVICE_HAVE_PICO_WT_MANAGED
    check_refusal("https://unresolved.invalid/media", MOQ_TRANSPORT_PROTOCOL_WEBTRANSPORT);
#endif
    MOQ_TEST_PASS("endpoint_tls_group_refusal");
    return failures != 0;
}
