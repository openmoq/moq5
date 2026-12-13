/*
 * quicst is a WebTransport facade of its own: an https:// endpoint on
 * BACKEND_QUICST must be accepted in a build with no other transport. No peer
 * is needed; nothing listens on the port.
 */

#include <moq/endpoint.h>
#include "test_support.h"

#include <string.h>

static int failures = 0;

int main(void)
{
    static const char *const urls[] = { "moqt://127.0.0.1:1", "https://127.0.0.1:1/moq" };
    static const moq_version_t draft18 = MOQ_VERSION_DRAFT_18;

    for (size_t i = 0; i < sizeof(urls) / sizeof(urls[0]); i++) {
        moq_endpoint_cfg_t cfg;
        moq_endpoint_cfg_init_sized(&cfg, sizeof(cfg));
        cfg.url.data = (const uint8_t *)urls[i];
        cfg.url.len = strlen(urls[i]);
        cfg.backend = MOQ_TRANSPORT_BACKEND_QUICST;
        cfg.insecure_skip_verify = true;
        cfg.versions.struct_size = sizeof(cfg.versions);
        cfg.versions.policy = MOQ_VERSION_POLICY_EXACT;
        cfg.versions.versions = &draft18;
        cfg.versions.version_count = 1;

        moq_endpoint_t *ep = NULL;
        MOQ_TEST_CHECK_EQ_INT((int)moq_endpoint_connect(&cfg, &ep), (int)MOQ_OK);
        if (ep != NULL) {
            (void)moq_endpoint_stop(ep);
            moq_endpoint_destroy(ep);
        }
    }
    return failures != 0;
}
