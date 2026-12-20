/*
 * Tests for the protocol-version registry: which versions are recognized,
 * which have an available profile, and how session creation responds.
 *
 * A version constant and its ALPN are registered independently of whether a
 * profile for that version is available in the build. moq_profile_lookup()
 * returns a profile only for available versions; moq_session_create() refuses
 * a version with no available profile. draft-16, draft-18 and draft-22 all
 * have wire-ready profiles; an unregistered version has none and is refused.
 */
#include <moq/moq.h>
#include "test_support.h"
#include "../../core/src/session/profile.h"

static moq_session_t *try_create(moq_version_t version, moq_result_t *rc_out)
{
    moq_session_cfg_t cfg;
    moq_session_cfg_init_sized(&cfg, sizeof(cfg), moq_alloc_default(), MOQ_PERSPECTIVE_CLIENT);
    cfg.version = version;
    moq_session_t *s = NULL;
    *rc_out = moq_session_create(&cfg, 0, &s);
    return s;
}

int main(void)
{
    int failures = 0;

    /* == Profile availability via moq_profile_lookup ================== */
    MOQ_TEST_CHECK(moq_profile_lookup(MOQ_VERSION_DRAFT_16) != NULL);
    MOQ_TEST_CHECK(moq_profile_lookup(MOQ_VERSION_DRAFT_18) != NULL);
    /* Unregistered versions have no profile. */
    MOQ_TEST_CHECK(moq_profile_lookup((moq_version_t)17) == NULL);
    MOQ_TEST_CHECK(moq_profile_lookup((moq_version_t)99) == NULL);
    /* Draft-22 is registered and wire-ready, so it is offered. */
    MOQ_TEST_CHECK(moq_profile_lookup(MOQ_VERSION_DRAFT_22) != NULL);
    MOQ_TEST_CHECK(moq_profile_lookup(MOQ_VERSION_DRAFT_22)->version == MOQ_VERSION_DRAFT_22);
    MOQ_TEST_CHECK(moq_version_supported(MOQ_VERSION_DRAFT_22));

    /* == Public supported-version queries ============================= *
     * Newest first and only wire-ready profiles. A short array gets the
     * count and is left as it was; NULL with no capacity is the probe. */
    MOQ_TEST_CHECK(moq_version_supported(MOQ_VERSION_DRAFT_16));
    MOQ_TEST_CHECK(moq_version_supported(MOQ_VERSION_DRAFT_18));
    MOQ_TEST_CHECK(!moq_version_supported((moq_version_t)17));
    MOQ_TEST_CHECK(!moq_version_supported((moq_version_t)99));
    {
        moq_version_t vs[8];
        size_t n = 99;
        MOQ_TEST_CHECK_EQ_INT(moq_versions_supported(vs, 8, &n), MOQ_OK);
        MOQ_TEST_CHECK_EQ_SIZE(n, 3);
        MOQ_TEST_CHECK_EQ_INT((int)vs[0], (int)MOQ_VERSION_DRAFT_22);
        MOQ_TEST_CHECK_EQ_INT((int)vs[1], (int)MOQ_VERSION_DRAFT_18);
        MOQ_TEST_CHECK_EQ_INT((int)vs[2], (int)MOQ_VERSION_DRAFT_16);
        moq_version_t exact[3];
        size_t got = 99;
        MOQ_TEST_CHECK_EQ_INT(moq_versions_supported(exact, 3, &got), MOQ_OK);
        MOQ_TEST_CHECK_EQ_SIZE(got, 3);
        MOQ_TEST_CHECK_EQ_INT((int)exact[0], (int)MOQ_VERSION_DRAFT_22);
        got = 99;
        MOQ_TEST_CHECK_EQ_INT(moq_versions_supported(NULL, 0, &got), MOQ_ERR_BUFFER);
        MOQ_TEST_CHECK_EQ_SIZE(got, 3);
        moq_version_t one[2] = { (moq_version_t)99, (moq_version_t)99 };
        got = 99;
        MOQ_TEST_CHECK_EQ_INT(moq_versions_supported(one, 2, &got), MOQ_ERR_BUFFER);
        MOQ_TEST_CHECK_EQ_SIZE(got, 3);
        MOQ_TEST_CHECK_EQ_INT((int)one[0], 99);
        MOQ_TEST_CHECK_EQ_INT((int)one[1], 99);
        /* Caller errors: a count of 0, and the array left as it was. */
        MOQ_TEST_CHECK_EQ_INT(moq_versions_supported(one, 2, NULL), MOQ_ERR_INVAL);
        MOQ_TEST_CHECK_EQ_INT((int)one[0], 99);
        MOQ_TEST_CHECK_EQ_INT(moq_versions_supported(NULL, 0, NULL), MOQ_ERR_INVAL);
        got = 99;
        MOQ_TEST_CHECK_EQ_INT(moq_versions_supported(NULL, 2, &got), MOQ_ERR_INVAL);
        MOQ_TEST_CHECK_EQ_SIZE(got, 0);
        /* The registry and the supported set agree on every version. */
        for (size_t i = 0; i < n; i++)
            MOQ_TEST_CHECK(moq_profile_lookup(vs[i]) != NULL &&
                           moq_profile_lookup(vs[i])->wire_ready);
    }

    /* == Session creation honours profile availability ================ */
    {
        /* Default (version 0) -> draft-16, succeeds. */
        moq_session_cfg_t cfg;
        moq_session_cfg_init_sized(&cfg, sizeof(cfg), moq_alloc_default(),
                             MOQ_PERSPECTIVE_CLIENT);
        moq_session_t *s = NULL;
        MOQ_TEST_CHECK_EQ_INT((int)moq_session_create(&cfg, 0, &s),
                              (int)MOQ_OK);
        MOQ_TEST_CHECK(s != NULL);
        moq_session_destroy(s);
    }
    {
        moq_result_t rc;
        moq_session_t *s = try_create(MOQ_VERSION_DRAFT_16, &rc);
        MOQ_TEST_CHECK_EQ_INT((int)rc, (int)MOQ_OK);
        MOQ_TEST_CHECK(s != NULL);
        moq_session_destroy(s);
    }
    {
        /* draft-18: profile available -> creation succeeds. */
        moq_result_t rc;
        moq_session_t *s = try_create(MOQ_VERSION_DRAFT_18, &rc);
        MOQ_TEST_CHECK_EQ_INT((int)rc, (int)MOQ_OK);
        MOQ_TEST_CHECK(s != NULL);
        moq_session_destroy(s);
    }
    {
        /* Unregistered versions: no profile, so this build does not
         * support them. */
        static const moq_version_t unregistered[] = {
            (moq_version_t)1, (moq_version_t)17, (moq_version_t)19,
            (moq_version_t)99,
        };
        for (size_t i = 0; i < sizeof(unregistered) / sizeof(unregistered[0]); i++) {
            moq_result_t rc;
            moq_session_t *s = try_create(unregistered[i], &rc);
            MOQ_TEST_CHECK_EQ_INT(rc, MOQ_ERR_UNSUPPORTED);
            MOQ_TEST_CHECK(s == NULL);
        }
    }

    /* == Every profile self-reports the version it was looked up by ===== *
     * The profile descriptor is the single authority for a session's
     * version, so the lookup key and the table's own field must agree for
     * EVERY supported version, not just the two named above. The domain is
     * swept exhaustively rather than listed: moq_version_t values are IETF
     * draft numbers -- small, monotonically increasing integers (this
     * document is at 18) -- so 0..255 covers every plausible future draft
     * by an order of magnitude, and a new profile added to
     * moq_profile_lookup() without its .version member leaves 0 here and
     * fails on its own iteration. */
    {
        int available = 0;
        for (unsigned v = 0; v <= 255u; v++) {
            const moq_profile_ops_t *ops =
                moq_profile_lookup((moq_version_t)v);
            if (!ops) continue;
            available++;
            /* the invariant: lookup key == the table's own declaration */
            MOQ_TEST_CHECK_EQ_INT((int)ops->version, (int)v);
        }
        /* Non-vacuity: the sweep must actually have found profiles. */
        MOQ_TEST_CHECK(available >= 2);
    }

    /* == moq_session_version: NULL, and the configured value ============ */
    {
        MOQ_TEST_CHECK_EQ_INT((int)moq_session_version(NULL), 0);
    }
    {
        /* The default (version 0 -> draft-16) reports draft-16, not 0. */
        moq_session_cfg_t cfg;
        moq_session_cfg_init_sized(&cfg, sizeof(cfg), moq_alloc_default(),
                                   MOQ_PERSPECTIVE_CLIENT);
        moq_session_t *s = NULL;
        MOQ_TEST_CHECK_EQ_INT((int)moq_session_create(&cfg, 0, &s),
                              (int)MOQ_OK);
        MOQ_TEST_CHECK_EQ_INT((int)moq_session_version(s),
                              (int)MOQ_VERSION_DRAFT_16);
        moq_session_destroy(s);
    }
    {
        const moq_version_t versions[] = { MOQ_VERSION_DRAFT_16,
                                           MOQ_VERSION_DRAFT_18,
                                           MOQ_VERSION_DRAFT_22 };
        for (size_t i = 0; i < sizeof(versions) / sizeof(versions[0]); i++) {
            moq_result_t rc;
            moq_session_t *s = try_create(versions[i], &rc);
            MOQ_TEST_CHECK_EQ_INT((int)rc, (int)MOQ_OK);
            MOQ_TEST_CHECK(s != NULL);
            if (s) {
                MOQ_TEST_CHECK_EQ_INT((int)moq_session_version(s),
                                      (int)versions[i]);
                moq_session_destroy(s);
            }
        }
    }

    MOQ_TEST_PASS("version_registry");
    return failures != 0;
}
