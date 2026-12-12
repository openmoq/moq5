/*
 * CMSF-01 3.4: each MOQT Group "MUST begin with an Object containing a stream
 * access point (SAP) type 1 or 2". With strict CMAF validation (the cfg_init
 * default) write() holds every Object that opens a group to that rule: one
 * with starts_group, and one written while its track has no open group (its
 * first object, or the first after an ends_group), which opens a group just
 * the same. Each row runs on a fresh pre-ready sender with no endpoint and
 * one CMAF video track, and every refusal is checked to take nothing.
 *
 * Pinned:
 *   declared     an explicit or implicit start declaring TYPE_3 or NONE is
 *                MOQ_ERR_PROTO, the implicit start both as the track's first
 *                object and as the first after an ends_group; TYPE_1 and
 *                TYPE_2 starts are accepted, explicit or implicit; TYPE_3
 *                continuing an open group is accepted.
 *   undeclared   an explicit or implicit start whose first sample is not a
 *                sync sample (a P/B frame, an open-GOP independent sample) is
 *                MOQ_ERR_PROTO; a sync first sample is accepted either way;
 *                the same non-sync samples continuing an open group are
 *                accepted.
 *   timeline     with a generated SAP timeline, the explicit and the implicit
 *                TYPE_3 start get the same result, MOQ_ERR_PROTO.
 *   passthrough  with validate_cmaf false the implicit TYPE_3 start is
 *                accepted: the rule belongs to the validator.
 *
 * White-box: links moq-service-sender-test-internals (MOQ_MEDIA_SENDER_TESTING).
 */
#include <moq/media_sender.h>
#include "media_builders.h"
#include "media_sender_cmaf_init.h"
#include "test_support.h"
#include <stdbool.h>
#include <stdint.h>
#include <string.h>

static int failures = 0;

moq_media_sender_t *moq_media_sender_test_new_cfg(const moq_media_sender_cfg_t *cfg);
void moq_media_sender_test_free(moq_media_sender_t *s);

/* First-sample flags (ISO/IEC 14496-12 8.8.3.1): a sync sample; a non-sync
 * sample that depends on others (a P/B frame); a non-sync sample that depends
 * on no other (an open-GOP independent sample, at best SAP type 3). */
#define SFLAGS_SYNC     0x02000000u
#define SFLAGS_PB       0x01010000u
#define SFLAGS_OPEN_GOP 0x02010000u

#define NO_SAP (-1)

static const moq_bytes_t NS[1] = { { (const uint8_t *)"live", 4 } };

typedef struct {
    moq_media_sender_t *s;
    moq_media_track_t  *t;
} fx_t;

static bool fx_open(fx_t *f, bool validate, bool sap_timeline)
{
    memset(f, 0, sizeof(*f));
    moq_media_sender_cfg_t cfg;
    moq_media_sender_cfg_init_live_sized(&cfg, sizeof(cfg));
    cfg.namespace_ = (moq_namespace_t){ NS, 1 };
    cfg.validate_cmaf = validate;
    f->s = moq_media_sender_test_new_cfg(&cfg);
    MOQ_TEST_CHECK(f->s != NULL);
    if (!f->s) return false;
    uint8_t init[256];
    moq_media_track_cfg_t tc;
    moq_media_track_cfg_init_sized(&tc, sizeof(tc));
    tc.name = MOQ_BYTES_LITERAL("v");
    tc.media_type = MOQ_MEDIA_TYPE_VIDEO;
    tc.packaging = MOQ_MEDIA_PACKAGING_CMAF;
    tc.codec = MOQ_BYTES_LITERAL("avc1.64001f");
    tc.bitrate = 1000000;
    tc.timescale = 90000;
    tc.init_data = (moq_bytes_t){ init, sender_test_cmaf_init(init, 1) };
    tc.emit_sap_timeline = sap_timeline;
    moq_result_t rc = moq_media_sender_add_track(f->s, &tc, &f->t);
    MOQ_TEST_CHECK_EQ_INT((int)rc, (int)MOQ_OK);
    if (rc != MOQ_OK || !f->t) {
        moq_media_sender_test_free(f->s);
        f->s = NULL;
        return false;
    }
    return true;
}

static void fx_close(fx_t *f)
{
    if (f->s) moq_media_sender_test_free(f->s);
    f->s = NULL;
}

/* Write one single-sample CMAF chunk whose first sample carries `sflags`,
 * with is_sync set (the caller's claim; the validator checks the chunk), and
 * `sap` declared unless NO_SAP. Ownership follows the result: on MOQ_OK the
 * sender holds the chunk; on any refusal the caller's reference is the only
 * one left, which is checked before it is released. */
static moq_result_t put(fx_t *f, uint32_t sflags, bool starts, bool ends, int sap)
{
    uint8_t chunk[256];
    size_t n = moq_test_build_cmaf_chunk(chunk, 1, sflags, true, false, 0xAA);
    moq_rcbuf_t *b = NULL;
    if (moq_rcbuf_create(moq_alloc_default(), chunk, n, &b) != MOQ_OK) {
        MOQ_TEST_CHECK(!"payload");
        return MOQ_ERR_NOMEM;
    }
    moq_rcbuf_t *observer = moq_rcbuf_incref(b);
    moq_media_send_object_t o;
    memset(&o, 0, sizeof(o));
    o.struct_size = sizeof(o);
    o.payload = b;
    o.is_sync = true;
    o.starts_group = starts;
    o.ends_group = ends;
    if (sap != NO_SAP) {
        o.has_sap_type = true;
        o.sap_type = (moq_sap_type_t)sap;
    }
    moq_result_t rc = moq_media_sender_write(f->s, f->t, &o);
    if (rc != MOQ_OK) {
        MOQ_TEST_CHECK(moq_rcbuf_refcount(observer) == 2);   /* nothing taken */
        moq_rcbuf_decref(b);
    }
    moq_rcbuf_decref(observer);
    return rc;
}

/* How the Object under test meets its track. */
typedef enum {
    AT_EXPLICIT,      /* starts_group set, as the track's first object */
    AT_FIRST,         /* starts_group clear, as the track's first object */
    AT_AFTER_END,     /* starts_group clear, after a group closed by ends_group */
    AT_CONTINUATION   /* starts_group clear, inside a group a TYPE_1 start opened */
} at_t;

static const char *const AT_NAME[] = { "explicit", "first", "after_end", "continuation" };

static moq_result_t row(bool validate, bool sap_timeline, at_t at,
                        uint32_t sflags, int sap)
{
    fx_t f;
    if (!fx_open(&f, validate, sap_timeline)) return MOQ_ERR_INTERNAL;
    moq_result_t rc = MOQ_ERR_INTERNAL;
    if (at == AT_AFTER_END || at == AT_CONTINUATION) {
        moq_result_t lead = put(&f, SFLAGS_SYNC, true, at == AT_AFTER_END, MOQ_SAP_TYPE_1);
        MOQ_TEST_CHECK_EQ_INT((int)lead, (int)MOQ_OK);
        if (lead != MOQ_OK) { fx_close(&f); return MOQ_ERR_INTERNAL; }
    }
    rc = put(&f, sflags, at == AT_EXPLICIT, false, sap);
    fx_close(&f);
    return rc;
}

#define EXPECT(validate, tl, at, sflags, sap, want) do { \
    moq_result_t got_ = row((validate), (tl), (at), (sflags), (sap)); \
    if (got_ != (want)) { \
        fprintf(stderr, "FAIL: %s:%d: %s start, sflags 0x%08x, sap %d%s%s: " \
                "result %d, expected %d\n", __FILE__, __LINE__, AT_NAME[at], \
                (unsigned)(sflags), (int)(sap), (tl) ? ", SAP timeline" : "", \
                (validate) ? "" : ", passthrough", (int)got_, (int)(want)); \
        failures++; \
    } \
} while (0)

static void test_declared(void)
{
    int before = failures;
    static const at_t starts[] = { AT_EXPLICIT, AT_FIRST, AT_AFTER_END };
    for (size_t i = 0; i < sizeof(starts) / sizeof(starts[0]); i++) {
        EXPECT(true, false, starts[i], SFLAGS_SYNC, MOQ_SAP_TYPE_3, MOQ_ERR_PROTO);
        EXPECT(true, false, starts[i], SFLAGS_SYNC, MOQ_SAP_NONE, MOQ_ERR_PROTO);
        EXPECT(true, false, starts[i], SFLAGS_SYNC, MOQ_SAP_TYPE_1, MOQ_OK);
        EXPECT(true, false, starts[i], SFLAGS_SYNC, MOQ_SAP_TYPE_2, MOQ_OK);
    }
    EXPECT(true, false, AT_CONTINUATION, SFLAGS_SYNC, MOQ_SAP_TYPE_3, MOQ_OK);
    EXPECT(true, false, AT_CONTINUATION, SFLAGS_PB, MOQ_SAP_NONE, MOQ_OK);
    if (failures == before) printf("PASS: media_sender_group_start.declared\n");
}

static void test_undeclared(void)
{
    int before = failures;
    static const at_t starts[] = { AT_EXPLICIT, AT_FIRST, AT_AFTER_END };
    for (size_t i = 0; i < sizeof(starts) / sizeof(starts[0]); i++) {
        EXPECT(true, false, starts[i], SFLAGS_PB, NO_SAP, MOQ_ERR_PROTO);
        EXPECT(true, false, starts[i], SFLAGS_OPEN_GOP, NO_SAP, MOQ_ERR_PROTO);
        EXPECT(true, false, starts[i], SFLAGS_SYNC, NO_SAP, MOQ_OK);
    }
    EXPECT(true, false, AT_CONTINUATION, SFLAGS_PB, NO_SAP, MOQ_OK);
    EXPECT(true, false, AT_CONTINUATION, SFLAGS_OPEN_GOP, NO_SAP, MOQ_OK);
    if (failures == before) printf("PASS: media_sender_group_start.undeclared\n");
}

static void test_timeline(void)
{
    int before = failures;
    EXPECT(true, true, AT_EXPLICIT, SFLAGS_SYNC, MOQ_SAP_TYPE_3, MOQ_ERR_PROTO);
    EXPECT(true, true, AT_FIRST, SFLAGS_SYNC, MOQ_SAP_TYPE_3, MOQ_ERR_PROTO);
    EXPECT(true, true, AT_AFTER_END, SFLAGS_SYNC, MOQ_SAP_TYPE_3, MOQ_ERR_PROTO);
    EXPECT(true, true, AT_FIRST, SFLAGS_SYNC, MOQ_SAP_TYPE_1, MOQ_OK);
    if (failures == before) printf("PASS: media_sender_group_start.timeline\n");
}

static void test_passthrough(void)
{
    int before = failures;
    EXPECT(false, false, AT_FIRST, SFLAGS_SYNC, MOQ_SAP_TYPE_3, MOQ_OK);
    EXPECT(false, false, AT_FIRST, SFLAGS_PB, NO_SAP, MOQ_OK);
    if (failures == before) printf("PASS: media_sender_group_start.passthrough\n");
}

int main(void)
{
    test_declared();
    test_undeclared();
    test_timeline();
    test_passthrough();
    if (failures) {
        fprintf(stderr, "media_sender_group_start: %d failure(s)\n", failures);
        return 1;
    }
    MOQ_TEST_PASS("media_sender_group_start");
    return 0;
}
