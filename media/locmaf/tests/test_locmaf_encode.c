/*
 * moq_locmaf_encoder_*(): CMAF chunks to the golden Objects (canonical
 * encoding, section 15.9), the full-header triggers, two-phase commit and
 * retry, rawBoxes, every chunk-reader refusal with its code and reason, and
 * the encoder counters.
 */
#include "locmaf_fixtures.h"
#include "media_builders.h"

#include <moq/vi64.h>

typedef struct enc_out {
    uint8_t buf[4096];
    size_t  len;
} enc_out_t;

static moq_result_t enc(lm_enc_t *e, uint64_t g, uint64_t o, const uint8_t *chunk,
                        size_t len, enc_out_t *out, moq_locmaf_reason_t *why)
{
    out->len = 0;
    *why = (moq_locmaf_reason_t)0xEEEE;
    return moq_locmaf_encode_chunk(&e->e, g, o, (moq_bytes_t){ chunk, len }, out->buf,
                                   sizeof(out->buf), &out->len, why);
}

static moq_locmaf_encoder_stats_t estats(const lm_enc_t *e)
{
    moq_locmaf_encoder_stats_t s;
    memset(&s, 0, sizeof(s));
    CHECK_RC(moq_locmaf_encoder_get_stats(&e->e, &s, sizeof(s)), MOQ_OK);
    return s;
}

static moq_locmaf_track_t v04(moq_locmaf_track_t t, uint32_t handler, bool elst)
{
    t.packaging_version = MOQ_LOCMAF_VERSION_0_4;
    t.handler_type = handler;
    t.has_edit_list = elst;
    return t;
}

/* The fixtures' canonical chunks encode to the fixture Objects, in order.
 * Their sequence numbers are 0, so every 0.4 track kind writes the same
 * Objects (fixture_objects_v04). */
static void test_fixture_objects(void)
{
    static const struct { bool v04; uint32_t handler; bool elst; } kinds[] = {
        { false, 0, false }, { true, MOQ_TEST_HANDLER_SOUN, false }, { true, MOQ_TEST_HANDLER_VIDE, false }, { true, MOQ_TEST_HANDLER_VIDE, true },
    };
    for (size_t kk = 0; kk < sizeof(kinds) / sizeof(kinds[0]); kk++)
    for (size_t s = 0; s < lm_sequence_count; s++) {
        const lm_sequence_t *seq = &lm_sequences[s];
        moq_locmaf_track_t track = lm_fixture_track(&seq->items[0]);
        if (kinds[kk].v04) track = v04(track, kinds[kk].handler, kinds[kk].elst);
        lm_enc_t e;
        CHECK_RC(lm_enc_open(&e, &track, 0, 0, 0), MOQ_OK);
        for (size_t i = 0; i < seq->count; i++) {
            const lm_fixture_t *f = &seq->items[i];
            uint8_t chunk[512], want[512];
            size_t cl = lm_fixture_canonical(f, chunk, sizeof(chunk));
            size_t wl = lm_fixture_object(f, want, sizeof(want));
            size_t bound = 0;
            moq_locmaf_reason_t why;
            CHECK_RC(moq_locmaf_encoder_check(&e.e, (moq_bytes_t){ chunk, cl }, &bound, &why),
                     MOQ_OK);
            enc_out_t out;
            moq_result_t rc = enc(&e, 0, f->object_id, chunk, cl, &out, &why);
            if (rc != MOQ_OK) fprintf(stderr, "  fixture %s kind %zu: %s\n", f->name, kk,
                                      moq_locmaf_reason_name(why));
            CHECK_RC(rc, MOQ_OK);
            if (rc == MOQ_OK) {
                CHECK_BYTES(out.buf, out.len, want, wl);
                CHECK(out.len <= bound);
            }
            moq_locmaf_encoder_commit(&e.e);
        }
        lm_enc_close(&e);
    }
}

/* F3 written the way a muxer might: every tfhd default, sdi equal to trex,
 * mfhd sequence 7, tfdt version 0. */
static size_t f3a_noncanonical(uint8_t *out, size_t cap, uint8_t *payload)
{
    lm_fill(payload, 5, 0x30);
    lm_chunk_spec_t s;
    memset(&s, 0, sizeof(s));
    s.track_id = 1;
    s.mfhd_seq = 7;
    s.tfdt_version = 0;
    s.bmdt = 900000;
    s.tfhd_flags = 0x02003A;
    s.tfhd_sdi = 1;
    s.tfhd_dur = 3000;
    s.tfhd_size = 5;
    s.tfhd_flags_value = 0x02000000;
    s.trun_flags = 0x001;
    s.n = 1;
    s.payload = payload;
    s.payload_len = 5;
    return lm_build_chunk(&s, out, cap);
}

static void test_noncanonical_sources(void)
{
    moq_locmaf_track_t tv = lm_track_v();
    uint8_t chunk[512], payload[8], want[512];
    size_t cl = f3a_noncanonical(chunk, sizeof(chunk), payload);
    size_t wl = lm_fixture_object(&lm_sequences[1].items[0], want, sizeof(want));
    lm_enc_t e;
    CHECK_RC(lm_enc_open(&e, &tv, 0, 0, 0), MOQ_OK);
    enc_out_t out;
    moq_locmaf_reason_t why;
    CHECK_RC(enc(&e, 0, 0, chunk, cl, &out, &why), MOQ_OK);
    CHECK_BYTES(out.buf, out.len, want, wl);
    lm_enc_close(&e);

    /* Per-sample values carried in trun where tfhd would do: the same
     * effective values give the same Object (section 11.1). */
    {
        static const uint32_t durs[3] = { 1024, 1024, 1024 };
        static const uint32_t sizes[3] = { 6, 5, 4 };
        static const uint32_t flags[3] = { 0x02000000, 0x02000000, 0x02000000 };
        static const int64_t ctos[3] = { 0, 0, 0 };
        uint8_t pl[16];
        lm_fill(pl, 15, 0x60);
        lm_chunk_spec_t s;
        memset(&s, 0, sizeof(s));
        s.track_id = 1; s.tfdt_version = 1; s.bmdt = 2048;
        s.trun_version = 1;
        s.trun_flags = 0x001 | 0x100 | 0x200 | 0x400 | 0x800;
        s.n = 3; s.durs = durs; s.sizes = sizes; s.flags = flags; s.ctos = ctos;
        s.payload = pl; s.payload_len = 15;
        cl = lm_build_chunk(&s, chunk, sizeof(chunk));
        moq_locmaf_track_t ta = lm_track_a();
        CHECK_RC(lm_enc_open(&e, &ta, 0, 0, 0), MOQ_OK);
        CHECK_RC(enc(&e, 0, 0, chunk, cl, &out, &why), MOQ_OK);
        wl = lm_fixture_object(&lm_sequences[2].items[0], want, sizeof(want));
        CHECK_BYTES(out.buf, out.len, want, wl);
        lm_enc_close(&e);
    }
}

static void test_full_header_triggers(void)
{
    moq_locmaf_track_t ta = lm_track_a();
    uint8_t c1[256], c2[256];
    const lm_fixture_t *f1 = &lm_sequences[0].items[0], *f2 = &lm_sequences[0].items[1];
    size_t l1 = lm_fixture_canonical(f1, c1, sizeof(c1));
    size_t l2 = lm_fixture_canonical(f2, c2, sizeof(c2));
    enc_out_t out;
    moq_locmaf_reason_t why;
    lm_enc_t e;

    /* BMDT jump: F2 with a BMDT that does not continue F1's */
    CHECK_RC(lm_enc_open(&e, &ta, 0, 0, 0), MOQ_OK);
    CHECK_RC(enc(&e, 0, 0, c1, l1, &out, &why), MOQ_OK);
    moq_locmaf_encoder_commit(&e.e);
    uint8_t jump[256];
    memcpy(jump, c2, l2);
    jump[70] = 0x05;                         /* tfdt 0x400 -> 0x500 */
    CHECK_RC(enc(&e, 0, 1, jump, l2, &out, &why), MOQ_OK);
    CHECK(out.buf[0] == MOQ_LOCMAF_ELEMENT_FULL_HEADER);
    lm_enc_close(&e);

    /* gap */
    CHECK_RC(lm_enc_open(&e, &ta, 0, 0, 0), MOQ_OK);
    CHECK_RC(enc(&e, 0, 0, c1, l1, &out, &why), MOQ_OK);
    moq_locmaf_encoder_commit(&e.e);
    CHECK_RC(enc(&e, 0, 2, c2, l2, &out, &why), MOQ_OK);
    CHECK(out.buf[0] == MOQ_LOCMAF_ELEMENT_FULL_HEADER);
    /* without commit nothing moved: the next Location is still a delta */
    CHECK_RC(enc(&e, 0, 1, c2, l2, &out, &why), MOQ_OK);
    CHECK(out.buf[0] == MOQ_LOCMAF_ELEMENT_DELTA_HEADER);
    lm_enc_close(&e);

    /* new group, after rawBoxes, after reset */
    CHECK_RC(lm_enc_open(&e, &ta, 0, 0, 0), MOQ_OK);
    CHECK_RC(enc(&e, 0, 0, c1, l1, &out, &why), MOQ_OK);
    moq_locmaf_encoder_commit(&e.e);
    CHECK_RC(enc(&e, 1, 0, c2, l2, &out, &why), MOQ_OK);
    CHECK(out.buf[0] == MOQ_LOCMAF_ELEMENT_FULL_HEADER);
    CHECK_RC(moq_locmaf_encode_raw_boxes(&e.e, 0, 1, (moq_bytes_t){ c1, l1 }, out.buf,
                                         sizeof(out.buf), &out.len, &why), MOQ_OK);
    CHECK(out.len == l1 + 1 && out.buf[0] == MOQ_LOCMAF_ELEMENT_RAW_BOXES);
    CHECK(memcmp(out.buf + 1, c1, l1) == 0);
    moq_locmaf_encoder_commit(&e.e);
    CHECK_RC(enc(&e, 0, 2, c2, l2, &out, &why), MOQ_OK);
    CHECK(out.buf[0] == MOQ_LOCMAF_ELEMENT_FULL_HEADER);
    moq_locmaf_encoder_commit(&e.e);
    moq_locmaf_encoder_reset(&e.e);
    moq_locmaf_encoder_reset(NULL);
    CHECK_RC(enc(&e, 0, 3, c2, l2, &out, &why), MOQ_OK);
    CHECK(out.buf[0] == MOQ_LOCMAF_ELEMENT_FULL_HEADER);
    lm_enc_close(&e);
}

static void test_two_phase(void)
{
    moq_locmaf_track_t ta = lm_track_a();
    uint8_t c1[256], c2[256], c4[256];
    size_t l1 = lm_fixture_canonical(&lm_sequences[0].items[0], c1, sizeof(c1));
    size_t l2 = lm_fixture_canonical(&lm_sequences[0].items[1], c2, sizeof(c2));
    size_t l4 = lm_fixture_canonical(&lm_sequences[2].items[0], c4, sizeof(c4));
    enc_out_t a, b;
    moq_locmaf_reason_t why;
    lm_enc_t e;
    CHECK_RC(lm_enc_open(&e, &ta, 0, 0, 0), MOQ_OK);
    CHECK_RC(enc(&e, 0, 0, c1, l1, &a, &why), MOQ_OK);
    moq_locmaf_encoder_commit(&e.e);
    /* retry before commit is byte-identical */
    CHECK_RC(enc(&e, 0, 1, c2, l2, &a, &why), MOQ_OK);
    CHECK_RC(enc(&e, 0, 1, c2, l2, &b, &why), MOQ_OK);
    CHECK_BYTES(a.buf, a.len, b.buf, b.len);
    /* BUFFER: the exact length, nothing staged in its place */
    size_t len = 0;
    CHECK_RC(moq_locmaf_encode_chunk(&e.e, 0, 1, (moq_bytes_t){ c2, l2 }, NULL, 0, &len,
                                     &why), MOQ_ERR_BUFFER);
    CHECK_EQ(len, a.len);
    CHECK_RC(moq_locmaf_encode_chunk(&e.e, 0, 1, (moq_bytes_t){ c2, l2 }, b.buf, a.len - 1,
                                     &len, &why), MOQ_ERR_BUFFER);
    /* check() between encode and commit leaves the stage alone */
    size_t bound;
    CHECK_RC(moq_locmaf_encoder_check(&e.e, (moq_bytes_t){ c4, l4 }, &bound, &why), MOQ_OK);
    CHECK(bound >= 15);
    moq_locmaf_encoder_commit(&e.e);
    /* the committed reference is F2's: an identical next chunk is empty */
    uint8_t c3[256];
    memcpy(c3, c2, l2);
    c3[70] = 0x08;                           /* tfdt 0x800 = 1024 + 1024 */
    CHECK_RC(enc(&e, 0, 2, c3, l2, &a, &why), MOQ_OK);
    uint8_t empty[] = { 3, 0, 0xCA, 0xFE, 0xBA, 0xBE };
    CHECK_BYTES(a.buf, a.len, empty, sizeof(empty));
    moq_locmaf_encoder_stats_t st = estats(&e);
    CHECK_EQ(st.stages_replaced, 1);
    CHECK_EQ(st.stages_committed, 2);
    CHECK_EQ(st.chunks_encoded, 4);
    CHECK_EQ(st.full_headers_written, 1);
    CHECK_EQ(st.delta_headers_written, 3);
    /* commit with nothing staged changes nothing */
    moq_locmaf_encoder_commit(&e.e);
    moq_locmaf_encoder_commit(&e.e);
    CHECK_EQ(estats(&e).stages_committed, 3);
    moq_locmaf_encoder_commit(NULL);
    /* an object_id at or below the committed position */
    CHECK_RC(enc(&e, 0, 2, c3, l2, &a, &why), MOQ_ERR_INVAL);
    CHECK_RC(enc(&e, 0, 0, c3, l2, &a, &why), MOQ_ERR_INVAL);
    CHECK_RC(moq_locmaf_encode_raw_boxes(&e.e, 0, 1, (moq_bytes_t){ c1, l1 }, a.buf,
                                         sizeof(a.buf), &a.len, &why), MOQ_ERR_INVAL);
    /* arguments */
    CHECK_RC(moq_locmaf_encode_chunk(NULL, 0, 9, (moq_bytes_t){ c1, l1 }, a.buf, 10, &len,
                                     &why), MOQ_ERR_INVAL);
    CHECK_RC(moq_locmaf_encode_chunk(&e.e, 0, 9, (moq_bytes_t){ c1, l1 }, a.buf, 10, NULL,
                                     &why), MOQ_ERR_INVAL);
    CHECK_RC(moq_locmaf_encode_chunk(&e.e, 0, 9, (moq_bytes_t){ NULL, 1 }, a.buf, 10, &len,
                                     &why), MOQ_ERR_INVAL);
    CHECK_RC(moq_locmaf_encode_chunk(&e.e, 0, 9, (moq_bytes_t){ c1, l1 }, NULL, 10, &len,
                                     &why), MOQ_ERR_INVAL);
    CHECK_RC(moq_locmaf_encoder_check(NULL, (moq_bytes_t){ c1, l1 }, &bound, &why),
             MOQ_ERR_INVAL);
    /* UINT64_MAX ends a group's positions */
    CHECK_RC(enc(&e, 4, UINT64_MAX, c1, l1, &a, &why), MOQ_OK);
    moq_locmaf_encoder_commit(&e.e);
    CHECK_RC(enc(&e, 4, 0, c1, l1, &a, &why), MOQ_ERR_INVAL);
    lm_enc_close(&e);
}

/* The section 11.2 rules for sizes, on the encoder side. */
static void test_size_rules(void)
{
    moq_locmaf_track_t ta = lm_track_a();
    lm_enc_t e;
    enc_out_t out;
    moq_locmaf_reason_t why;
    uint8_t chunk[512], pl[64];
    lm_fill(pl, sizeof(pl), 1);
    static const uint32_t uni[3] = { 7, 7, 7 };
    lm_chunk_spec_t s;
    memset(&s, 0, sizeof(s));
    s.track_id = 1; s.tfdt_version = 1; s.trun_flags = 0x201;
    s.n = 3; s.sizes = uni; s.payload = pl; s.payload_len = 21;
    size_t cl = lm_build_chunk(&s, chunk, sizeof(chunk));
    CHECK_RC(lm_enc_open(&e, &ta, 0, 0, 0), MOQ_OK);
    CHECK_RC(enc(&e, 0, 0, chunk, cl, &out, &why), MOQ_OK);
    /* uniform n > 1: ID 6, never ID 1 */
    uint8_t want[] = { 2, 6, 6, 7, 0x0A, 0, 0x0E, 3 };
    CHECK_BYTES(out.buf, out.len - 21, want, sizeof(want));
    lm_enc_close(&e);
    /* n = 1: neither */
    s.n = 1; s.payload_len = 7;
    cl = lm_build_chunk(&s, chunk, sizeof(chunk));
    CHECK_RC(lm_enc_open(&e, &ta, 0, 0, 0), MOQ_OK);
    CHECK_RC(enc(&e, 0, 0, chunk, cl, &out, &why), MOQ_OK);
    uint8_t want1[] = { 2, 4, 0x0A, 0, 0x0E, 1 };
    CHECK_BYTES(out.buf, out.len - 7, want1, sizeof(want1));
    lm_enc_close(&e);
}

/* -- Refusals ------------------------------------------------------------------ */

static void expect_refused(const moq_locmaf_track_t *t, const uint8_t *chunk, size_t len,
                           moq_result_t rc, moq_locmaf_reason_t r, const char *what)
{
    lm_enc_t e;
    CHECK_RC(lm_enc_open(&e, t, 4, 4, 2), MOQ_OK);
    enc_out_t out;
    moq_locmaf_reason_t why;
    size_t bound = 7;
    moq_result_t c = moq_locmaf_encoder_check(&e.e, (moq_bytes_t){ chunk, len }, &bound, &why);
    moq_result_t got = enc(&e, 0, 0, chunk, len, &out, &why);
    if (got != rc || why != r)
        fprintf(stderr, "  refusal %s: %s\n", what, moq_locmaf_reason_name(why));
    CHECK_RC(got, rc);
    CHECK_WHY(why, r);
    CHECK_RC(c, rc);                          /* check() agrees */
    CHECK_EQ(bound, 7);
    moq_locmaf_encoder_stats_t st = estats(&e);
    CHECK_EQ(st.chunks_refused, 2);
    CHECK_WHY(st.last_reason, r);
    CHECK_EQ(st.chunks_encoded, 0);
    moq_locmaf_encoder_commit(&e.e);
    CHECK_EQ(estats(&e).stages_committed, 0);
    lm_enc_close(&e);
}

static lm_chunk_spec_t base_spec(uint8_t *payload)
{
    lm_chunk_spec_t s;
    memset(&s, 0, sizeof(s));
    s.track_id = 1;
    s.tfdt_version = 1;
    s.tfhd_flags = 0x020010;
    s.tfhd_size = 4;
    s.trun_flags = 0x001;
    s.n = 1;
    lm_fill(payload, 4, 9);
    s.payload = payload;
    s.payload_len = 4;
    return s;
}

/* Patch the first occurrence of a box type's 4CC bytes + offset. */
static void patch(uint8_t *buf, size_t len, const char *type, size_t off, uint8_t v)
{
    for (size_t i = 0; i + 4 <= len; i++)
        if (memcmp(buf + i, type, 4) == 0) { buf[i + off] = v; return; }
    fprintf(stderr, "patch: no %s\n", type);
    exit(2);
}

static void test_refusals(void)
{
    moq_locmaf_track_t ta = lm_track_a(), p8 = lm_track_p8();
    uint8_t pl[8], c[1024], b[256];
    size_t n, k;
    lm_chunk_spec_t s;
    const moq_result_t P = MOQ_ERR_PROTO, U = MOQ_ERR_UNSUPPORTED, L = MOQ_ERR_LIMIT;

    /* the base chunk encodes */
    s = base_spec(pl);
    n = lm_build_chunk(&s, c, sizeof(c));
    {
        lm_enc_t e;
        CHECK_RC(lm_enc_open(&e, &ta, 0, 0, 0), MOQ_OK);
        enc_out_t out;
        moq_locmaf_reason_t why;
        CHECK_RC(enc(&e, 0, 0, c, n, &out, &why), MOQ_OK);
        lm_enc_close(&e);
    }

    /* PROTO: malformed CMAF and the track_ID */
    s = base_spec(pl); n = lm_build_chunk(&s, c, sizeof(c));
    patch(c, n, "mfhd", 0, 'x');                   /* mfhd becomes an unknown box */
    expect_refused(&ta, c, n, U, MOQ_LOCMAF_REASON_UNKNOWN_BOX, "mfhd renamed");
    /* no mfhd: the moof shrinks by its 16 bytes */
    s = base_spec(pl); n = lm_build_chunk(&s, c, sizeof(c));
    memmove(c + 8, c + 24, n - 24);
    n -= 16;
    c[3] = (uint8_t)(c[3] - 16);
    expect_refused(&ta, c, n, P, MOQ_LOCMAF_REASON_MALFORMED_CMAF, "no mfhd");
    s = base_spec(pl); n = lm_build_chunk(&s, c, sizeof(c));
    c[3] = (uint8_t)(c[3] + 1);                    /* moof overruns */
    expect_refused(&ta, c, n, P, MOQ_LOCMAF_REASON_MALFORMED_CMAF, "moof overrun");
    s = base_spec(pl); s.trun_flags = 0x405; s.n = 1;
    { static const uint32_t f[1] = { 0 }; s.flags = f; n = lm_build_chunk(&s, c, sizeof(c)); }
    expect_refused(&ta, c, n, P, MOQ_LOCMAF_REASON_MALFORMED_CMAF, "first + per-sample flags");
    s = base_spec(pl); s.tfhd_size = 5; n = lm_build_chunk(&s, c, sizeof(c));
    expect_refused(&ta, c, n, P, MOQ_LOCMAF_REASON_MALFORMED_CMAF, "sizes past the payload");
    s = base_spec(pl); s.track_id = 2; n = lm_build_chunk(&s, c, sizeof(c));
    expect_refused(&ta, c, n, P, MOQ_LOCMAF_REASON_TRACK_ID, "track_ID");
    {
        static const uint8_t styp[8] = { 'c', 'm', 'f', 's', 0, 0, 0, 0 };
        lm_gen_box_t g[2] = { { LM_FOURCC_T('s','t','y','p'), styp, 8 },
                              { LM_FOURCC_T('s','t','y','p'), styp, 8 } };
        s = base_spec(pl); s.gen_boxes = g; s.gen_box_count = 2;
        n = lm_build_chunk(&s, c, sizeof(c));
        expect_refused(&ta, c, n, P, MOQ_LOCMAF_REASON_MALFORMED_CMAF, "two styp");
        s.gen_box_count = 1; g[0].len = 7;
        n = lm_build_chunk(&s, c, sizeof(c));
        expect_refused(&ta, c, n, P, MOQ_LOCMAF_REASON_MALFORMED_CMAF, "bad styp");
        g[0].type = LM_FOURCC_T('a','b','c','d');
        n = lm_build_chunk(&s, c, sizeof(c));
        expect_refused(&ta, c, n, U, MOQ_LOCMAF_REASON_GEN_BOX_UNSUPPORTED, "abcd before moof");
        g[0].type = LM_FOURCC_T('f','t','y','p'); g[0].len = 8;
        n = lm_build_chunk(&s, c, sizeof(c));
        expect_refused(&ta, c, n, U, MOQ_LOCMAF_REASON_STRUCTURE, "ftyp before moof");
        /* more genBoxes than the limit (2) */
        static const uint8_t none[1] = { 0 };
        lm_gen_box_t g3[3] = { { LM_FOURCC_T('f','r','e','e'), none, 0 },
                               { LM_FOURCC_T('f','r','e','e'), none, 0 },
                               { LM_FOURCC_T('f','r','e','e'), none, 0 } };
        s = base_spec(pl); s.gen_boxes = g3; s.gen_box_count = 3;
        n = lm_build_chunk(&s, c, sizeof(c));
        expect_refused(&ta, c, n, L, MOQ_LOCMAF_REASON_LIMIT, "genBoxes past the limit");
    }

    /* UNSUPPORTED: outside the field model */
    s = base_spec(pl); n = lm_build_chunk(&s, c, sizeof(c));
    memcpy(c + n, c, n);
    expect_refused(&ta, c, 2 * n, U, MOQ_LOCMAF_REASON_MULTI_CHUNK, "two chunks");
    memcpy(c + n, "\0\0\0\x08" "free", 8);
    expect_refused(&ta, c, n + 8, U, MOQ_LOCMAF_REASON_STRUCTURE, "a box after the mdat");
    expect_refused(&ta, c, n - 12, U, MOQ_LOCMAF_REASON_STRUCTURE, "no mdat");
    k = lm_hex("0000000C 6D646174 01020304", b, sizeof(b));
    memcpy(b + k, c, n);
    expect_refused(&ta, b, k + n, U, MOQ_LOCMAF_REASON_STRUCTURE, "mdat before moof");
    s = base_spec(pl); s.tfhd_flags |= 0x01; n = lm_build_chunk(&s, c, sizeof(c));
    expect_refused(&ta, c, n, U, MOQ_LOCMAF_REASON_DATA_LAYOUT, "base-data-offset");
    s = base_spec(pl); s.tfhd_flags |= 0x010000; n = lm_build_chunk(&s, c, sizeof(c));
    expect_refused(&ta, c, n, U, MOQ_LOCMAF_REASON_STRUCTURE, "duration-is-empty");
    s = base_spec(pl); s.trun_flags = 0; n = lm_build_chunk(&s, c, sizeof(c));
    expect_refused(&ta, c, n, U, MOQ_LOCMAF_REASON_DATA_LAYOUT, "no data offset");
    s = base_spec(pl); s.data_offset_override = true; s.data_offset = 7;
    n = lm_build_chunk(&s, c, sizeof(c));
    expect_refused(&ta, c, n, U, MOQ_LOCMAF_REASON_DATA_LAYOUT, "data offset elsewhere");
    s = base_spec(pl); s.tfhd_size = 3; n = lm_build_chunk(&s, c, sizeof(c));
    expect_refused(&ta, c, n, U, MOQ_LOCMAF_REASON_DATA_LAYOUT, "samples short of the payload");
    s = base_spec(pl); s.n = 0; n = lm_build_chunk(&s, c, sizeof(c));
    expect_refused(&ta, c, n, U, MOQ_LOCMAF_REASON_DATA_LAYOUT, "no samples, a payload");
    s = base_spec(pl); s.n = 5; s.payload_len = 0; s.tfhd_size = 0;
    n = lm_build_chunk(&s, c, sizeof(c));
    expect_refused(&ta, c, n, L, MOQ_LOCMAF_REASON_LIMIT, "samples past the limit");
    k = lm_hex("0000001C 73626770 00000000 726F6C6C 00000001 00000001 00000001", b, sizeof(b));
    s = base_spec(pl); s.traf_extra = b; s.traf_extra_len = k;
    n = lm_build_chunk(&s, c, sizeof(c));
    expect_refused(&ta, c, n, U, MOQ_LOCMAF_REASON_SAMPLE_GROUPS, "sbgp");
    k = lm_hex("0000001A 73677064 01000000 726F6C6C 00000002 00000001 FFFF", b, sizeof(b));
    s.traf_extra_len = k; n = lm_build_chunk(&s, c, sizeof(c));
    expect_refused(&ta, c, n, U, MOQ_LOCMAF_REASON_SAMPLE_GROUPS, "sgpd");
    k = lm_hex("0000001E 73756273 00000000 00000001 00000001 0001 0004 00 00 00000000",
               b, sizeof(b));
    s.traf_extra_len = k; n = lm_build_chunk(&s, c, sizeof(c));
    expect_refused(&ta, c, n, U, MOQ_LOCMAF_REASON_SUBS, "subs");
    k = lm_hex("00000018 75756964 000102030405060708090A0B0C0D0E0F", b, sizeof(b));
    s.traf_extra_len = k; n = lm_build_chunk(&s, c, sizeof(c));
    expect_refused(&ta, c, n, U, MOQ_LOCMAF_REASON_UNKNOWN_BOX, "uuid in traf");
    s.traf_extra = c; s.traf_extra_len = 0;
    k = lm_hex("00000022 70737368 00000000 1077EFECC0B24D02ACE33C1E52E2FB4B 00000002 ABCD",
               b, sizeof(b));
    s = base_spec(pl); s.moof_extra = b; s.moof_extra_len = k;
    n = lm_build_chunk(&s, c, sizeof(c));
    expect_refused(&ta, c, n, U, MOQ_LOCMAF_REASON_FRAGMENT_PSSH, "pssh in moof");
    k = lm_hex("00000018 74726166 00000010 74666864 00020000 00000001", b, sizeof(b));
    s.moof_extra_len = k; n = lm_build_chunk(&s, c, sizeof(c));
    expect_refused(&ta, c, n, U, MOQ_LOCMAF_REASON_STRUCTURE, "two traf");
    s = base_spec(pl); n = lm_build_chunk(&s, c, sizeof(c));
    patch(c, n, "tfdt", 0, 'x');
    expect_refused(&ta, c, n, U, MOQ_LOCMAF_REASON_UNKNOWN_BOX, "tfdt renamed");
    /* size escapes */
    s = base_spec(pl); n = lm_build_chunk(&s, c, sizeof(c));
    k = lm_hex("00000001 66726565 0000000000000010", b, sizeof(b));
    memcpy(b + k, c, n);
    expect_refused(&ta, b, k + n, U, MOQ_LOCMAF_REASON_SIZE_ESCAPE, "largesize");
    {
        s = base_spec(pl); n = lm_build_chunk(&s, c, sizeof(c));
        for (size_t i = 4; i + 4 <= n; i++)
            if (memcmp(c + i, "trun", 4) == 0) { memset(c + i - 4, 0, 4); break; }
        expect_refused(&ta, c, n, U, MOQ_LOCMAF_REASON_SIZE_ESCAPE, "nested size 0");
    }

    /* CENC */
    {
        static const uint8_t ivs[8] = { 1, 2, 3, 4, 5, 6, 7, 8 };
        static const uint16_t counts[1] = { 1 }, clear[1] = { 1 };
        static const uint32_t prot[1] = { 3 };
        /* a protected track with a nonzero IV size: no senc, no IVs to carry */
        moq_locmaf_track_t p16 = lm_track_p16(), p0 = lm_track_p0();
        s = base_spec(pl);
        n = lm_build_chunk(&s, c, sizeof(c));
        expect_refused(&p8, c, n, U, MOQ_LOCMAF_REASON_AUX_INFO, "IV size 8, no senc");
        expect_refused(&p16, c, n, U, MOQ_LOCMAF_REASON_AUX_INFO, "IV size 16, no senc");
        {
            lm_enc_t e0;
            CHECK_RC(lm_enc_open(&e0, &p0, 0, 0, 0), MOQ_OK);
            enc_out_t out0;
            moq_locmaf_reason_t why0;
            CHECK_RC(enc(&e0, 0, 0, c, n, &out0, &why0), MOQ_OK);   /* IV size 0 */
            lm_enc_close(&e0);
        }
        s = base_spec(pl); s.senc = true; s.iv = 8; s.ivs = ivs;
        n = lm_build_chunk(&s, c, sizeof(c));
        expect_refused(&ta, c, n, P, MOQ_LOCMAF_REASON_CLEAR_TRACK_CENC, "senc on a clear track");
        patch(c, n, "senc", 4, 1);                 /* version 1 */
        expect_refused(&p8, c, n, U, MOQ_LOCMAF_REASON_AUX_INFO, "senc version 1");
        n = lm_build_chunk(&s, c, sizeof(c));
        patch(c, n, "senc", 7, 4);                 /* an unknown flag */
        expect_refused(&p8, c, n, U, MOQ_LOCMAF_REASON_AUX_INFO, "senc flags");
        s.iv = 7; n = lm_build_chunk(&s, c, sizeof(c));
        expect_refused(&p8, c, n, P, MOQ_LOCMAF_REASON_MALFORMED_CMAF, "senc IV size");
        s.iv = 8; s.saiz_saio = true; n = lm_build_chunk(&s, c, sizeof(c));
        lm_enc_t e;
        CHECK_RC(lm_enc_open(&e, &p8, 0, 0, 0), MOQ_OK);
        enc_out_t out;
        moq_locmaf_reason_t why;
        CHECK_RC(enc(&e, 0, 0, c, n, &out, &why), MOQ_OK);   /* saiz and saio agree */
        lm_enc_close(&e);
        patch(c, n, "saio", 15, 0x7F);             /* saio offset elsewhere */
        expect_refused(&p8, c, n, U, MOQ_LOCMAF_REASON_AUX_INFO, "saio offset");
        n = lm_build_chunk(&s, c, sizeof(c));
        patch(c, n, "saiz", 8, 9);                 /* saiz default 9, aux 8 */
        expect_refused(&p8, c, n, U, MOQ_LOCMAF_REASON_AUX_INFO, "saiz size");
        s.sub_counts = counts; s.clear = clear; s.prot = prot; s.saiz_saio = false;
        n = lm_build_chunk(&s, c, sizeof(c));
        CHECK_RC(lm_enc_open(&e, &p8, 0, 0, 0), MOQ_OK);
        CHECK_RC(enc(&e, 0, 0, c, n, &out, &why), MOQ_OK);   /* 1 + 3 = 4 */
        lm_enc_close(&e);
        static const uint32_t prot2[1] = { 2 };
        s.prot = prot2; n = lm_build_chunk(&s, c, sizeof(c));
        expect_refused(&p8, c, n, P, MOQ_LOCMAF_REASON_MALFORMED_CMAF, "subsample sum");
        static const uint16_t counts5[1] = { 5 }, clear5[5] = { 0 };
        static const uint32_t prot5[5] = { 4, 0, 0, 0, 0 };
        s.sub_counts = counts5; s.clear = clear5; s.prot = prot5;
        n = lm_build_chunk(&s, c, sizeof(c));
        expect_refused(&p8, c, n, L, MOQ_LOCMAF_REASON_LIMIT, "subsamples past the limit");
        /* saiz and saio without a senc */
        s = base_spec(pl); s.senc = true; s.iv = 8; s.ivs = ivs; s.saiz_saio = true;
        n = lm_build_chunk(&s, c, sizeof(c));
        patch(c, n, "senc", 0, 'x');
        expect_refused(&p8, c, n, U, MOQ_LOCMAF_REASON_UNKNOWN_BOX, "senc renamed");
    }

    /* rawBoxes: the decoder's rule */
    {
        lm_enc_t e;
        CHECK_RC(lm_enc_open(&e, &ta, 0, 0, 0), MOQ_OK);
        enc_out_t out;
        moq_locmaf_reason_t why;
        k = lm_hex("00000007 66726565", b, sizeof(b));
        CHECK_RC(moq_locmaf_encode_raw_boxes(&e.e, 0, 0, (moq_bytes_t){ b, k }, out.buf,
                 sizeof(out.buf), &out.len, &why), MOQ_ERR_PROTO);
        CHECK_WHY(why, MOQ_LOCMAF_REASON_RAW_BOXES_MALFORMED);
        k = lm_hex("00000010 66747970 636D6663 00000000 00000008 6D6F6F76", b, sizeof(b));
        CHECK_RC(moq_locmaf_encode_raw_boxes(&e.e, 0, 0, (moq_bytes_t){ b, k }, out.buf,
                 sizeof(out.buf), &out.len, &why), MOQ_ERR_UNSUPPORTED);
        CHECK_WHY(why, MOQ_LOCMAF_REASON_RAW_BOXES_UNSUPPORTED);
        CHECK_RC(moq_locmaf_encode_raw_boxes(&e.e, 0, 0, (moq_bytes_t){ NULL, 0 }, out.buf,
                 sizeof(out.buf), &out.len, &why), MOQ_ERR_PROTO);
        s = base_spec(pl); n = lm_build_chunk(&s, c, sizeof(c));
        size_t len = 0;
        CHECK_RC(moq_locmaf_encode_raw_boxes(&e.e, 0, 0, (moq_bytes_t){ c, n }, NULL, 0, &len,
                 &why), MOQ_ERR_BUFFER);
        CHECK_EQ(len, n + 1);
        moq_locmaf_encoder_stats_t st = estats(&e);
        CHECK_EQ(st.chunks_refused, 3);
        CHECK_EQ(st.raw_boxes_written, 0);
        lm_enc_close(&e);
    }
}

/* -- Version 0.4: the sequence number (sections 10.1, 12.3) --------------------- */

/* obj with one tuple added at the end of its header's properties: where 0.4
 * puts IDs 18 and 20 when no ID 27 follows. 0 when obj holds no whole
 * header element or out (cap bytes) cannot hold the result. */
static size_t with_tuple(const uint8_t *obj, size_t n, const uint8_t *tuple, size_t tn,
                         uint8_t *out, size_t cap)
{
    size_t pos = 0;
    while (pos < n) {
        uint64_t type = 0, len = 0;
        size_t at = pos;
        size_t k = moq_vi64_decode(obj + pos, n - pos, &type);
        if (!k) return 0;
        pos += k;
        k = moq_vi64_decode(obj + pos, n - pos, &len);
        if (!k || len > n - pos - k) return 0;
        pos += k;
        if (type == MOQ_LOCMAF_ELEMENT_GEN_BOX) { pos += (size_t)len; continue; }
        size_t rest = n - pos - (size_t)len;
        if (cap < at) return 0;
        memcpy(out, obj, at);
        size_t o = at;
        size_t w = moq_vi64_encode(type, out + o, cap - o);
        if (!w) return 0;
        o += w;
        w = moq_vi64_encode(len + tn, out + o, cap - o);
        if (!w) return 0;
        o += w;
        if (cap - o < (size_t)len + tn + rest) return 0;
        memcpy(out + o, obj + pos, (size_t)len);
        o += (size_t)len;
        memcpy(out + o, tuple, tn);
        o += tn;
        memcpy(out + o, obj + pos + (size_t)len, rest);
        return o + rest;
    }
    return 0;
}

/* One group of one-sample chunks on track a's timing, with the given
 * sequence numbers, each encoded and committed. */
static void seq_group(const moq_locmaf_track_t *t, const uint32_t *seqs, size_t count,
                      enc_out_t *objs)
{
    lm_enc_t e;
    CHECK_RC(lm_enc_open(&e, t, 0, 0, 0), MOQ_OK);
    for (size_t k = 0; k < count; k++) {
        uint8_t pl[4], c[256];
        lm_chunk_spec_t s = base_spec(pl);
        s.mfhd_seq = seqs[k];
        s.bmdt = 1024u * k;
        size_t n = lm_build_chunk(&s, c, sizeof(c));
        moq_locmaf_reason_t why;
        CHECK_RC(enc(&e, 0, k, c, n, &objs[k], &why), MOQ_OK);
        moq_locmaf_encoder_commit(&e.e);
    }
    lm_enc_close(&e);
}

static void test_v04_sequence(void)
{
    moq_locmaf_track_t t3 = lm_track_a(), t4 = v04(lm_track_a(), MOQ_TEST_HANDLER_SOUN, false);
    static const uint32_t zeros[5] = { 0, 0, 0, 0, 0 };
    static enc_out_t base[5], o3[5], o4[5];
    seq_group(&t3, zeros, 5, base);
    /* seq_zero: with every number 0 the versions write the same Objects */
    seq_group(&t4, zeros, 5, o4);
    for (size_t k = 0; k < 5; k++) CHECK_BYTES(o4[k].buf, o4[k].len, base[k].buf, base[k].len);
    CHECK(base[0].buf[0] == MOQ_LOCMAF_ELEMENT_FULL_HEADER);
    CHECK(base[1].buf[0] == MOQ_LOCMAF_ELEMENT_DELTA_HEADER);

    /* Each row: the numbers, then per Object the tuple 0.4 adds (empty:
     * none). 0.3 adds nothing: its Objects are the all-zero group's. */
    static const struct {
        const char *name;
        uint32_t seqs[5];
        size_t count;
        const char *add[5];
    } rows[] = {
        /* seq_constant: the step stays 0 */
        { "constant", { 7, 7, 7 }, 3, { "12 07", "", "" } },
        /* seq_plus_one: the first delta sets the step, later ones inherit it */
        { "plus_one", { 1, 2, 3, 4 }, 4, { "12 01", "14 02", "", "" } },
        /* seq_reset: a jump changes the step, and the next change restores it */
        { "reset", { 10, 11, 12, 20, 21 }, 5, { "12 0A", "14 02", "", "14 0E", "14 0D" } },
        /* seq_wrap: 0xFFFFFFFF to 0 is a step of +1 */
        { "wrap", { 0xFFFFFFFEu, 0xFFFFFFFFu, 0, 1 }, 4,
          { "12 F0FFFFFFFE", "14 02", "", "" } },
        /* seq_backwards: a negative step */
        { "backwards", { 5, 3, 1 }, 3, { "12 05", "14 03", "" } },
        /* seq_zero_then_numbers: no ID 18 for 0, then a step */
        { "zero_first", { 0, 9 }, 2, { "", "14 12" } },
    };
    for (size_t r = 0; r < sizeof(rows) / sizeof(rows[0]); r++) {
        size_t n = rows[r].count;
        seq_group(&t3, rows[r].seqs, n, o3);
        seq_group(&t4, rows[r].seqs, n, o4);
        lm_dec_t d3, d4;
        CHECK_RC(lm_dec_open(&d3, &t3, 0, 0, 0), MOQ_OK);
        CHECK_RC(lm_dec_open(&d4, &t4, 0, 0, 0), MOQ_OK);
        for (size_t k = 0; k < n; k++) {
            uint8_t tuple[16], want[512];
            size_t tn = lm_hex(rows[r].add[k], tuple, sizeof(tuple));
            size_t wn = tn ? with_tuple(base[k].buf, base[k].len, tuple, tn, want, sizeof(want))
                           : base[k].len;
            CHECK(wn != 0);
            if (!tn) memcpy(want, base[k].buf, wn);
            bool ok4 = o4[k].len == wn && memcmp(o4[k].buf, want, wn) == 0;
            bool ok3 = o3[k].len == base[k].len &&
                       memcmp(o3[k].buf, base[k].buf, base[k].len) == 0;
            if (!ok4 || !ok3) fprintf(stderr, "  seq row %s object %zu\n", rows[r].name, k);
            CHECK(ok4);
            CHECK(ok3);
            /* both decoders: 0.4 reports the number, 0.3 reports 0 */
            moq_locmaf_chunk_t c3, c4;
            moq_locmaf_reason_t why;
            CHECK_RC(moq_locmaf_decoder_push(&d4.d, 0, k, (moq_bytes_t){ o4[k].buf, o4[k].len },
                                             &c4, sizeof(c4), &why), MOQ_OK);
            CHECK_EQ(c4.sequence_number, rows[r].seqs[k]);
            CHECK_RC(moq_locmaf_decoder_push(&d3.d, 0, k, (moq_bytes_t){ o3[k].buf, o3[k].len },
                                             &c3, sizeof(c3), &why), MOQ_OK);
            CHECK_EQ(c3.sequence_number, 0);
        }
        lm_dec_close(&d3);
        lm_dec_close(&d4);
    }
}

/* -- Section 8.4: boxes between moof and mdat, and ahead of styp ------------------ */

static const uint8_t STYP[16] = { 0, 0, 0, 16, 's', 't', 'y', 'p', 'c', 'm', 'f', 's',
                                  0, 0, 0, 0 };
static const uint8_t FREE[8] = { 0, 0, 0, 8, 'f', 'r', 'e', 'e' };

/* Insert len bytes at offset at of buf (n bytes long). */
static size_t splice(uint8_t *buf, size_t n, size_t at, const uint8_t *b, size_t len)
{
    memmove(buf + at + len, buf + at, n - at);
    memcpy(buf + at, b, len);
    return n + len;
}

/* The base chunk, from its moof, with gap bytes between the moof and the
 * mdat and the data offset still pointing at the payload. */
static size_t chunk_with_gap(uint8_t *c, size_t cap, const uint8_t *gap, size_t gap_len)
{
    uint8_t pl[4];
    lm_chunk_spec_t s = base_spec(pl);
    size_t n = lm_build_chunk(&s, c, cap);
    size_t mdat = lm_find_box(c, n, "mdat");
    if (!gap_len) return n;
    s.data_offset_override = true;
    s.data_offset = (uint32_t)(mdat + 8 + gap_len);
    n = lm_build_chunk(&s, c, cap);
    return splice(c, n, mdat, gap, gap_len);
}

static void expect_raw_object(const moq_locmaf_track_t *t, const uint8_t *chunk, size_t n,
                              const uint8_t *carried, size_t cn, uint64_t not_carried)
{
    lm_enc_t e;
    CHECK_RC(lm_enc_open(&e, t, 0, 0, 0), MOQ_OK);
    size_t bound = 0;
    moq_locmaf_reason_t why;
    CHECK_RC(moq_locmaf_encoder_check(&e.e, (moq_bytes_t){ chunk, n }, &bound, &why), MOQ_OK);
    CHECK_EQ(bound, cn + 1);
    enc_out_t out;
    CHECK_RC(enc(&e, 0, 0, chunk, n, &out, &why), MOQ_OK);
    CHECK(out.len == cn + 1 && out.buf[0] == MOQ_LOCMAF_ELEMENT_RAW_BOXES &&
          memcmp(out.buf + 1, carried, cn) == 0);
    moq_locmaf_encoder_commit(&e.e);
    moq_locmaf_encoder_stats_t st = estats(&e);
    CHECK_EQ(st.raw_boxes_written, 1);
    CHECK_EQ(st.chunks_encoded, 1);
    CHECK_EQ(st.full_headers_written + st.delta_headers_written, 0);
    CHECK_EQ(st.boxes_not_carried, not_carried);

    /* the decoder delivers the bytes, and the next chunk is a full header */
    lm_dec_t d;
    CHECK_RC(lm_dec_open(&d, t, 0, 0, 0), MOQ_OK);
    moq_locmaf_chunk_t ch;
    CHECK_RC(moq_locmaf_decoder_push(&d.d, 0, 0, (moq_bytes_t){ out.buf, out.len }, &ch,
                                     sizeof(ch), &why), MOQ_OK);
    CHECK_EQ(ch.kind, MOQ_LOCMAF_OBJECT_RAW_BOXES);
    CHECK(ch.raw_boxes.len == cn && memcmp(ch.raw_boxes.data, carried, cn) == 0);
    uint8_t pl[4], next[256];
    lm_chunk_spec_t s = base_spec(pl);
    s.bmdt = 1024;
    size_t nn = lm_build_chunk(&s, next, sizeof(next));
    CHECK_RC(enc(&e, 0, 1, next, nn, &out, &why), MOQ_OK);
    CHECK(out.buf[0] == MOQ_LOCMAF_ELEMENT_FULL_HEADER);
    CHECK_RC(moq_locmaf_decoder_push(&d.d, 0, 1, (moq_bytes_t){ out.buf, out.len }, &ch,
                                     sizeof(ch), &why), MOQ_OK);
    lm_dec_close(&d);
    lm_enc_close(&e);
}

/* The Object a lone chunk encodes to, and the encoder's boxes_not_carried. */
static size_t lone(const moq_locmaf_track_t *t, const uint8_t *c, size_t n, uint8_t *out,
                   uint64_t *not_carried)
{
    lm_enc_t e;
    CHECK_RC(lm_enc_open(&e, t, 0, 0, 0), MOQ_OK);
    enc_out_t o;
    moq_locmaf_reason_t why;
    moq_result_t rc = enc(&e, 0, 0, c, n, &o, &why);
    CHECK_RC(rc, MOQ_OK);
    if (not_carried) *not_carried = estats(&e).boxes_not_carried;
    lm_enc_close(&e);
    if (rc != MOQ_OK) return 0;
    memcpy(out, o.buf, o.len);
    return o.len;
}

static void test_between_boxes(void)
{
    moq_locmaf_track_t t3 = lm_track_a(), t4 = v04(lm_track_a(), MOQ_TEST_HANDLER_SOUN, false);
    const moq_locmaf_track_t *both[2] = { &t3, &t4 };
    uint8_t c[512], x[512];
    size_t n;

    /* between_raw: styp moof free mdat, whole, on both versions */
    n = chunk_with_gap(c + 16, sizeof(c) - 16, FREE, 8);
    memcpy(c, STYP, 16);
    n += 16;
    for (int v = 0; v < 2; v++) expect_raw_object(both[v], c, n, c, n, 0);
    /* two boxes between */
    memcpy(x, FREE, 8);
    memcpy(x + 8, FREE, 8);
    n = chunk_with_gap(c, sizeof(c), x, 16);
    for (int v = 0; v < 2; v++) expect_raw_object(both[v], c, n, c, n, 0);
    /* between_unvalidated: a box with no validator is refused, as the
     * decoder would refuse it */
    static const uint8_t XXXX[8] = { 0, 0, 0, 8, 'x', 'x', 'x', 'x' };
    n = chunk_with_gap(c, sizeof(c), XXXX, 8);
    for (int v = 0; v < 2; v++)
        expect_refused(both[v], c, n, MOQ_ERR_UNSUPPORTED,
                       MOQ_LOCMAF_REASON_RAW_BOXES_UNSUPPORTED, "xxxx between");
    /* after_mdat_structure: a box after the mdat is refused */
    n = chunk_with_gap(c, sizeof(c), NULL, 0);
    memcpy(c + n, FREE, 8);
    for (int v = 0; v < 2; v++)
        expect_refused(both[v], c, n + 8, MOQ_ERR_UNSUPPORTED, MOQ_LOCMAF_REASON_STRUCTURE,
                       "free after mdat");
    /* a box between and one after: refused, for the box after */
    n = chunk_with_gap(c, sizeof(c), FREE, 8);
    memcpy(c + n, FREE, 8);
    for (int v = 0; v < 2; v++)
        expect_refused(both[v], c, n + 8, MOQ_ERR_UNSUPPORTED, MOQ_LOCMAF_REASON_STRUCTURE,
                       "free between and after");
    /* a box between, then a second chunk */
    memcpy(x, c, n);
    for (int v = 0; v < 2; v++) {
        uint8_t two[1024];
        memcpy(two, c, n);
        memcpy(two + n, x, n);
        expect_refused(both[v], two, 2 * n, MOQ_ERR_UNSUPPORTED, MOQ_LOCMAF_REASON_MULTI_CHUNK,
                       "free between, two chunks");
    }
}

static void test_ahead_of_styp(void)
{
    moq_locmaf_track_t t3 = lm_track_a(), t4 = v04(lm_track_a(), MOQ_TEST_HANDLER_SOUN, false);
    uint8_t plain[256], c[512], want[512], got[512], ref[512];
    size_t pn = chunk_with_gap(plain, sizeof(plain), NULL, 0);
    uint64_t nc = 99;
    size_t n, wn, gn;

    /* ahead_of_styp_v04: free styp moof mdat carries styp moof mdat */
    n = 0;
    memcpy(c, FREE, 8); n += 8;
    memcpy(c + n, STYP, 16); n += 16;
    memcpy(c + n, plain, pn); n += pn;
    wn = lone(&t4, c + 8, n - 8, want, NULL);
    gn = lone(&t4, c, n, got, &nc);
    CHECK_BYTES(got, gn, want, wn);
    CHECK_EQ(nc, 1);
    /* ahead_of_styp_v03: 0.3 carries both as genBoxes, free first */
    gn = lone(&t3, c, n, got, &nc);
    size_t rn = lone(&t3, c + 8, n - 8, ref, NULL);
    CHECK_EQ(nc, 0);
    CHECK(gn == rn + 6 && memcmp(got, "\x01\x04" "free", 6) == 0 &&
          memcmp(got + 6, ref, rn) == 0);
    /* two boxes ahead */
    memmove(c + 8, c, n);
    memcpy(c, FREE, 8);
    n += 8;
    gn = lone(&t4, c, n, got, &nc);
    CHECK_BYTES(got, gn, want, wn);
    CHECK_EQ(nc, 2);

    /* styp_then_free: a box between styp and moof stays a genBox */
    n = 0;
    memcpy(c, STYP, 16); n += 16;
    memcpy(c + n, FREE, 8); n += 8;
    memcpy(c + n, plain, pn); n += pn;
    gn = lone(&t4, c, n, got, &nc);
    rn = lone(&t3, c, n, ref, NULL);
    CHECK_BYTES(got, gn, ref, rn);
    CHECK_EQ(nc, 0);
    /* no_styp: without a styp nothing is dropped */
    memcpy(c, FREE, 8);
    memcpy(c + 8, plain, pn);
    gn = lone(&t4, c, pn + 8, got, &nc);
    rn = lone(&t3, c, pn + 8, ref, NULL);
    CHECK_BYTES(got, gn, ref, rn);
    CHECK_EQ(nc, 0);

    /* ahead_and_between: free styp moof free mdat rides as styp moof free
     * mdat, the leading free not carried */
    n = chunk_with_gap(c + 24, sizeof(c) - 24, FREE, 8);
    memcpy(c, FREE, 8);
    memcpy(c + 8, STYP, 16);
    n += 24;
    expect_raw_object(&t4, c, n, c + 8, n - 8, 1);
    expect_raw_object(&t3, c, n, c, n, 0);
}

/* -- Section 15.6: an offset a version 1 trun cannot hold ----------------------- */

static void test_v04_wide_offset(void)
{
    static const int64_t wide[1] = { (int64_t)INT32_MAX + 1 };
    uint8_t pl[4], c[256], got[512], ref[512];
    lm_chunk_spec_t s = base_spec(pl);
    s.trun_flags = 0x801;
    s.ctos = wide;
    size_t n = lm_build_chunk(&s, c, sizeof(c));
    /* wide_offset_raw: 0.4 video without an edit list */
    moq_locmaf_track_t tv = lm_track_v();
    moq_locmaf_track_t forced = v04(tv, MOQ_TEST_HANDLER_VIDE, false);
    expect_raw_object(&forced, c, n, c, n, 0);
    /* wide_offset_header: the same chunk elsewhere is a header */
    moq_locmaf_track_t elst = v04(tv, MOQ_TEST_HANDLER_VIDE, true), soun = v04(tv, MOQ_TEST_HANDLER_SOUN, false);
    size_t rn = lone(&tv, c, n, ref, NULL);
    CHECK(rn > 0 && ref[0] == MOQ_LOCMAF_ELEMENT_FULL_HEADER);
    size_t gn = lone(&elst, c, n, got, NULL);
    CHECK_BYTES(got, gn, ref, rn);
    gn = lone(&soun, c, n, got, NULL);
    CHECK_BYTES(got, gn, ref, rn);
}

int main(void)
{
    test_fixture_objects();
    test_noncanonical_sources();
    test_full_header_triggers();
    test_two_phase();
    test_size_rules();
    test_refusals();
    test_v04_sequence();
    test_between_boxes();
    test_ahead_of_styp();
    test_v04_wide_offset();
    return lm_finish("locmaf_encode");
}
