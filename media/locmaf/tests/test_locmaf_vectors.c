/*
 * The golden vectors of the LOCMAF reference implementation, one set per
 * packaging version: "0.3" in tests/vectors and "0.4" in tests/vectors-0.4
 * (sources and licence in media/locmaf/THIRD_PARTY.md).
 *
 * For every case:
 *   - its manifest names the set's version, and each file matches the SHA-256
 *     the manifest lists, so the vectors are the released bytes;
 *   - init.mp4 gives the track facts, and the track is decoded and encoded at
 *     the set's version;
 *   - each Object, pushed in Location order across all of the case's Groups,
 *     decodes to the effective values of its file in effective/, field by
 *     field (on 0.4 the mfhd sequence number too), and writes the canonical
 *     chunk of its file in canonical/ byte for byte (section 15);
 *   - each canonical chunk, encoded at its Location by an encoder that saw
 *     the case's earlier chunks, gives back its Object byte for byte: the
 *     vectors' Objects are canonical encodings (section 15.9);
 *   - a self-framed file.locmaf holds exactly the case's Objects, in order,
 *     each behind its vi64 length (section 17).
 *
 * The one Object outside this library's scope is named in the case table with
 * the refusal it must get: the in-band CMAF Header of rawboxes-file, a
 * rawBoxes Object of ftyp and moov (section 9, for self-framed storage). This
 * library accepts rawBoxes only as one CMAF chunk of boxes it validates
 * (section 18), so it refuses that Object as UNSUPPORTED on both sides; the
 * Objects after it still decode and encode.
 *
 * A disagreement is settled against the draft text, never by editing a vector.
 *
 * Section numbers are those of draft-einarsson-moq-locmaf-01 and -02 alike.
 *
 * Usage: test_locmaf_vectors <vectors_dir> <version: 0.3 | 0.4>
 */
#include "locmaf_fixtures.h"

#include <moq/cmaf.h>
#include <stdint.h>
#include <stdlib.h>
#include <string.h>

#include "json.h"

/* -- Cases ------------------------------------------------------------------- */

typedef struct vector_case {
    const char         *name;
    size_t              objects;        /* the manifest's count */
    const char         *refused;        /* an Object this library refuses, or NULL */
    moq_result_t        refused_rc;
    moq_locmaf_reason_t refused_reason;
} vector_case_t;

static const vector_case_t cases_03[] = {
    { "uniform",            3, NULL, MOQ_OK, 0 },
    { "varying-sizes",      3, NULL, MOQ_OK, 0 },
    { "single-sample",      4, NULL, MOQ_OK, 0 },
    { "negative-ctos",      3, NULL, MOQ_OK, 0 },
    { "first-sample-flags", 3, NULL, MOQ_OK, 0 },
    { "per-sample-flags",   2, NULL, MOQ_OK, 0 },
    { "list-grow-shrink",   3, NULL, MOQ_OK, 0 },
    { "bmdt-reanchor",      4, NULL, MOQ_OK, 0 },
    { "cenc-subsamples",    3, NULL, MOQ_OK, 0 },
    { "cbcs-omit",          2, NULL, MOQ_OK, 0 },
    { "genboxes",           2, NULL, MOQ_OK, 0 },
    { "strict-cmf2-pair",   1, NULL, MOQ_OK, 0 },
    { "rawboxes-file",      3, "g000_o000", MOQ_ERR_UNSUPPORTED,
      MOQ_LOCMAF_REASON_RAW_BOXES_UNSUPPORTED },
    { "event-only",         2, NULL, MOQ_OK, 0 },
};

static const vector_case_t cases_04[] = {
    { "uniform",                3, NULL, MOQ_OK, 0 },
    { "varying-sizes",          3, NULL, MOQ_OK, 0 },
    { "single-sample",          4, NULL, MOQ_OK, 0 },
    { "negative-ctos",          3, NULL, MOQ_OK, 0 },
    { "edit-list",              3, NULL, MOQ_OK, 0 },
    { "edit-list-negative-cto", 3, NULL, MOQ_OK, 0 },
    { "first-sample-flags",     3, NULL, MOQ_OK, 0 },
    { "per-sample-flags",       2, NULL, MOQ_OK, 0 },
    { "list-grow-shrink",       3, NULL, MOQ_OK, 0 },
    { "bmdt-reanchor",          4, NULL, MOQ_OK, 0 },
    { "cenc-subsamples",        3, NULL, MOQ_OK, 0 },
    { "cbcs-omit",              2, NULL, MOQ_OK, 0 },
    { "genboxes",               2, NULL, MOQ_OK, 0 },
    { "strict-cmf2-pair",       1, NULL, MOQ_OK, 0 },
    { "rawboxes-file",          3, "g000_o000", MOQ_ERR_UNSUPPORTED,
      MOQ_LOCMAF_REASON_RAW_BOXES_UNSUPPORTED },
    { "event-only",             2, NULL, MOQ_OK, 0 },
    { "seqnum-constant",        6, NULL, MOQ_OK, 0 },
    { "seqnum-constant-video",  6, NULL, MOQ_OK, 0 },
    { "seqnum-increment",       6, NULL, MOQ_OK, 0 },
    { "seqnum-jumps",           6, NULL, MOQ_OK, 0 },
};

/* One set of vectors: its packaging version, its cases, and whether every
 * case's init.mp4 is a complete CMAF Header that moq_cmaf_parse_init_sized()
 * accepts (the 0.4 set's are; the 0.3 set's are partial, see below). */
typedef struct vector_set {
    const char          *row;
    moq_locmaf_version_t version;
    const vector_case_t *cases;
    size_t               case_count;
    bool                 headers_parse;
} vector_set_t;

static const vector_set_t sets[] = {
    { "locmaf_vectors", MOQ_LOCMAF_VERSION_0_3, cases_03,
      sizeof(cases_03) / sizeof(cases_03[0]), false },
    { "locmaf_vectors_04", MOQ_LOCMAF_VERSION_0_4, cases_04,
      sizeof(cases_04) / sizeof(cases_04[0]), true },
};

#define MAX_OBJECTS 16u
#define MAX_PATH 1024u

static const char *vectors_dir;
static const char *case_name;
static const char *object_name;
static bool quiet;      /* the controls expect failures and print none */

#define VFAIL(...) do { \
    if (!quiet) { \
        fprintf(stderr, "FAIL: %s/%s: ", case_name, object_name ? object_name : "-"); \
        fprintf(stderr, __VA_ARGS__); \
        fputc('\n', stderr); \
    } \
    lm_failures++; \
} while (0)

/* -- Files ------------------------------------------------------------------- */

typedef struct blob {
    uint8_t *data;
    size_t   len;
} blob_t;

/* The whole file at vectors_dir/case_name/rel, or { NULL, 0 } (and a failure)
 * when it cannot be read. */
static blob_t read_file(const char *rel)
{
    blob_t b = { NULL, 0 };
    char path[MAX_PATH];
    int n = snprintf(path, sizeof(path), "%s/%s/%s", vectors_dir, case_name, rel);
    if (n < 0 || (size_t)n >= sizeof(path)) { VFAIL("path too long: %s", rel); return b; }
    FILE *f = fopen(path, "rb");
    if (!f) { VFAIL("cannot open %s", path); return b; }
    size_t cap = 4096;
    b.data = malloc(cap);
    while (b.data) {
        size_t got = fread(b.data + b.len, 1, cap - b.len, f);
        b.len += got;
        if (b.len < cap) break;
        uint8_t *grown = realloc(b.data, cap * 2);
        if (!grown) { free(b.data); b.data = NULL; break; }
        b.data = grown;
        cap *= 2;
    }
    if (!b.data || ferror(f)) { VFAIL("cannot read %s", path); free(b.data); b.data = NULL; b.len = 0; }
    fclose(f);
    return b;
}

/* -- Track facts ---------------------------------------------------------------- */

/*
 * The 0.3 vectors' init.mp4 carry only what reconstruction reads: a clear
 * track has an empty stsd, and a protected one an encv whose sinf holds
 * schi(tenc) without frma or schm. They are not complete CMAF Headers
 * (section 6), so a CMAF parser may refuse them, and the track facts are read
 * here from tkhd, trex, tenc, hdlr and edts, as moq_locmaf_track_t allows. The
 * 0.4 vectors' headers are complete. Where moq_cmaf_parse_init_sized() accepts
 * a header, moq_locmaf_track_from_cmaf() must agree with what is read here.
 */
typedef struct span {
    const uint8_t *p;
    size_t         n;
} span_t;

static uint32_t be32(const uint8_t *p)
{
    return (uint32_t)p[0] << 24 | (uint32_t)p[1] << 16 | (uint32_t)p[2] << 8 | p[3];
}

/* The body of the index-th child box of type fourcc within s, or { NULL, 0 }. */
static span_t child(span_t s, const char *fourcc, unsigned index)
{
    for (size_t at = 0; s.p && s.n - at >= 8;) {
        uint32_t size = be32(s.p + at);
        if (size < 8 || size > s.n - at) break;
        if (memcmp(s.p + at + 4, fourcc, 4) == 0 && index-- == 0)
            return (span_t){ s.p + at + 8, size - 8u };
        at += size;
    }
    return (span_t){ NULL, 0 };
}

static size_t child_count(span_t s, const char *fourcc)
{
    size_t n = 0;
    while (child(s, fourcc, (unsigned)n).p) n++;
    return n;
}

static bool read_track_facts(const blob_t *init, moq_locmaf_version_t version,
                             moq_locmaf_track_t *t)
{
    span_t moov = child((span_t){ init->data, init->len }, "moov", 0);
    if (child_count(moov, "trak") != 1) return false;
    span_t trak = child(moov, "trak", 0);
    span_t tkhd = child(trak, "tkhd", 0);
    size_t id_at = tkhd.p && tkhd.p[0] == 1 ? 20u : 12u;
    if (!tkhd.p || tkhd.n < id_at + 4) return false;
    moq_locmaf_track_init(t);
    t->packaging_version = version;
    t->track_id = be32(tkhd.p + id_at);

    /* hdlr: version and flags, pre_defined, then handler_type; an edit list
     * is an elst in the trak's edts (sections 15.1, 15.6). */
    span_t mdia = child(trak, "mdia", 0);
    span_t hdlr = child(mdia, "hdlr", 0);
    if (hdlr.p && hdlr.n >= 12) t->handler_type = be32(hdlr.p + 8);
    t->has_edit_list = child(child(trak, "edts", 0), "elst", 0).p != NULL;

    span_t mvex = child(moov, "mvex", 0);
    bool have_trex = false;
    for (unsigned i = 0; !have_trex; i++) {
        span_t trex = child(mvex, "trex", i);
        if (!trex.p) break;
        if (trex.n < 24 || be32(trex.p + 4) != t->track_id) continue;
        t->trex_default_sample_description_index = be32(trex.p + 8);
        t->trex_default_sample_duration = be32(trex.p + 12);
        t->trex_default_sample_size = be32(trex.p + 16);
        t->trex_default_sample_flags = be32(trex.p + 20);
        have_trex = true;
    }
    if (!have_trex || t->track_id == 0) return false;

    /* The first sample entry's sinf/schi/tenc: after the 8 bytes of the stsd
     * FullBox and entry_count, the entry's fixed fields (78 bytes for a
     * visual entry, 28 for an audio one) come before its child boxes. */
    span_t stbl = child(child(mdia, "minf", 0), "stbl", 0);
    span_t sd = child(stbl, "stsd", 0);
    if (!sd.p || sd.n < 8 || be32(sd.p + 4) == 0) return true;   /* clear: no sample entry */
    span_t entries = { sd.p + 8, sd.n - 8 };
    if (entries.n < 8) return false;
    uint32_t esize = be32(entries.p);
    if (esize < 8 || esize > entries.n) return false;
    bool visual = memcmp(entries.p + 4, "encv", 4) == 0;
    bool audio = memcmp(entries.p + 4, "enca", 4) == 0;
    if (!visual && !audio) return true;                            /* clear */
    size_t fixed = visual ? 78u : 28u;
    if (esize - 8u < fixed) return false;
    span_t kids = { entries.p + 8 + fixed, esize - 8u - fixed };
    span_t tenc = child(child(child(kids, "sinf", 0), "schi", 0), "tenc", 0);
    if (!tenc.p || tenc.n < 24) return false;
    t->is_protected = tenc.p[6] == 1;
    t->default_per_sample_iv_size = tenc.p[7];
    return true;
}

/* -- SHA-256 (FIPS 180-4) ------------------------------------------------------ */

typedef struct sha256 {
    uint32_t h[8];
    uint8_t  block[64];
    uint64_t total;
} sha256_t;

static const uint32_t sha256_k[64] = {
    0x428a2f98, 0x71374491, 0xb5c0fbcf, 0xe9b5dba5, 0x3956c25b, 0x59f111f1, 0x923f82a4, 0xab1c5ed5,
    0xd807aa98, 0x12835b01, 0x243185be, 0x550c7dc3, 0x72be5d74, 0x80deb1fe, 0x9bdc06a7, 0xc19bf174,
    0xe49b69c1, 0xefbe4786, 0x0fc19dc6, 0x240ca1cc, 0x2de92c6f, 0x4a7484aa, 0x5cb0a9dc, 0x76f988da,
    0x983e5152, 0xa831c66d, 0xb00327c8, 0xbf597fc7, 0xc6e00bf3, 0xd5a79147, 0x06ca6351, 0x14292967,
    0x27b70a85, 0x2e1b2138, 0x4d2c6dfc, 0x53380d13, 0x650a7354, 0x766a0abb, 0x81c2c92e, 0x92722c85,
    0xa2bfe8a1, 0xa81a664b, 0xc24b8b70, 0xc76c51a3, 0xd192e819, 0xd6990624, 0xf40e3585, 0x106aa070,
    0x19a4c116, 0x1e376c08, 0x2748774c, 0x34b0bcb5, 0x391c0cb3, 0x4ed8aa4a, 0x5b9cca4f, 0x682e6ff3,
    0x748f82ee, 0x78a5636f, 0x84c87814, 0x8cc70208, 0x90befffa, 0xa4506ceb, 0xbef9a3f7, 0xc67178f2,
};

#define ROR32(x, n) (((x) >> (n)) | ((x) << (32 - (n))))

static void sha256_block(sha256_t *s, const uint8_t *p)
{
    uint32_t w[64];
    for (int i = 0; i < 16; i++)
        w[i] = (uint32_t)p[4 * i] << 24 | (uint32_t)p[4 * i + 1] << 16 |
               (uint32_t)p[4 * i + 2] << 8 | (uint32_t)p[4 * i + 3];
    for (int i = 16; i < 64; i++) {
        uint32_t s0 = ROR32(w[i - 15], 7) ^ ROR32(w[i - 15], 18) ^ (w[i - 15] >> 3);
        uint32_t s1 = ROR32(w[i - 2], 17) ^ ROR32(w[i - 2], 19) ^ (w[i - 2] >> 10);
        w[i] = w[i - 16] + s0 + w[i - 7] + s1;
    }
    uint32_t a = s->h[0], b = s->h[1], c = s->h[2], d = s->h[3];
    uint32_t e = s->h[4], f = s->h[5], g = s->h[6], h = s->h[7];
    for (int i = 0; i < 64; i++) {
        uint32_t t1 = h + (ROR32(e, 6) ^ ROR32(e, 11) ^ ROR32(e, 25)) +
                      ((e & f) ^ (~e & g)) + sha256_k[i] + w[i];
        uint32_t t2 = (ROR32(a, 2) ^ ROR32(a, 13) ^ ROR32(a, 22)) +
                      ((a & b) ^ (a & c) ^ (b & c));
        h = g; g = f; f = e; e = d + t1;
        d = c; c = b; b = a; a = t1 + t2;
    }
    s->h[0] += a; s->h[1] += b; s->h[2] += c; s->h[3] += d;
    s->h[4] += e; s->h[5] += f; s->h[6] += g; s->h[7] += h;
}

/* The digest of len bytes at p, as 64 lowercase hex digits and a NUL. */
static void sha256_hex(const uint8_t *p, size_t len, char out[65])
{
    static const uint32_t iv[8] = {
        0x6a09e667, 0xbb67ae85, 0x3c6ef372, 0xa54ff53a,
        0x510e527f, 0x9b05688c, 0x1f83d9ab, 0x5be0cd19,
    };
    sha256_t s;
    memcpy(s.h, iv, sizeof(iv));
    s.total = (uint64_t)len;
    for (; len >= 64; p += 64, len -= 64) sha256_block(&s, p);
    if (len) memcpy(s.block, p, len);   /* p may be NULL when len is 0 */
    s.block[len] = 0x80;
    if (len >= 56) {
        memset(s.block + len + 1, 0, 63 - len);
        sha256_block(&s, s.block);
        memset(s.block, 0, 56);
    } else {
        memset(s.block + len + 1, 0, 55 - len);
    }
    uint64_t bits = s.total * 8u;
    for (int i = 0; i < 8; i++) s.block[63 - i] = (uint8_t)(bits >> (8 * i));
    sha256_block(&s, s.block);
    static const char digits[] = "0123456789abcdef";
    for (int i = 0; i < 32; i++) {
        uint8_t byte = (uint8_t)(s.h[i / 4] >> (24 - 8 * (i % 4)));
        out[2 * i] = digits[byte >> 4];
        out[2 * i + 1] = digits[byte & 15];
    }
    out[64] = '\0';
}

/* -- JSON access --------------------------------------------------------------- */

static struct json_value_s *parse_json(const blob_t *b, const char *what)
{
    struct json_value_s *v = b->data ? json_parse(b->data, b->len) : NULL;
    if (b->data && !v) VFAIL("%s is not JSON", what);
    return v;
}

static struct json_value_s *member(struct json_value_s *obj, const char *key)
{
    struct json_object_s *o = obj ? json_value_as_object(obj) : NULL;
    if (!o) return NULL;
    for (struct json_object_element_s *e = o->start; e; e = e->next)
        if (e->name->string_size == strlen(key) &&
            memcmp(e->name->string, key, e->name->string_size) == 0)
            return e->value;
    return NULL;
}

/* An integer member, signed or not. Returns false (and a failure) when it is
 * absent, not an integer, or out of range. */
static bool number_value(struct json_value_s *v, const char *what, bool is_signed,
                         uint64_t *out_u, int64_t *out_s)
{
    struct json_number_s *n = v ? json_value_as_number(v) : NULL;
    char text[32];
    if (!n || n->number_size == 0 || n->number_size >= sizeof(text)) {
        VFAIL("%s is not an integer", what);
        return false;
    }
    memcpy(text, n->number, n->number_size);
    text[n->number_size] = '\0';
    for (size_t i = 0; i < n->number_size; i++)
        if (!((text[i] >= '0' && text[i] <= '9') || (i == 0 && text[i] == '-' && is_signed))) {
            VFAIL("%s is not an integer: %s", what, text);
            return false;
        }
    char *end = NULL;
    if (is_signed) *out_s = strtoll(text, &end, 10);
    else *out_u = strtoull(text, &end, 10);
    if (!end || *end != '\0') { VFAIL("%s is out of range: %s", what, text); return false; }
    return true;
}

static uint64_t get_u64(struct json_value_s *obj, const char *key)
{
    uint64_t u = 0;
    int64_t s = 0;
    (void)number_value(member(obj, key), key, false, &u, &s);
    return u;
}

/* An optional string member's text, or NULL. */
static const struct json_string_s *get_string(struct json_value_s *obj, const char *key)
{
    struct json_value_s *v = member(obj, key);
    return v ? json_value_as_string(v) : NULL;
}

/* Hex text into out; false (and a failure) on a malformed string or overflow. */
static bool unhex(const struct json_string_s *s, const char *what, uint8_t *out,
                  size_t cap, size_t *out_len)
{
    *out_len = 0;
    if (!s) return true;
    if (s->string_size % 2 || s->string_size / 2 > cap) { VFAIL("%s: bad hex length", what); return false; }
    for (size_t i = 0; i < s->string_size; i += 2) {
        int v[2];
        for (int k = 0; k < 2; k++) {
            char c = s->string[i + (size_t)k];
            v[k] = (c >= '0' && c <= '9') ? c - '0' : (c >= 'a' && c <= 'f') ? c - 'a' + 10 : -1;
            if (v[k] < 0) { VFAIL("%s: bad hex digit", what); return false; }
        }
        out[(*out_len)++] = (uint8_t)(v[0] << 4 | v[1]);
    }
    return true;
}

/* The effective-values keys a vector may carry; any other key fails, so that
 * a vector naming a value this test does not compare cannot pass unread. */
static void check_known_keys(struct json_value_s *eff)
{
    static const char *const known[] = {
        "sampleCount", "bmdt", "sampleDescriptionIndex", "durations", "sizes",
        "flags", "ctos", "perSampleIVSize", "ivs", "hasSubsamples",
        "subsampleCounts", "clearBytes", "protectedBytes", "genBoxes",
        "mdatLength", "mdatSha256", "rawBoxes", "sequenceNumber",
    };
    struct json_object_s *o = json_value_as_object(eff);
    if (!o) { VFAIL("effective values are not an object"); return; }
    for (struct json_object_element_s *e = o->start; e; e = e->next) {
        bool found = false;
        for (size_t i = 0; i < sizeof(known) / sizeof(known[0]); i++)
            if (e->name->string_size == strlen(known[i]) &&
                memcmp(e->name->string, known[i], e->name->string_size) == 0)
                found = true;
        if (!found) VFAIL("unknown effective-values key %.*s",
                          (int)e->name->string_size, e->name->string);
    }
}

/* -- Effective values ------------------------------------------------------------ */

typedef enum { LIST_DURATION, LIST_SIZE, LIST_FLAGS, LIST_CTO, LIST_SUBSAMPLE_COUNT,
               LIST_CLEAR, LIST_PROTECTED } list_kind_t;

/* The i-th value of a list on our side, as the JSON would print it. */
static int64_t ours(const moq_locmaf_chunk_t *c, list_kind_t k, size_t i)
{
    switch (k) {
    case LIST_DURATION:        return c->samples[i].duration;
    case LIST_SIZE:            return c->samples[i].size;
    case LIST_FLAGS:           return c->samples[i].flags;
    case LIST_CTO:             return c->samples[i].composition_offset;
    case LIST_SUBSAMPLE_COUNT: return c->samples[i].subsample_count;
    case LIST_CLEAR:           return c->subsamples[i].clear_bytes;
    case LIST_PROTECTED:       return c->subsamples[i].protected_bytes;
    }
    return -1;
}

/* A list member against ours (count entries). An absent member is the empty
 * list, which the vectors omit for an absent subsample map. */
static void check_list(struct json_value_s *eff, const char *key, const moq_locmaf_chunk_t *c,
                       list_kind_t k, size_t count)
{
    struct json_value_s *v = member(eff, key);
    struct json_array_s *a = v ? json_value_as_array(v) : NULL;
    if (v && !a) { VFAIL("%s is not a list", key); return; }
    size_t len = a ? a->length : 0;
    if (len != count) { VFAIL("%s: %zu entries, ours %zu", key, len, count); return; }
    size_t i = 0;
    for (struct json_array_element_s *e = a ? a->start : NULL; e; e = e->next, i++) {
        uint64_t u = 0;
        int64_t s = 0;
        bool is_signed = k == LIST_CTO;
        if (!number_value(e->value, key, is_signed, &u, &s)) return;
        int64_t want = is_signed ? s : (int64_t)u;
        if (!is_signed && u > INT64_MAX) { VFAIL("%s[%zu] out of range", key, i); return; }
        if (ours(c, k, i) != want)
            VFAIL("%s[%zu] = %lld, ours %lld", key, i, (long long)want, (long long)ours(c, k, i));
    }
}

static void check_effective(struct json_value_s *eff, const moq_locmaf_chunk_t *c)
{
    check_known_keys(eff);
    struct json_value_s *raw = member(eff, "rawBoxes");
    if (raw) {
        if (c->kind != MOQ_LOCMAF_OBJECT_RAW_BOXES) { VFAIL("a rawBoxes Object decoded as kind %u", (unsigned)c->kind); return; }
        char digest[65];
        sha256_hex(c->raw_boxes.data, c->raw_boxes.len, digest);
        const struct json_string_s *want = get_string(raw, "sha256");
        if (get_u64(raw, "length") != c->raw_boxes.len) VFAIL("rawBoxes length differs");
        if (!want || want->string_size != 64 || memcmp(want->string, digest, 64) != 0)
            VFAIL("rawBoxes sha256 differs: ours %s", digest);
        return;
    }
    if (c->kind != MOQ_LOCMAF_OBJECT_FULL && c->kind != MOQ_LOCMAF_OBJECT_DELTA) {
        VFAIL("a moof-carrying Object decoded as kind %u", (unsigned)c->kind);
        return;
    }
    if (get_u64(eff, "sampleCount") != c->sample_count)
        VFAIL("sampleCount %llu, ours %u", (unsigned long long)get_u64(eff, "sampleCount"), c->sample_count);
    if (get_u64(eff, "bmdt") != c->base_media_decode_time)
        VFAIL("bmdt %llu, ours %llu", (unsigned long long)get_u64(eff, "bmdt"),
              (unsigned long long)c->base_media_decode_time);
    if (get_u64(eff, "sampleDescriptionIndex") != c->sample_description_index)
        VFAIL("sampleDescriptionIndex differs");
    /* The vectors omit a zero sequence number, and every 0.3 one. */
    uint64_t seq = member(eff, "sequenceNumber") ? get_u64(eff, "sequenceNumber") : 0;
    if (seq != c->sequence_number)
        VFAIL("sequenceNumber %llu, ours %u", (unsigned long long)seq, c->sequence_number);
    check_list(eff, "durations", c, LIST_DURATION, c->sample_count);
    check_list(eff, "sizes", c, LIST_SIZE, c->sample_count);
    check_list(eff, "flags", c, LIST_FLAGS, c->sample_count);
    check_list(eff, "ctos", c, LIST_CTO, c->sample_count);

    /* CENC: the vectors omit a zero IV size, empty IVs and an absent map. */
    uint64_t iv_size = member(eff, "perSampleIVSize") ? get_u64(eff, "perSampleIVSize") : 0;
    if (iv_size != c->per_sample_iv_size)
        VFAIL("perSampleIVSize %llu, ours %u", (unsigned long long)iv_size, c->per_sample_iv_size);
    uint8_t ivs[16u * MOQ_LOCMAF_DEFAULT_MAX_SAMPLES];
    size_t ivs_len = 0;
    if (unhex(get_string(eff, "ivs"), "ivs", ivs, sizeof(ivs), &ivs_len)) {
        size_t our_len = c->has_aux_info ? c->ivs.len : 0;
        if (ivs_len != our_len || (ivs_len && memcmp(ivs, c->ivs.data, ivs_len) != 0))
            VFAIL("ivs differ (%zu bytes, ours %zu)", ivs_len, our_len);
    }
    struct json_value_s *hs = member(eff, "hasSubsamples");
    bool has_sub = hs && json_value_is_true(hs);
    if (hs && !has_sub && !json_value_is_false(hs)) VFAIL("hasSubsamples is not a boolean");
    if (has_sub != c->has_subsamples) VFAIL("hasSubsamples %d, ours %d", has_sub, c->has_subsamples);
    /* Aux info is rebuilt exactly when there is something to carry. */
    if ((iv_size > 0 || has_sub) != c->has_aux_info)
        VFAIL("aux info %d, ours %d", iv_size > 0 || has_sub, c->has_aux_info);
    check_list(eff, "subsampleCounts", c, LIST_SUBSAMPLE_COUNT, has_sub ? c->sample_count : 0);
    check_list(eff, "clearBytes", c, LIST_CLEAR, c->subsample_total);
    check_list(eff, "protectedBytes", c, LIST_PROTECTED, c->subsample_total);

    /* genBoxes: FourCC and contents after the 8-byte header, in order. */
    struct json_value_s *gv = member(eff, "genBoxes");
    struct json_array_s *ga = gv ? json_value_as_array(gv) : NULL;
    size_t gcount = ga ? ga->length : 0;
    if (gcount != c->gen_box_count) {
        VFAIL("genBoxes: %zu, ours %zu", gcount, c->gen_box_count);
    } else {
        size_t i = 0;
        for (struct json_array_element_s *e = ga ? ga->start : NULL; e; e = e->next, i++) {
            const struct json_string_s *name = get_string(e->value, "name");
            const moq_locmaf_gen_box_t *gb = &c->gen_boxes[i];
            char fourcc[4] = { (char)(gb->type >> 24), (char)(gb->type >> 16),
                               (char)(gb->type >> 8), (char)gb->type };
            if (!name || name->string_size != 4 || memcmp(name->string, fourcc, 4) != 0)
                VFAIL("genBoxes[%zu] name differs (ours %.4s)", i, fourcc);
            uint8_t payload[4096];
            size_t plen = 0;
            if (unhex(get_string(e->value, "payload"), "genBox payload", payload, sizeof(payload), &plen) &&
                (plen != gb->payload.len || (plen && memcmp(payload, gb->payload.data, plen) != 0)))
                VFAIL("genBoxes[%zu] payload differs (%zu bytes, ours %zu)", i, plen, gb->payload.len);
        }
    }

    if (get_u64(eff, "mdatLength") != c->mdat_payload.len)
        VFAIL("mdatLength %llu, ours %zu", (unsigned long long)get_u64(eff, "mdatLength"), c->mdat_payload.len);
    char digest[65];
    sha256_hex(c->mdat_payload.data, c->mdat_payload.len, digest);
    const struct json_string_s *want = get_string(eff, "mdatSha256");
    if (!want || want->string_size != 64 || memcmp(want->string, digest, 64) != 0)
        VFAIL("mdatSha256 differs: ours %s", digest);
}

/* -- One case -------------------------------------------------------------------- */

typedef struct object_ref {
    char     name[16];   /* gNNN_oNNN */
    uint64_t group, object;
} object_ref_t;

/* The case's Objects from the manifest's file list, in Location order. */
static size_t list_objects(struct json_value_s *manifest, object_ref_t *out, size_t cap)
{
    struct json_value_s *files = member(manifest, "files");
    struct json_object_s *o = files ? json_value_as_object(files) : NULL;
    size_t n = 0;
    if (!o) { VFAIL("manifest has no file list"); return 0; }
    for (struct json_object_element_s *e = o->start; e; e = e->next) {
        static const char prefix[] = "objects/";
        static const char suffix[] = ".locmafobj";
        const char *p = e->name->string;
        size_t len = e->name->string_size;
        if (len <= sizeof(prefix) - 1 + sizeof(suffix) - 1 ||
            memcmp(p, prefix, sizeof(prefix) - 1) != 0 ||
            memcmp(p + len - (sizeof(suffix) - 1), suffix, sizeof(suffix) - 1) != 0)
            continue;
        size_t stem = len - (sizeof(prefix) - 1) - (sizeof(suffix) - 1);
        unsigned g = 0, ob = 0;
        char tail = 0;
        if (n == cap || stem != 9 ||
            sscanf(p + sizeof(prefix) - 1, "g%3u_o%3u%c", &g, &ob, &tail) != 3 || tail != '.') {
            VFAIL("unexpected object file %.*s", (int)len, p);
            continue;
        }
        object_ref_t r;
        memcpy(r.name, p + sizeof(prefix) - 1, stem);
        r.name[stem] = '\0';
        r.group = g;
        r.object = ob;
        size_t at = n++;
        while (at > 0 && (out[at - 1].group > r.group ||
                          (out[at - 1].group == r.group && out[at - 1].object > r.object))) {
            out[at] = out[at - 1];
            at--;
        }
        out[at] = r;
    }
    return n;
}

/* Every file the manifest lists has the SHA-256 it gives. */
static void check_manifest_digests(struct json_value_s *manifest)
{
    struct json_value_s *files = member(manifest, "files");
    struct json_object_s *o = files ? json_value_as_object(files) : NULL;
    for (struct json_object_element_s *e = o ? o->start : NULL; e; e = e->next) {
        char rel[256];
        const struct json_string_s *want = json_value_as_string(e->value);
        if (e->name->string_size >= sizeof(rel) || !want || want->string_size != 64) {
            VFAIL("bad manifest entry");
            continue;
        }
        memcpy(rel, e->name->string, e->name->string_size);
        rel[e->name->string_size] = '\0';
        blob_t b = read_file(rel);
        if (!b.data) continue;
        char digest[65];
        sha256_hex(b.data, b.len, digest);
        if (memcmp(want->string, digest, 64) != 0) VFAIL("%s: sha256 differs from the manifest", rel);
        free(b.data);
    }
}

/* A self-framed file holds exactly the Objects, in order (section 17). */
static void check_framed_file(const blob_t *objects, size_t count)
{
    blob_t f = read_file("file.locmaf");
    if (!f.data) return;
    size_t at = 0, k = 0;
    while (at < f.len) {
        unsigned ones = 0;
        while (ones < 8 && (f.data[at] & (0x80u >> ones))) ones++;
        size_t vlen = ones + 1u;
        if (vlen > f.len - at) { VFAIL("file.locmaf: truncated length"); break; }
        uint64_t len = ones < 8 ? (uint64_t)(f.data[at] & (0xFFu >> (ones + 1))) : 0;
        for (size_t i = 1; i < vlen; i++) len = len << 8 | f.data[at + i];
        at += vlen;
        if (len > f.len - at) { VFAIL("file.locmaf: Object %zu overruns the file", k); break; }
        if (k >= count || len != objects[k].len ||
            (len && memcmp(f.data + at, objects[k].data, (size_t)len) != 0))
            VFAIL("file.locmaf: Object %zu differs from objects/", k);
        at += (size_t)len;
        k++;
    }
    if (k != count) VFAIL("file.locmaf: %zu Objects, expected %zu", k, count);
    free(f.data);
}

/* One Object: decode it against the effective values and the canonical
 * chunk, then encode the canonical chunk back into the Object. */
static void check_object(const vector_case_t *vc, const object_ref_t *r, lm_dec_t *dec,
                         lm_enc_t *enc, const moq_locmaf_track_t *track, blob_t obj,
                         blob_t canon, struct json_value_s *eff, size_t *rebuilt,
                         size_t *refused)
{
    bool expect_refusal = vc->refused && strcmp(vc->refused, r->name) == 0;

    /* Decode, compare the effective values, write the canonical chunk. */
    moq_locmaf_chunk_t chunk;
    moq_locmaf_reason_t why = MOQ_LOCMAF_REASON_NONE;
    moq_result_t rc = moq_locmaf_decoder_push(&dec->d, r->group, r->object,
        (moq_bytes_t){ obj.data, obj.len }, &chunk, sizeof(chunk), &why);
    if (expect_refusal) {
        if (rc != vc->refused_rc || why != vc->refused_reason)
            VFAIL("decode: %s / %s, expected %s / %s", moq_strerror(rc), moq_locmaf_reason_name(why),
                  moq_strerror(vc->refused_rc), moq_locmaf_reason_name(vc->refused_reason));
    } else if (rc != MOQ_OK) {
        VFAIL("decode: %s (%s)", moq_strerror(rc), moq_locmaf_reason_name(why));
    } else {
        check_effective(eff, &chunk);
        size_t need = 0;
        uint8_t *out = NULL;
        moq_result_t wrc = moq_locmaf_write_cmaf(track, &chunk, NULL, 0, &need);
        if (wrc == MOQ_ERR_BUFFER || wrc == MOQ_OK) {
            out = malloc(need ? need : 1);
            wrc = out ? moq_locmaf_write_cmaf(track, &chunk, out, need, &need) : MOQ_ERR_NOMEM;
        }
        if (wrc != MOQ_OK) VFAIL("write: %s", moq_strerror(wrc));
        else if (need != canon.len || memcmp(out, canon.data, need) != 0)
            VFAIL("canonical chunk differs (%zu bytes, vector %zu)", need, canon.len);
        else (*rebuilt)++;
        free(out);
    }

    /* Encode the canonical chunk at the same Location: the Object again. */
    size_t on = 0;
    moq_bytes_t src = { canon.data, canon.len };
    bool raw = member(eff, "rawBoxes") != NULL;
    why = MOQ_LOCMAF_REASON_NONE;
    rc = raw ? moq_locmaf_encode_raw_boxes(&enc->e, r->group, r->object, src, NULL, 0, &on, &why)
             : moq_locmaf_encode_chunk(&enc->e, r->group, r->object, src, NULL, 0, &on, &why);
    if (rc == MOQ_ERR_BUFFER) {
        uint8_t *again = malloc(on ? on : 1);
        size_t cap = on;
        rc = !again ? MOQ_ERR_NOMEM
           : raw ? moq_locmaf_encode_raw_boxes(&enc->e, r->group, r->object, src, again, cap, &on, &why)
                 : moq_locmaf_encode_chunk(&enc->e, r->group, r->object, src, again, cap, &on, &why);
        if (rc == MOQ_OK) {
            moq_locmaf_encoder_commit(&enc->e);
            if (expect_refusal) VFAIL("encode: accepted the Object this library refuses");
            else if (on != obj.len || memcmp(again, obj.data, on) != 0)
                VFAIL("re-encoded Object differs (%zu bytes, vector %zu)", on, obj.len);
        }
        free(again);
    }
    if (expect_refusal) {
        if (rc != vc->refused_rc || why != vc->refused_reason)
            VFAIL("encode: %s / %s, expected %s / %s", moq_strerror(rc), moq_locmaf_reason_name(why),
                  moq_strerror(vc->refused_rc), moq_locmaf_reason_name(vc->refused_reason));
        else (*refused)++;
    } else if (rc != MOQ_OK) {
        VFAIL("encode: %s (%s)", moq_strerror(rc), moq_locmaf_reason_name(why));
    }
}

static void run_case(const vector_set_t *set, const vector_case_t *vc)
{
    case_name = vc->name;
    object_name = NULL;
    blob_t mb = read_file("manifest.json");
    struct json_value_s *manifest = parse_json(&mb, "manifest.json");
    if (!manifest) { free(mb.data); return; }
    const struct json_string_s *version = get_string(manifest, "locmafVersion");
    const char *want = moq_locmaf_version_name(set->version);
    if (!version || version->string_size != strlen(want) ||
        memcmp(version->string, want, version->string_size) != 0)
        VFAIL("locmafVersion is not %s", want);
    check_manifest_digests(manifest);

    object_ref_t refs[MAX_OBJECTS];
    size_t count = list_objects(manifest, refs, MAX_OBJECTS);
    if (count != vc->objects || get_u64(manifest, "objects") != vc->objects)
        VFAIL("%zu Objects listed, expected %zu", count, vc->objects);

    /* Track facts from the CMAF Header. */
    blob_t init = read_file("init.mp4");
    moq_locmaf_track_t track;
    if (!init.data || !read_track_facts(&init, set->version, &track)) {
        VFAIL("init.mp4 does not give LOCMAF track facts");
        free(init.data);
        free(mb.data);
        free(manifest);
        return;
    }
    moq_cmaf_init_info_t info;
    moq_locmaf_track_t parsed;
    if (moq_cmaf_parse_init_sized((moq_bytes_t){ init.data, init.len }, &info, sizeof(info)) == MOQ_OK) {
        /* The record is whole: through the version, which the catalog gives
         * and moq_locmaf_track_from_cmaf() leaves UNSET. */
        if (moq_locmaf_track_from_cmaf(&info, &parsed, sizeof(parsed)) != MOQ_OK) {
            VFAIL("moq_locmaf_track_from_cmaf() refuses the header");
        } else {
            parsed.packaging_version = set->version;
            if (memcmp(&parsed, &track, sizeof(track)) != 0)
                VFAIL("moq_locmaf_track_from_cmaf() disagrees with the header's "
                      "tkhd, trex, tenc, hdlr and edts");
        }
    } else if (set->headers_parse) {
        VFAIL("moq_cmaf_parse_init_sized() refuses a complete CMAF Header");
    }

    lm_dec_t dec;
    lm_enc_t enc;
    if (lm_dec_open(&dec, &track, 0, 0, 0) != MOQ_OK || lm_enc_open(&enc, &track, 0, 0, 0) != MOQ_OK) {
        VFAIL("cannot open a decoder and an encoder");
        exit(2);
    }
    blob_t objects[MAX_OBJECTS] = { { NULL, 0 } };
    size_t rebuilt = 0, refused = 0;
    for (size_t i = 0; i < count; i++) {
        const object_ref_t *r = &refs[i];
        char rel[64];
        object_name = r->name;

        /* name holds at most 15 characters (gNNN_oNNN). */
        snprintf(rel, sizeof(rel), "objects/%.15s.locmafobj", r->name);
        objects[i] = read_file(rel);
        snprintf(rel, sizeof(rel), "canonical/%.15s.cmfc", r->name);
        blob_t canon = read_file(rel);
        snprintf(rel, sizeof(rel), "effective/%.15s.json", r->name);
        blob_t eb = read_file(rel);
        struct json_value_s *eff = parse_json(&eb, rel);
        if (objects[i].data && canon.data && eff)
            check_object(vc, r, &dec, &enc, &track, objects[i], canon, eff, &rebuilt, &refused);
        free(canon.data);
        free(eb.data);
        free(eff);
    }
    object_name = NULL;
    if (member(member(manifest, "files"), "file.locmaf")) check_framed_file(objects, count);

    printf("  %-20s %zu Objects: %zu rebuilt canonically, %zu refused as out of scope\n",
           vc->name, count, rebuilt, refused);
    for (size_t i = 0; i < count; i++) free(objects[i].data);
    lm_dec_close(&dec);
    lm_enc_close(&enc);
    free(init.data);
    free(mb.data);
    free(manifest);
}

/* -- Controls ------------------------------------------------------------------- */

/* The oracles decide every pass, so each must reject what it should. */
static void controls(void)
{
    char d[65];
    sha256_hex((const uint8_t *)"", 0, d);
    CHECK(strcmp(d, "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855") == 0);
    sha256_hex((const uint8_t *)"abc", 3, d);
    CHECK(strcmp(d, "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad") == 0);
    /* 56 bytes: the padding spills into a second block. */
    sha256_hex((const uint8_t *)"abcdbcdecdefdefgefghfghighijhijkijkljklmklmnlmnomnopnopq", 56, d);
    CHECK(strcmp(d, "248d6a61d20638b8e5c026930c3e6039a33ce45964ff2167f6ecedd419db06c1") == 0);

    /* A changed effective value (the sequence number among them), an unknown
     * key and a short list each fail. */
    static const char good[] =
        "{\"sampleCount\":1,\"bmdt\":7,\"sampleDescriptionIndex\":1,\"durations\":[5],"
        "\"sizes\":[3],\"flags\":[0],\"ctos\":[-2],\"mdatLength\":3,"
        "\"mdatSha256\":\"ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad\"}";
    moq_locmaf_sample_t s = { .duration = 5, .size = 3, .composition_offset = -2 };
    moq_locmaf_chunk_t c = {
        .kind = MOQ_LOCMAF_OBJECT_FULL, .base_media_decode_time = 7,
        .sample_description_index = 1, .sample_count = 1, .samples = &s,
        .mdat_payload = { (const uint8_t *)"abc", 3 },
    };
    static const char *const bad[] = {
        "{\"sampleCount\":1,\"bmdt\":8,\"sampleDescriptionIndex\":1,\"durations\":[5],"
        "\"sizes\":[3],\"flags\":[0],\"ctos\":[-2],\"mdatLength\":3,"
        "\"mdatSha256\":\"ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad\"}",
        "{\"sampleCount\":1,\"bmdt\":7,\"sampleDescriptionIndex\":1,\"durations\":[5],"
        "\"sizes\":[3],\"flags\":[0],\"ctos\":[-1],\"mdatLength\":3,"
        "\"mdatSha256\":\"ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad\"}",
        "{\"sampleCount\":1,\"bmdt\":7,\"sampleDescriptionIndex\":1,\"durations\":[],"
        "\"sizes\":[3],\"flags\":[0],\"ctos\":[-2],\"mdatLength\":3,"
        "\"mdatSha256\":\"ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad\"}",
        "{\"sampleCount\":1,\"bmdt\":7,\"sampleDescriptionIndex\":1,\"durations\":[5],"
        "\"sizes\":[3],\"flags\":[0],\"ctos\":[-2],\"mdatLength\":3,\"novel\":1,"
        "\"mdatSha256\":\"ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad\"}",
        "{\"sampleCount\":1,\"bmdt\":7,\"sampleDescriptionIndex\":1,\"durations\":[5],"
        "\"sizes\":[3],\"flags\":[0],\"ctos\":[-2],\"mdatLength\":3,"
        "\"mdatSha256\":\"ca7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad\"}",
        "{\"sampleCount\":1,\"bmdt\":7,\"sampleDescriptionIndex\":1,\"durations\":[5],"
        "\"sizes\":[3],\"flags\":[0],\"ctos\":[-2],\"mdatLength\":3,\"perSampleIVSize\":8,"
        "\"mdatSha256\":\"ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad\"}",
        "{\"sampleCount\":1,\"bmdt\":7,\"sampleDescriptionIndex\":1,\"durations\":[5],"
        "\"sizes\":[3],\"flags\":[0],\"ctos\":[-2],\"mdatLength\":3,\"sequenceNumber\":1,"
        "\"mdatSha256\":\"ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad\"}",
    };
    case_name = "controls";
    object_name = NULL;
    int before = lm_failures;
    blob_t b = { (uint8_t *)(uintptr_t)good, sizeof(good) - 1 };
    struct json_value_s *v = parse_json(&b, "control");
    if (v) check_effective(v, &c);
    free(v);
    CHECK(lm_failures == before);
    for (size_t i = 0; i < sizeof(bad) / sizeof(bad[0]); i++) {
        int failures = lm_failures;
        blob_t bb = { (uint8_t *)(uintptr_t)bad[i], strlen(bad[i]) };
        v = parse_json(&bb, "control");
        quiet = true;
        if (v) check_effective(v, &c);
        quiet = false;
        free(v);
        bool caught = lm_failures > failures;
        lm_failures = failures;
        CHECK(caught);
    }

    /* The sequence number a chunk carries is read from its key, to 2^32-1. */
    static const char good_seq[] =
        "{\"sampleCount\":1,\"bmdt\":7,\"sampleDescriptionIndex\":1,\"durations\":[5],"
        "\"sizes\":[3],\"flags\":[0],\"ctos\":[-2],\"mdatLength\":3,\"sequenceNumber\":4294967295,"
        "\"mdatSha256\":\"ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad\"}";
    c.sequence_number = UINT32_MAX;
    before = lm_failures;
    blob_t bs = { (uint8_t *)(uintptr_t)good_seq, sizeof(good_seq) - 1 };
    v = parse_json(&bs, "control");
    if (v) check_effective(v, &c);
    free(v);
    CHECK(lm_failures == before);
}

int main(int argc, char **argv)
{
    const vector_set_t *set = NULL;
    for (size_t i = 0; argc == 3 && i < sizeof(sets) / sizeof(sets[0]); i++)
        if (strcmp(argv[2], moq_locmaf_version_name(sets[i].version)) == 0) set = &sets[i];
    if (!set) {
        fprintf(stderr, "usage: %s <vectors_dir> <version: 0.3 | 0.4>\n", argv[0]);
        return 2;
    }
    vectors_dir = argv[1];
    controls();
    for (size_t i = 0; i < set->case_count; i++) run_case(set, &set->cases[i]);
    return lm_finish(set->row);
}
