#include <moq/cmaf.h>
#include <assert.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

#include "ffmpeg_aac_stereo_init.h"
#include "media_builders.h"  /* shared CENC-protected init builder */

static int failures = 0;

#define CHECK(expr) do { \
    if (!(expr)) { \
        fprintf(stderr, "FAIL: %s:%d: %s\n", __FILE__, __LINE__, #expr); \
        failures++; \
    } \
} while (0)

/* Capacity gate for the fixture builders below. Always active: an assert
 * disappears under NDEBUG, which is exactly the release configuration where an
 * undersized buffer would be written past without anyone noticing. Every step
 * of the size arithmetic is checked for wrap BEFORE the comparison, so an
 * absurd declared count cannot pass by overflowing into a small total. The
 * fixture cannot continue after this, so it reports and exits. */
static void fixture_capacity(size_t cap, size_t moof_size, size_t mdat_len,
                             const char *what)
{
    size_t need = moof_size;
    if (need > SIZE_MAX - 8 || (need += 8) > SIZE_MAX - mdat_len ||
        (need += mdat_len) > cap) {
        fprintf(stderr, "FAIL: %s: output buffer too small "
                        "(need moof %zu + 8 + mdat %zu, cap %zu)\n",
                what, moof_size, mdat_len, cap);
        exit(1);
    }
}

/* Per-sample record bytes, refused rather than wrapped. */
static size_t fixture_sample_bytes(size_t sample_count, size_t per_sample,
                                   const char *what)
{
    if (per_sample && sample_count > SIZE_MAX / per_sample) {
        fprintf(stderr, "FAIL: %s: sample record size overflows\n", what);
        exit(1);
    }
    return sample_count * per_sample;
}

/* Checked addition. EVERY step of a size chain goes through this: a chain that
 * multiplies safely and then wraps in an ordinary addition would otherwise
 * reach the capacity check as a small, acceptable-looking total. */
static size_t fixture_add(size_t a, size_t b, const char *what)
{
    if (a > SIZE_MAX - b) {
        fprintf(stderr, "FAIL: %s: box size arithmetic overflows\n", what);
        exit(1);
    }
    return a + b;
}

/* -- Helpers: build synthetic ISO BMFF boxes ------------------------- */

static void wr32(uint8_t *p, uint32_t v)
{
    p[0] = (uint8_t)(v >> 24); p[1] = (uint8_t)(v >> 16);
    p[2] = (uint8_t)(v >> 8);  p[3] = (uint8_t)v;
}

static void wr16(uint8_t *p, uint16_t v)
{
    p[0] = (uint8_t)(v >> 8); p[1] = (uint8_t)v;
}

/* Write a box header: [size:4][type:4]. Returns 8. */
static size_t box_hdr(uint8_t *p, uint32_t size, const char *type)
{
    wr32(p, size);
    memcpy(p + 4, type, 4);
    return 8;
}

/*
 * Build a minimal AVC init segment:
 * ftyp + moov(trak(mdia(mdhd + minf(stbl(stsd(avc1(avcC)))))))
 *
 * Returns total size written to buf.
 */
static size_t build_avc_init(uint8_t *buf, size_t cap,
                              uint32_t timescale, uint16_t w, uint16_t h,
                              const uint8_t *avcc_data, size_t avcc_len)
{
    (void)cap;
    size_t p = 0;

    /* ftyp */
    p += box_hdr(buf + p, 20, "ftyp");
    memcpy(buf + p, "isom", 4); p += 4;
    wr32(buf + p, 0); p += 4;
    memcpy(buf + p, "isom", 4); p += 4;

    /* Start building inner boxes from the inside out. */
    /* avcC box */
    size_t avcc_box_size = 8 + avcc_len;

    /* avc1 sample entry: 8 (box hdr) + 78 (VisualSampleEntry fixed) + avcC */
    size_t avc1_size = 8 + 78 + avcc_box_size;

    /* stsd: 8 (hdr) + 8 (version+flags+entry_count) + avc1 */
    size_t stsd_size = 8 + 8 + avc1_size;
    size_t stbl_size = 8 + stsd_size;
    size_t minf_size = 8 + stbl_size;

    /* mdhd: version 0 = 8 (hdr) + 4 (ver/flags) + 12 (fields with timescale at +8) */
    size_t mdhd_size = 8 + 4 + 12;
    size_t mdia_size = 8 + mdhd_size + minf_size;
    size_t trak_size = 8 + mdia_size;
    size_t moov_size = 8 + trak_size;

    /* moov */
    p += box_hdr(buf + p, (uint32_t)moov_size, "moov");

    /* trak */
    p += box_hdr(buf + p, (uint32_t)trak_size, "trak");

    /* mdia */
    p += box_hdr(buf + p, (uint32_t)mdia_size, "mdia");

    /* mdhd (version 0) */
    p += box_hdr(buf + p, (uint32_t)mdhd_size, "mdhd");
    wr32(buf + p, 0); p += 4; /* version + flags */
    wr32(buf + p, 0); p += 4; /* creation_time */
    wr32(buf + p, 0); p += 4; /* modification_time */
    wr32(buf + p, timescale); p += 4; /* timescale */

    /* minf */
    p += box_hdr(buf + p, (uint32_t)minf_size, "minf");

    /* stbl */
    p += box_hdr(buf + p, (uint32_t)stbl_size, "stbl");

    /* stsd */
    p += box_hdr(buf + p, (uint32_t)stsd_size, "stsd");
    wr32(buf + p, 0); p += 4; /* version + flags */
    wr32(buf + p, 1); p += 4; /* entry_count */

    /* avc1 */
    p += box_hdr(buf + p, (uint32_t)avc1_size, "avc1");
    memset(buf + p, 0, 78);
    wr16(buf + p + 24, w);
    wr16(buf + p + 26, h);
    p += 78;

    /* avcC */
    p += box_hdr(buf + p, (uint32_t)avcc_box_size, "avcC");
    memcpy(buf + p, avcc_data, avcc_len);
    p += avcc_len;

    return p;
}

/*
 * Build a minimal AAC init segment:
 * ftyp + moov(trak(mdia(mdhd + minf(stbl(stsd(mp4a(esds)))))))
 */
static size_t build_aac_init(uint8_t *buf, size_t cap,
                              uint32_t timescale, uint16_t samplerate,
                              uint16_t channels,
                              const uint8_t *asc, size_t asc_len)
{
    (void)cap;
    size_t p = 0;

    /* ftyp */
    p += box_hdr(buf + p, 20, "ftyp");
    memcpy(buf + p, "isom", 4); p += 4;
    wr32(buf + p, 0); p += 4;
    memcpy(buf + p, "isom", 4); p += 4;

    /* esds body: version(4) + ES_Descriptor wrapper around ASC.
     * Minimal: tag=3, len, ES_ID(2), flags(1),
     *   tag=4, len, objectType(1), streamType(1), bufferSize(3), maxBr(4), avgBr(4),
     *     tag=5, len, ASC data */
    size_t dec_spec_len = 2 + asc_len;
    size_t dec_cfg_len = 2 + 13 + dec_spec_len;
    size_t es_desc_len = 2 + 3 + dec_cfg_len;
    size_t esds_body = 4 + es_desc_len;
    size_t esds_size = 8 + esds_body;

    size_t mp4a_size = 8 + 28 + esds_size;
    size_t stsd_size = 8 + 8 + mp4a_size;
    size_t stbl_size = 8 + stsd_size;
    size_t minf_size = 8 + stbl_size;
    size_t mdhd_size = 8 + 4 + 12;
    size_t mdia_size = 8 + mdhd_size + minf_size;
    size_t trak_size = 8 + mdia_size;
    size_t moov_size = 8 + trak_size;

    p += box_hdr(buf + p, (uint32_t)moov_size, "moov");
    p += box_hdr(buf + p, (uint32_t)trak_size, "trak");
    p += box_hdr(buf + p, (uint32_t)mdia_size, "mdia");

    /* mdhd */
    p += box_hdr(buf + p, (uint32_t)mdhd_size, "mdhd");
    wr32(buf + p, 0); p += 4;
    wr32(buf + p, 0); p += 4;
    wr32(buf + p, 0); p += 4;
    wr32(buf + p, timescale); p += 4;

    p += box_hdr(buf + p, (uint32_t)minf_size, "minf");
    p += box_hdr(buf + p, (uint32_t)stbl_size, "stbl");

    p += box_hdr(buf + p, (uint32_t)stsd_size, "stsd");
    wr32(buf + p, 0); p += 4;
    wr32(buf + p, 1); p += 4;

    /* mp4a */
    p += box_hdr(buf + p, (uint32_t)mp4a_size, "mp4a");
    memset(buf + p, 0, 28);
    wr16(buf + p + 16, channels);
    wr16(buf + p + 24, samplerate);
    p += 28;

    /* esds */
    p += box_hdr(buf + p, (uint32_t)esds_size, "esds");
    wr32(buf + p, 0); p += 4; /* version+flags */

    /* ES_Descriptor tag=3 */
    buf[p++] = 0x03;
    buf[p++] = (uint8_t)(es_desc_len - 2);
    wr16(buf + p, 0); p += 2; /* ES_ID */
    buf[p++] = 0; /* flags */

    /* DecoderConfigDescriptor tag=4 */
    buf[p++] = 0x04;
    buf[p++] = (uint8_t)(dec_cfg_len - 2);
    buf[p++] = 0x40; /* objectTypeIndication: AAC */
    buf[p++] = 0x15; /* streamType: audio */
    buf[p++] = 0; buf[p++] = 0; buf[p++] = 0; /* bufferSizeDB */
    wr32(buf + p, 0); p += 4; /* maxBitrate */
    wr32(buf + p, 0); p += 4; /* avgBitrate */

    /* DecoderSpecificInfo tag=5 */
    buf[p++] = 0x05;
    buf[p++] = (uint8_t)asc_len;
    memcpy(buf + p, asc, asc_len);
    p += asc_len;

    return p;
}

/*
 * Build a GENUINE first-sample-flags-present (0x000004) fragment:
 * moof(traf(tfhd + tfdt + trun)) + mdat, where the tfhd carries
 * default_sample_flags (tfhd flag 0x20) and the trun carries the 4-byte
 * first_sample_flags payload. This is the FFmpeg CMAF shape. NOTE: the
 * older helpers below (build_fragment / build_moof / build_cmaf_chunk)
 * name a parameter "first_sample_flags" but actually encode PER-SAMPLE
 * flags records (trun 0x000400) -- they exercise a different trun form
 * and must not be used as proof of 0x000004 behavior.
 *
 * trun_flags is the FULL trun flag word: every declared field is emitted
 * (first_sample_flags for 0x004 unless omit_fsf_payload, a sample_size
 * word per sample for 0x200, a per-sample flags word for 0x400), so a
 * fixture carrying the forbidden 0x004+0x400 combination is structurally
 * COMPLETE and only the flag conflict makes it malformed.
 * omit_fsf_payload ends the trun immediately after whatever precedes the
 * first_sample_flags word (the truncation case).
 */
static size_t build_fsf_fragment(uint8_t *buf, size_t cap,
                                 uint32_t default_flags,
                                 uint32_t first_flags,
                                 uint32_t trun_flags,
                                 int omit_fsf_payload,
                                 uint32_t sample_count,
                                 uint32_t sample_size,
                                 uint32_t sample_flags_word,
                                 const uint8_t *mdat_payload,
                                 size_t mdat_len)
{
    size_t p = 0;
    size_t fsf_bytes =
        ((trun_flags & 0x004u) && !omit_fsf_payload) ? 4 : 0;
    size_t per_sample = 0;                    /* emit EVERY declared field */
    if (trun_flags & 0x200u) per_sample += 4; /* sample_size records */
    if (trun_flags & 0x400u) per_sample += 4; /* per-sample flags records */
    const char *who = "build_fsf_fragment";
    size_t trun_size = fixture_add(
        8 + 8 + fsf_bytes,
        fixture_sample_bytes(sample_count, per_sample, who), who);
    size_t tfdt_size = 8 + 4 + 8;
    size_t tfhd_size = 8 + 8 + 4;             /* + default_sample_flags */
    size_t mfhd_size = 8 + 8;                 /* version/flags + seq no */
    size_t traf_size = fixture_add(8 + tfhd_size + tfdt_size, trun_size, who);
    size_t moof_size = fixture_add(8 + mfhd_size, traf_size, who);
    fixture_capacity(cap, moof_size, mdat_len, who);

    p += box_hdr(buf + p, (uint32_t)moof_size, "moof");
    p += box_hdr(buf + p, (uint32_t)mfhd_size, "mfhd");
    wr32(buf + p, 0); p += 4;                 /* version + flags */
    wr32(buf + p, 1); p += 4;                 /* sequence_number */
    p += box_hdr(buf + p, (uint32_t)traf_size, "traf");

    /* tfhd: flags 0x20 -> default_sample_flags present */
    p += box_hdr(buf + p, (uint32_t)tfhd_size, "tfhd");
    wr32(buf + p, 0x00000020); p += 4;
    wr32(buf + p, 1); p += 4;                 /* track_id */
    wr32(buf + p, default_flags); p += 4;

    p += box_hdr(buf + p, (uint32_t)tfdt_size, "tfdt");
    wr32(buf + p, 0x01000000); p += 4;
    wr32(buf + p, 0); p += 4;
    wr32(buf + p, 0); p += 4;

    p += box_hdr(buf + p, (uint32_t)trun_size, "trun");
    wr32(buf + p, trun_flags); p += 4;
    wr32(buf + p, sample_count); p += 4;
    if (fsf_bytes) { wr32(buf + p, first_flags); p += 4; }
    for (uint32_t i = 0; i < sample_count; i++) {
        if (trun_flags & 0x200u) { wr32(buf + p, sample_size); p += 4; }
        if (trun_flags & 0x400u) { wr32(buf + p, sample_flags_word); p += 4; }
    }

    p += box_hdr(buf + p, (uint32_t)(8 + mdat_len), "mdat");
    memcpy(buf + p, mdat_payload, mdat_len);
    p += mdat_len;
    return p;
}

/*
 * Build a minimal fragment: moof(traf(tfhd + tfdt + trun)) + mdat.
 */
static size_t build_fragment(uint8_t *buf, size_t cap,
                              uint64_t base_time, uint32_t trun_flags,
                              const moq_cmaf_sample_t *samples,
                              size_t sample_count,
                              const uint8_t *mdat_payload,
                              size_t mdat_len)
{
    size_t p = 0;

    /* Compute trun size. */
    size_t per_sample = 0;
    if (trun_flags & 0x100) per_sample += 4;
    if (trun_flags & 0x200) per_sample += 4;
    if (trun_flags & 0x400) per_sample += 4;
    if (trun_flags & 0x800) per_sample += 4;
    const char *who = "build_fragment";
    size_t trun_size = fixture_add(
        8 + 8, fixture_sample_bytes(sample_count, per_sample, who), who);

    size_t tfdt_size = 8 + 4 + 8; /* version 1: 8-byte time */
    size_t tfhd_size = 8 + 8;     /* minimal: version+flags + track_id */
    size_t traf_size = fixture_add(8 + tfhd_size + tfdt_size, trun_size, who);
    size_t moof_size = fixture_add(8, traf_size, who);

    /* Guard the caller's buffer: total = moof + (mdat box header + payload).
     * `cap` was once ignored, which let an undersized fixture buffer overflow
     * silently. The check refuses before any write and is active in every
     * configuration, including NDEBUG, and every step above is wrap-checked. */
    fixture_capacity(cap, moof_size, mdat_len, who);

    /* moof */
    p += box_hdr(buf + p, (uint32_t)moof_size, "moof");
    p += box_hdr(buf + p, (uint32_t)traf_size, "traf");

    /* tfhd: minimal */
    p += box_hdr(buf + p, (uint32_t)tfhd_size, "tfhd");
    wr32(buf + p, 0); p += 4; /* version+flags */
    wr32(buf + p, 1); p += 4; /* track_id */

    /* tfdt: version 1 */
    p += box_hdr(buf + p, (uint32_t)tfdt_size, "tfdt");
    wr32(buf + p, 0x01000000); p += 4; /* version=1, flags=0 */
    wr32(buf + p, (uint32_t)(base_time >> 32)); p += 4;
    wr32(buf + p, (uint32_t)base_time); p += 4;

    /* trun */
    p += box_hdr(buf + p, (uint32_t)trun_size, "trun");
    wr32(buf + p, trun_flags); p += 4; /* version+flags */
    wr32(buf + p, (uint32_t)sample_count); p += 4;

    for (size_t i = 0; i < sample_count; i++) {
        if (trun_flags & 0x100) { wr32(buf + p, samples[i].duration); p += 4; }
        if (trun_flags & 0x200) { wr32(buf + p, samples[i].size); p += 4; }
        if (trun_flags & 0x400) { wr32(buf + p, samples[i].flags); p += 4; }
        if (trun_flags & 0x800) { wr32(buf + p, (uint32_t)samples[i].composition_offset); p += 4; }
    }

    /* mdat */
    p += box_hdr(buf + p, (uint32_t)(8 + mdat_len), "mdat");
    memcpy(buf + p, mdat_payload, mdat_len);
    p += mdat_len;

    return p;
}

/* -- CMSF §3.3 builders (include mfhd; for validate_object tests) ---- */

/* A 16-byte fullbox carrying a single u32 payload word (mfhd seq, tfhd
 * track_ID, tfdt base time). */
static size_t put_box_u32(uint8_t *b, const char *type, uint32_t v)
{
    size_t p = box_hdr(b, 16, type);
    wr32(b + p, 0); p += 4;   /* version + flags */
    wr32(b + p, v); p += 4;   /* payload word */
    return p;                 /* 16 */
}

/*
 * Build a moof: moof( mfhd? traf[+traf] ).
 *   include_mfhd=false omits the mandatory mfhd (CMSF §3.3);
 *   two_traf=true adds a second track fragment (multi-track);
 *   include_trun=false omits the sample table;
 *   first_sample_flags drives SAP classification of the chunk's sample.
 */
static size_t build_moof(uint8_t *out, uint32_t track_id,
                         uint32_t first_sample_flags,
                         int include_mfhd, int two_traf, int include_trun)
{
    uint8_t traf_inner[64]; size_t ti = 0;
    ti += put_box_u32(traf_inner + ti, "tfhd", track_id);
    ti += put_box_u32(traf_inner + ti, "tfdt", 0);
    if (include_trun) {
        ti += box_hdr(traf_inner + ti, 20, "trun");  /* flags 0x400, 1 sample */
        wr32(traf_inner + ti, 0x00000400); ti += 4;
        wr32(traf_inner + ti, 1); ti += 4;
        wr32(traf_inner + ti, first_sample_flags); ti += 4;
    }

    uint8_t traf[80]; size_t tp = 0;
    tp += box_hdr(traf + tp, (uint32_t)(8 + ti), "traf");
    memcpy(traf + tp, traf_inner, ti); tp += ti;

    uint8_t moofc[256]; size_t mc = 0;
    if (include_mfhd) mc += put_box_u32(moofc + mc, "mfhd", 1);
    memcpy(moofc + mc, traf, tp); mc += tp;
    if (two_traf) { memcpy(moofc + mc, traf, tp); mc += tp; }

    size_t p = 0;
    p += box_hdr(out + p, (uint32_t)(8 + mc), "moof");
    memcpy(out + p, moofc, mc); p += mc;
    return p;
}

static size_t build_mdat(uint8_t *out, uint8_t byte)
{
    size_t p = box_hdr(out, 9, "mdat");
    out[p++] = byte;
    return p;
}

/* A structurally-well-formed moof whose trun declares zero samples. */
static size_t build_moof_zero_samples(uint8_t *out, uint32_t track_id)
{
    uint8_t traf_inner[64]; size_t ti = 0;
    ti += put_box_u32(traf_inner + ti, "tfhd", track_id);
    ti += put_box_u32(traf_inner + ti, "tfdt", 0);
    ti += box_hdr(traf_inner + ti, 16, "trun");   /* flags 0x400, count 0 */
    wr32(traf_inner + ti, 0x00000400); ti += 4;
    wr32(traf_inner + ti, 0); ti += 4;            /* sample_count = 0 */

    uint8_t traf[80]; size_t tp = 0;
    tp += box_hdr(traf + tp, (uint32_t)(8 + ti), "traf");
    memcpy(traf + tp, traf_inner, ti); tp += ti;

    uint8_t moofc[256]; size_t mc = 0;
    mc += put_box_u32(moofc + mc, "mfhd", 1);
    memcpy(moofc + mc, traf, tp); mc += tp;

    size_t p = 0;
    p += box_hdr(out + p, (uint32_t)(8 + mc), "moof");
    memcpy(out + p, moofc, mc); p += mc;
    return p;
}

/* One complete CMAF chunk: moof(mfhd traf(tfhd tfdt trun)) + mdat(1 byte). */
static size_t build_cmaf_chunk(uint8_t *out, uint32_t track_id,
                               uint32_t first_sample_flags,
                               int include_mfhd, int two_traf,
                               uint8_t mdat_byte)
{
    size_t p = build_moof(out, track_id, first_sample_flags,
                          include_mfhd, two_traf, 1 /*trun*/);
    p += build_mdat(out + p, mdat_byte);
    return p;
}

/* A moof whose trun declares `declared` samples (with per-sample flags, 0x400)
 * but carries ZERO sample entries -- it lies about its sample count. A full
 * parse must reject it; a buffer-limited parse returns MOQ_ERR_BUFFER after
 * only recording the count. */
static size_t build_moof_oversized_trun(uint8_t *out, uint32_t track_id,
                                        uint32_t declared)
{
    uint32_t trun_size  = 16;                 /* ver/flags + count, NO entries */
    uint32_t traf_inner = 16 + 16 + trun_size;/* tfhd + tfdt + trun */
    uint32_t traf_size  = 8 + traf_inner;
    uint32_t moofc      = 16 /*mfhd*/ + traf_size;
    uint32_t moof_size  = 8 + moofc;

    size_t p = 0;
    p += box_hdr(out + p, moof_size, "moof");
    p += put_box_u32(out + p, "mfhd", 1);
    p += box_hdr(out + p, traf_size, "traf");
    p += put_box_u32(out + p, "tfhd", track_id);
    p += put_box_u32(out + p, "tfdt", 0);
    p += box_hdr(out + p, trun_size, "trun");
    wr32(out + p, 0x00000400); p += 4;        /* version/flags: sample-flags */
    wr32(out + p, declared);   p += 4;        /* sample_count (lie) */
    return p;
}

/* A well-formed moof with exactly `n` samples (flags 0x400): sample 0 carries
 * `first_flags`, the rest are non-sync (0x00010000). Used for the static-buffer
 * boundary test (n == 512). */
static size_t build_moof_n_samples(uint8_t *out, uint32_t track_id,
                                   uint32_t n, uint32_t first_flags)
{
    uint32_t trun_size  = 16 + 4u * n;        /* ver/flags + count + n*flags */
    uint32_t traf_inner = 16 + 16 + trun_size;
    uint32_t traf_size  = 8 + traf_inner;
    uint32_t moofc      = 16 + traf_size;
    uint32_t moof_size  = 8 + moofc;

    size_t p = 0;
    p += box_hdr(out + p, moof_size, "moof");
    p += put_box_u32(out + p, "mfhd", 1);
    p += box_hdr(out + p, traf_size, "traf");
    p += put_box_u32(out + p, "tfhd", track_id);
    p += put_box_u32(out + p, "tfdt", 0);
    p += box_hdr(out + p, trun_size, "trun");
    wr32(out + p, 0x00000400); p += 4;
    wr32(out + p, n);          p += 4;
    for (uint32_t i = 0; i < n; i++) {
        wr32(out + p, i == 0 ? first_flags : 0x00010000u); p += 4;
    }
    return p;
}

/* AVC init segment that includes a tkhd carrying track_ID. */
static size_t build_avc_init_tkhd(uint8_t *buf, uint32_t timescale,
                                  uint32_t track_id,
                                  const uint8_t *avcc_data, size_t avcc_len)
{
    size_t p = 0;
    p += box_hdr(buf + p, 20, "ftyp");
    memcpy(buf + p, "isom", 4); p += 4;
    wr32(buf + p, 0); p += 4;
    memcpy(buf + p, "isom", 4); p += 4;

    size_t avcc_box_size = 8 + avcc_len;
    size_t avc1_size = 8 + 78 + avcc_box_size;
    size_t stsd_size = 8 + 8 + avc1_size;
    size_t stbl_size = 8 + stsd_size;
    size_t minf_size = 8 + stbl_size;
    size_t mdhd_size = 8 + 4 + 12;
    size_t mdia_size = 8 + mdhd_size + minf_size;
    size_t tkhd_size = 24;            /* hdr + ver/flags + creation + mod + track_ID */
    size_t trak_size = 8 + tkhd_size + mdia_size;
    size_t moov_size = 8 + trak_size;

    p += box_hdr(buf + p, (uint32_t)moov_size, "moov");
    p += box_hdr(buf + p, (uint32_t)trak_size, "trak");

    /* tkhd v0: track_ID at body offset 12 */
    p += box_hdr(buf + p, (uint32_t)tkhd_size, "tkhd");
    wr32(buf + p, 0); p += 4;          /* version + flags */
    wr32(buf + p, 0); p += 4;          /* creation_time */
    wr32(buf + p, 0); p += 4;          /* modification_time */
    wr32(buf + p, track_id); p += 4;   /* track_ID */

    p += box_hdr(buf + p, (uint32_t)mdia_size, "mdia");
    p += box_hdr(buf + p, (uint32_t)mdhd_size, "mdhd");
    wr32(buf + p, 0); p += 4;
    wr32(buf + p, 0); p += 4;
    wr32(buf + p, 0); p += 4;
    wr32(buf + p, timescale); p += 4;
    p += box_hdr(buf + p, (uint32_t)minf_size, "minf");
    p += box_hdr(buf + p, (uint32_t)stbl_size, "stbl");
    p += box_hdr(buf + p, (uint32_t)stsd_size, "stsd");
    wr32(buf + p, 0); p += 4;
    wr32(buf + p, 1); p += 4;
    p += box_hdr(buf + p, (uint32_t)avc1_size, "avc1");
    memset(buf + p, 0, 78); p += 78;
    p += box_hdr(buf + p, (uint32_t)avcc_box_size, "avcC");
    memcpy(buf + p, avcc_data, avcc_len); p += avcc_len;
    return p;
}

/* A fourcc as moq_cmaf_init_info_t.sample_entry reports it. */
static uint32_t fourcc(const char t[4])
{
    return ((uint32_t)(uint8_t)t[0] << 24) | ((uint32_t)(uint8_t)t[1] << 16) |
           ((uint32_t)(uint8_t)t[2] << 8) | (uint32_t)(uint8_t)t[3];
}

/* The body of an esds box carrying an AudioSpecificConfig (as in
 * build_aac_init). Returns its length. */
static size_t esds_body(uint8_t *p, const uint8_t *asc, size_t asc_len)
{
    size_t dec_spec_len = 2 + asc_len;
    size_t dec_cfg_len = 2 + 13 + dec_spec_len;
    size_t es_desc_len = 2 + 3 + dec_cfg_len;
    size_t n = 0;
    wr32(p + n, 0); n += 4;
    p[n++] = 0x03; p[n++] = (uint8_t)(es_desc_len - 2);
    wr16(p + n, 0); n += 2;
    p[n++] = 0;
    p[n++] = 0x04; p[n++] = (uint8_t)(dec_cfg_len - 2);
    p[n++] = 0x40; p[n++] = 0x15;
    p[n++] = 0; p[n++] = 0; p[n++] = 0;
    wr32(p + n, 0); n += 4;
    wr32(p + n, 0); n += 4;
    p[n++] = 0x05; p[n++] = (uint8_t)asc_len;
    memcpy(p + n, asc, asc_len); n += asc_len;
    return n;
}

/* How build_entry_init lays out an encrypted entry's original format. */
enum { FRMA_PRESENT, FRMA_OMITTED, FRMA_SHORT };

/*
 * ftyp + moov(trak(tkhd mdia(mdhd minf(stbl(stsd(<entry>)))))) with one
 * sample entry of type `entry`: a VisualSampleEntry (78-byte fixed part,
 * 1280x720), an AudioSampleEntry (28-byte fixed part, 2 ch, 48 kHz) or, for
 * neither, a 16-byte opaque body. A config box `cfg_type` with `cfg` follows
 * the fixed part. An encrypted entry also carries sinf(frma schm schi(tenc))
 * whose frma names `original`; frma_mode omits it or writes a 2-byte body.
 * Returns bytes written.
 */
static size_t build_entry_init(uint8_t *buf, size_t cap, uint32_t entry,
                               int kind /* 1 visual, 2 audio, 0 other */,
                               const char *cfg_type,
                               const uint8_t *cfg, size_t cfg_len,
                               bool encrypted, uint32_t original, int frma_mode)
{
    size_t fixed = kind == 1 ? 78 : kind == 2 ? 28 : 16;
    size_t cfg_box = cfg_type ? 8 + cfg_len : 0;
    size_t frma_box = !encrypted || frma_mode == FRMA_OMITTED ? 0
                    : frma_mode == FRMA_SHORT ? 10 : 12;
    size_t schm_box = encrypted ? 20 : 0;
    size_t tenc_box = encrypted ? 32 : 0;
    size_t schi_box = encrypted ? 8 + tenc_box : 0;
    size_t sinf_box = encrypted ? 8 + frma_box + schm_box + schi_box : 0;
    size_t entry_box = 8 + fixed + cfg_box + sinf_box;
    size_t stsd_box = 8 + 8 + entry_box;
    size_t stbl_box = 8 + stsd_box;
    size_t minf_box = 8 + stbl_box;
    size_t mdhd_box = 8 + 4 + 12;
    size_t mdia_box = 8 + mdhd_box + minf_box;
    size_t tkhd_box = 8 + 4 + 12;
    size_t trak_box = 8 + tkhd_box + mdia_box;
    size_t moov_box = 8 + trak_box;
    if (20 + moov_box > cap) return 0;

    size_t p = 0;
    p += box_hdr(buf + p, 20, "ftyp");
    memcpy(buf + p, "isom", 4); p += 4;
    wr32(buf + p, 0); p += 4;
    memcpy(buf + p, "isom", 4); p += 4;
    p += box_hdr(buf + p, (uint32_t)moov_box, "moov");
    p += box_hdr(buf + p, (uint32_t)trak_box, "trak");
    p += box_hdr(buf + p, (uint32_t)tkhd_box, "tkhd");
    wr32(buf + p, 0); p += 4;                 /* version + flags */
    wr32(buf + p, 0); p += 4;                 /* creation_time */
    wr32(buf + p, 0); p += 4;                 /* modification_time */
    wr32(buf + p, 7); p += 4;                 /* track_ID */
    p += box_hdr(buf + p, (uint32_t)mdia_box, "mdia");
    p += box_hdr(buf + p, (uint32_t)mdhd_box, "mdhd");
    wr32(buf + p, 0); p += 4;
    wr32(buf + p, 0); p += 4;
    wr32(buf + p, 0); p += 4;
    wr32(buf + p, 90000); p += 4;             /* timescale */
    p += box_hdr(buf + p, (uint32_t)minf_box, "minf");
    p += box_hdr(buf + p, (uint32_t)stbl_box, "stbl");
    p += box_hdr(buf + p, (uint32_t)stsd_box, "stsd");
    wr32(buf + p, 0); p += 4;
    wr32(buf + p, 1); p += 4;                 /* entry_count */
    wr32(buf + p, (uint32_t)entry_box);
    wr32(buf + p + 4, entry); p += 8;
    memset(buf + p, 0, fixed);
    if (kind == 1) { wr16(buf + p + 24, 1280); wr16(buf + p + 26, 720); }
    if (kind == 2) { wr16(buf + p + 16, 2); wr16(buf + p + 24, 48000); }
    p += fixed;
    if (cfg_type) {
        p += box_hdr(buf + p, (uint32_t)cfg_box, cfg_type);
        memcpy(buf + p, cfg, cfg_len); p += cfg_len;
    }
    if (encrypted) {
        p += box_hdr(buf + p, (uint32_t)sinf_box, "sinf");
        if (frma_box == 12) {
            p += box_hdr(buf + p, 12, "frma");
            wr32(buf + p, original); p += 4;
        } else if (frma_box == 10) {
            p += box_hdr(buf + p, 10, "frma");
            buf[p++] = 0x61; buf[p++] = 0x76;
        }
        p += box_hdr(buf + p, (uint32_t)schm_box, "schm");
        wr32(buf + p, 0); p += 4;
        memcpy(buf + p, "cbcs", 4); p += 4;
        wr32(buf + p, 0x00010000); p += 4;
        p += box_hdr(buf + p, (uint32_t)schi_box, "schi");
        p += box_hdr(buf + p, (uint32_t)tenc_box, "tenc");
        memset(buf + p, 0, 24);
        buf[p + 6] = 1;                       /* default_isProtected */
        buf[p + 7] = 0;                       /* constant IV */
        for (int i = 0; i < 16; i++) buf[p + 8 + i] = (uint8_t)(0x30 + i);
        p += 24;
    }
    return p;
}

/* ============ CMAF header facts and zero-sample truns =============== */

static const uint8_t *find_fourcc(const uint8_t *buf, size_t len,
                                  const char type[4])
{
    for (size_t i = 4; i + 4 <= len; i++)
        if (memcmp(buf + i, type, 4) == 0) return buf + i - 4;
    return NULL;
}

/* Parse into a full record, reporting the result. */
static moq_result_t parse_full(const uint8_t *buf, size_t len,
                               moq_cmaf_init_info_t *info)
{
    memset(info, 0xEE, sizeof(*info));
    return moq_cmaf_parse_init_sized((moq_bytes_t){ buf, len }, info,
                                     sizeof(*info));
}

static void test_header_facts(void)
{
    static const uint32_t trex4[4] = { 1, 3000, 0, 0x01010000u };
    static const uint8_t kid[16] = { 0x10, 0x11, 0x12, 0x13, 0x14, 0x15,
                                     0x16, 0x17, 0x18, 0x19, 0x1A, 0x1B,
                                     0x1C, 0x1D, 0x1E, 0x1F };
    static const uint8_t avcc[] = { 0x01, 0x64, 0x00, 0x1E, 0xFF };
    static const uint8_t civ[16] = { 0xA0, 0xA1, 0xA2, 0xA3, 0xA4, 0xA5,
                                     0xA6, 0xA7, 0xA8, 0xA9, 0xAA, 0xAB,
                                     0xAC, 0xAD, 0xAE, 0xAF };
    moq_cmaf_init_info_t info;

    /* init_trex_defaults: the trex of the track, all four values. */
    {
        uint8_t buf[512];
        size_t len = moq_test_build_cmaf_init_trex(buf, 1, 90000, trex4, 1, true);
        CHECK(parse_full(buf, len, &info) == MOQ_OK);
        CHECK(info.struct_size == sizeof(info));
        CHECK(info.track_id == 1 && info.timescale == 90000);
        CHECK(info.trak_count == 1);
        CHECK(info.has_trex);
        CHECK(info.trex_default_sample_description_index == 1);
        CHECK(info.trex_default_sample_duration == 3000);
        CHECK(info.trex_default_sample_size == 0);
        CHECK(info.trex_default_sample_flags == 0x01010000u);
        CHECK(!info.has_cenc && info.tenc_version == 0 &&
              info.default_constant_iv.data == NULL &&
              info.default_constant_iv.len == 0);
        CHECK(info._reserved_sample_entry == 0);
    }

    /* init_trex_other_track: a trex for another track is not this one's. */
    {
        uint8_t buf[512];
        size_t len = moq_test_build_cmaf_init_trex(buf, 1, 90000, trex4, 1, true);
        const uint8_t *trex = find_fourcc(buf, len, "trex");
        CHECK(trex != NULL);
        if (trex) buf[(size_t)(trex - buf) + 15] = 9;   /* track_ID 1 -> 9 */
        CHECK(parse_full(buf, len, &info) == MOQ_OK);
        CHECK(info.trak_count == 1 && !info.has_trex);
        CHECK(info.trex_default_sample_description_index == 0 &&
              info.trex_default_sample_duration == 0 &&
              info.trex_default_sample_size == 0 &&
              info.trex_default_sample_flags == 0);
    }

    /* init_trex_short: a trex below its 24-byte body is not reported. The
     * mvex is the last box, so trimming its last four bytes keeps every
     * enclosing size exact. */
    {
        uint8_t buf[512];
        size_t len = moq_test_build_cmaf_init_trex(buf, 1, 90000, trex4, 1, true);
        const uint8_t *trex = find_fourcc(buf, len, "trex");
        const uint8_t *mvex = find_fourcc(buf, len, "mvex");
        const uint8_t *moov = find_fourcc(buf, len, "moov");
        CHECK(trex && mvex && moov);
        if (trex && mvex && moov) {
            buf[(size_t)(trex - buf) + 3] = 28;
            buf[(size_t)(mvex - buf) + 3] = 36;
            size_t at = (size_t)(moov - buf);
            uint32_t msz = ((uint32_t)buf[at] << 24) | ((uint32_t)buf[at + 1] << 16) |
                           ((uint32_t)buf[at + 2] << 8) | buf[at + 3];
            wr32(buf + at, msz - 4);
            len -= 4;
        }
        CHECK(parse_full(buf, len, &info) == MOQ_OK);
        CHECK(info.trak_count == 1 && !info.has_trex);
        CHECK(info.trex_default_sample_flags == 0);
    }

    /* init_no_mvex: no trex, the parse still succeeds. */
    {
        uint8_t buf[512];
        size_t len = moq_test_build_cmaf_init_trex(buf, 1, 90000, trex4, 1, false);
        CHECK(parse_full(buf, len, &info) == MOQ_OK);
        CHECK(info.trak_count == 1 && !info.has_trex);
        CHECK(info.codec_kind == MOQ_CMAF_CODEC_AVC);
    }

    /* init_two_traks: both counted; the first trak is the record's. */
    {
        uint8_t buf[512];
        size_t len = moq_test_build_cmaf_init_trex(buf, 1, 90000, trex4, 2, true);
        CHECK(parse_full(buf, len, &info) == MOQ_OK);
        CHECK(info.trak_count == 2 && info.track_id == 1 && info.has_trex);
    }

    /* init_moov_tail_malformed: a child that overruns moov leaves the count
     * at 0, and the parse succeeds as before. */
    {
        uint8_t buf[512];
        size_t len = moq_test_build_cmaf_init_trex(buf, 1, 90000, trex4, 1, false);
        const uint8_t *moov = find_fourcc(buf, len, "moov");
        CHECK(moov != NULL);
        if (moov) {
            size_t at = (size_t)(moov - buf);
            uint32_t msz = ((uint32_t)buf[at] << 24) | ((uint32_t)buf[at + 1] << 16) |
                           ((uint32_t)buf[at + 2] << 8) | buf[at + 3];
            wr32(buf + at, msz + 8);
            wr32(buf + len, 0x100);                 /* overruns moov */
            memcpy(buf + len + 4, "junk", 4);
            len += 8;
        }
        CHECK(parse_full(buf, len, &info) == MOQ_OK);
        CHECK(info.trak_count == 0);
        CHECK(info.codec_kind == MOQ_CMAF_CODEC_AVC && info.timescale == 90000);
    }

    /* init_tenc_v1_pattern: crypt 1, skip 9; a v0 tenc reports no pattern. */
    {
        uint8_t buf[1024];
        moq_test_cenc_init_opts_t o = { .pattern = 0x19 };
        size_t len = moq_test_build_cmaf_init_cenc_ex(buf, 1, 90000, 64, 64,
            avcc, sizeof(avcc), "cbcs", 1, 8, kid, 1, MOQ_TEST_CENC_OK, &o);
        CHECK(parse_full(buf, len, &info) == MOQ_OK);
        CHECK(info.has_cenc && info.tenc_version == 1);
        CHECK(info.default_crypt_byte_block == 1);
        CHECK(info.default_skip_byte_block == 9);
        CHECK(info.default_constant_iv.len == 0);
        len = moq_test_build_cmaf_init_cenc_ex(buf, 1, 90000, 64, 64,
            avcc, sizeof(avcc), "cenc", 1, 8, kid, 0, MOQ_TEST_CENC_OK, &o);
        CHECK(parse_full(buf, len, &info) == MOQ_OK);
        CHECK(info.has_cenc && info.tenc_version == 0);
        CHECK(info.default_crypt_byte_block == 0 && info.default_skip_byte_block == 0);
    }

    /* init_cbcs_constant_iv_16 and _8: borrowed from the input. */
    for (size_t n = 8; n <= 16; n += 8) {
        uint8_t buf[1024];
        moq_test_cenc_init_opts_t o = { .pattern = 0x19,
            .constant_iv_size = (uint8_t)n, .constant_iv = civ,
            .constant_iv_len = n, .with_trex = true,
            .trex = { 1, 0, 0, 0x01010000u } };
        size_t len = moq_test_build_cmaf_init_cenc_ex(buf, 1, 90000, 64, 64,
            avcc, sizeof(avcc), "cbcs", 1, 0, kid, 1, MOQ_TEST_CENC_OK, &o);
        CHECK(parse_full(buf, len, &info) == MOQ_OK);
        CHECK(info.default_constant_iv.len == n);
        CHECK(info.default_constant_iv.data >= buf &&
              info.default_constant_iv.data + n <= buf + len);
        if (info.default_constant_iv.len == n)
            CHECK(memcmp(info.default_constant_iv.data, civ, n) == 0);
        CHECK(info.has_trex && info.trex_default_sample_flags == 0x01010000u);
        CHECK(info.trak_count == 1);
    }

    /* init_constant_iv_truncated, and the cases that carry no constant IV:
     * a size byte that is not 8 or 16, a per-sample IV size, unprotected. */
    {
        static const struct { uint8_t size; size_t len; uint8_t iv; uint8_t prot; }
        rows[] = { { 16, 8, 0, 1 }, { 12, 12, 0, 1 }, { 8, 8, 8, 1 },
                   { 8, 8, 0, 0 }, { 16, 15, 0, 1 } };
        for (size_t r = 0; r < sizeof(rows) / sizeof(rows[0]); r++) {
            uint8_t buf[1024];
            moq_test_cenc_init_opts_t o = { .constant_iv_size = rows[r].size,
                .constant_iv = civ, .constant_iv_len = rows[r].len };
            size_t len = moq_test_build_cmaf_init_cenc_ex(buf, 1, 90000, 64, 64,
                avcc, sizeof(avcc), "cbcs", rows[r].prot, rows[r].iv, kid, 1,
                MOQ_TEST_CENC_OK, &o);
            CHECK(parse_full(buf, len, &info) == MOQ_OK);
            CHECK(info.has_cenc);
            CHECK(info.default_constant_iv.data == NULL &&
                  info.default_constant_iv.len == 0);
        }
    }
}

/* Edit-list shapes for build_hdlr_init(). */
enum { EDTS_NONE = 0, EDTS_ELST, EDTS_EMPTY, EDTS_FREE_ONLY };

/*
 * A clear AVC header whose trak carries tkhd, an optional edts and mdia(mdhd,
 * an optional hdlr, minf(stbl(stsd(avc1(avcC))))). hdlr_body is the hdlr's
 * content length: 0 omits the box, 25 is a well-formed box (version and
 * flags, pre_defined, handler_type, three reserved words, an empty name),
 * and anything below 12 cuts it before or inside handler_type. edts is
 * EDTS_ELST (edts(elst) with one entry), EDTS_EMPTY (an empty edts) or
 * EDTS_FREE_ONLY (edts(free)).
 */
static size_t build_hdlr_init(uint8_t *buf, size_t cap, uint32_t handler,
                              size_t hdlr_body, int edts)
{
    static const uint8_t avcc[] = { 0x01, 0x64, 0x00, 0x1E, 0xFF };
    size_t entry_box = 8 + 78 + 8 + sizeof(avcc);
    size_t stsd_box = 8 + 8 + entry_box;
    size_t stbl_box = 8 + stsd_box;
    size_t minf_box = 8 + stbl_box;
    size_t mdhd_box = 8 + 4 + 12;
    size_t hdlr_box = hdlr_body ? 8 + hdlr_body : 0;
    size_t mdia_box = 8 + mdhd_box + hdlr_box + minf_box;
    size_t tkhd_box = 8 + 4 + 12;
    size_t elst_box = 8 + 4 + 4 + 12;            /* version 0, one entry */
    size_t edts_box = edts == EDTS_ELST ? 8 + elst_box
                    : edts == EDTS_EMPTY ? 8
                    : edts == EDTS_FREE_ONLY ? 8 + 8 : 0;
    size_t trak_box = 8 + tkhd_box + edts_box + mdia_box;
    size_t moov_box = 8 + trak_box;
    if (20 + moov_box > cap) return 0;

    size_t p = 0;
    p += box_hdr(buf + p, 20, "ftyp");
    memcpy(buf + p, "isom", 4); p += 4;
    wr32(buf + p, 0); p += 4;
    memcpy(buf + p, "isom", 4); p += 4;
    p += box_hdr(buf + p, (uint32_t)moov_box, "moov");
    p += box_hdr(buf + p, (uint32_t)trak_box, "trak");
    p += box_hdr(buf + p, (uint32_t)tkhd_box, "tkhd");
    wr32(buf + p, 0); p += 4;
    wr32(buf + p, 0); p += 4;
    wr32(buf + p, 0); p += 4;
    wr32(buf + p, 1); p += 4;                 /* track_ID */
    if (edts_box) {
        p += box_hdr(buf + p, (uint32_t)edts_box, "edts");
        if (edts == EDTS_ELST) {
            p += box_hdr(buf + p, (uint32_t)elst_box, "elst");
            wr32(buf + p, 0); p += 4;         /* version 0 */
            wr32(buf + p, 1); p += 4;         /* entry_count */
            wr32(buf + p, 0); p += 4;         /* segment_duration */
            wr32(buf + p, 1024); p += 4;      /* media_time */
            wr32(buf + p, 0x00010000u); p += 4;
        } else if (edts == EDTS_FREE_ONLY) {
            p += box_hdr(buf + p, 8, "free");
        }
    }
    p += box_hdr(buf + p, (uint32_t)mdia_box, "mdia");
    p += box_hdr(buf + p, (uint32_t)mdhd_box, "mdhd");
    wr32(buf + p, 0); p += 4;
    wr32(buf + p, 0); p += 4;
    wr32(buf + p, 0); p += 4;
    wr32(buf + p, 90000); p += 4;
    if (hdlr_box) {
        p += box_hdr(buf + p, (uint32_t)hdlr_box, "hdlr");
        uint8_t body[25];
        memset(body, 0, sizeof(body));
        wr32(body + 8, handler);
        memcpy(buf + p, body, hdlr_body < sizeof(body) ? hdlr_body : sizeof(body));
        p += hdlr_body;
    }
    p += box_hdr(buf + p, (uint32_t)minf_box, "minf");
    p += box_hdr(buf + p, (uint32_t)stbl_box, "stbl");
    p += box_hdr(buf + p, (uint32_t)stsd_box, "stsd");
    wr32(buf + p, 0); p += 4;
    wr32(buf + p, 1); p += 4;
    p += box_hdr(buf + p, (uint32_t)entry_box, "avc1");
    memset(buf + p, 0, 78);
    wr16(buf + p + 24, 640); wr16(buf + p + 26, 360);
    p += 78;
    p += box_hdr(buf + p, (uint32_t)(8 + sizeof(avcc)), "avcC");
    memcpy(buf + p, avcc, sizeof(avcc)); p += sizeof(avcc);
    return p;
}

static void test_handler_and_edit_list(void)
{
    const uint32_t vide = 0x76696465u, soun = 0x736f756eu;
    moq_cmaf_init_info_t info;
    uint8_t buf[512];
    size_t len;

    /* init_hdlr_vide_elst: both facts reported. */
    len = build_hdlr_init(buf, sizeof(buf), vide, 25, EDTS_ELST);
    CHECK(parse_full(buf, len, &info) == MOQ_OK);
    CHECK(info.struct_size == sizeof(info));
    CHECK(info.handler_type == vide);
    CHECK(info.has_edit_list);
    CHECK(info.codec_kind == MOQ_CMAF_CODEC_AVC && info.timescale == 90000);
    CHECK(info._reserved_edit_list[0] == 0 && info._reserved_edit_list[1] == 0 &&
          info._reserved_edit_list[2] == 0);

    /* init_hdlr_soun_no_edts */
    len = build_hdlr_init(buf, sizeof(buf), soun, 25, EDTS_NONE);
    CHECK(parse_full(buf, len, &info) == MOQ_OK);
    CHECK(info.handler_type == soun);
    CHECK(!info.has_edit_list);

    /* init_edts_without_elst: an empty edts, or one holding only free. */
    len = build_hdlr_init(buf, sizeof(buf), vide, 25, EDTS_EMPTY);
    CHECK(parse_full(buf, len, &info) == MOQ_OK);
    CHECK(info.handler_type == vide && !info.has_edit_list);
    len = build_hdlr_init(buf, sizeof(buf), vide, 25, EDTS_FREE_ONLY);
    CHECK(parse_full(buf, len, &info) == MOQ_OK);
    CHECK(info.handler_type == vide && !info.has_edit_list);

    /* init_hdlr_short: a hdlr cut before or inside handler_type reports 0,
     * and the parse still succeeds. */
    for (size_t body = 4; body < 12; body += 4) {
        len = build_hdlr_init(buf, sizeof(buf), vide, body, EDTS_ELST);
        CHECK(parse_full(buf, len, &info) == MOQ_OK);
        CHECK(info.handler_type == 0);
        CHECK(info.has_edit_list);
    }
    /* Exactly through handler_type is enough. */
    len = build_hdlr_init(buf, sizeof(buf), soun, 12, EDTS_NONE);
    CHECK(parse_full(buf, len, &info) == MOQ_OK);
    CHECK(info.handler_type == soun);

    /* init_no_hdlr: a header without one (the other builders here) reports
     * 0 and no edit list. */
    len = build_hdlr_init(buf, sizeof(buf), vide, 0, EDTS_NONE);
    CHECK(parse_full(buf, len, &info) == MOQ_OK);
    CHECK(info.handler_type == 0 && !info.has_edit_list);

    /* init_edit_list_extent: a caller sized through default_constant_iv gets
     * neither field and keeps its bytes past the stamp. */
    len = build_hdlr_init(buf, sizeof(buf), vide, 25, EDTS_ELST);
    union {
        moq_cmaf_init_info_t rec;
        unsigned char raw[sizeof(moq_cmaf_init_info_t)];
    } out;
    memset(out.raw, 0xA5, sizeof(out.raw));
    CHECK(moq_cmaf_parse_init_sized((moq_bytes_t){ buf, len }, &out.rec,
                                    MOQ_CMAF_INIT_INFO_SIZE_THROUGH_CONSTANT_IV) == MOQ_OK);
    CHECK(out.rec.struct_size == MOQ_CMAF_INIT_INFO_SIZE_THROUGH_CONSTANT_IV);
    for (size_t b = MOQ_CMAF_INIT_INFO_SIZE_THROUGH_CONSTANT_IV; b < sizeof(out.raw); b++)
        if (out.raw[b] != 0xA5) { CHECK(out.raw[b] == 0xA5); break; }
    CHECK(moq_cmaf_parse_init_sized((moq_bytes_t){ buf, len }, &out.rec,
                                    MOQ_CMAF_INIT_INFO_SIZE_THROUGH_EDIT_LIST) == MOQ_OK);
    CHECK(out.rec.struct_size == MOQ_CMAF_INIT_INFO_SIZE_THROUGH_EDIT_LIST);
    CHECK(out.rec.handler_type == vide && out.rec.has_edit_list);
}

/* The record with every header fact set, for the extent matrix. */
static size_t build_facts_init(uint8_t *buf)
{
    static const uint8_t kid[16] = { 1, 2, 3, 4, 5, 6, 7, 8,
                                     9, 10, 11, 12, 13, 14, 15, 16 };
    static const uint8_t avcc[] = { 0x01, 0x64, 0x00, 0x1E, 0xFF };
    static const uint8_t civ[16] = { 0xC0, 0xC1, 0xC2, 0xC3, 0xC4, 0xC5,
                                     0xC6, 0xC7, 0xC8, 0xC9, 0xCA, 0xCB,
                                     0xCC, 0xCD, 0xCE, 0xCF };
    moq_test_cenc_init_opts_t o = { .pattern = 0x19, .constant_iv_size = 16,
        .constant_iv = civ, .constant_iv_len = 16, .with_trex = true,
        .trex = { 2, 1024, 7, 0x02000000u } };
    return moq_test_build_cmaf_init_cenc_ex(buf, 3, 48000, 64, 64,
        avcc, sizeof(avcc), "cbcs", 1, 0, kid, 1, MOQ_TEST_CENC_OK, &o);
}

static void test_init_extents(void)
{
    uint8_t buf[1024];
    size_t len = build_facts_init(buf);
    const size_t full = sizeof(moq_cmaf_init_info_t);
    const size_t ext[] = { MOQ_CMAF_INIT_INFO_V0_SIZE,
                           MOQ_CMAF_INIT_INFO_SIZE_THROUGH_SAMPLE_ENTRY,
                           MOQ_CMAF_INIT_INFO_SIZE_THROUGH_RESERVED,
                           MOQ_CMAF_INIT_INFO_SIZE_THROUGH_CONSTANT_IV,
                           MOQ_CMAF_INIT_INFO_SIZE_THROUGH_EDIT_LIST, full };

    moq_cmaf_init_info_t ref;
    CHECK(parse_full(buf, len, &ref) == MOQ_OK);
    CHECK(ref.has_trex && ref.trak_count == 1 && ref.tenc_version == 1 &&
          ref.default_constant_iv.len == 16 && ref.sample_entry != 0);

    /* The extents are ordered and the reserved word covers the old tail. */
    CHECK(MOQ_CMAF_INIT_INFO_SIZE_THROUGH_SAMPLE_ENTRY ==
          MOQ_CMAF_INIT_INFO_V0_SIZE + sizeof(uint32_t));
    CHECK(MOQ_CMAF_INIT_INFO_SIZE_THROUGH_RESERVED ==
          MOQ_CMAF_INIT_INFO_V0_SIZE + 2 * sizeof(uint32_t));
    CHECK(offsetof(moq_cmaf_init_info_t, trak_count) ==
          MOQ_CMAF_INIT_INFO_SIZE_THROUGH_RESERVED);
    CHECK(MOQ_CMAF_INIT_INFO_SIZE_THROUGH_CONSTANT_IV <= full);
    CHECK(offsetof(moq_cmaf_init_info_t, handler_type) ==
          MOQ_CMAF_INIT_INFO_SIZE_THROUGH_CONSTANT_IV);
    CHECK(MOQ_CMAF_INIT_INFO_SIZE_THROUGH_EDIT_LIST == full);

    /* init_extent_matrix: every size from the floor to past the record. */
    for (size_t out_size = MOQ_CMAF_INIT_INFO_V0_SIZE; out_size <= full + 8;
         out_size++) {
        union {
            moq_cmaf_init_info_t rec;
            unsigned char raw[sizeof(moq_cmaf_init_info_t) + 16];
        } out;
        memset(out.raw, 0xA5, sizeof(out.raw));
        size_t want = MOQ_CMAF_INIT_INFO_V0_SIZE;
        for (size_t e = 0; e < sizeof(ext) / sizeof(ext[0]); e++)
            if (ext[e] <= out_size) want = ext[e];
        CHECK(moq_cmaf_parse_init_sized((moq_bytes_t){ buf, len }, &out.rec,
                                        out_size) == MOQ_OK);
        CHECK(out.rec.struct_size == want);
        CHECK(memcmp(out.raw + sizeof(uint32_t),
                     (const unsigned char *)&ref + sizeof(uint32_t),
                     want - sizeof(uint32_t)) == 0);
        for (size_t b = want; b < sizeof(out.raw); b++)
            if (out.raw[b] != 0xA5) { CHECK(out.raw[b] == 0xA5); break; }
    }

    /* init_extent_old_lp64: the released LP64 size (104) is the reserved
     * extent, so an old caller gets exactly the bytes it got before: the v0
     * prefix, sample_entry and four zero bytes. The ILP32 size (68) is the
     * sample_entry extent there; tests/unit/test_abi_layout_d22.c pins both
     * on each data model. */
    if (sizeof(void *) == 8) {
        CHECK(MOQ_CMAF_INIT_INFO_SIZE_THROUGH_RESERVED == 104);
        union {
            moq_cmaf_init_info_t rec;
            unsigned char raw[sizeof(moq_cmaf_init_info_t)];
        } out;
        memset(out.raw, 0xA5, sizeof(out.raw));
        CHECK(moq_cmaf_parse_init_sized((moq_bytes_t){ buf, len }, &out.rec,
                                        104) == MOQ_OK);
        CHECK(out.rec.struct_size == 104);
        CHECK(out.rec.sample_entry == ref.sample_entry);
        CHECK(out.raw[100] == 0 && out.raw[101] == 0 && out.raw[102] == 0 &&
              out.raw[103] == 0);
        for (size_t b = 104; b < sizeof(out.raw); b++)
            if (out.raw[b] != 0xA5) { CHECK(out.raw[b] == 0xA5); break; }
    }
}

/* moof(mfhd traf(tfhd tfdt trun[count 0, data-offset])) + mdat(payload). */
static size_t build_event_chunk(uint8_t *out, const uint8_t *payload,
                                size_t payload_len, bool with_mdat)
{
    size_t p = 0;
    p += box_hdr(out + p, 8 + 16 + 8 + 16 + 20 + 20, "moof");
    p += box_hdr(out + p, 16, "mfhd");
    wr32(out + p, 0); p += 4;
    wr32(out + p, 0); p += 4;
    p += box_hdr(out + p, 8 + 16 + 20 + 20, "traf");
    p += box_hdr(out + p, 16, "tfhd");
    wr32(out + p, 0x00020000); p += 4;
    wr32(out + p, 1); p += 4;
    p += box_hdr(out + p, 20, "tfdt");
    wr32(out + p, 0x01000000); p += 4;
    wr32(out + p, 0); p += 4;
    wr32(out + p, 96000); p += 4;
    p += box_hdr(out + p, 20, "trun");
    wr32(out + p, 0x00000001); p += 4;          /* data-offset-present */
    wr32(out + p, 0); p += 4;                   /* sample_count 0 */
    wr32(out + p, 96); p += 4;                  /* moof 88 + mdat header */
    if (with_mdat) {
        p += box_hdr(out + p, (uint32_t)(8 + payload_len), "mdat");
        if (payload_len) { memcpy(out + p, payload, payload_len); p += payload_len; }
    }
    return p;
}

static void test_zero_sample_trun(void)
{
    /* frag_zero_samples_ok: an event-only chunk parses with no samples and
     * an empty mdat. */
    {
        uint8_t buf[256];
        size_t n = build_event_chunk(buf, NULL, 0, true);
        moq_cmaf_sample_t samples[4];
        moq_cmaf_fragment_info_t frag;
        moq_cmaf_fragment_info_init(&frag, samples, 4);
        CHECK(moq_cmaf_parse_fragment((moq_bytes_t){ buf, n }, &frag) == MOQ_OK);
        CHECK(frag.sample_count == 0 && frag.chunk_count == 1);
        CHECK(frag.mdat.data == buf + n && frag.mdat.len == 0);
        CHECK(frag.has_base_decode_time && frag.base_decode_time == 96000);
        CHECK(frag.track_id == 1);
    }
    /* frag_zero_samples_null_table: no sample table is needed for none. */
    {
        uint8_t buf[256];
        size_t n = build_event_chunk(buf, (const uint8_t *)"ab", 2, true);
        moq_cmaf_fragment_info_t frag;
        moq_cmaf_fragment_info_init(&frag, NULL, 0);
        CHECK(moq_cmaf_parse_fragment((moq_bytes_t){ buf, n }, &frag) == MOQ_OK);
        CHECK(frag.sample_count == 0 && frag.mdat.len == 2);
    }
    /* The mdat is still required. */
    {
        uint8_t buf[256];
        size_t n = build_event_chunk(buf, NULL, 0, false);
        moq_cmaf_fragment_info_t frag;
        moq_cmaf_fragment_info_init(&frag, NULL, 0);
        CHECK(moq_cmaf_parse_fragment((moq_bytes_t){ buf, n }, &frag) == MOQ_ERR_PROTO);
        CHECK(frag.sample_count == 0);
    }
    /* Object validation still requires samples (CMSF section 3.4). */
    {
        uint8_t buf[256];
        size_t n = build_event_chunk(buf, NULL, 0, true);
        moq_cmaf_object_report_t rep;
        CHECK(moq_cmaf_validate_object(NULL, (moq_bytes_t){ buf, n }, &rep)
              == MOQ_ERR_PROTO);
        CHECK(rep.reason == MOQ_CMAF_ERR_NO_SAMPLES);
    }
}

/* ============ sample data, every chunk, mfhd, composition offsets === */

/* One single-sample chunk in the shape a CMAF packager writes:
 * moof(mfhd traf(tfhd[default-base-is-moof] tfdt trun[data-offset, sample
 * size, composition offset])) + mdat. Each field below bends one thing; the
 * defaults from sized_chunk() describe a valid chunk. */
typedef struct sized_chunk {
    uint32_t sample_size;
    uint32_t mdat_len;            /* mdat payload bytes */
    uint8_t  trun_version;
    uint32_t composition_offset;  /* the wire word */
    int64_t  data_offset_delta;   /* added to moof size + 8 (the payload) */
    uint32_t mfhd_size;           /* 16; 8 is a bare header */
    uint8_t  mfhd_version;
    uint32_t tfhd_flags;
} sized_chunk_t;

static sized_chunk_t sized_chunk(uint32_t sample_size, uint32_t mdat_len)
{
    sized_chunk_t c = { sample_size, mdat_len, 0, 0, 0, 16, 0, 0x00020000 };
    return c;
}

static size_t build_sized_chunk(uint8_t *out, size_t cap, const sized_chunk_t *c)
{
    size_t tfhd = 16 + ((c->tfhd_flags & 0x01) ? 8u : 0u);
    size_t traf = 8 + tfhd + 16 + 28;
    size_t moof = 8 + c->mfhd_size + traf;
    fixture_capacity(cap, moof, c->mdat_len, "sized chunk");
    size_t p = 0;
    p += box_hdr(out + p, (uint32_t)moof, "moof");
    p += box_hdr(out + p, c->mfhd_size, "mfhd");
    if (c->mfhd_size >= 12) { wr32(out + p, (uint32_t)c->mfhd_version << 24); p += 4; }
    for (size_t k = 12; k + 4 <= c->mfhd_size; k += 4) { wr32(out + p, 1); p += 4; }
    p += box_hdr(out + p, (uint32_t)traf, "traf");
    p += box_hdr(out + p, (uint32_t)tfhd, "tfhd");
    wr32(out + p, c->tfhd_flags); p += 4;
    wr32(out + p, 1); p += 4;                       /* track_ID */
    if (c->tfhd_flags & 0x01) { wr32(out + p, 0); wr32(out + p + 4, 0); p += 8; }
    p += box_hdr(out + p, 16, "tfdt");
    wr32(out + p, 0); p += 4;
    wr32(out + p, 3000); p += 4;
    p += box_hdr(out + p, 28, "trun");
    wr32(out + p, ((uint32_t)c->trun_version << 24) | 0x000a01); p += 4;
    wr32(out + p, 1); p += 4;                       /* sample_count */
    wr32(out + p, (uint32_t)((int64_t)moof + 8 + c->data_offset_delta)); p += 4;
    wr32(out + p, c->sample_size); p += 4;
    wr32(out + p, c->composition_offset); p += 4;
    p += box_hdr(out + p, 8 + c->mdat_len, "mdat");
    memset(out + p, 0xAB, c->mdat_len);
    return p + c->mdat_len;
}

/* `count` samples sized by the tfhd default (tfhd 0x020010, trun carrying
 * only its data offset), and `mdat_len` payload bytes. */
static size_t build_default_size_chunk(uint8_t *out, size_t cap, uint32_t count,
                                       uint32_t default_size, uint32_t mdat_len)
{
    size_t moof = 8 + 16 + 8 + 20 + 16 + 20;
    fixture_capacity(cap, moof, mdat_len, "default-size chunk");
    size_t p = 0;
    p += box_hdr(out + p, (uint32_t)moof, "moof");
    p += box_hdr(out + p, 16, "mfhd");
    wr32(out + p, 0); p += 4;
    wr32(out + p, 1); p += 4;
    p += box_hdr(out + p, 8 + 20 + 16 + 20, "traf");
    p += box_hdr(out + p, 20, "tfhd");
    wr32(out + p, 0x00020010); p += 4;
    wr32(out + p, 1); p += 4;
    wr32(out + p, default_size); p += 4;
    p += box_hdr(out + p, 16, "tfdt");
    wr32(out + p, 0); p += 4;
    wr32(out + p, 0); p += 4;
    p += box_hdr(out + p, 20, "trun");
    wr32(out + p, 0x00000001); p += 4;
    wr32(out + p, count); p += 4;
    wr32(out + p, (uint32_t)moof + 8); p += 4;
    p += box_hdr(out + p, 8 + mdat_len, "mdat");
    memset(out + p, 0xCD, mdat_len);
    return p + mdat_len;
}

/* parse_fragment refuses the bytes the same way with room for every sample
 * and with no table at all: PROTO with no count, never a BUFFER retry. */
static void expect_fragment_proto(const uint8_t *buf, size_t n, const char *what)
{
    moq_cmaf_sample_t s[4];
    moq_cmaf_fragment_info_t room, none;
    moq_cmaf_fragment_info_init(&room, s, 4);
    moq_cmaf_fragment_info_init(&none, NULL, 0);
    moq_result_t a = moq_cmaf_parse_fragment((moq_bytes_t){ buf, n }, &room);
    moq_result_t b = moq_cmaf_parse_fragment((moq_bytes_t){ buf, n }, &none);
    if (a != MOQ_ERR_PROTO || room.sample_count != 0 ||
        b != MOQ_ERR_PROTO || none.sample_count != 0) {
        fprintf(stderr, "FAIL: %s: parse %d count %zu; no table %d count %zu\n",
                what, a, room.sample_count, b, none.sample_count);
        failures++;
    }
}

static void expect_validator(const uint8_t *buf, size_t n, moq_result_t want,
                             moq_cmaf_validity_t reason, const char *what)
{
    moq_cmaf_object_report_t rep;
    moq_result_t rc = moq_cmaf_validate_object(NULL, (moq_bytes_t){ buf, n }, &rep);
    if (rc != want || rep.reason != reason || rep.valid != (want == MOQ_OK)) {
        fprintf(stderr, "FAIL: %s: validator %d reason %d valid %d\n", what, rc,
                (int)rep.reason, (int)rep.valid);
        failures++;
    }
}

static void test_sample_data_in_mdat(void)
{
    uint8_t buf[256];
    size_t n;

    /* The control: four bytes of sample, four in the mdat. */
    sized_chunk_t c = sized_chunk(4, 4);
    n = build_sized_chunk(buf, sizeof(buf), &c);
    {
        moq_cmaf_sample_t s[4];
        moq_cmaf_fragment_info_t f;
        moq_cmaf_fragment_info_init(&f, s, 4);
        CHECK(moq_cmaf_parse_fragment((moq_bytes_t){ buf, n }, &f) == MOQ_OK);
        CHECK(f.sample_count == 1 && s[0].size == 4 && f.mdat.len == 4);
    }
    expect_validator(buf, n, MOQ_OK, MOQ_CMAF_OK, "sized control");
    /* Unused bytes after the samples are allowed. */
    c = sized_chunk(4, 6);
    n = build_sized_chunk(buf, sizeof(buf), &c);
    expect_validator(buf, n, MOQ_OK, MOQ_CMAF_OK, "trailing mdat bytes");

    /* A sample larger than the mdat holds (ISO/IEC 14496-12 8.8.8: the run's
     * samples are the bytes its data_offset and sizes address). */
    c = sized_chunk(5, 4);
    n = build_sized_chunk(buf, sizeof(buf), &c);
    expect_fragment_proto(buf, n, "sample past the mdat");
    expect_validator(buf, n, MOQ_ERR_PROTO, MOQ_CMAF_ERR_NO_SAMPLES,
                     "sample past the mdat");

    /* data_offset must address the mdat payload's first byte, the layout
     * the parser reports (samples back to back from the start of `mdat`). */
    static const int64_t bad_offsets[] = { -8, -1, 1, -100000 };
    for (size_t i = 0; i < sizeof(bad_offsets) / sizeof(bad_offsets[0]); i++) {
        c = sized_chunk(4, 8);
        c.data_offset_delta = bad_offsets[i];
        n = build_sized_chunk(buf, sizeof(buf), &c);
        char what[64];
        snprintf(what, sizeof(what), "data_offset %+lld", (long long)bad_offsets[i]);
        expect_fragment_proto(buf, n, what);
        expect_validator(buf, n, MOQ_ERR_PROTO, MOQ_CMAF_ERR_NO_SAMPLES, what);
    }
    /* A negative data_offset (it is signed): before the moof. */
    c = sized_chunk(4, 4);
    c.data_offset_delta = -(int64_t)(8 + 16 + 8 + 16 + 16 + 28) - 8 - 1;
    n = build_sized_chunk(buf, sizeof(buf), &c);
    expect_fragment_proto(buf, n, "negative data_offset");

    /* An explicit base_data_offset is a position in an enclosing file, which
     * an object payload does not have. */
    c = sized_chunk(4, 4);
    c.tfhd_flags = 0x00000001;
    n = build_sized_chunk(buf, sizeof(buf), &c);
    expect_fragment_proto(buf, n, "base-data-offset-present");

    /* Sizes from the tfhd default count too: three samples of four bytes. */
    n = build_default_size_chunk(buf, sizeof(buf), 3, 4, 12);
    {
        moq_cmaf_sample_t s[4];
        moq_cmaf_fragment_info_t f;
        moq_cmaf_fragment_info_init(&f, s, 4);
        CHECK(moq_cmaf_parse_fragment((moq_bytes_t){ buf, n }, &f) == MOQ_OK);
        CHECK(f.sample_count == 3 && s[2].size == 4);
        moq_cmaf_fragment_info_t small;
        moq_cmaf_fragment_info_init(&small, s, 2);
        CHECK(moq_cmaf_parse_fragment((moq_bytes_t){ buf, n }, &small)
              == MOQ_ERR_BUFFER);
        CHECK(small.sample_count == 3);
    }
    n = build_default_size_chunk(buf, sizeof(buf), 3, 4, 11);
    expect_fragment_proto(buf, n, "default sizes past the mdat");
    expect_validator(buf, n, MOQ_ERR_PROTO, MOQ_CMAF_ERR_NO_SAMPLES,
                     "default sizes past the mdat");
}

static void test_every_chunk_parsed(void)
{
    uint8_t buf[512];
    size_t n;
    sized_chunk_t ok = sized_chunk(4, 4);

    /* Two valid chunks: chunk one's table, both counted; the BUFFER retry
     * asks for chunk one's samples only. */
    n = build_sized_chunk(buf, sizeof(buf), &ok);
    size_t first = n;
    sized_chunk_t two = sized_chunk(3, 3);
    n += build_sized_chunk(buf + n, sizeof(buf) - n, &two);
    {
        moq_cmaf_sample_t s[4];
        moq_cmaf_fragment_info_t f;
        moq_cmaf_fragment_info_init(&f, s, 4);
        CHECK(moq_cmaf_parse_fragment((moq_bytes_t){ buf, n }, &f) == MOQ_OK);
        CHECK(f.chunk_count == 2 && f.sample_count == 1 && s[0].size == 4);
        CHECK(f.mdat.len == 4 && f.mdat.data == buf + first - 4);
        moq_cmaf_fragment_info_t none;
        moq_cmaf_fragment_info_init(&none, NULL, 0);
        CHECK(moq_cmaf_parse_fragment((moq_bytes_t){ buf, n }, &none)
              == MOQ_ERR_BUFFER);
        CHECK(none.sample_count == 1);
    }
    expect_validator(buf, n, MOQ_OK, MOQ_CMAF_OK, "two chunks");

    /* A second moof with nothing in it, and an empty mdat: no trun. */
    n = build_sized_chunk(buf, sizeof(buf), &ok);
    n += box_hdr(buf + n, 8, "moof");
    n += box_hdr(buf + n, 8, "mdat");
    expect_fragment_proto(buf, n, "empty second chunk");

    /* A second chunk whose traf has no trun. */
    n = build_sized_chunk(buf, sizeof(buf), &ok);
    n += box_hdr(buf + n, 8 + 16 + 8 + 16 + 16, "moof");
    n += box_hdr(buf + n, 16, "mfhd");
    wr32(buf + n, 0); wr32(buf + n + 4, 2); n += 8;
    n += box_hdr(buf + n, 8 + 16 + 16, "traf");
    n += box_hdr(buf + n, 16, "tfhd");
    wr32(buf + n, 0x00020000); wr32(buf + n + 4, 1); n += 8;
    n += box_hdr(buf + n, 16, "tfdt");
    wr32(buf + n, 0); wr32(buf + n + 4, 6000); n += 8;
    n += box_hdr(buf + n, 9, "mdat");
    buf[n++] = 0;
    expect_fragment_proto(buf, n, "second chunk without trun");

    /* A second chunk whose sample its mdat does not hold. */
    n = build_sized_chunk(buf, sizeof(buf), &ok);
    sized_chunk_t short_mdat = sized_chunk(5, 4);
    n += build_sized_chunk(buf + n, sizeof(buf) - n, &short_mdat);
    expect_fragment_proto(buf, n, "second chunk sample past its mdat");

    /* A second chunk whose data_offset does not address its mdat. */
    n = build_sized_chunk(buf, sizeof(buf), &ok);
    sized_chunk_t moved = sized_chunk(4, 8);
    moved.data_offset_delta = 2;
    n += build_sized_chunk(buf + n, sizeof(buf) - n, &moved);
    expect_fragment_proto(buf, n, "second chunk data_offset");

    /* A second chunk whose trun declares more samples than it carries. */
    n = build_sized_chunk(buf, sizeof(buf), &ok);
    size_t second = n;
    n += build_sized_chunk(buf + n, sizeof(buf) - n, &ok);
    /* sample_count lives 12 bytes into the trun, the trun 28 bytes before
     * the second chunk's 12-byte mdat. */
    wr32(buf + n - 12 - 28 + 12, 2);
    CHECK(memcmp(buf + second + 4, "moof", 4) == 0);
    expect_fragment_proto(buf, n, "second chunk truncated trun");
}

static void test_mfhd_shape(void)
{
    /* CMSF-01 3.3: every moof carries an mfhd, a FullBox (version 0) with a
     * 32-bit sequence_number (ISO/IEC 14496-12 8.8.5). */
    uint8_t buf[512];
    size_t n;
    sized_chunk_t c = sized_chunk(4, 4);
    n = build_sized_chunk(buf, sizeof(buf), &c);
    expect_validator(buf, n, MOQ_OK, MOQ_CMAF_OK, "mfhd control");

    static const uint32_t bad_sizes[] = { 8, 12, 20 };
    for (size_t i = 0; i < sizeof(bad_sizes) / sizeof(bad_sizes[0]); i++) {
        c = sized_chunk(4, 4);
        c.mfhd_size = bad_sizes[i];
        n = build_sized_chunk(buf, sizeof(buf), &c);
        char what[32];
        snprintf(what, sizeof(what), "mfhd size %u", (unsigned)bad_sizes[i]);
        expect_validator(buf, n, MOQ_ERR_PROTO, MOQ_CMAF_ERR_MALFORMED, what);
    }
    c = sized_chunk(4, 4);
    c.mfhd_version = 1;
    n = build_sized_chunk(buf, sizeof(buf), &c);
    expect_validator(buf, n, MOQ_ERR_PROTO, MOQ_CMAF_ERR_MALFORMED, "mfhd version 1");

    /* Every chunk's mfhd, not just the first. */
    c = sized_chunk(4, 4);
    n = build_sized_chunk(buf, sizeof(buf), &c);
    sized_chunk_t bare = sized_chunk(4, 4);
    bare.mfhd_size = 8;
    n += build_sized_chunk(buf + n, sizeof(buf) - n, &bare);
    expect_validator(buf, n, MOQ_ERR_PROTO, MOQ_CMAF_ERR_MALFORMED,
                     "second chunk bare mfhd");
}

static void test_composition_offset_versions(void)
{
    /* A version-0 trun's composition offsets are unsigned, version 1's
     * signed (ISO/IEC 14496-12 8.8.8; LOCMAF-01 15.6). moq_cmaf_sample_t
     * holds int32_t, so a version-0 offset above INT32_MAX is refused rather
     * than read as a negative one. */
    uint8_t buf[256];
    size_t n;
    sized_chunk_t c = sized_chunk(4, 4);
    c.composition_offset = 0x7FFFFFFFu;
    n = build_sized_chunk(buf, sizeof(buf), &c);
    {
        moq_cmaf_sample_t s[4];
        moq_cmaf_fragment_info_t f;
        moq_cmaf_fragment_info_init(&f, s, 4);
        CHECK(moq_cmaf_parse_fragment((moq_bytes_t){ buf, n }, &f) == MOQ_OK);
        CHECK(s[0].composition_offset == INT32_MAX);
    }
    static const uint32_t too_big[] = { 0x80000000u, 0xFFFFFFFFu };
    for (size_t i = 0; i < 2; i++) {
        c = sized_chunk(4, 4);
        c.composition_offset = too_big[i];
        n = build_sized_chunk(buf, sizeof(buf), &c);
        expect_fragment_proto(buf, n, "v0 offset above INT32_MAX");
        expect_validator(buf, n, MOQ_ERR_PROTO, MOQ_CMAF_ERR_NO_SAMPLES,
                         "v0 offset above INT32_MAX");
    }
    c = sized_chunk(4, 4);
    c.trun_version = 1;
    c.composition_offset = 0xFFFFFFFFu;
    n = build_sized_chunk(buf, sizeof(buf), &c);
    {
        moq_cmaf_sample_t s[4];
        moq_cmaf_fragment_info_t f;
        moq_cmaf_fragment_info_init(&f, s, 4);
        CHECK(moq_cmaf_parse_fragment((moq_bytes_t){ buf, n }, &f) == MOQ_OK);
        CHECK(s[0].composition_offset == -1);
    }
}

/* ================================================================== */

int main(void)
{
    /* -- 1. init functions null-safe ---------------------------------- */
    {
        moq_cmaf_init_info_init_sized(NULL, sizeof(moq_cmaf_init_info_t));
        moq_cmaf_fragment_info_init(NULL, NULL, 0);
    }

    /* -- 2. parse minimal AVC init ----------------------------------- */
    {
        uint8_t avcc[] = { 0x01, 0x64, 0x00, 0x1E, 0xFF };
        uint8_t buf[512];
        size_t len = build_avc_init(buf, sizeof(buf), 90000, 1920, 1080,
                                     avcc, sizeof(avcc));

        moq_cmaf_init_info_t info;
        moq_cmaf_init_info_init(&info);
        moq_result_t rc = moq_cmaf_parse_init_sized(
            (moq_bytes_t){ buf, len }, &info, sizeof(info));
        CHECK(rc == MOQ_OK);
        CHECK(info.codec_kind == MOQ_CMAF_CODEC_AVC);
        CHECK(info.timescale == 90000);
        CHECK(info.width == 1920);
        CHECK(info.height == 1080);
        CHECK(info.codec_config.len == sizeof(avcc));
        CHECK(memcmp(info.codec_config.data, avcc, sizeof(avcc)) == 0);
        /* Borrowed: pointer within buf. */
        CHECK(info.codec_config.data >= buf);
        CHECK(info.codec_config.data < buf + len);
    }

    /* -- 3. parse minimal AAC init ----------------------------------- */
    {
        uint8_t asc[] = { 0x11, 0x90 }; /* AAC-LC 48000Hz stereo */
        uint8_t buf[512];
        size_t len = build_aac_init(buf, sizeof(buf), 48000, 48000, 2,
                                     asc, sizeof(asc));

        moq_cmaf_init_info_t info;
        moq_cmaf_init_info_init(&info);
        moq_result_t rc = moq_cmaf_parse_init_sized(
            (moq_bytes_t){ buf, len }, &info, sizeof(info));
        CHECK(rc == MOQ_OK);
        CHECK(info.codec_kind == MOQ_CMAF_CODEC_AAC);
        CHECK(info.timescale == 48000);
        CHECK(info.samplerate == 48000);
        CHECK(info.channel_count == 2);
        CHECK(info.codec_config.len == sizeof(asc));
        CHECK(memcmp(info.codec_config.data, asc, sizeof(asc)) == 0);
    }

    /* -- 3b. parse a fixed FFmpeg stereo AAC init ------------------- */
    {
        static const uint8_t asc[] = { 0x11, 0x90, 0x56, 0xe5, 0x00 };
        moq_cmaf_init_info_t info;
        moq_cmaf_init_info_init(&info);
        moq_result_t rc = moq_cmaf_parse_init_sized(
            (moq_bytes_t){ k_ffmpeg_aac_stereo_init,
                           sizeof(k_ffmpeg_aac_stereo_init) },
            &info, sizeof(info));
        CHECK(rc == MOQ_OK);
        CHECK(info.codec_kind == MOQ_CMAF_CODEC_AAC);
        CHECK(info.timescale == 48000);
        CHECK(info.samplerate == 48000);
        CHECK(info.channel_count == 2);
        CHECK(info.codec_config.len == sizeof(asc));
        CHECK(info.codec_config.data != NULL);
        if (info.codec_config.data != NULL &&
            info.codec_config.len == sizeof(asc)) {
            CHECK(memcmp(info.codec_config.data, asc, sizeof(asc)) == 0);
        }
    }

    /* -- 4. AV1/Opus init: TODO when test synthesis is straightforward */

    /* -- 5. parse fragment with one sample ---------------------------- */
    {
        moq_cmaf_sample_t in_samples[] = {{ 1000, 2, 0, 0 }};
        uint8_t payload[] = { 0xCA, 0xFE };
        uint8_t buf[256];
        size_t len = build_fragment(buf, sizeof(buf), 90000,
            0x300, in_samples, 1, payload, sizeof(payload));

        moq_cmaf_sample_t out_samples[8];
        moq_cmaf_fragment_info_t frag;
        moq_cmaf_fragment_info_init(&frag, out_samples, 8);

        moq_result_t rc = moq_cmaf_parse_fragment(
            (moq_bytes_t){ buf, len }, &frag);
        CHECK(rc == MOQ_OK);
        CHECK(frag.has_base_decode_time == true);
        CHECK(frag.base_decode_time == 90000);
        CHECK(frag.sample_count == 1);
        CHECK(frag.samples[0].duration == 1000);
        CHECK(frag.samples[0].size == 2);
        CHECK(frag.mdat.len == sizeof(payload));
        CHECK(memcmp(frag.mdat.data, payload, sizeof(payload)) == 0);
    }

    /* -- 6. fragment with three samples ------------------------------ */
    {
        moq_cmaf_sample_t in[] = {
            { 1000, 100, 0x02000000, 50 },
            { 1000, 200, 0, -25 },
            { 1000, 150, 0, 0 },
        };
        uint8_t payload[450];
        memset(payload, 0xAB, sizeof(payload));
        uint8_t buf[1024];  /* 450B payload + ~124B boxes > 512 */
        size_t len = build_fragment(buf, sizeof(buf), 0,
            0x01000F00, in, 3, payload, sizeof(payload)); /* v1: signed */

        moq_cmaf_sample_t out[8];
        moq_cmaf_fragment_info_t frag;
        moq_cmaf_fragment_info_init(&frag, out, 8);

        CHECK(moq_cmaf_parse_fragment(
            (moq_bytes_t){ buf, len }, &frag) == MOQ_OK);
        CHECK(frag.sample_count == 3);
        CHECK(out[0].duration == 1000);
        CHECK(out[0].size == 100);
        CHECK(out[0].flags == 0x02000000);
        CHECK(out[0].composition_offset == 50);
        CHECK(out[1].size == 200);
        CHECK(out[1].composition_offset == -25);
        CHECK(out[2].size == 150);
    }

    /* -- 7. fragment using tfhd defaults ----------------------------- */
    {
        uint8_t buf[256];

        /* Build manually: moof(traf(tfhd with defaults + tfdt + trun no per-sample)) */
        size_t p = 0;
        size_t tfhd_sz = 8 + 8 + 4 + 4; /* flags 0x18: default_duration + default_size */
        size_t tfdt_sz = 8 + 4 + 4;
        size_t trun_sz = 8 + 8; /* no per-sample data */
        size_t traf_sz = 8 + tfhd_sz + tfdt_sz + trun_sz;
        size_t moof_sz = 8 + traf_sz;
        fixture_capacity(sizeof(buf), moof_sz, 64, "tfhd defaults");

        p += box_hdr(buf + p, (uint32_t)moof_sz, "moof");
        p += box_hdr(buf + p, (uint32_t)traf_sz, "traf");

        /* tfhd: flags = 0x18 (default_duration + default_size) */
        p += box_hdr(buf + p, (uint32_t)tfhd_sz, "tfhd");
        wr32(buf + p, 0x00000018); p += 4;
        wr32(buf + p, 1); p += 4;
        wr32(buf + p, 512); p += 4; /* default_sample_duration */
        wr32(buf + p, 64); p += 4;  /* default_sample_size */

        /* tfdt v0 */
        p += box_hdr(buf + p, (uint32_t)tfdt_sz, "tfdt");
        wr32(buf + p, 0); p += 4;
        wr32(buf + p, 1000); p += 4;

        /* trun: 1 sample, no per-sample fields */
        p += box_hdr(buf + p, (uint32_t)trun_sz, "trun");
        wr32(buf + p, 0); p += 4;
        wr32(buf + p, 1); p += 4;

        /* mdat: the one 64-byte sample */
        p += box_hdr(buf + p, 8 + 64, "mdat");
        memset(buf + p, 0x01, 64); p += 64;

        moq_cmaf_sample_t out[4];
        moq_cmaf_fragment_info_t frag;
        moq_cmaf_fragment_info_init(&frag, out, 4);

        CHECK(moq_cmaf_parse_fragment(
            (moq_bytes_t){ buf, p }, &frag) == MOQ_OK);
        CHECK(frag.sample_count == 1);
        CHECK(frag.default_sample_duration == 512);
        CHECK(frag.default_sample_size == 64);
        CHECK(out[0].duration == 512);
        CHECK(out[0].size == 64);
    }

    /* -- 8. sample_count > cap -> ERR_BUFFER ------------------------- */
    {
        moq_cmaf_sample_t in[] = {
            { 100, 10, 0, 0 }, { 100, 10, 0, 0 }, { 100, 10, 0, 0 },
        };
        uint8_t payload[30] = { 0 };
        uint8_t buf[256];
        size_t len = build_fragment(buf, sizeof(buf), 0,
            0x300, in, 3, payload, sizeof(payload));

        moq_cmaf_sample_t out[2]; /* only room for 2 */
        moq_cmaf_fragment_info_t frag;
        moq_cmaf_fragment_info_init(&frag, out, 2);

        moq_result_t rc = moq_cmaf_parse_fragment(
            (moq_bytes_t){ buf, len }, &frag);
        CHECK(rc == MOQ_ERR_BUFFER);
        CHECK(frag.sample_count == 3);
    }

    /* -- 9. unknown boxes skipped ------------------------------------ */
    {
        uint8_t avcc[] = { 0x01 };
        uint8_t buf[512];
        size_t len = build_avc_init(buf, sizeof(buf), 30000, 640, 480,
                                     avcc, sizeof(avcc));
        /* Prepend an unknown box. */
        uint8_t buf2[600];
        size_t unk = box_hdr(buf2, 16, "xunk");
        wr32(buf2 + unk, 0); unk += 4;
        wr32(buf2 + unk, 0); unk += 4;
        memcpy(buf2 + unk, buf, len);

        moq_cmaf_init_info_t info;
        moq_cmaf_init_info_init(&info);
        CHECK(moq_cmaf_parse_init_sized(
            (moq_bytes_t){ buf2, unk + len }, &info, sizeof(info)) == MOQ_OK);
        CHECK(info.timescale == 30000);
    }

    /* -- 10. box size < header -> PROTO ------------------------------ */
    {
        uint8_t buf[] = { 0x00, 0x00, 0x00, 0x04, 'm', 'o', 'o', 'v' };
        moq_cmaf_init_info_t info;
        moq_cmaf_init_info_init(&info);
        CHECK(moq_cmaf_parse_init_sized(
            (moq_bytes_t){ buf, sizeof(buf) }, &info, sizeof(info)) == MOQ_ERR_PROTO);
    }

    /* -- 11. box size > remaining -> PROTO --------------------------- */
    {
        uint8_t buf[] = { 0x00, 0x00, 0x01, 0x00, 'm', 'o', 'o', 'v' };
        moq_cmaf_init_info_t info;
        moq_cmaf_init_info_init(&info);
        CHECK(moq_cmaf_parse_init_sized(
            (moq_bytes_t){ buf, sizeof(buf) }, &info, sizeof(info)) == MOQ_ERR_PROTO);
    }

    /* -- 12. truncated mdhd -> PROTO --------------------------------- */
    {
        uint8_t buf[128];
        size_t p = 0;
        p += box_hdr(buf + p, 60, "moov");
        p += box_hdr(buf + p, 52, "trak");
        p += box_hdr(buf + p, 44, "mdia");
        p += box_hdr(buf + p, 12, "mdhd"); /* too small: needs 4+12 */
        wr32(buf + p, 0); p += 4;

        moq_cmaf_init_info_t info;
        moq_cmaf_init_info_init(&info);
        CHECK(moq_cmaf_parse_init_sized(
            (moq_bytes_t){ buf, p }, &info, sizeof(info)) == MOQ_ERR_PROTO);
    }

    /* -- 13. truncated trun -> PROTO --------------------------------- */
    {
        uint8_t buf[128];
        size_t p = 0;
        size_t moof_sz = 8 + 8 + 8 + 12; /* traf(tfhd + trun(truncated)) */
        p += box_hdr(buf + p, (uint32_t)(moof_sz), "moof");
        p += box_hdr(buf + p, (uint32_t)(moof_sz - 8), "traf");
        p += box_hdr(buf + p, 8 + 8, "tfhd");
        wr32(buf + p, 0); p += 4;
        wr32(buf + p, 1); p += 4;
        /* trun with size claiming more than available */
        p += box_hdr(buf + p, 12, "trun"); /* only 4 bytes after hdr, need 8 */

        moq_cmaf_sample_t out[4];
        moq_cmaf_fragment_info_t frag;
        moq_cmaf_fragment_info_init(&frag, out, 4);
        CHECK(moq_cmaf_parse_fragment(
            (moq_bytes_t){ buf, p }, &frag) == MOQ_ERR_PROTO);
    }

    /* -- 14. moof without trun -> PROTO ------------------------------ */
    {
        uint8_t buf[64];
        size_t p = 0;
        p += box_hdr(buf + p, 24, "moof");
        p += box_hdr(buf + p, 16, "traf");
        p += box_hdr(buf + p, 8, "tfhd"); /* minimal, no trun */
        p += box_hdr(buf + p, 8, "mdat");

        moq_cmaf_sample_t out[4];
        moq_cmaf_fragment_info_t frag;
        moq_cmaf_fragment_info_init(&frag, out, 4);
        CHECK(moq_cmaf_parse_fragment(
            (moq_bytes_t){ buf, p }, &frag) == MOQ_ERR_PROTO);
    }

    /* -- 15. NULL args -> INVAL -------------------------------------- */
    {
        moq_cmaf_init_info_t info;
        moq_cmaf_init_info_init(&info);
        CHECK(moq_cmaf_parse_init_sized((moq_bytes_t){ NULL, 0 }, &info, sizeof(info))
            == MOQ_ERR_INVAL);
        CHECK(moq_cmaf_parse_init_sized((moq_bytes_t){ (uint8_t*)"x", 1 }, NULL, sizeof(moq_cmaf_init_info_t))
            == MOQ_ERR_INVAL);

        moq_cmaf_sample_t out[4];
        moq_cmaf_fragment_info_t frag;
        moq_cmaf_fragment_info_init(&frag, out, 4);
        CHECK(moq_cmaf_parse_fragment((moq_bytes_t){ NULL, 0 }, &frag)
            == MOQ_ERR_INVAL);
        CHECK(moq_cmaf_parse_fragment((moq_bytes_t){ (uint8_t*)"x", 1 }, NULL)
            == MOQ_ERR_INVAL);
    }

    /* -- 16. no sample buffer with samples -> ERR_BUFFER ------------- */
    {
        moq_cmaf_sample_t in[] = {{ 100, 10, 0, 0 }};
        uint8_t payload[10] = { 0 };
        uint8_t buf[256];
        size_t len = build_fragment(buf, sizeof(buf), 0,
            0x300, in, 1, payload, sizeof(payload));

        moq_cmaf_fragment_info_t frag;
        moq_cmaf_fragment_info_init(&frag, NULL, 0);

        moq_result_t rc = moq_cmaf_parse_fragment(
            (moq_bytes_t){ buf, len }, &frag);
        CHECK(rc == MOQ_ERR_BUFFER);
        CHECK(frag.sample_count == 1);
    }

    /* -- 17. missing mdat -> PROTO ------------------------------------ */
    {
        uint8_t buf[128];
        size_t p = 0;
        moq_cmaf_sample_t in[] = {{ 100, 10, 0, 0 }};

        /* Build moof only, no mdat. */
        size_t trun_sz = 8 + 8 + 8;
        size_t tfhd_sz = 8 + 8;
        size_t traf_sz = 8 + tfhd_sz + trun_sz;
        size_t moof_sz = 8 + traf_sz;
        p += box_hdr(buf + p, (uint32_t)moof_sz, "moof");
        p += box_hdr(buf + p, (uint32_t)traf_sz, "traf");
        p += box_hdr(buf + p, (uint32_t)tfhd_sz, "tfhd");
        wr32(buf + p, 0); p += 4;
        wr32(buf + p, 1); p += 4;
        p += box_hdr(buf + p, (uint32_t)trun_sz, "trun");
        wr32(buf + p, 0x00000300); p += 4;
        wr32(buf + p, 1); p += 4;
        wr32(buf + p, in[0].duration); p += 4;
        wr32(buf + p, in[0].size); p += 4;

        moq_cmaf_sample_t out[4];
        moq_cmaf_fragment_info_t frag;
        moq_cmaf_fragment_info_init(&frag, out, 4);
        CHECK(moq_cmaf_parse_fragment(
            (moq_bytes_t){ buf, p }, &frag) == MOQ_ERR_PROTO);
    }

    /* -- 18. truncated tfhd flagged field -> PROTO --------------------- */
    {
        uint8_t buf[64];
        size_t p = 0;
        /* tfhd with flag 0x08 (default_duration) but no bytes for it. */
        size_t tfhd_sz = 8 + 8; /* version+flags + track_id only */
        size_t traf_sz = 8 + tfhd_sz;
        size_t moof_sz = 8 + traf_sz;
        p += box_hdr(buf + p, (uint32_t)moof_sz, "moof");
        p += box_hdr(buf + p, (uint32_t)traf_sz, "traf");
        p += box_hdr(buf + p, (uint32_t)tfhd_sz, "tfhd");
        wr32(buf + p, 0x00000008); p += 4; /* flag: default_duration present */
        wr32(buf + p, 1); p += 4; /* track_id */
        /* no bytes for default_duration */
        p += box_hdr(buf + p, 8, "mdat");

        moq_cmaf_sample_t out[4];
        moq_cmaf_fragment_info_t frag;
        moq_cmaf_fragment_info_init(&frag, out, 4);
        CHECK(moq_cmaf_parse_fragment(
            (moq_bytes_t){ buf, p }, &frag) == MOQ_ERR_PROTO);
    }

    /* -- 19. esds without tag 0x05 -> PROTO --------------------------- */
    {
        /* AAC init with esds that has no DecoderSpecificInfo */
        uint8_t buf[512];
        size_t p = 0;
        /* ftyp */
        p += box_hdr(buf + p, 20, "ftyp");
        memcpy(buf + p, "isom", 4); p += 4;
        wr32(buf + p, 0); p += 4;
        memcpy(buf + p, "isom", 4); p += 4;

        /* Build esds with only tag 3 + tag 4, no tag 5 */
        size_t esds_body = 4 + 2 + 3 + 2 + 13; /* ver + ES(tag+len+3) + DC(tag+len+13) */
        size_t esds_size = 8 + esds_body;
        size_t mp4a_size = 8 + 28 + esds_size;
        size_t stsd_size = 8 + 8 + mp4a_size;
        size_t stbl_size = 8 + stsd_size;
        size_t minf_size = 8 + stbl_size;
        size_t mdhd_size = 8 + 4 + 12;
        size_t mdia_size = 8 + mdhd_size + minf_size;
        size_t trak_size = 8 + mdia_size;
        size_t moov_size = 8 + trak_size;

        p += box_hdr(buf + p, (uint32_t)moov_size, "moov");
        p += box_hdr(buf + p, (uint32_t)trak_size, "trak");
        p += box_hdr(buf + p, (uint32_t)mdia_size, "mdia");
        p += box_hdr(buf + p, (uint32_t)mdhd_size, "mdhd");
        wr32(buf + p, 0); p += 4;
        wr32(buf + p, 0); p += 4;
        wr32(buf + p, 0); p += 4;
        wr32(buf + p, 48000); p += 4;
        p += box_hdr(buf + p, (uint32_t)minf_size, "minf");
        p += box_hdr(buf + p, (uint32_t)stbl_size, "stbl");
        p += box_hdr(buf + p, (uint32_t)stsd_size, "stsd");
        wr32(buf + p, 0); p += 4;
        wr32(buf + p, 1); p += 4;
        p += box_hdr(buf + p, (uint32_t)mp4a_size, "mp4a");
        memset(buf + p, 0, 28);
        wr16(buf + p + 16, 2);
        wr16(buf + p + 24, 48000);
        p += 28;
        p += box_hdr(buf + p, (uint32_t)esds_size, "esds");
        wr32(buf + p, 0); p += 4;
        buf[p++] = 0x03; buf[p++] = (uint8_t)(3 + 2 + 13);
        wr16(buf + p, 0); p += 2;
        buf[p++] = 0;
        buf[p++] = 0x04; buf[p++] = 13;
        memset(buf + p, 0, 13); p += 13;
        /* no tag 0x05 */

        moq_cmaf_init_info_t info;
        moq_cmaf_init_info_init(&info);
        CHECK(moq_cmaf_parse_init_sized(
            (moq_bytes_t){ buf, p }, &info, sizeof(info)) == MOQ_ERR_PROTO);
    }

    /* -- 20. malformed box inside moof -> PROTO ----------------------- */
    {
        uint8_t buf[32];
        size_t p = 0;
        /* moof containing a child with size < 8. */
        p += box_hdr(buf + p, 24, "moof");
        /* Bad child: size=4. */
        wr32(buf + p, 4); p += 4;
        memcpy(buf + p, "traf", 4); p += 4;
        wr32(buf + p, 0); p += 4;
        wr32(buf + p, 0); p += 4;

        moq_cmaf_sample_t out[4];
        moq_cmaf_fragment_info_t frag;
        moq_cmaf_fragment_info_init(&frag, out, 4);
        CHECK(moq_cmaf_parse_fragment(
            (moq_bytes_t){ buf, p }, &frag) == MOQ_ERR_PROTO);
    }

    /* -- 21. reuse: defaults not inherited between parses --------------- */
    {
        /* Fragment A: tfhd with default_duration=512, default_size=64. */
        uint8_t bufA[256];
        size_t pA = 0;
        size_t tfhd_szA = 8 + 8 + 4 + 4;
        size_t trun_szA = 8 + 8;
        size_t traf_szA = 8 + tfhd_szA + trun_szA;
        size_t moof_szA = 8 + traf_szA;
        pA += box_hdr(bufA + pA, (uint32_t)moof_szA, "moof");
        pA += box_hdr(bufA + pA, (uint32_t)traf_szA, "traf");
        pA += box_hdr(bufA + pA, (uint32_t)tfhd_szA, "tfhd");
        wr32(bufA + pA, 0x00000018); pA += 4;
        wr32(bufA + pA, 1); pA += 4;
        wr32(bufA + pA, 512); pA += 4;
        wr32(bufA + pA, 64); pA += 4;
        pA += box_hdr(bufA + pA, (uint32_t)trun_szA, "trun");
        wr32(bufA + pA, 0); pA += 4;
        wr32(bufA + pA, 1); pA += 4;
        pA += box_hdr(bufA + pA, 8 + 64, "mdat");   /* the 64-byte sample */
        memset(bufA + pA, 0x01, 64); pA += 64;

        moq_cmaf_sample_t out[4];
        moq_cmaf_fragment_info_t frag;
        moq_cmaf_fragment_info_init(&frag, out, 4);

        CHECK(moq_cmaf_parse_fragment(
            (moq_bytes_t){ bufA, pA }, &frag) == MOQ_OK);
        CHECK(frag.default_sample_duration == 512);
        CHECK(out[0].duration == 512);
        CHECK(out[0].size == 64);

        /* Fragment B: tfhd with no defaults, trun with per-sample. */
        moq_cmaf_sample_t inB[] = {{ 100, 10, 0, 0 }};
        uint8_t bufB[256];
        uint8_t payloadB[10] = { 0x02 };
        size_t lenB = build_fragment(bufB, sizeof(bufB), 0,
            0x300, inB, 1, payloadB, sizeof(payloadB));

        /* Re-parse using the SAME frag struct without reinit.
         * parse_fragment must reset defaults internally. */
        CHECK(moq_cmaf_parse_fragment(
            (moq_bytes_t){ bufB, lenB }, &frag) == MOQ_OK);
        CHECK(frag.default_sample_duration == 0);
        CHECK(frag.default_sample_size == 0);
        CHECK(out[0].duration == 100);
        CHECK(out[0].size == 10);
    }

    /* -- 22. trailing bytes after valid boxes -> PROTO ----------------- */
    {
        moq_cmaf_sample_t in[] = {{ 100, 10, 0, 0 }};
        uint8_t payload[] = { 0x00 };
        uint8_t buf[256];
        size_t len = build_fragment(buf, sizeof(buf), 0,
            0x300, in, 1, payload, sizeof(payload));
        buf[len++] = 0xFF; /* trailing junk byte */

        moq_cmaf_sample_t out[4];
        moq_cmaf_fragment_info_t frag;
        moq_cmaf_fragment_info_init(&frag, out, 4);
        CHECK(moq_cmaf_parse_fragment(
            (moq_bytes_t){ buf, len }, &frag) == MOQ_ERR_PROTO);
    }

    /* -- 23. init track_ID surfaced from tkhd ------------------------ */
    {
        uint8_t avcc[] = { 0x01 };
        uint8_t buf[512];
        size_t len = build_avc_init_tkhd(buf, 90000, 7, avcc, sizeof(avcc));
        moq_cmaf_init_info_t info;
        moq_cmaf_init_info_init(&info);
        CHECK(moq_cmaf_parse_init_sized((moq_bytes_t){ buf, len }, &info, sizeof(info)) == MOQ_OK);
        CHECK(info.track_id == 7);
        CHECK(info.timescale == 90000);
        CHECK(info.codec_kind == MOQ_CMAF_CODEC_AVC);
    }

    /* -- 24. SAP classification from sample flags --------------------- */
    {
        CHECK(moq_cmaf_sap_from_sample_flags(0x00000000) == MOQ_SAP_UNKNOWN); /* sync */
        CHECK(moq_cmaf_sap_from_sample_flags(0x02000000) == MOQ_SAP_UNKNOWN); /* sync, indep */
        CHECK(moq_cmaf_sap_from_sample_flags(0x01010000) == MOQ_SAP_NONE);    /* non-sync, depends */
        CHECK(moq_cmaf_sap_from_sample_flags(0x02010000) == MOQ_SAP_UNKNOWN); /* non-sync, indep */
    }

    /* -- 25. validate_object: valid single chunk --------------------- */
    {
        uint8_t obj[128];
        size_t len = build_cmaf_chunk(obj, 1, 0x02000000, 1, 0, 0xAA);
        moq_cmaf_object_report_t rep;
        CHECK(moq_cmaf_validate_object(NULL, (moq_bytes_t){ obj, len }, &rep)
              == MOQ_OK);
        CHECK(rep.valid == true);
        CHECK(rep.reason == MOQ_CMAF_OK);
        CHECK(rep.chunk_count == 1);
        CHECK(rep.track_id == 1);
        CHECK(rep.starts_with_sync == true);
        CHECK(rep.sap_type == MOQ_SAP_UNKNOWN);
    }

    /* -- 26. validate_object + parse_fragment: multi-chunk ----------- */
    {
        uint8_t obj[256]; size_t n = 0;
        n += build_cmaf_chunk(obj + n, 1, 0x02000000, 1, 0, 0xAA);
        n += build_cmaf_chunk(obj + n, 1, 0x00000000, 1, 0, 0xBB);

        moq_cmaf_object_report_t rep;
        CHECK(moq_cmaf_validate_object(NULL, (moq_bytes_t){ obj, n }, &rep)
              == MOQ_OK);
        CHECK(rep.valid == true);
        CHECK(rep.chunk_count == 2);

        moq_cmaf_sample_t s[4];
        moq_cmaf_fragment_info_t frag;
        moq_cmaf_fragment_info_init(&frag, s, 4);
        CHECK(moq_cmaf_parse_fragment((moq_bytes_t){ obj, n }, &frag) == MOQ_OK);
        CHECK(frag.chunk_count == 2);   /* first chunk normalized, count reports 2 */
        CHECK(frag.track_id == 1);
    }

    /* -- 27. validate_object: missing mfhd --------------------------- */
    {
        uint8_t obj[128];
        size_t len = build_cmaf_chunk(obj, 1, 0x02000000, 0 /*no mfhd*/, 0, 0xAA);
        moq_cmaf_object_report_t rep;
        CHECK(moq_cmaf_validate_object(NULL, (moq_bytes_t){ obj, len }, &rep)
              == MOQ_ERR_PROTO);
        CHECK(rep.valid == false);
        CHECK(rep.reason == MOQ_CMAF_ERR_MISSING_MFHD);
    }

    /* -- 28. validate_object: two traf -> multi-track ---------------- */
    {
        uint8_t obj[200];
        size_t len = build_cmaf_chunk(obj, 1, 0x02000000, 1, 1 /*two traf*/, 0xAA);
        moq_cmaf_object_report_t rep;
        CHECK(moq_cmaf_validate_object(NULL, (moq_bytes_t){ obj, len }, &rep)
              == MOQ_ERR_PROTO);
        CHECK(rep.reason == MOQ_CMAF_ERR_MULTI_TRACK);
    }

    /* -- 29. validate_object: track_ID mismatch vs init -------------- */
    {
        uint8_t obj[128];
        size_t len = build_cmaf_chunk(obj, 1, 0x02000000, 1, 0, 0xAA);
        moq_cmaf_init_info_t init;
        moq_cmaf_init_info_init(&init);
        init.track_id = 42;   /* object carries track_ID 1 */
        moq_cmaf_object_report_t rep;
        CHECK(moq_cmaf_validate_object(&init, (moq_bytes_t){ obj, len }, &rep)
              == MOQ_ERR_PROTO);
        CHECK(rep.reason == MOQ_CMAF_ERR_TRACK_ID_MISMATCH);
        CHECK(rep.track_id == 1);

        init.track_id = 1;    /* matching track_ID passes */
        CHECK(moq_cmaf_validate_object(&init, (moq_bytes_t){ obj, len }, &rep)
              == MOQ_OK);
        CHECK(rep.valid == true);
    }

    /* -- 30. validate_object: no chunk / stray box / NULL args ------- */
    {
        moq_cmaf_object_report_t rep;
        /* empty (non-NULL) payload -> no chunk */
        uint8_t any[8];
        CHECK(moq_cmaf_validate_object(NULL, (moq_bytes_t){ any, 0 }, &rep)
              == MOQ_ERR_PROTO);
        CHECK(rep.reason == MOQ_CMAF_ERR_NO_CHUNK);
        /* a stray box where a moof is expected -> malformed ordering */
        uint8_t freebox[8];
        box_hdr(freebox, 8, "free");
        CHECK(moq_cmaf_validate_object(NULL, (moq_bytes_t){ freebox, 8 }, &rep)
              == MOQ_ERR_PROTO);
        CHECK(rep.reason == MOQ_CMAF_ERR_MALFORMED);
        /* NULL args */
        CHECK(moq_cmaf_validate_object(NULL, (moq_bytes_t){ NULL, 0 }, &rep)
              == MOQ_ERR_INVAL);
    }

    /* -- 31. validate_object: moof/moof/mdat (not successive pairs) --- */
    {
        uint8_t obj[256]; size_t n = 0;
        n += build_moof(obj + n, 1, 0x02000000, 1, 0, 1);
        n += build_moof(obj + n, 1, 0x02000000, 1, 0, 1);
        n += build_mdat(obj + n, 0xAA);
        moq_cmaf_object_report_t rep;
        CHECK(moq_cmaf_validate_object(NULL, (moq_bytes_t){ obj, n }, &rep)
              == MOQ_ERR_PROTO);
        CHECK(rep.reason == MOQ_CMAF_ERR_MALFORMED);
    }

    /* -- 32. validate_object: mdat before moof ----------------------- */
    {
        uint8_t obj[160]; size_t n = 0;
        n += build_mdat(obj + n, 0xAA);
        n += build_moof(obj + n, 1, 0x02000000, 1, 0, 1);
        moq_cmaf_object_report_t rep;
        CHECK(moq_cmaf_validate_object(NULL, (moq_bytes_t){ obj, n }, &rep)
              == MOQ_ERR_PROTO);
        CHECK(rep.reason == MOQ_CMAF_ERR_MALFORMED);
    }

    /* -- 33. validate_object: moof without trun (no sample table) ----- */
    {
        uint8_t obj[160]; size_t n = 0;
        n += build_moof(obj + n, 1, 0x02000000, 1, 0, 0 /*no trun*/);
        n += build_mdat(obj + n, 0xAA);
        moq_cmaf_object_report_t rep;
        CHECK(moq_cmaf_validate_object(NULL, (moq_bytes_t){ obj, n }, &rep)
              == MOQ_ERR_PROTO);
        CHECK(rep.reason == MOQ_CMAF_ERR_NO_SAMPLES);
    }

    /* -- 34. validate_object: trailing moof with no mdat ------------- */
    {
        uint8_t obj[256]; size_t n = 0;
        n += build_cmaf_chunk(obj + n, 1, 0x02000000, 1, 0, 0xAA);
        n += build_moof(obj + n, 1, 0x02000000, 1, 0, 1);  /* dangling moof */
        moq_cmaf_object_report_t rep;
        CHECK(moq_cmaf_validate_object(NULL, (moq_bytes_t){ obj, n }, &rep)
              == MOQ_ERR_PROTO);
        CHECK(rep.reason == MOQ_CMAF_ERR_MALFORMED);
    }

    /* -- 35. validate_object: second chunk has zero-sample trun ------ */
    {
        uint8_t obj[256]; size_t n = 0;
        n += build_cmaf_chunk(obj + n, 1, 0x02000000, 1, 0, 0xAA); /* valid chunk 1 */
        n += build_moof_zero_samples(obj + n, 1);                  /* chunk 2: 0 samples */
        n += build_mdat(obj + n, 0xBB);
        moq_cmaf_object_report_t rep;
        CHECK(moq_cmaf_validate_object(NULL, (moq_bytes_t){ obj, n }, &rep)
              == MOQ_ERR_PROTO);
        CHECK(rep.reason == MOQ_CMAF_ERR_NO_SAMPLES);
        CHECK(rep.chunk_count == 1);   /* only the first chunk completed validly */
    }

    /* -- 35a. oversized trun (declares 513 samples, carries none) is rejected
     *    as MALFORMED before any required count is surfaced. The structural
     *    sufficiency check (declared count vs trun/fragment bytes) fires before
     *    sample_cap is consulted, so the result is PROTO regardless of cap, and
     *    the attacker-controlled count is NEVER exposed as a required size: a
     *    tiny malformed fragment must not surface an oversized-allocation
     *    signal such as a 513-sample BUFFER result at cap 512. */
    {
        uint8_t obj[256]; size_t n = 0;
        n += build_moof_oversized_trun(obj + n, 1, 513);
        n += build_mdat(obj + n, 0xAA);

        /* cap below the declared count: now PROTO, and no count surfaced. */
        moq_cmaf_sample_t small[512];
        moq_cmaf_fragment_info_t f512;
        moq_cmaf_fragment_info_init(&f512, small, 512);
        CHECK(moq_cmaf_parse_fragment((moq_bytes_t){ obj, n }, &f512)
              == MOQ_ERR_PROTO);
        CHECK(f512.sample_count == 0);

        /* cap above the declared count: also PROTO, no count surfaced. */
        moq_cmaf_sample_t big[600];
        moq_cmaf_fragment_info_t f600;
        moq_cmaf_fragment_info_init(&f600, big, 600);
        CHECK(moq_cmaf_parse_fragment((moq_bytes_t){ obj, n }, &f600)
              == MOQ_ERR_PROTO);
        CHECK(f600.sample_count == 0);

        /* Validator: must still reject. */
        moq_cmaf_object_report_t rep;
        CHECK(moq_cmaf_validate_object(NULL, (moq_bytes_t){ obj, n }, &rep)
              == MOQ_ERR_PROTO);
        CHECK(rep.valid == false);
        CHECK(rep.reason == MOQ_CMAF_ERR_NO_SAMPLES);
    }

    /* -- 35a-i. tiny malformed trun with a HUGE count + insufficient
     *    per-sample bytes returns PROTO (not BUFFER) even with a tiny cap, and
     *    never surfaces the huge count as a required allocation size: a
     *    ~60-byte fragment must not advertise ~1e9 samples. */
    {
        uint8_t obj[256]; size_t n = 0;
        n += build_moof_oversized_trun(obj + n, 1, 1073741824u); /* 2^30 */
        n += build_mdat(obj + n, 0xAA);

        moq_cmaf_sample_t one[1];
        moq_cmaf_fragment_info_t f1;
        moq_cmaf_fragment_info_init(&f1, one, 1);
        CHECK(moq_cmaf_parse_fragment((moq_bytes_t){ obj, n }, &f1)
              == MOQ_ERR_PROTO);
        CHECK(f1.sample_count == 0);   /* huge count NOT exposed */

        /* NULL sample buffer must behave the same (no required-count leak). */
        moq_cmaf_fragment_info_t f0;
        moq_cmaf_fragment_info_init(&f0, NULL, 0);
        CHECK(moq_cmaf_parse_fragment((moq_bytes_t){ obj, n }, &f0)
              == MOQ_ERR_PROTO);
        CHECK(f0.sample_count == 0);
    }

    /* -- 35a-ii. malformed fragment: structurally-impossible trun with a huge
     *    count AND no mdat returns PROTO, never BUFFER. The BUFFER signal is
     *    withheld until the whole fragment validates. */
    {
        uint8_t obj[256]; size_t n = 0;
        n += build_moof_oversized_trun(obj + n, 1, 1073741824u);
        /* no mdat */

        moq_cmaf_sample_t one[1];
        moq_cmaf_fragment_info_t f1;
        moq_cmaf_fragment_info_init(&f1, one, 1);
        CHECK(moq_cmaf_parse_fragment((moq_bytes_t){ obj, n }, &f1)
              == MOQ_ERR_PROTO);
        CHECK(f1.sample_count == 0);
    }

    /* -- 35a-iii. deferred BUFFER: a STRUCTURALLY VALID trun whose count
     *    exceeds sample_cap, but whose fragment is otherwise malformed (no
     *    mdat), returns PROTO -- the BUFFER signal is withheld until the whole
     *    fragment validates, so it cannot mask the missing mdat. */
    {
        static uint8_t obj[256]; size_t n = 0;
        n += build_moof_n_samples(obj + n, 1, 3, 0x02000000); /* valid 3-sample moof */
        /* no mdat */

        moq_cmaf_sample_t two[2];   /* cap below the real count of 3 */
        moq_cmaf_fragment_info_t frag;
        moq_cmaf_fragment_info_init(&frag, two, 2);
        CHECK(moq_cmaf_parse_fragment((moq_bytes_t){ obj, n }, &frag)
              == MOQ_ERR_PROTO);
        CHECK(frag.sample_count == 0);   /* no required count leaked on PROTO */
    }

    /* -- 35a-iv. malformed-after-trun with a SUFFICIENT buffer: a
     *    structurally valid trun whose fragment then breaks moof->mdat
     *    ordering (a second mdat where a moof is required) returns PROTO and
     *    must not leave the parsed count in out. The required count is
     *    committed only after the whole fragment validates. */
    {
        static uint8_t obj[256]; size_t n = 0;
        n += build_moof_n_samples(obj + n, 1, 3, 0x02000000);
        n += build_mdat(obj + n, 0xAA);
        n += build_mdat(obj + n, 0xBB);   /* mdat where the next moof is expected */

        moq_cmaf_sample_t s[4];           /* cap >= the real count of 3 */
        moq_cmaf_fragment_info_t frag;
        moq_cmaf_fragment_info_init(&frag, s, 4);
        CHECK(moq_cmaf_parse_fragment((moq_bytes_t){ obj, n }, &frag)
              == MOQ_ERR_PROTO);
        CHECK(frag.sample_count == 0);
    }

    /* -- 35b. positive boundary: a well-formed 512-sample object (the static
     *    buffer maximum) still validates. */
    {
        static uint8_t obj[4096]; size_t n = 0;
        n += build_moof_n_samples(obj + n, 1, 512, 0x02000000); /* sync first */
        n += build_mdat(obj + n, 0xAA);
        moq_cmaf_object_report_t rep;
        CHECK(moq_cmaf_validate_object(NULL, (moq_bytes_t){ obj, n }, &rep)
              == MOQ_OK);
        CHECK(rep.valid == true);
        CHECK(rep.reason == MOQ_CMAF_OK);
        CHECK(rep.chunk_count == 1);
        CHECK(rep.starts_with_sync == true);   /* sample 0 flags 0x02000000: sync */
    }

    /* -- 36. parse_fragment: rejects malformed moof/moof/mdat ordering */
    {
        uint8_t obj[256]; size_t n = 0;
        n += build_moof(obj + n, 1, 0x02000000, 1, 0, 1);
        n += build_moof(obj + n, 1, 0x02000000, 1, 0, 1);
        n += build_mdat(obj + n, 0xAA);
        moq_cmaf_sample_t s[4];
        moq_cmaf_fragment_info_t frag;
        moq_cmaf_fragment_info_init(&frag, s, 4);
        /* normal media path (parse_fragment) must reject, not just validate */
        CHECK(moq_cmaf_parse_fragment((moq_bytes_t){ obj, n }, &frag)
              == MOQ_ERR_PROTO);
    }

    /* -- 37. CENC protected init (encv): positive parse, tenc v0 ------ */
    {
        const uint8_t avcc[] = { 0x01, 0x42, 0xe0, 0x1e };
        const uint8_t kid[16] = {
            0x10, 0x77, 0xef, 0xec, 0xc0, 0xb2, 0x4d, 0x02,
            0xac, 0xe3, 0x3c, 0x1e, 0x52, 0xe2, 0xfb, 0x4b };
        uint8_t buf[1024];
        size_t len = moq_test_build_cmaf_init_cenc(
            buf, 9, 90000, 1920, 1080, avcc, sizeof(avcc),
            "cenc", 1, 8, kid, 0, MOQ_TEST_CENC_OK);
        moq_cmaf_init_info_t info;
        moq_cmaf_init_info_init(&info);
        CHECK(moq_cmaf_parse_init_sized((moq_bytes_t){ buf, len }, &info, sizeof(info)) == MOQ_OK);
        /* Original codec recovered via frma -> first-class protected track. */
        CHECK(info.codec_kind == MOQ_CMAF_CODEC_AVC);
        CHECK(info.timescale == 90000);
        CHECK(info.width == 1920);
        CHECK(info.height == 1080);
        CHECK(info.track_id == 9);
        CHECK(info.codec_config.len == sizeof(avcc));
        CHECK(memcmp(info.codec_config.data, avcc, sizeof(avcc)) == 0);
        /* codec_config borrows from the input buffer. */
        CHECK(info.codec_config.data >= buf &&
              info.codec_config.data < buf + len);
        /* CENC protection params. */
        CHECK(info.has_cenc == true);
        CHECK(info.scheme.len == 4);
        CHECK(memcmp(info.scheme.data, "cenc", 4) == 0);
        CHECK(info.default_is_protected == 1);
        CHECK(info.default_per_sample_iv_size == 8);
        CHECK(info.default_kid.len == 16);
        CHECK(memcmp(info.default_kid.data, kid, 16) == 0);
        /* default_KID borrows from the input buffer. */
        CHECK(info.default_kid.data >= buf &&
              info.default_kid.data < buf + len);
    }

    /* -- 38. CENC protected init: tenc v1 (pattern byte) parses same -- */
    {
        const uint8_t avcc[] = { 0x01 };
        const uint8_t kid[16] = {
            0x00, 0x01, 0x02, 0x03, 0x04, 0x05, 0x06, 0x07,
            0x08, 0x09, 0x0a, 0x0b, 0x0c, 0x0d, 0x0e, 0x0f };
        uint8_t buf[1024];
        size_t len = moq_test_build_cmaf_init_cenc(
            buf, 1, 48000, 0, 0, avcc, sizeof(avcc),
            "cbcs", 1, 16, kid, 1 /*tenc v1*/, MOQ_TEST_CENC_OK);
        size_t tenc_body = 0;
        for (size_t i = 4; i + 28 <= len; i++) {
            if (memcmp(buf + i, "tenc", 4) == 0) {
                tenc_body = i + 4;
                break;
            }
        }
        CHECK(tenc_body != 0);
        if (tenc_body != 0) buf[tenc_body + 5] = 0x19;
        moq_cmaf_init_info_t info;
        moq_cmaf_init_info_init(&info);
        CHECK(moq_cmaf_parse_init_sized((moq_bytes_t){ buf, len }, &info, sizeof(info)) == MOQ_OK);
        CHECK(info.has_cenc == true);
        CHECK(memcmp(info.scheme.data, "cbcs", 4) == 0);
        CHECK(info.default_is_protected == 1);
        CHECK(info.default_per_sample_iv_size == 16);
        CHECK(memcmp(info.default_kid.data, kid, 16) == 0);
        CHECK(info.codec_kind == MOQ_CMAF_CODEC_AVC);
    }

    /* -- 39. CENC negatives: each missing/short box -> PROTO ---------- */
    {
        const uint8_t avcc[] = { 0x01 };
        const uint8_t kid[16] = { 0 };
        const uint32_t bad[] = {
            MOQ_TEST_CENC_OMIT_SINF,
            MOQ_TEST_CENC_OMIT_FRMA,
            MOQ_TEST_CENC_OMIT_SCHM,
            MOQ_TEST_CENC_OMIT_SCHI,
            MOQ_TEST_CENC_OMIT_TENC,
            MOQ_TEST_CENC_SHORT_TENC,
            MOQ_TEST_CENC_ONE_SHORT_TENC,
        };
        for (size_t i = 0; i < sizeof(bad) / sizeof(bad[0]); i++) {
            uint8_t buf[1024];
            size_t len = moq_test_build_cmaf_init_cenc(
                buf, 1, 90000, 64, 64, avcc, sizeof(avcc),
                "cenc", 1, 8, kid, 0, bad[i]);
            moq_cmaf_init_info_t info;
            moq_cmaf_init_info_init(&info);
            CHECK(moq_cmaf_parse_init_sized((moq_bytes_t){ buf, len }, &info, sizeof(info))
                  == MOQ_ERR_PROTO);
        }
    }

    /* -- 40. clear avc1 init still parses with has_cenc == false ------ */
    {
        uint8_t avcc[] = { 0x01, 0x64, 0x00, 0x1f };
        uint8_t buf[512];
        size_t len = build_avc_init(buf, sizeof(buf), 90000, 640, 480,
                                    avcc, sizeof(avcc));
        moq_cmaf_init_info_t info;
        moq_cmaf_init_info_init(&info);
        CHECK(moq_cmaf_parse_init_sized((moq_bytes_t){ buf, len }, &info, sizeof(info)) == MOQ_OK);
        CHECK(info.codec_kind == MOQ_CMAF_CODEC_AVC);
        CHECK(info.has_cenc == false);
        CHECK(info.scheme.len == 0);
        CHECK(info.default_kid.len == 0);
    }

    /* -- 41. CENC edge cases: schm/tenc bounds, frma codec resolution -- */
    {
        const uint8_t avcc[] = { 0x01, 0x64, 0x00, 0x1f };
        const uint8_t kid[16] = {
            0xa0, 0xa1, 0xa2, 0xa3, 0xa4, 0xa5, 0xa6, 0xa7,
            0xa8, 0xa9, 0xaa, 0xab, 0xac, 0xad, 0xae, 0xaf };
        uint8_t buf[1024];
        size_t len;
        moq_cmaf_init_info_t info;

        /* (a) short schm (body < 12, lacks scheme_version) -> PROTO. */
        len = moq_test_build_cmaf_init_cenc(buf, 1, 90000, 64, 64,
            avcc, sizeof(avcc), "cenc", 1, 8, kid, 0,
            MOQ_TEST_CENC_SHORT_SCHM);
        moq_cmaf_init_info_init(&info);
        CHECK(moq_cmaf_parse_init_sized((moq_bytes_t){ buf, len }, &info, sizeof(info))
              == MOQ_ERR_PROTO);

        /* (b) trailing tenc (body 28 > 24) -> OK, same fields extracted. */
        len = moq_test_build_cmaf_init_cenc(buf, 1, 90000, 64, 64,
            avcc, sizeof(avcc), "cenc", 1, 8, kid, 0,
            MOQ_TEST_CENC_TRAILING_TENC);
        moq_cmaf_init_info_init(&info);
        CHECK(moq_cmaf_parse_init_sized((moq_bytes_t){ buf, len }, &info, sizeof(info)) == MOQ_OK);
        CHECK(info.has_cenc == true);
        CHECK(info.default_is_protected == 1);
        CHECK(info.default_per_sample_iv_size == 8);
        CHECK(info.default_kid.len == 16);
        CHECK(memcmp(info.default_kid.data, kid, 16) == 0);
        CHECK(info.codec_kind == MOQ_CMAF_CODEC_AVC);

        /* (c) unknown frma ("zzzz") -> OK, protected, codec stays unknown. */
        len = moq_test_build_cmaf_init_cenc(buf, 1, 90000, 64, 64,
            avcc, sizeof(avcc), "cenc", 1, 8, kid, 0,
            MOQ_TEST_CENC_FRMA_UNKNOWN);
        moq_cmaf_init_info_init(&info);
        CHECK(moq_cmaf_parse_init_sized((moq_bytes_t){ buf, len }, &info, sizeof(info)) == MOQ_OK);
        CHECK(info.has_cenc == true);
        CHECK(info.codec_kind == MOQ_CMAF_CODEC_UNKNOWN);
        CHECK(info.codec_config.len == 0);

        /* (d) known frma ("avc1") but missing avcC config -> PROTO. */
        len = moq_test_build_cmaf_init_cenc(buf, 1, 90000, 64, 64,
            avcc, sizeof(avcc), "cenc", 1, 8, kid, 0,
            MOQ_TEST_CENC_OMIT_AVCC);
        moq_cmaf_init_info_init(&info);
        CHECK(moq_cmaf_parse_init_sized((moq_bytes_t){ buf, len }, &info, sizeof(info))
              == MOQ_ERR_PROTO);
    }

    /* -- 42. prft/emsg/styp ahead of a chunk's moof are skipped ------- *
     * ISO/IEC 23000-19 permits prft and emsg boxes in CMAF chunks ahead
     * of the moof (and a fragment may lead with styp); real publishers
     * emit them (ffmpeg -write_prft, moqtail's testsrc prefixes every
     * chunk with a prft). They are metadata, not chunk-ordering
     * violations -- skip them in parse_fragment and validate_object.
     * Unknown boxes (e.g. free) still reject. */
    {
        /* prft: fullbox, reference_track_ID + ntp (8) + media time (4). */
        uint8_t obj[256]; size_t n = 0;
        n += box_hdr(obj + n, 8 + 4 + 4 + 8 + 4, "prft");
        wr32(obj + n, 0); n += 4;              /* version + flags */
        wr32(obj + n, 1); n += 4;              /* reference_track_ID */
        wr32(obj + n, 0); n += 4;              /* ntp_timestamp hi */
        wr32(obj + n, 0); n += 4;              /* ntp_timestamp lo */
        wr32(obj + n, 0); n += 4;              /* media_time (v0) */
        size_t prefix = n;
        n += build_cmaf_chunk(obj + n, 1, 0x02000000, 1, 0, 0xAA);

        moq_cmaf_object_report_t rep;
        CHECK(moq_cmaf_validate_object(NULL, (moq_bytes_t){ obj, n }, &rep)
              == MOQ_OK);
        CHECK(rep.valid == true);
        CHECK(rep.chunk_count == 1);
        CHECK(rep.starts_with_sync == true);

        moq_cmaf_sample_t s[4];
        moq_cmaf_fragment_info_t frag;
        moq_cmaf_fragment_info_init(&frag, s, 4);
        CHECK(moq_cmaf_parse_fragment((moq_bytes_t){ obj, n }, &frag)
              == MOQ_OK);
        CHECK(frag.chunk_count == 1);
        CHECK(frag.track_id == 1);
        CHECK(frag.sample_count == 1);

        /* emsg between two chunks of a multi-chunk object also skips. */
        uint8_t multi[512]; size_t m = 0;
        m += build_cmaf_chunk(multi + m, 1, 0x02000000, 1, 0, 0xAA);
        m += box_hdr(multi + m, 12, "emsg");
        wr32(multi + m, 0x01000000); m += 4;   /* version 1, flags 0 */
        m += build_cmaf_chunk(multi + m, 1, 0x00000000, 1, 0, 0xBB);
        CHECK(moq_cmaf_validate_object(NULL, (moq_bytes_t){ multi, m }, &rep)
              == MOQ_OK);
        CHECK(rep.chunk_count == 2);
        moq_cmaf_fragment_info_init(&frag, s, 4);
        CHECK(moq_cmaf_parse_fragment((moq_bytes_t){ multi, m }, &frag)
              == MOQ_OK);
        CHECK(frag.chunk_count == 2);

        /* An unknown top-level box is still not a chunk: reject. */
        uint8_t bad[256]; size_t bn = 0;
        bn += box_hdr(bad + bn, 12, "free");
        wr32(bad + bn, 0); bn += 4;
        bn += build_cmaf_chunk(bad + bn, 1, 0x02000000, 1, 0, 0xAA);
        CHECK(moq_cmaf_validate_object(NULL, (moq_bytes_t){ bad, bn }, &rep)
              == MOQ_ERR_PROTO);
        CHECK(rep.reason == MOQ_CMAF_ERR_MALFORMED);
        moq_cmaf_fragment_info_init(&frag, s, 4);
        CHECK(moq_cmaf_parse_fragment((moq_bytes_t){ bad, bn }, &frag)
              == MOQ_ERR_PROTO);

        (void)prefix;
    }

    /* ============ trun first_sample_flags (0x000004) ================ */

    /* -- 1. genuine 0x000004: sample 0 overridden, later samples keep
     *        the tfhd default; classification flips to sync ----------- */
    {
        uint8_t payload[300]; memset(payload, 0xCD, sizeof(payload));
        uint8_t buf[512];
        size_t len = build_fsf_fragment(buf, sizeof(buf),
            0x01010000u, 0x02000000u, 0x204u, 0, 3, 100, 0,
            payload, sizeof(payload));
        moq_cmaf_sample_t out[8];
        moq_cmaf_fragment_info_t frag;
        moq_cmaf_fragment_info_init(&frag, out, 8);
        CHECK(moq_cmaf_parse_fragment((moq_bytes_t){ buf, len }, &frag)
              == MOQ_OK);
        CHECK(frag.sample_count == 3);
        CHECK(frag.samples[0].flags == 0x02000000u);
        CHECK(moq_cmaf_sap_from_sample_flags(frag.samples[0].flags)
              == MOQ_SAP_UNKNOWN);                    /* sync sample */
        CHECK(frag.samples[1].flags == 0x01010000u);
        CHECK(frag.samples[2].flags == 0x01010000u);
        CHECK(moq_cmaf_sap_from_sample_flags(frag.samples[1].flags)
              == MOQ_SAP_NONE);                       /* dependent P/B */
        CHECK(frag.default_sample_flags == 0x01010000u);
    }

    /* -- 2. per-sample flags (0x000400) behavior unchanged ---------- */
    {
        moq_cmaf_sample_t in[] = {
            { 0, 100, 0x02000000u, 0 },
            { 0, 100, 0x01010000u, 0 },
        };
        uint8_t payload[200]; memset(payload, 0xCE, sizeof(payload));
        uint8_t buf[512];
        size_t len = build_fragment(buf, sizeof(buf), 0,
            0x600, in, 2, payload, sizeof(payload));
        moq_cmaf_sample_t out[4];
        moq_cmaf_fragment_info_t frag;
        moq_cmaf_fragment_info_init(&frag, out, 4);
        CHECK(moq_cmaf_parse_fragment((moq_bytes_t){ buf, len }, &frag)
              == MOQ_OK);
        CHECK(frag.sample_count == 2);
        CHECK(frag.samples[0].flags == 0x02000000u);
        CHECK(frag.samples[1].flags == 0x01010000u);
    }

    /* -- 3. 0x000004 + 0x000400 together is PROTO. The fixture emits
     *        EVERY declared field (fsf word, per-sample sizes AND
     *        per-sample flags), so it is structurally COMPLETE and the
     *        flag conflict is the ONLY malformation -- relaxing just the
     *        mutual-exclusion check makes this parse return MOQ_OK. ---- */
    {
        uint8_t payload[100]; memset(payload, 0xCF, sizeof(payload));
        uint8_t buf[512];
        size_t len = build_fsf_fragment(buf, sizeof(buf),
            0x01010000u, 0x02000000u, 0x604u, 0, 1, 100, 0x01000000u,
            payload, sizeof(payload));
        moq_cmaf_sample_t out[4];
        moq_cmaf_fragment_info_t frag;
        moq_cmaf_fragment_info_init(&frag, out, 4);
        CHECK(moq_cmaf_parse_fragment((moq_bytes_t){ buf, len }, &frag)
              == MOQ_ERR_PROTO);
        CHECK(frag.sample_count == 0);        /* nothing committed */
        /* Same malformation with NO buffer must stay PROTO, never a
         * BUFFER downgrade. */
        moq_cmaf_fragment_info_init(&frag, NULL, 0);
        CHECK(moq_cmaf_parse_fragment((moq_bytes_t){ buf, len }, &frag)
              == MOQ_ERR_PROTO);
        CHECK(frag.sample_count == 0);
    }

    /* -- 4. truncated first_sample_flags is PROTO: the trun box ends
     *        IMMEDIATELY after sample_count with ONLY flag 0x004 set (no
     *        payload word, no per-sample fields), so the fsf r<4 bounds
     *        check is the SOLE failure. Two samples against a one-slot
     *        buffer makes the insufficient-buffer variant genuine, and
     *        poisoned caller storage must come back untouched. --------- */
    {
        uint8_t payload[100]; memset(payload, 0xD0, sizeof(payload));
        uint8_t buf[512];
        size_t len = build_fsf_fragment(buf, sizeof(buf),
            0x01010000u, 0, 0x004u, 1 /* omit fsf payload */, 2, 0, 0,
            payload, sizeof(payload));
        moq_cmaf_sample_t out[4];
        memset(out, 0xAA, sizeof(out));       /* poisoned caller storage */
        moq_cmaf_fragment_info_t frag;
        moq_cmaf_fragment_info_init(&frag, out, 4);
        CHECK(moq_cmaf_parse_fragment((moq_bytes_t){ buf, len }, &frag)
              == MOQ_ERR_PROTO);
        CHECK(frag.sample_count == 0);
        {   /* partial output must not leak into caller storage */
            const uint8_t *ob = (const uint8_t *)out;
            int untouched = 1;
            for (size_t bi = 0; bi < sizeof(out); bi++)
                if (ob[bi] != 0xAA) { untouched = 0; break; }
            CHECK(untouched == 1);
        }
        moq_cmaf_fragment_info_init(&frag, NULL, 0);
        CHECK(moq_cmaf_parse_fragment((moq_bytes_t){ buf, len }, &frag)
              == MOQ_ERR_PROTO);
        CHECK(frag.sample_count == 0);
        moq_cmaf_sample_t one[1];             /* cap 1 < count 2: genuinely
                                                 insufficient */
        memset(one, 0xAA, sizeof(one));
        moq_cmaf_fragment_info_init(&frag, one, 1);
        CHECK(moq_cmaf_parse_fragment((moq_bytes_t){ buf, len }, &frag)
              == MOQ_ERR_PROTO);
        CHECK(frag.sample_count == 0);
        {
            const uint8_t *ob = (const uint8_t *)one;
            int untouched = 1;
            for (size_t bi = 0; bi < sizeof(one); bi++)
                if (ob[bi] != 0xAA) { untouched = 0; break; }
            CHECK(untouched == 1);
        }
    }

    /* -- 5. valid 0x000004 through the two-pass BUFFER path --------- */
    {
        uint8_t payload[300]; memset(payload, 0xD1, sizeof(payload));
        uint8_t buf[512];
        size_t len = build_fsf_fragment(buf, sizeof(buf),
            0x01010000u, 0x02000000u, 0x204u, 0, 3, 100, 0,
            payload, sizeof(payload));
        moq_cmaf_fragment_info_t frag;
        moq_cmaf_fragment_info_init(&frag, NULL, 0);
        CHECK(moq_cmaf_parse_fragment((moq_bytes_t){ buf, len }, &frag)
              == MOQ_ERR_BUFFER);
        CHECK(frag.sample_count == 3);        /* the required count */
        moq_cmaf_sample_t out[3];
        moq_cmaf_fragment_info_init(&frag, out, 3);
        CHECK(moq_cmaf_parse_fragment((moq_bytes_t){ buf, len }, &frag)
              == MOQ_OK);
        CHECK(frag.samples[0].flags == 0x02000000u);
        CHECK(frag.samples[2].flags == 0x01010000u);
    }

    /* -- 6. validate_object: FFmpeg-shaped group-leading keyframe --- */
    {
        uint8_t payload[100]; memset(payload, 0xD2, sizeof(payload));
        uint8_t obj[512];
        size_t len = build_fsf_fragment(obj, sizeof(obj),
            0x01010000u, 0x02000000u, 0x204u, 0, 1,
            (uint32_t)sizeof(payload), 0,
            payload, sizeof(payload));
        moq_cmaf_object_report_t rep;
        CHECK(moq_cmaf_validate_object(NULL, (moq_bytes_t){ obj, len },
                                       &rep) == MOQ_OK);
        CHECK(rep.valid == true);
        CHECK(rep.starts_with_sync == true);  /* fsf drives it */
        CHECK(rep.sap_type == MOQ_SAP_UNKNOWN);
    }

    /* ============ sample entry and the sized record ================ */

    const size_t entry_end = offsetof(moq_cmaf_init_info_t, sample_entry) +
                             sizeof(uint32_t);
    const uint8_t avcc[] = { 0x01, 0x64, 0x00, 0x1f, 0xff };
    const uint8_t hvcc[] = { 0x01, 0x01, 0x60, 0x00, 0x00 };
    const uint8_t asc[] = { 0x11, 0x90 };
    uint8_t esds[64];
    const size_t esds_len = esds_body(esds, asc, sizeof(asc));

    /* -- 1. clear entries report their own type, codec config unchanged */
    {
        static const struct {
            const char *entry, *cfg_type;
            int kind;
            moq_cmaf_codec_kind_t codec;
        } rows[] = {
            { "avc1", "avcC", 1, MOQ_CMAF_CODEC_AVC },
            { "avc3", "avcC", 1, MOQ_CMAF_CODEC_AVC },
            { "hvc1", "hvcC", 1, MOQ_CMAF_CODEC_HEVC },
            { "hev1", "hvcC", 1, MOQ_CMAF_CODEC_HEVC },
            { "mp4a", "esds", 2, MOQ_CMAF_CODEC_AAC },
        };
        for (size_t i = 0; i < sizeof(rows) / sizeof(rows[0]); i++) {
            bool audio = rows[i].kind == 2;
            const uint8_t *cfg = audio ? esds :
                rows[i].codec == MOQ_CMAF_CODEC_HEVC ? hvcc : avcc;
            size_t cfg_len = audio ? esds_len : sizeof(avcc);
            uint8_t buf[512];
            size_t len = build_entry_init(buf, sizeof(buf), fourcc(rows[i].entry),
                rows[i].kind, rows[i].cfg_type, cfg, cfg_len, false, 0,
                FRMA_PRESENT);
            moq_cmaf_init_info_t info;
            CHECK(moq_cmaf_parse_init_sized((moq_bytes_t){ buf, len }, &info, sizeof(info)) == MOQ_OK);
            CHECK(info.struct_size == sizeof(info));
            CHECK(info.sample_entry == fourcc(rows[i].entry));
            CHECK(info.codec_kind == rows[i].codec);
            CHECK(info.track_id == 7 && info.timescale == 90000);
            CHECK(!info.has_cenc);
            if (audio) {
                CHECK(info.codec_config.len == sizeof(asc) &&
                      memcmp(info.codec_config.data, asc, sizeof(asc)) == 0);
                CHECK(info.samplerate == 48000 && info.channel_count == 2);
            } else {
                CHECK(info.codec_config.len == cfg_len &&
                      memcmp(info.codec_config.data, cfg, cfg_len) == 0);
                CHECK(info.width == 1280 && info.height == 720);
            }
        }
    }

    /* -- 2. an encrypted entry reports its frma original format ------- */
    {
        static const struct {
            const char *entry, *original, *cfg_type;
            int kind;
            moq_cmaf_codec_kind_t codec;
        } rows[] = {
            { "encv", "avc3", "avcC", 1, MOQ_CMAF_CODEC_AVC },
            { "encv", "hev1", "hvcC", 1, MOQ_CMAF_CODEC_HEVC },
            { "enca", "mp4a", "esds", 2, MOQ_CMAF_CODEC_AAC },
            { "encv", "zzzz", "avcC", 1, MOQ_CMAF_CODEC_UNKNOWN },
        };
        for (size_t i = 0; i < sizeof(rows) / sizeof(rows[0]); i++) {
            bool audio = rows[i].kind == 2;
            const uint8_t *cfg = audio ? esds :
                rows[i].codec == MOQ_CMAF_CODEC_HEVC ? hvcc : avcc;
            size_t cfg_len = audio ? esds_len : sizeof(avcc);
            uint8_t buf[512];
            size_t len = build_entry_init(buf, sizeof(buf), fourcc(rows[i].entry),
                rows[i].kind, rows[i].cfg_type, cfg, cfg_len, true,
                fourcc(rows[i].original), FRMA_PRESENT);
            moq_cmaf_init_info_t info;
            CHECK(moq_cmaf_parse_init_sized((moq_bytes_t){ buf, len }, &info, sizeof(info)) == MOQ_OK);
            CHECK(info.sample_entry == fourcc(rows[i].original));
            CHECK(info.sample_entry != fourcc(rows[i].entry));
            CHECK(info.codec_kind == rows[i].codec);
            CHECK(info.has_cenc && info.scheme.len == 4 &&
                  memcmp(info.scheme.data, "cbcs", 4) == 0);
            CHECK(info.default_is_protected == 1 && info.default_kid.len == 16);
        }
        /* The shared CENC builder's encv carries frma 'avc1'. */
        const uint8_t kid[16] = { 0 };
        uint8_t buf[1024];
        size_t len = moq_test_build_cmaf_init_cenc(buf, 1, 90000, 64, 64,
            avcc, sizeof(avcc), "cenc", 1, 8, kid, 0, MOQ_TEST_CENC_OK);
        moq_cmaf_init_info_t info;
        CHECK(moq_cmaf_parse_init_sized((moq_bytes_t){ buf, len }, &info, sizeof(info)) == MOQ_OK);
        CHECK(info.sample_entry == fourcc("avc1"));
    }

    /* -- 3. unknown and zero entries are reported exactly as read ----- */
    {
        static const uint32_t entries[] = { 0x7a7a7a7au /* zzzz */, 0u,
                                            0xffffffffu, 0x76703039u /* vp09 */ };
        for (size_t i = 0; i < sizeof(entries) / sizeof(entries[0]); i++) {
            uint8_t buf[512];
            size_t len = build_entry_init(buf, sizeof(buf), entries[i], 0,
                NULL, NULL, 0, false, 0, FRMA_PRESENT);
            moq_cmaf_init_info_t info;
            memset(&info, 0xEE, sizeof(info));
            CHECK(moq_cmaf_parse_init_sized((moq_bytes_t){ buf, len }, &info, sizeof(info)) == MOQ_OK);
            CHECK(info.struct_size >= entry_end);   /* reported, even zero */
            CHECK(info.sample_entry == entries[i]);
            CHECK(info.codec_kind == MOQ_CMAF_CODEC_UNKNOWN);
            CHECK(info.codec_config.len == 0 && !info.has_cenc);
        }
    }

    /* -- 4. a missing or short frma fails, leaving no partial record -- */
    {
        for (int mode = FRMA_OMITTED; mode <= FRMA_SHORT; mode++) {
            uint8_t buf[512];
            size_t len = build_entry_init(buf, sizeof(buf), fourcc("encv"), 1,
                "avcC", avcc, sizeof(avcc), true, fourcc("avc3"), mode);
            union {
                moq_cmaf_init_info_t rec;
                unsigned char raw[sizeof(moq_cmaf_init_info_t) + 16];
            } out;
            memset(out.raw, 0xEE, sizeof(out.raw));
            CHECK(moq_cmaf_parse_init_sized((moq_bytes_t){ buf, len }, &out.rec,
                      sizeof(out.rec)) == MOQ_ERR_PROTO);
            /* track_id, timescale and the dimensions were read before the
             * failure; none of them survives it. */
            CHECK(out.rec.struct_size == sizeof(out.rec));
            for (size_t b = sizeof(out.rec.struct_size); b < sizeof(out.rec); b++)
                CHECK(out.raw[b] == 0);
            for (size_t b = sizeof(out.rec); b < sizeof(out.raw); b++)
                CHECK(out.raw[b] == 0xEE);
        }
    }

    /* -- 5. sized parse: short, exact floor, partial tail, current and
     *        oversized records ------------------------------------------ */
    {
        uint8_t buf[512];
        size_t len = build_entry_init(buf, sizeof(buf), fourcc("avc3"), 1,
            "avcC", avcc, sizeof(avcc), false, 0, FRMA_PRESENT);
        const size_t full = sizeof(moq_cmaf_init_info_t);
        const size_t sizes[] = { 0, MOQ_CMAF_INIT_INFO_V0_SIZE - 1,
                                 MOQ_CMAF_INIT_INFO_V0_SIZE, entry_end - 1,
                                 entry_end, full, full + 16 };
        for (size_t k = 0; k < sizeof(sizes) / sizeof(sizes[0]); k++) {
            union {
                moq_cmaf_init_info_t rec;
                unsigned char raw[sizeof(moq_cmaf_init_info_t) + 32];
            } out;
            memset(out.raw, 0xEE, sizeof(out.raw));
            moq_result_t rc = moq_cmaf_parse_init_sized((moq_bytes_t){ buf, len },
                                                        &out.rec, sizes[k]);
            /* Whole extents only: a size that cuts sample_entry gets the v0
             * prefix, never part of the field. */
            size_t written = sizes[k] >= full ? full
                           : sizes[k] >= entry_end ? entry_end
                           : MOQ_CMAF_INIT_INFO_V0_SIZE;
            if (sizes[k] < MOQ_CMAF_INIT_INFO_V0_SIZE) {
                CHECK(rc == MOQ_ERR_INVAL);
                written = 0;
            } else {
                CHECK(rc == MOQ_OK);
                CHECK(out.rec.struct_size == written);
                CHECK(out.rec.codec_kind == MOQ_CMAF_CODEC_AVC &&
                      out.rec.track_id == 7 && out.rec.width == 1280);
                if (written >= entry_end)
                    CHECK(out.rec.sample_entry == fourcc("avc3"));
            }
            for (size_t b = written; b < sizeof(out.raw); b++)
                CHECK(out.raw[b] == 0xEE);
        }
        /* Arguments are refused before anything is written. */
        moq_cmaf_init_info_t info;
        memset(&info, 0xEE, sizeof(info));
        CHECK(moq_cmaf_parse_init_sized((moq_bytes_t){ NULL, len }, &info,
                                        sizeof(info)) == MOQ_ERR_INVAL);
        CHECK(info.struct_size == 0xEEEEEEEEu);
        CHECK(moq_cmaf_parse_init_sized((moq_bytes_t){ buf, len }, NULL,
                                        sizeof(info)) == MOQ_ERR_INVAL);
    }

    /* -- 6. sized initializer: never past the caller's size ----------- */
    {
        const size_t full = sizeof(moq_cmaf_init_info_t);
        const size_t sizes[] = { 0, sizeof(uint32_t) - 1, sizeof(uint32_t),
                                 MOQ_CMAF_INIT_INFO_V0_SIZE, full, full + 16 };
        for (size_t k = 0; k < sizeof(sizes) / sizeof(sizes[0]); k++) {
            union {
                moq_cmaf_init_info_t rec;
                unsigned char raw[sizeof(moq_cmaf_init_info_t) + 32];
            } out;
            memset(out.raw, 0xEE, sizeof(out.raw));
            moq_cmaf_init_info_init_sized(&out.rec, sizes[k]);
            size_t written = sizes[k] < sizeof(uint32_t) ? 0 :
                             sizes[k] < full ? sizes[k] : full;
            if (written)
                CHECK(out.rec.struct_size == written);
            for (size_t b = sizeof(uint32_t); b < written; b++)
                CHECK(out.raw[b] == 0);
            for (size_t b = written; b < sizeof(out.raw); b++)
                CHECK(out.raw[b] == 0xEE);
        }
    }

    test_header_facts();
    test_handler_and_edit_list();
    test_init_extents();
    test_zero_sample_trun();
    test_sample_data_in_mdat();
    test_every_chunk_parsed();
    test_mfhd_shape();
    test_composition_offset_versions();

    printf("%s: %d failures\n", failures ? "FAIL" : "PASS", failures);
    return failures ? 1 : 0;
}
