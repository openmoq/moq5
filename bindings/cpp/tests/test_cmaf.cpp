#include <moq/cmaf.hpp>
#include "test_support.hpp"

extern "C" {
#include "media_builders.h"
}

#include <cstring>

/* -- Synthetic box helpers (same logic as C tests) ------------------- */

static void wr32(uint8_t *p, uint32_t v)
{
    p[0] = (uint8_t)(v >> 24); p[1] = (uint8_t)(v >> 16);
    p[2] = (uint8_t)(v >> 8);  p[3] = (uint8_t)v;
}

static void wr16(uint8_t *p, uint16_t v)
{
    p[0] = (uint8_t)(v >> 8); p[1] = (uint8_t)v;
}

static size_t box_hdr(uint8_t *p, uint32_t size, const char *type)
{
    wr32(p, size);
    std::memcpy(p + 4, type, 4);
    return 8;
}

static size_t build_avc_init(uint8_t *buf, uint32_t timescale,
                              uint16_t w, uint16_t h,
                              const uint8_t *avcc, size_t avcc_len)
{
    size_t p = 0;
    p += box_hdr(buf + p, 20, "ftyp");
    std::memcpy(buf + p, "isom", 4); p += 4;
    wr32(buf + p, 0); p += 4;
    std::memcpy(buf + p, "isom", 4); p += 4;

    size_t avcc_box_sz = 8 + avcc_len;
    size_t avc1_sz = 8 + 78 + avcc_box_sz;
    size_t stsd_sz = 8 + 8 + avc1_sz;
    size_t stbl_sz = 8 + stsd_sz;
    size_t minf_sz = 8 + stbl_sz;
    size_t mdhd_sz = 8 + 4 + 12;
    size_t mdia_sz = 8 + mdhd_sz + minf_sz;
    size_t trak_sz = 8 + mdia_sz;
    size_t moov_sz = 8 + trak_sz;

    p += box_hdr(buf + p, (uint32_t)moov_sz, "moov");
    p += box_hdr(buf + p, (uint32_t)trak_sz, "trak");
    p += box_hdr(buf + p, (uint32_t)mdia_sz, "mdia");
    p += box_hdr(buf + p, (uint32_t)mdhd_sz, "mdhd");
    wr32(buf + p, 0); p += 4;
    wr32(buf + p, 0); p += 4;
    wr32(buf + p, 0); p += 4;
    wr32(buf + p, timescale); p += 4;
    p += box_hdr(buf + p, (uint32_t)minf_sz, "minf");
    p += box_hdr(buf + p, (uint32_t)stbl_sz, "stbl");
    p += box_hdr(buf + p, (uint32_t)stsd_sz, "stsd");
    wr32(buf + p, 0); p += 4;
    wr32(buf + p, 1); p += 4;
    p += box_hdr(buf + p, (uint32_t)avc1_sz, "avc1");
    std::memset(buf + p, 0, 78);
    wr16(buf + p + 24, w);
    wr16(buf + p + 26, h);
    p += 78;
    p += box_hdr(buf + p, (uint32_t)avcc_box_sz, "avcC");
    std::memcpy(buf + p, avcc, avcc_len);
    p += avcc_len;
    return p;
}

static size_t build_aac_init(uint8_t *buf, uint32_t timescale,
                              uint16_t samplerate, uint16_t channels,
                              const uint8_t *asc, size_t asc_len)
{
    size_t p = 0;
    p += box_hdr(buf + p, 20, "ftyp");
    std::memcpy(buf + p, "isom", 4); p += 4;
    wr32(buf + p, 0); p += 4;
    std::memcpy(buf + p, "isom", 4); p += 4;

    size_t dec_spec = 2 + asc_len;
    size_t dec_cfg = 2 + 13 + dec_spec;
    size_t es_desc = 2 + 3 + dec_cfg;
    size_t esds_body = 4 + es_desc;
    size_t esds_sz = 8 + esds_body;
    size_t mp4a_sz = 8 + 28 + esds_sz;
    size_t stsd_sz = 8 + 8 + mp4a_sz;
    size_t stbl_sz = 8 + stsd_sz;
    size_t minf_sz = 8 + stbl_sz;
    size_t mdhd_sz = 8 + 4 + 12;
    size_t mdia_sz = 8 + mdhd_sz + minf_sz;
    size_t trak_sz = 8 + mdia_sz;
    size_t moov_sz = 8 + trak_sz;

    p += box_hdr(buf + p, (uint32_t)moov_sz, "moov");
    p += box_hdr(buf + p, (uint32_t)trak_sz, "trak");
    p += box_hdr(buf + p, (uint32_t)mdia_sz, "mdia");
    p += box_hdr(buf + p, (uint32_t)mdhd_sz, "mdhd");
    wr32(buf + p, 0); p += 4;
    wr32(buf + p, 0); p += 4;
    wr32(buf + p, 0); p += 4;
    wr32(buf + p, timescale); p += 4;
    p += box_hdr(buf + p, (uint32_t)minf_sz, "minf");
    p += box_hdr(buf + p, (uint32_t)stbl_sz, "stbl");
    p += box_hdr(buf + p, (uint32_t)stsd_sz, "stsd");
    wr32(buf + p, 0); p += 4;
    wr32(buf + p, 1); p += 4;
    p += box_hdr(buf + p, (uint32_t)mp4a_sz, "mp4a");
    std::memset(buf + p, 0, 28);
    wr16(buf + p + 16, channels);  /* channelcount */
    wr16(buf + p + 24, samplerate);
    p += 28;
    p += box_hdr(buf + p, (uint32_t)esds_sz, "esds");
    wr32(buf + p, 0); p += 4;
    buf[p++] = 0x03; buf[p++] = (uint8_t)(es_desc - 2);
    wr16(buf + p, 0); p += 2;
    buf[p++] = 0;
    buf[p++] = 0x04; buf[p++] = (uint8_t)(dec_cfg - 2);
    buf[p++] = 0x40; buf[p++] = 0x15;
    std::memset(buf + p, 0, 11); p += 11;
    buf[p++] = 0x05; buf[p++] = (uint8_t)asc_len;
    std::memcpy(buf + p, asc, asc_len);
    p += asc_len;
    return p;
}

/* ftyp + moov(trak(tkhd mdia(mdhd minf(stbl(stsd(<entry>)))))) with one
 * sample entry of type `entry` and a zeroed `fixed`-byte body, an optional
 * avcC box and, when `original` is nonzero, sinf(frma schm schi(tenc))
 * whose frma names it. Returns bytes written. */
static size_t build_entry_init(uint8_t *buf, uint32_t entry, size_t fixed,
                               const uint8_t *avcc, size_t avcc_len,
                               uint32_t original)
{
    size_t cfg_box = avcc ? 8 + avcc_len : 0;
    size_t sinf_box = original ? 8 + 12 + 20 + 8 + 32 : 0;
    size_t entry_box = 8 + fixed + cfg_box + sinf_box;
    size_t stsd_box = 8 + 8 + entry_box;
    size_t stbl_box = 8 + stsd_box;
    size_t minf_box = 8 + stbl_box;
    size_t mdhd_box = 8 + 4 + 12;
    size_t mdia_box = 8 + mdhd_box + minf_box;
    size_t tkhd_box = 8 + 4 + 12;
    size_t trak_box = 8 + tkhd_box + mdia_box;
    size_t moov_box = 8 + trak_box;

    size_t p = 0;
    p += box_hdr(buf + p, 20, "ftyp");
    std::memcpy(buf + p, "isom", 4); p += 4;
    wr32(buf + p, 0); p += 4;
    std::memcpy(buf + p, "isom", 4); p += 4;
    p += box_hdr(buf + p, (uint32_t)moov_box, "moov");
    p += box_hdr(buf + p, (uint32_t)trak_box, "trak");
    p += box_hdr(buf + p, (uint32_t)tkhd_box, "tkhd");
    wr32(buf + p, 0); p += 4;
    wr32(buf + p, 0); p += 4;
    wr32(buf + p, 0); p += 4;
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
    std::memset(buf + p, 0, fixed); p += fixed;
    if (avcc) {
        p += box_hdr(buf + p, (uint32_t)cfg_box, "avcC");
        std::memcpy(buf + p, avcc, avcc_len); p += avcc_len;
    }
    if (original) {
        p += box_hdr(buf + p, (uint32_t)sinf_box, "sinf");
        p += box_hdr(buf + p, 12, "frma");
        wr32(buf + p, original); p += 4;
        p += box_hdr(buf + p, 20, "schm");
        wr32(buf + p, 0); p += 4;
        std::memcpy(buf + p, "cbcs", 4); p += 4;
        wr32(buf + p, 0x00010000); p += 4;
        p += box_hdr(buf + p, 8 + 32, "schi");
        p += box_hdr(buf + p, 32, "tenc");
        std::memset(buf + p, 0, 24);
        buf[p + 6] = 1;                       /* default_isProtected */
        for (int i = 0; i < 16; i++) buf[p + 8 + i] = (uint8_t)(0x30 + i);
        p += 24;
    }
    return p;
}

static size_t build_fragment(uint8_t *buf, size_t cap, uint64_t base_time,
                              uint32_t trun_flags,
                              const moq::cmaf::sample *samples,
                              size_t sample_count,
                              const uint8_t *mdat_payload, size_t mdat_len)
{
    size_t per = 0;
    if (trun_flags & 0x100) per += 4;
    if (trun_flags & 0x200) per += 4;
    if (trun_flags & 0x400) per += 4;
    if (trun_flags & 0x800) per += 4;
    size_t trun_sz = 8 + 8 + sample_count * per;
    size_t tfdt_sz = 8 + 4 + 8;
    size_t tfhd_sz = 8 + 8;
    size_t traf_sz = 8 + tfhd_sz + tfdt_sz + trun_sz;
    size_t moof_sz = 8 + traf_sz;

    if (moof_sz > cap || cap - moof_sz < 8 ||
        mdat_len > cap - moof_sz - 8)
        return 0;

    size_t p = 0;
    p += box_hdr(buf + p, (uint32_t)moof_sz, "moof");
    p += box_hdr(buf + p, (uint32_t)traf_sz, "traf");
    p += box_hdr(buf + p, (uint32_t)tfhd_sz, "tfhd");
    wr32(buf + p, 0); p += 4;
    wr32(buf + p, 1); p += 4;
    p += box_hdr(buf + p, (uint32_t)tfdt_sz, "tfdt");
    wr32(buf + p, 0x01000000); p += 4;
    wr32(buf + p, (uint32_t)(base_time >> 32)); p += 4;
    wr32(buf + p, (uint32_t)base_time); p += 4;
    p += box_hdr(buf + p, (uint32_t)trun_sz, "trun");
    wr32(buf + p, trun_flags); p += 4;
    wr32(buf + p, (uint32_t)sample_count); p += 4;
    for (size_t i = 0; i < sample_count; i++) {
        if (trun_flags & 0x100) { wr32(buf + p, samples[i].duration); p += 4; }
        if (trun_flags & 0x200) { wr32(buf + p, samples[i].size); p += 4; }
        if (trun_flags & 0x400) { wr32(buf + p, samples[i].flags); p += 4; }
        if (trun_flags & 0x800) { wr32(buf + p, (uint32_t)samples[i].composition_offset); p += 4; }
    }
    p += box_hdr(buf + p, (uint32_t)(8 + mdat_len), "mdat");
    std::memcpy(buf + p, mdat_payload, mdat_len);
    p += mdat_len;
    return p;
}

/* ================================================================== */

int main()
{
    int failures = 0;

    // Fixture capacity refusal must remain active in release builds.
    {
        const moq::cmaf::sample samples[] = {{1000, 2, 0, 0}};
        const uint8_t payload[] = {0xCA, 0xFE};
        uint8_t expected[256] = {};
        constexpr size_t required = 86;
        MOQ_CHECK(build_fragment(expected, sizeof(expected), 90000, 0x300,
            samples, 1, payload, sizeof(payload)) == required);
        uint8_t buf[256], untouched[256];
        std::memset(untouched, 0xA5, sizeof(untouched));
        for (size_t cap = 0; cap < required; ++cap) {
            std::memcpy(buf, untouched, sizeof(buf));
            MOQ_CHECK(build_fragment(buf, cap, 90000, 0x300, samples, 1,
                payload, sizeof(payload)) == 0);
            MOQ_CHECK(std::memcmp(buf, untouched, sizeof(buf)) == 0);
        }
        std::memcpy(buf, untouched, sizeof(buf));
        MOQ_CHECK(build_fragment(buf, required, 90000, 0x300, samples, 1,
            payload, sizeof(payload)) == required);
        MOQ_CHECK(std::memcmp(buf, expected, required) == 0);
        MOQ_CHECK(std::memcmp(buf + required, untouched + required,
            sizeof(buf) - required) == 0);
    }

    // Parse AVC init
    {
        uint8_t avcc[] = {0x01, 0x64, 0x00, 0x1E, 0xFF};
        uint8_t buf[512];
        size_t len = build_avc_init(buf, 90000, 1920, 1080, avcc, sizeof(avcc));

        auto r = moq::cmaf::parse_init(moq::bytes_view(buf, len));
        MOQ_CHECK(r.ok());
        MOQ_CHECK(r->codec == moq::cmaf::codec_kind::avc);
        MOQ_CHECK(r->timescale == 90000);
        MOQ_CHECK(r->width == 1920);
        MOQ_CHECK(r->height == 1080);
        MOQ_CHECK(r->codec_config.size() == sizeof(avcc));
        MOQ_CHECK(std::memcmp(r->codec_config.data(), avcc, sizeof(avcc)) == 0);
        // Borrowed: pointer into input
        MOQ_CHECK(r->codec_config.data() >= buf);
        MOQ_CHECK(r->codec_config.data() < buf + len);
        MOQ_CHECK(r->sample_entry == std::optional<uint32_t>(0x61766331u));  // 'avc1'
    }

    // Parse AAC init
    {
        uint8_t asc[] = {0x11, 0x90};
        uint8_t buf[512];
        size_t len = build_aac_init(buf, 48000, 48000, 2, asc, sizeof(asc));

        auto r = moq::cmaf::parse_init(moq::bytes_view(buf, len));
        MOQ_CHECK(r.ok());
        MOQ_CHECK(r->codec == moq::cmaf::codec_kind::aac);
        MOQ_CHECK(r->timescale == 48000);
        MOQ_CHECK(r->samplerate == 48000);
        MOQ_CHECK(r->channel_count == 2);
        MOQ_CHECK(r->codec_config.size() == sizeof(asc));
        MOQ_CHECK(r->sample_entry == std::optional<uint32_t>(0x6d703461u));  // 'mp4a'
    }

    // An encrypted entry reports its frma original format, never encv
    {
        uint8_t avcc[] = {0x01, 0x64, 0x00, 0x1F, 0xFF};
        uint8_t buf[512];
        size_t len = build_entry_init(buf, 0x656e6376u /* encv */, 78,
                                      avcc, sizeof(avcc), 0x61766333u /* avc3 */);

        auto r = moq::cmaf::parse_init(moq::bytes_view(buf, len));
        MOQ_CHECK(r.ok());
        MOQ_CHECK(r->codec == moq::cmaf::codec_kind::avc);
        MOQ_CHECK(r->sample_entry == std::optional<uint32_t>(0x61766333u));
        MOQ_CHECK(r->codec_config.size() == sizeof(avcc));
    }

    // Unknown and zero entries are reported exactly as read: zero is a value
    {
        const uint32_t entries[] = {0x7a7a7a7au /* zzzz */, 0u, 0xffffffffu};
        for (uint32_t entry : entries) {
            uint8_t buf[512];
            size_t len = build_entry_init(buf, entry, 16, nullptr, 0, 0);

            auto r = moq::cmaf::parse_init(moq::bytes_view(buf, len));
            MOQ_CHECK(r.ok());
            MOQ_CHECK(r->codec == moq::cmaf::codec_kind::unknown);
            MOQ_CHECK(r->sample_entry.has_value());
            MOQ_CHECK(r->sample_entry == std::optional<uint32_t>(entry));
            MOQ_CHECK(r->codec_config.empty());
        }
    }

    // Parse fragment with 1 sample
    {
        moq::cmaf::sample in[] = {{1000, 2, 0, 0}};
        uint8_t payload[] = {0xCA, 0xFE};
        uint8_t buf[256];
        size_t len = build_fragment(buf, sizeof(buf), 90000, 0x300, in, 1,
                                     payload, sizeof(payload));

        moq::cmaf::sample out[8];
        auto r = moq::cmaf::parse_fragment(
            moq::bytes_view(buf, len), std::span(out));
        MOQ_CHECK(r.ok());
        MOQ_CHECK(r->base_decode_time.has_value());
        MOQ_CHECK(*r->base_decode_time == 90000);
        MOQ_CHECK(r->samples.size() == 1);
        MOQ_CHECK(r->samples[0].duration == 1000);
        MOQ_CHECK(r->samples[0].size == 2);
        MOQ_CHECK(r->mdat.size() == sizeof(payload));
        MOQ_CHECK(std::memcmp(r->mdat.data(), payload, sizeof(payload)) == 0);
        // mdat borrowed from input
        MOQ_CHECK(r->mdat.data() >= buf);
        MOQ_CHECK(r->mdat.data() < buf + len);
    }

    // Parse fragment with caller span (3 samples)
    {
        moq::cmaf::sample in[] = {
            {1000, 100, 0x02000000, 50},
            {1000, 200, 0, -25},
            {1000, 150, 0, 0},
        };
        uint8_t payload[450];
        std::memset(payload, 0xAB, sizeof(payload));
        uint8_t buf[640];   /* moof(116) + mdat(8) + payload(450) = 574 */
        size_t len = build_fragment(buf, sizeof(buf), 0, 0x01000F00, in, 3,
                                     payload, sizeof(payload)); /* v1: signed */

        moq::cmaf::sample out[8];
        auto r = moq::cmaf::parse_fragment(
            moq::bytes_view(buf, len), std::span(out));
        MOQ_CHECK(r.ok());
        MOQ_CHECK(r->samples.size() == 3);
        MOQ_CHECK(r->samples[0].flags == 0x02000000);
        MOQ_CHECK(r->samples[0].composition_offset == 50);
        MOQ_CHECK(r->samples[1].composition_offset == -25);
    }

    // ERR_BUFFER when span too small, with required_count
    {
        moq::cmaf::sample in[] = {{100, 10, 0, 0}, {100, 10, 0, 0}, {100, 10, 0, 0}};
        uint8_t payload[30] = {0};
        uint8_t buf[256];
        size_t len = build_fragment(buf, sizeof(buf), 0, 0x300, in, 3,
                                     payload, sizeof(payload));

        moq::cmaf::sample out[2]; // too small
        size_t needed = 0;
        auto r = moq::cmaf::parse_fragment(
            moq::bytes_view(buf, len), std::span(out), &needed);
        MOQ_CHECK(!r.ok());
        MOQ_CHECK(r.error().code() == moq::errc::buffer);
        MOQ_CHECK(needed == 3);
    }

    // ERR_BUFFER without required_count pointer
    {
        moq::cmaf::sample in[] = {{100, 10, 0, 0}, {100, 10, 0, 0}};
        uint8_t payload[20] = {0};
        uint8_t buf[256];
        size_t len = build_fragment(buf, sizeof(buf), 0, 0x300, in, 2,
                                     payload, sizeof(payload));

        moq::cmaf::sample out[1];
        auto r = moq::cmaf::parse_fragment(
            moq::bytes_view(buf, len), std::span(out));
        MOQ_CHECK(!r.ok());
        MOQ_CHECK(r.error().code() == moq::errc::buffer);
    }

    // Malformed input returns error
    {
        uint8_t bad[] = {0x00, 0x00, 0x00, 0x04, 'm', 'o', 'o', 'v'};
        auto r = moq::cmaf::parse_init(moq::bytes_view(bad, sizeof(bad)));
        MOQ_CHECK(!r.ok());
        MOQ_CHECK(r.error().code() == moq::errc::protocol);
    }

    // codec_config borrowed from input
    {
        uint8_t avcc[] = {0xAA, 0xBB, 0xCC};
        uint8_t buf[512];
        size_t len = build_avc_init(buf, 30000, 640, 480, avcc, sizeof(avcc));

        auto r = moq::cmaf::parse_init(moq::bytes_view(buf, len));
        MOQ_CHECK(r.ok());
        MOQ_CHECK(r->codec_config.data() >= buf);
        MOQ_CHECK(r->codec_config.data() + r->codec_config.size() <= buf + len);
    }

    // The header facts: trak count, trex defaults, a version-1 tenc's pattern
    // and the constant IV, the constant IV borrowed from the input.
    {
        static const uint8_t kid[16] = {1, 2, 3, 4, 5, 6, 7, 8,
                                        9, 10, 11, 12, 13, 14, 15, 16};
        static const uint8_t avcc[] = {0x01, 0x64, 0x00, 0x1E, 0xFF};
        static const uint8_t civ[16] = {0xC0, 0xC1, 0xC2, 0xC3, 0xC4, 0xC5, 0xC6, 0xC7,
                                        0xC8, 0xC9, 0xCA, 0xCB, 0xCC, 0xCD, 0xCE, 0xCF};
        moq_test_cenc_init_opts_t o{};
        o.pattern = 0x19;
        o.constant_iv_size = 16;
        o.constant_iv = civ;
        o.constant_iv_len = sizeof(civ);
        o.with_trex = true;
        o.trex[0] = 1;
        o.trex[1] = 3000;
        o.trex[2] = 0;
        o.trex[3] = 0x01010000u;
        uint8_t buf[1024];
        size_t len = moq_test_build_cmaf_init_cenc_ex(buf, 1, 90000, 64, 64, avcc,
            sizeof(avcc), "cbcs", 1, 0, kid, 1, MOQ_TEST_CENC_OK, &o);
        auto r = moq::cmaf::parse_init(moq::bytes_view(buf, len));
        MOQ_CHECK(r.ok());
        if (r.ok()) {
            MOQ_CHECK(r->trak_count == std::optional<uint32_t>(1));
            MOQ_CHECK(r->trex.has_value());
            if (r->trex) {
                MOQ_CHECK(r->trex->sample_description_index == 1);
                MOQ_CHECK(r->trex->sample_duration == 3000);
                MOQ_CHECK(r->trex->sample_size == 0);
                MOQ_CHECK(r->trex->sample_flags == 0x01010000u);
            }
            MOQ_CHECK(r->pattern.has_value());
            if (r->pattern)
                MOQ_CHECK(r->pattern->crypt_byte_block == 1 && r->pattern->skip_byte_block == 9);
            MOQ_CHECK(r->constant_iv.has_value());
            if (r->constant_iv) {
                MOQ_CHECK(r->constant_iv->size() == sizeof(civ));
                MOQ_CHECK(r->constant_iv->data() >= buf &&
                          r->constant_iv->data() + r->constant_iv->size() <= buf + len);
                MOQ_CHECK(std::memcmp(r->constant_iv->data(), civ, sizeof(civ)) == 0);
            }
        }

        // A version-0 tenc with a per-sample IV has no pattern and no constant IV.
        o.with_trex = false;
        len = moq_test_build_cmaf_init_cenc_ex(buf, 1, 90000, 64, 64, avcc,
            sizeof(avcc), "cenc", 1, 8, kid, 0, MOQ_TEST_CENC_OK, &o);
        auto v0 = moq::cmaf::parse_init(moq::bytes_view(buf, len));
        MOQ_CHECK(v0.ok());
        if (v0.ok()) {
            MOQ_CHECK(v0->trak_count == std::optional<uint32_t>(1));
            MOQ_CHECK(!v0->trex && !v0->pattern && !v0->constant_iv);
        }

        // A clear header without mvex: the block is reported, the values absent.
        uint8_t clear[512];
        size_t clen = build_avc_init(clear, 30000, 640, 480, avcc, sizeof(avcc));
        auto c = moq::cmaf::parse_init(moq::bytes_view(clear, clen));
        MOQ_CHECK(c.ok());
        if (c.ok()) {
            MOQ_CHECK(c->trak_count == std::optional<uint32_t>(1));
            MOQ_CHECK(!c->trex && !c->pattern && !c->constant_iv);
        }

        // The block is read only when the stamp covers all of it: a record an
        // older library stamped through _reserved_sample_entry reports
        // sample_entry and nothing of the block.
        len = moq_test_build_cmaf_init_cenc_ex(buf, 1, 90000, 64, 64, avcc,
            sizeof(avcc), "cbcs", 1, 0, kid, 1, MOQ_TEST_CENC_OK, &o);
        moq_cmaf_init_info_t ci;
        moq_cmaf_init_info_init(&ci);
        MOQ_CHECK(moq_cmaf_parse_init_sized(moq::bytes_view(buf, len).raw(), &ci,
                                            sizeof(ci)) == MOQ_OK);
        MOQ_CHECK(ci.has_trex == false && ci.tenc_version == 1 &&
                  ci.default_constant_iv.len == 16);
        ci.has_trex = true;
        ci.struct_size = MOQ_CMAF_INIT_INFO_SIZE_THROUGH_RESERVED;
        auto old = moq::cmaf::detail::init_info_from(ci);
        MOQ_CHECK(old.sample_entry.has_value());
        MOQ_CHECK(!old.trak_count && !old.trex && !old.pattern && !old.constant_iv);
        ci.struct_size = MOQ_CMAF_INIT_INFO_SIZE_THROUGH_CONSTANT_IV;
        auto covered = moq::cmaf::detail::init_info_from(ci);
        MOQ_CHECK(covered.trak_count && covered.trex && covered.pattern && covered.constant_iv);
        // The edit-list block is its own extent: absent below it, reported
        // (zero here: this header has neither box) once covered.
        MOQ_CHECK(!covered.handler_type && !covered.has_edit_list);
        ci.handler_type = 0x76696465u;   // 'vide'
        ci.has_edit_list = true;
        ci.struct_size = MOQ_CMAF_INIT_INFO_SIZE_THROUGH_EDIT_LIST;
        auto facts = moq::cmaf::detail::init_info_from(ci);
        MOQ_CHECK(facts.handler_type == std::optional<uint32_t>(0x76696465u));
        MOQ_CHECK(facts.has_edit_list == std::optional<bool>(true));
        auto parsed = moq::cmaf::parse_init(moq::bytes_view(buf, len));
        MOQ_CHECK(parsed && parsed->handler_type == std::optional<uint32_t>(0u) &&
                  parsed->has_edit_list == std::optional<bool>(false));
    }

    std::printf("%s: %d failures\n", failures ? "FAIL" : "PASS", failures);
    return failures ? 1 : 0;
}
