/*
 * The ABI of <moq/locmaf.h>: layout pins (locmaf_layout_pins.h), and the
 * extent rules of every record and cfg at the public boundary: below the v0
 * extent the call refuses with MOQ_ERR_INVAL before reading or writing any
 * field; at an extent it works; a larger caller record is accepted and its
 * tail is neither read nor written. The track record has two extents: one
 * that stops before the facts block is a version 0.3 track.
 */
#include "locmaf_fixtures.h"
#include "media_builders.h"
#include "locmaf_layout_pins.h"

#define POISON 0xA5

typedef union {
    unsigned char raw[1024];
    uint64_t      align;
} lm_canvas_t;

static bool all_poison(const unsigned char *p, size_t n)
{
    for (size_t i = 0; i < n; i++)
        if (p[i] != POISON) return false;
    return true;
}

static void test_init_sized(void)
{
    /* track */
    {
        lm_canvas_t c;
        memset(c.raw, POISON, sizeof(c.raw));
        moq_locmaf_track_init_sized((moq_locmaf_track_t *)c.raw, MOQ_LOCMAF_TRACK_V0_SIZE - 1);
        CHECK(all_poison(c.raw, sizeof(c.raw)));
        moq_locmaf_track_init_sized((moq_locmaf_track_t *)c.raw, MOQ_LOCMAF_TRACK_V0_SIZE + 64);
        moq_locmaf_track_t t;
        memcpy(&t, c.raw, sizeof(t));
        CHECK_EQ(t.struct_size, sizeof(moq_locmaf_track_t));
        CHECK_EQ(t.struct_size, MOQ_LOCMAF_TRACK_SIZE_THROUGH_FACTS);
        CHECK(t.track_id == 0 && !t.is_protected && t._reserved[0] == 0);
        CHECK(t.packaging_version == MOQ_LOCMAF_VERSION_UNSET && t.handler_type == 0 &&
              !t.has_edit_list);
        CHECK(all_poison(c.raw + sizeof(t), 64));
        moq_locmaf_track_init_sized(NULL, sizeof(t));

        /* A caller sized for the v0 record: that extent stamped and
         * cleared, the facts block's bytes untouched. */
        memset(c.raw, POISON, sizeof(c.raw));
        moq_locmaf_track_init_sized((moq_locmaf_track_t *)c.raw, MOQ_LOCMAF_TRACK_V0_SIZE);
        memcpy(&t, c.raw, sizeof(t));
        CHECK_EQ(t.struct_size, MOQ_LOCMAF_TRACK_V0_SIZE);
        CHECK(t.track_id == 0 && t._reserved[1] == 0);
        CHECK(all_poison(c.raw + MOQ_LOCMAF_TRACK_V0_SIZE, 64));
        /* One byte short of the facts block is still the v0 extent. */
        memset(c.raw, POISON, sizeof(c.raw));
        moq_locmaf_track_init_sized((moq_locmaf_track_t *)c.raw,
                                    MOQ_LOCMAF_TRACK_SIZE_THROUGH_FACTS - 1);
        memcpy(&t, c.raw, sizeof(t));
        CHECK_EQ(t.struct_size, MOQ_LOCMAF_TRACK_V0_SIZE);
        CHECK(all_poison(c.raw + MOQ_LOCMAF_TRACK_V0_SIZE, 64));
    }
    /* decoder and encoder cfgs: limits zero select the defaults */
    {
        lm_canvas_t c;
        memset(c.raw, POISON, sizeof(c.raw));
        moq_locmaf_decoder_cfg_init_sized((moq_locmaf_decoder_cfg_t *)c.raw,
                                          MOQ_LOCMAF_DECODER_CFG_V0_SIZE - 1);
        CHECK(all_poison(c.raw, sizeof(c.raw)));
        moq_locmaf_decoder_cfg_init_sized((moq_locmaf_decoder_cfg_t *)c.raw,
                                          MOQ_LOCMAF_DECODER_CFG_V0_SIZE + 64);
        moq_locmaf_decoder_cfg_t cfg;
        memcpy(&cfg, c.raw, sizeof(cfg));
        CHECK_EQ(cfg.struct_size, sizeof(cfg));
        CHECK(cfg.max_samples == 0 && cfg.track == NULL && cfg.storage == NULL &&
              cfg.storage_size == 0);
        CHECK(all_poison(c.raw + sizeof(cfg), 64));

        memset(c.raw, POISON, sizeof(c.raw));
        moq_locmaf_encoder_cfg_init_sized((moq_locmaf_encoder_cfg_t *)c.raw,
                                          MOQ_LOCMAF_ENCODER_CFG_V0_SIZE - 1);
        CHECK(all_poison(c.raw, sizeof(c.raw)));
        moq_locmaf_encoder_cfg_init_sized((moq_locmaf_encoder_cfg_t *)c.raw,
                                          MOQ_LOCMAF_ENCODER_CFG_V0_SIZE + 64);
        moq_locmaf_encoder_cfg_t ecfg;
        memcpy(&ecfg, c.raw, sizeof(ecfg));
        CHECK_EQ(ecfg.struct_size, sizeof(ecfg));
        CHECK(all_poison(c.raw + sizeof(ecfg), 64));
        moq_locmaf_decoder_cfg_init_sized(NULL, sizeof(cfg));
        moq_locmaf_encoder_cfg_init_sized(NULL, sizeof(ecfg));
    }
}

/* A cfg record in a canvas: struct_size as given, the tail poisoned. */
static void put_decoder_cfg(lm_canvas_t *c, uint32_t struct_size,
                            const moq_locmaf_track_t *track, void *storage,
                            size_t storage_size)
{
    memset(c->raw, POISON, sizeof(c->raw));
    moq_locmaf_decoder_cfg_t cfg;
    moq_locmaf_decoder_cfg_init(&cfg);
    cfg.struct_size = struct_size;
    cfg.track = track;
    cfg.storage = storage;
    cfg.storage_size = storage_size;
    size_t n = struct_size < sizeof(cfg) ? struct_size : sizeof(cfg);
    memcpy(c->raw, &cfg, n);
}

static void put_encoder_cfg(lm_canvas_t *c, uint32_t struct_size,
                            const moq_locmaf_track_t *track, void *storage,
                            size_t storage_size)
{
    memset(c->raw, POISON, sizeof(c->raw));
    moq_locmaf_encoder_cfg_t cfg;
    moq_locmaf_encoder_cfg_init(&cfg);
    cfg.struct_size = struct_size;
    cfg.track = track;
    cfg.storage = storage;
    cfg.storage_size = storage_size;
    size_t n = struct_size < sizeof(cfg) ? struct_size : sizeof(cfg);
    memcpy(c->raw, &cfg, n);
}

static void test_decoder_extents(void)
{
    moq_locmaf_track_t track = lm_track_a();
    lm_canvas_t c;
    size_t need = 0;

    /* storage_size: below the cfg extent refused, at it and above it OK */
    put_decoder_cfg(&c, MOQ_LOCMAF_DECODER_CFG_V0_SIZE - 1, &track, NULL, 0);
    CHECK_RC(moq_locmaf_decoder_storage_size((const moq_locmaf_decoder_cfg_t *)c.raw,
                                             &need), MOQ_ERR_INVAL);
    put_decoder_cfg(&c, MOQ_LOCMAF_DECODER_CFG_V0_SIZE + 64, &track, NULL, 0);
    CHECK_RC(moq_locmaf_decoder_storage_size((const moq_locmaf_decoder_cfg_t *)c.raw,
                                             &need), MOQ_OK);
    CHECK(need > 0);
    size_t need0 = need;
    put_decoder_cfg(&c, MOQ_LOCMAF_DECODER_CFG_V0_SIZE, &track, NULL, 0);
    CHECK_RC(moq_locmaf_decoder_storage_size((const moq_locmaf_decoder_cfg_t *)c.raw,
                                             &need), MOQ_OK);
    CHECK_EQ(need, need0);
    CHECK_RC(moq_locmaf_decoder_storage_size(NULL, &need), MOQ_ERR_INVAL);
    CHECK_RC(moq_locmaf_decoder_storage_size((const moq_locmaf_decoder_cfg_t *)c.raw, NULL),
             MOQ_ERR_INVAL);
    /* a limit above its ceiling */
    {
        moq_locmaf_decoder_cfg_t cfg;
        moq_locmaf_decoder_cfg_init(&cfg);
        cfg.max_samples = 65537;
        CHECK_RC(moq_locmaf_decoder_storage_size(&cfg, &need), MOQ_ERR_INVAL);
        cfg.max_samples = 65536;
        cfg.max_subsamples = 1048577;
        CHECK_RC(moq_locmaf_decoder_storage_size(&cfg, &need), MOQ_ERR_INVAL);
        cfg.max_subsamples = 1048576;
        cfg.max_gen_boxes = 257;
        CHECK_RC(moq_locmaf_decoder_storage_size(&cfg, &need), MOQ_ERR_INVAL);
        cfg.max_gen_boxes = 256;
        CHECK_RC(moq_locmaf_decoder_storage_size(&cfg, &need), MOQ_OK);
    }

    /* init: every refusal writes nothing into the state */
    uint64_t *mem = malloc(need0 + 16);
    CHECK(mem != NULL);
    if (!mem) return;
    moq_locmaf_decoder_t d;
    memset(&d, POISON, sizeof(d));
    put_decoder_cfg(&c, MOQ_LOCMAF_DECODER_CFG_V0_SIZE - 1, &track, mem, need0);
    CHECK_RC(moq_locmaf_decoder_init(&d, sizeof(d), (const moq_locmaf_decoder_cfg_t *)c.raw),
             MOQ_ERR_INVAL);
    CHECK(all_poison((const unsigned char *)&d, sizeof(d)));
    put_decoder_cfg(&c, MOQ_LOCMAF_DECODER_CFG_V0_SIZE, &track, mem, need0 - 1);
    CHECK_RC(moq_locmaf_decoder_init(&d, sizeof(d), (const moq_locmaf_decoder_cfg_t *)c.raw),
             MOQ_ERR_INVAL);
    put_decoder_cfg(&c, MOQ_LOCMAF_DECODER_CFG_V0_SIZE, &track,
                    (unsigned char *)mem + 4, need0);
    CHECK_RC(moq_locmaf_decoder_init(&d, sizeof(d), (const moq_locmaf_decoder_cfg_t *)c.raw),
             MOQ_ERR_INVAL);
    put_decoder_cfg(&c, MOQ_LOCMAF_DECODER_CFG_V0_SIZE, NULL, mem, need0);
    CHECK_RC(moq_locmaf_decoder_init(&d, sizeof(d), (const moq_locmaf_decoder_cfg_t *)c.raw),
             MOQ_ERR_INVAL);
    put_decoder_cfg(&c, MOQ_LOCMAF_DECODER_CFG_V0_SIZE, &track, NULL, need0);
    CHECK_RC(moq_locmaf_decoder_init(&d, sizeof(d), (const moq_locmaf_decoder_cfg_t *)c.raw),
             MOQ_ERR_INVAL);
    put_decoder_cfg(&c, MOQ_LOCMAF_DECODER_CFG_V0_SIZE, &track, mem, need0);
    CHECK_RC(moq_locmaf_decoder_init(&d, sizeof(d) - 1, (const moq_locmaf_decoder_cfg_t *)c.raw),
             MOQ_ERR_INVAL);
    CHECK_RC(moq_locmaf_decoder_init(NULL, sizeof(d), (const moq_locmaf_decoder_cfg_t *)c.raw),
             MOQ_ERR_INVAL);
    CHECK_RC(moq_locmaf_decoder_init(&d, sizeof(d), NULL), MOQ_ERR_INVAL);
    /* a track below its extent, or with an IV size a track cannot have */
    {
        moq_locmaf_track_t bad = track;
        bad.struct_size = MOQ_LOCMAF_TRACK_V0_SIZE - 1;
        put_decoder_cfg(&c, MOQ_LOCMAF_DECODER_CFG_V0_SIZE, &bad, mem, need0);
        CHECK_RC(moq_locmaf_decoder_init(&d, sizeof(d),
                 (const moq_locmaf_decoder_cfg_t *)c.raw), MOQ_ERR_INVAL);
        bad = track;
        bad.default_per_sample_iv_size = 12;
        put_decoder_cfg(&c, MOQ_LOCMAF_DECODER_CFG_V0_SIZE, &bad, mem, need0);
        CHECK_RC(moq_locmaf_decoder_init(&d, sizeof(d),
                 (const moq_locmaf_decoder_cfg_t *)c.raw), MOQ_ERR_INVAL);
    }
    CHECK(all_poison((const unsigned char *)&d, sizeof(d)));
    /* the cfg's poisoned tail is ignored */
    put_decoder_cfg(&c, MOQ_LOCMAF_DECODER_CFG_V0_SIZE + 64, &track, mem, need0);
    CHECK_RC(moq_locmaf_decoder_init(&d, sizeof(d), (const moq_locmaf_decoder_cfg_t *)c.raw),
             MOQ_OK);
    CHECK_EQ(d.struct_size, sizeof(d));

    /* stats: one extent */
    {
        lm_canvas_t s;
        memset(s.raw, POISON, sizeof(s.raw));
        CHECK_RC(moq_locmaf_decoder_get_stats(&d, (moq_locmaf_decoder_stats_t *)s.raw,
                 MOQ_LOCMAF_DECODER_STATS_V0_SIZE - 1), MOQ_ERR_INVAL);
        CHECK(all_poison(s.raw, sizeof(s.raw)));
        CHECK_RC(moq_locmaf_decoder_get_stats(&d, (moq_locmaf_decoder_stats_t *)s.raw,
                 MOQ_LOCMAF_DECODER_STATS_V0_SIZE + 64), MOQ_OK);
        moq_locmaf_decoder_stats_t st;
        memcpy(&st, s.raw, sizeof(st));
        CHECK_EQ(st.struct_size, MOQ_LOCMAF_DECODER_STATS_V0_SIZE);
        CHECK(st.objects_decoded == 0 && st.last_reason == 0);
        CHECK(all_poison(s.raw + sizeof(st), 64));
        CHECK_RC(moq_locmaf_decoder_get_stats(NULL, &st, sizeof(st)), MOQ_ERR_INVAL);
        CHECK_RC(moq_locmaf_decoder_get_stats(&d, NULL, sizeof(st)), MOQ_ERR_INVAL);
    }

    /* the chunk record: below its extent refused before anything changes;
     * a larger record's tail untouched */
    {
        uint8_t obj[64];
        const lm_fixture_t *f1 = &lm_sequences[0].items[0];
        size_t n = lm_fixture_object(f1, obj, sizeof(obj));
        lm_canvas_t o;
        memset(o.raw, POISON, sizeof(o.raw));
        moq_locmaf_reason_t why;
        CHECK_RC(moq_locmaf_decoder_push(&d, 0, 0, (moq_bytes_t){ obj, n },
                 (moq_locmaf_chunk_t *)o.raw, MOQ_LOCMAF_CHUNK_V0_SIZE - 1, &why),
                 MOQ_ERR_INVAL);
        CHECK(all_poison(o.raw, sizeof(o.raw)));
        CHECK(!moq_locmaf_decoder_expects(&d, 0, 1));
        /* A caller sized for the v0 record gets that extent; bytes past
         * it stay untouched. */
        CHECK_RC(moq_locmaf_decoder_push(&d, 0, 0, (moq_bytes_t){ obj, n },
                 (moq_locmaf_chunk_t *)o.raw,
                 MOQ_LOCMAF_CHUNK_SIZE_THROUGH_SEQUENCE_NUMBER - 1, &why), MOQ_OK);
        moq_locmaf_chunk_t ch;
        memcpy(&ch, o.raw, MOQ_LOCMAF_CHUNK_V0_SIZE);
        CHECK_EQ(ch.struct_size, MOQ_LOCMAF_CHUNK_V0_SIZE);
        CHECK(all_poison(o.raw + MOQ_LOCMAF_CHUNK_V0_SIZE, 64));
        CHECK(moq_locmaf_decoder_expects(&d, 0, 1));
        /* A larger record gets the extent through sequence_number. */
        memset(o.raw, POISON, sizeof(o.raw));
        CHECK_RC(moq_locmaf_decoder_push(&d, 1, 0, (moq_bytes_t){ obj, n },
                 (moq_locmaf_chunk_t *)o.raw, sizeof(ch) + 64, &why), MOQ_OK);
        memcpy(&ch, o.raw, sizeof(ch));
        CHECK_EQ(ch.struct_size, MOQ_LOCMAF_CHUNK_SIZE_THROUGH_SEQUENCE_NUMBER);
        CHECK(ch.sequence_number == 0 && ch._reserved_tail == 0);
        CHECK(all_poison(o.raw + MOQ_LOCMAF_CHUNK_SIZE_THROUGH_SEQUENCE_NUMBER, 64));
    }
    free(mem);
}

static void test_encoder_extents(void)
{
    moq_locmaf_track_t track = lm_track_a();
    lm_canvas_t c;
    size_t need = 0;
    put_encoder_cfg(&c, MOQ_LOCMAF_ENCODER_CFG_V0_SIZE - 1, &track, NULL, 0);
    CHECK_RC(moq_locmaf_encoder_storage_size((const moq_locmaf_encoder_cfg_t *)c.raw,
                                             &need), MOQ_ERR_INVAL);
    put_encoder_cfg(&c, MOQ_LOCMAF_ENCODER_CFG_V0_SIZE + 64, &track, NULL, 0);
    CHECK_RC(moq_locmaf_encoder_storage_size((const moq_locmaf_encoder_cfg_t *)c.raw,
                                             &need), MOQ_OK);
    size_t dneed = 0;
    {
        moq_locmaf_decoder_cfg_t dc;
        moq_locmaf_decoder_cfg_init(&dc);
        CHECK_RC(moq_locmaf_decoder_storage_size(&dc, &dneed), MOQ_OK);
    }
    CHECK(need > dneed);   /* the encoder keeps a staged reference too */

    uint64_t *mem = malloc(need + 16);
    CHECK(mem != NULL);
    if (!mem) return;
    moq_locmaf_encoder_t e;
    memset(&e, POISON, sizeof(e));
    put_encoder_cfg(&c, MOQ_LOCMAF_ENCODER_CFG_V0_SIZE - 1, &track, mem, need);
    CHECK_RC(moq_locmaf_encoder_init(&e, sizeof(e), (const moq_locmaf_encoder_cfg_t *)c.raw),
             MOQ_ERR_INVAL);
    put_encoder_cfg(&c, MOQ_LOCMAF_ENCODER_CFG_V0_SIZE, &track,
                    (unsigned char *)mem + 4, need);
    CHECK_RC(moq_locmaf_encoder_init(&e, sizeof(e), (const moq_locmaf_encoder_cfg_t *)c.raw),
             MOQ_ERR_INVAL);
    put_encoder_cfg(&c, MOQ_LOCMAF_ENCODER_CFG_V0_SIZE, &track, mem, need - 1);
    CHECK_RC(moq_locmaf_encoder_init(&e, sizeof(e), (const moq_locmaf_encoder_cfg_t *)c.raw),
             MOQ_ERR_INVAL);
    put_encoder_cfg(&c, MOQ_LOCMAF_ENCODER_CFG_V0_SIZE, &track, mem, need);
    CHECK_RC(moq_locmaf_encoder_init(&e, sizeof(e) - 1, (const moq_locmaf_encoder_cfg_t *)c.raw),
             MOQ_ERR_INVAL);
    CHECK(all_poison((const unsigned char *)&e, sizeof(e)));
    put_encoder_cfg(&c, MOQ_LOCMAF_ENCODER_CFG_V0_SIZE + 64, &track, mem, need);
    CHECK_RC(moq_locmaf_encoder_init(&e, sizeof(e), (const moq_locmaf_encoder_cfg_t *)c.raw),
             MOQ_OK);
    CHECK_EQ(e.struct_size, sizeof(e));
    {
        lm_canvas_t s;
        memset(s.raw, POISON, sizeof(s.raw));
        CHECK_RC(moq_locmaf_encoder_get_stats(&e, (moq_locmaf_encoder_stats_t *)s.raw,
                 MOQ_LOCMAF_ENCODER_STATS_V0_SIZE - 1), MOQ_ERR_INVAL);
        CHECK(all_poison(s.raw, sizeof(s.raw)));
        /* stats_extent: the largest extent out_size holds is written,
         * stamped, and nothing past it. */
        CHECK_RC(moq_locmaf_encoder_get_stats(&e, (moq_locmaf_encoder_stats_t *)s.raw,
                 MOQ_LOCMAF_ENCODER_STATS_V0_SIZE + 64), MOQ_OK);
        moq_locmaf_encoder_stats_t st;
        memcpy(&st, s.raw, sizeof(st));
        CHECK_EQ(st.struct_size, MOQ_LOCMAF_ENCODER_STATS_SIZE_THROUGH_BOXES_NOT_CARRIED);
        CHECK_EQ(st.boxes_not_carried, 0);
        CHECK(all_poison(s.raw + sizeof(st), 64));
        static const size_t sizes[] = {
            MOQ_LOCMAF_ENCODER_STATS_V0_SIZE,
            MOQ_LOCMAF_ENCODER_STATS_SIZE_THROUGH_BOXES_NOT_CARRIED - 1,
        };
        for (size_t i = 0; i < sizeof(sizes) / sizeof(sizes[0]); i++) {
            memset(s.raw, POISON, sizeof(s.raw));
            CHECK_RC(moq_locmaf_encoder_get_stats(&e, (moq_locmaf_encoder_stats_t *)s.raw,
                     sizes[i]), MOQ_OK);
            memcpy(&st, s.raw, sizeof(st));
            CHECK_EQ(st.struct_size, MOQ_LOCMAF_ENCODER_STATS_V0_SIZE);
            CHECK(all_poison(s.raw + MOQ_LOCMAF_ENCODER_STATS_V0_SIZE,
                             sizeof(s.raw) - MOQ_LOCMAF_ENCODER_STATS_V0_SIZE));
        }
    }
    free(mem);
}

static void test_track_from_cmaf_extents(void)
{
    /* track_from_cmaf: an output below its extent, or an init record whose
     * stamp does not cover the facts the output holds, is refused writing
     * nothing. */
    moq_cmaf_init_info_t init;
    memset(&init, 0, sizeof(init));
    init.struct_size = (uint32_t)sizeof(init);
    init.track_id = 1;
    init.trak_count = 1;
    init.has_trex = true;
    init.handler_type = MOQ_TEST_HANDLER_VIDE;
    init.has_edit_list = true;
    lm_canvas_t c;
    memset(c.raw, POISON, sizeof(c.raw));
    CHECK_RC(moq_locmaf_track_from_cmaf(&init, (moq_locmaf_track_t *)c.raw,
                                        MOQ_LOCMAF_TRACK_V0_SIZE - 1), MOQ_ERR_INVAL);
    CHECK(all_poison(c.raw, sizeof(c.raw)));
    init.struct_size = (uint32_t)MOQ_CMAF_INIT_INFO_SIZE_THROUGH_RESERVED;
    CHECK_RC(moq_locmaf_track_from_cmaf(&init, (moq_locmaf_track_t *)c.raw,
                                        MOQ_LOCMAF_TRACK_V0_SIZE), MOQ_ERR_INVAL);
    CHECK(all_poison(c.raw, sizeof(c.raw)));

    /* An output sized for the v0 record needs the init record through the
     * constant IV only, and gets the v0 extent. */
    init.struct_size = (uint32_t)MOQ_CMAF_INIT_INFO_SIZE_THROUGH_CONSTANT_IV;
    CHECK_RC(moq_locmaf_track_from_cmaf(&init, (moq_locmaf_track_t *)c.raw,
                                        MOQ_LOCMAF_TRACK_SIZE_THROUGH_FACTS - 1), MOQ_OK);
    moq_locmaf_track_t t;
    memcpy(&t, c.raw, MOQ_LOCMAF_TRACK_V0_SIZE);
    CHECK_EQ(t.struct_size, MOQ_LOCMAF_TRACK_V0_SIZE);
    CHECK_EQ(t.track_id, 1);
    CHECK(all_poison(c.raw + MOQ_LOCMAF_TRACK_V0_SIZE, 64));

    /* An output holding the facts block needs them reported. */
    memset(c.raw, POISON, sizeof(c.raw));
    CHECK_RC(moq_locmaf_track_from_cmaf(&init, (moq_locmaf_track_t *)c.raw,
                                        MOQ_LOCMAF_TRACK_SIZE_THROUGH_FACTS), MOQ_ERR_INVAL);
    CHECK(all_poison(c.raw, sizeof(c.raw)));
    init.struct_size = (uint32_t)MOQ_CMAF_INIT_INFO_SIZE_THROUGH_EDIT_LIST;
    CHECK_RC(moq_locmaf_track_from_cmaf(&init, (moq_locmaf_track_t *)c.raw,
                                        MOQ_LOCMAF_TRACK_SIZE_THROUGH_FACTS + 64), MOQ_OK);
    memcpy(&t, c.raw, sizeof(t));
    CHECK_EQ(t.struct_size, MOQ_LOCMAF_TRACK_SIZE_THROUGH_FACTS);
    CHECK(t.handler_type == MOQ_TEST_HANDLER_VIDE && t.has_edit_list);
    CHECK(t.packaging_version == MOQ_LOCMAF_VERSION_UNSET);
    CHECK(t._reserved_facts[0] == 0 && t._reserved_facts[1] == 0 &&
          t._reserved_facts[2] == 0);
    CHECK(all_poison(c.raw + sizeof(t), 64));
}

static void test_version_names(void)
{
    CHECK(strcmp(moq_locmaf_version_name(MOQ_LOCMAF_VERSION_0_3), "0.3") == 0);
    CHECK(strcmp(moq_locmaf_version_name(MOQ_LOCMAF_VERSION_0_4), "0.4") == 0);
    CHECK(strcmp(moq_locmaf_version_name(MOQ_LOCMAF_VERSION_UNSET), "") == 0);
    CHECK(strcmp(moq_locmaf_version_name(5), "") == 0);
    CHECK(strcmp(moq_locmaf_version_name(0x00010000u), "") == 0);
    CHECK_EQ(MOQ_LOCMAF_VERSION_0_3, 0x00000003u);
    CHECK_EQ(MOQ_LOCMAF_VERSION_0_4, 0x00000004u);

    static const struct { const char *s; moq_locmaf_version_t v; } rows[] = {
        { "0.3", MOQ_LOCMAF_VERSION_0_3 }, { "0.4", MOQ_LOCMAF_VERSION_0_4 },
        { " 0.4", MOQ_LOCMAF_VERSION_UNSET }, { "0.4 ", MOQ_LOCMAF_VERSION_UNSET },
        { "0.40", MOQ_LOCMAF_VERSION_UNSET }, { "0.5", MOQ_LOCMAF_VERSION_UNSET },
        { "04", MOQ_LOCMAF_VERSION_UNSET }, { "", MOQ_LOCMAF_VERSION_UNSET },
    };
    for (size_t i = 0; i < sizeof(rows) / sizeof(rows[0]); i++)
        CHECK_EQ(moq_locmaf_version_from_name((moq_bytes_t){
                     (const uint8_t *)rows[i].s, strlen(rows[i].s) }), rows[i].v);
    /* Exact bytes: an embedded NUL is not the end of the spelling. */
    CHECK_EQ(moq_locmaf_version_from_name((moq_bytes_t){ (const uint8_t *)"0.3\0", 4 }),
             MOQ_LOCMAF_VERSION_UNSET);
    CHECK_EQ(moq_locmaf_version_from_name((moq_bytes_t){ NULL, 3 }), MOQ_LOCMAF_VERSION_UNSET);
    CHECK_EQ(moq_locmaf_version_from_name((moq_bytes_t){ NULL, 0 }), MOQ_LOCMAF_VERSION_UNSET);
}

/* One chunk on track A's timing whose mfhd sequence number is 7. */
static size_t seq7_chunk(uint8_t *out, size_t cap)
{
    uint8_t pl[4];
    lm_chunk_spec_t s;
    memset(&s, 0, sizeof(s));
    s.track_id = 1;
    s.mfhd_seq = 7;
    s.tfdt_version = 1;
    s.tfhd_flags = 0x020010;
    s.tfhd_size = 4;
    s.trun_flags = 0x001;
    s.n = 1;
    lm_fill(pl, sizeof(pl), 9);
    s.payload = pl;
    s.payload_len = sizeof(pl);
    return lm_build_chunk(&s, out, cap);
}

/* The sequence number a decoder of track t reports for Object (0, 0). */
static uint32_t seq_decoded(const moq_locmaf_track_t *t, const uint8_t *obj, size_t n)
{
    lm_dec_t d;
    moq_locmaf_chunk_t c;
    memset(&c, 0, sizeof(c));
    c.sequence_number = UINT32_MAX;
    CHECK_RC(lm_dec_open(&d, t, 0, 0, 0), MOQ_OK);
    if (d.storage == NULL) return UINT32_MAX;
    CHECK_RC(moq_locmaf_decoder_push(&d.d, 0, 0, (moq_bytes_t){ obj, n }, &c, sizeof(c), NULL),
             MOQ_OK);
    lm_dec_close(&d);
    return c.sequence_number;
}

/* What decoder init, encoder init and the writer make of a track's version:
 * a record that stops before the facts block is 0.3; a covered block must
 * name a version this build implements. Every refusal writes nothing. The
 * version a decoder or encoder took shows in the mfhd sequence number: a
 * 0.4 encoder carries it (ID 18) and a 0.4 decoder reports it, while on 0.3
 * the encoder leaves it out and the decoder skips it, so the chunk
 * reconstructs with 0. */
static void test_track_versions(void)
{
    moq_locmaf_decoder_cfg_t dc;
    moq_locmaf_decoder_cfg_init(&dc);
    size_t dneed = 0, eneed = 0;
    CHECK_RC(moq_locmaf_decoder_storage_size(&dc, &dneed), MOQ_OK);
    moq_locmaf_encoder_cfg_t ec;
    moq_locmaf_encoder_cfg_init(&ec);
    CHECK_RC(moq_locmaf_encoder_storage_size(&ec, &eneed), MOQ_OK);
    uint64_t *dmem = malloc(dneed), *emem = malloc(eneed);
    CHECK(dmem && emem);
    if (!dmem || !emem) { free(dmem); free(emem); return; }

    /* A one-sample full chunk to write. */
    static const uint8_t payload[4] = { 1, 2, 3, 4 };
    moq_locmaf_sample_t s;
    memset(&s, 0, sizeof(s));
    s.duration = 1024;
    s.size = sizeof(payload);
    s.flags = 0x02000000u;
    moq_locmaf_chunk_t ch;
    memset(&ch, 0, sizeof(ch));
    ch.struct_size = (uint32_t)MOQ_LOCMAF_CHUNK_V0_SIZE;
    ch.kind = MOQ_LOCMAF_OBJECT_FULL;
    ch.sample_description_index = 1;
    ch.sample_count = 1;
    ch.samples = &s;
    ch.mdat_payload = (moq_bytes_t){ payload, sizeof(payload) };

    /* The source chunk, and its Object from a 0.4 encoder. */
    moq_locmaf_track_t t04 = lm_track_a();
    t04.packaging_version = MOQ_LOCMAF_VERSION_0_4;
    uint8_t src[256], obj04[256];
    size_t sn = seq7_chunk(src, sizeof(src)), on04 = 0;
    {
        lm_enc_t e4;
        CHECK_RC(lm_enc_open(&e4, &t04, 0, 0, 0), MOQ_OK);
        if (e4.storage != NULL) {
            CHECK_RC(moq_locmaf_encode_chunk(&e4.e, 0, 0, (moq_bytes_t){ src, sn }, obj04,
                                             sizeof(obj04), &on04, NULL), MOQ_OK);
            lm_enc_close(&e4);
        }
    }
    CHECK_EQ(seq_decoded(&t04, obj04, on04), 7);

    static const struct {
        bool covered; moq_locmaf_version_t v, as;
        moq_result_t dec, enc, wr;
    } rows[] = {
        /* v0 record: 0.3, and its uncovered bytes are never read */
        { false, MOQ_LOCMAF_VERSION_UNSET, MOQ_LOCMAF_VERSION_0_3, MOQ_OK, MOQ_OK, MOQ_OK },
        { false, 0x5u, MOQ_LOCMAF_VERSION_0_3, MOQ_OK, MOQ_OK, MOQ_OK },
        { true, MOQ_LOCMAF_VERSION_0_3, MOQ_LOCMAF_VERSION_0_3, MOQ_OK, MOQ_OK, MOQ_OK },
        { true, MOQ_LOCMAF_VERSION_0_4, MOQ_LOCMAF_VERSION_0_4, MOQ_OK, MOQ_OK, MOQ_OK },
        { true, MOQ_LOCMAF_VERSION_UNSET, 0, MOQ_ERR_INVAL, MOQ_ERR_INVAL, MOQ_ERR_INVAL },
        { true, 0x5u, 0, MOQ_ERR_UNSUPPORTED, MOQ_ERR_UNSUPPORTED, MOQ_ERR_UNSUPPORTED },
        { true, 0x00010000u, 0, MOQ_ERR_UNSUPPORTED, MOQ_ERR_UNSUPPORTED,
          MOQ_ERR_UNSUPPORTED },
    };
    for (size_t i = 0; i < sizeof(rows) / sizeof(rows[0]); i++) {
        moq_locmaf_track_t t = lm_track_a();
        t.packaging_version = rows[i].v;
        if (!rows[i].covered) t.struct_size = (uint32_t)MOQ_LOCMAF_TRACK_V0_SIZE;

        moq_locmaf_decoder_t d;
        memset(&d, POISON, sizeof(d));
        dc.track = &t;
        dc.storage = dmem;
        dc.storage_size = dneed;
        uint32_t seq = rows[i].as == MOQ_LOCMAF_VERSION_0_4 ? 7u : 0u;
        CHECK_RC(moq_locmaf_decoder_init(&d, sizeof(d), &dc), rows[i].dec);
        if (rows[i].dec == MOQ_OK) {
            moq_locmaf_chunk_t c;
            memset(&c, 0, sizeof(c));
            c.sequence_number = UINT32_MAX;
            CHECK_RC(moq_locmaf_decoder_push(&d, 0, 0, (moq_bytes_t){ obj04, on04 }, &c,
                                             sizeof(c), NULL), MOQ_OK);
            CHECK_EQ(c.sequence_number, seq);
        } else {
            CHECK(all_poison((const unsigned char *)&d, sizeof(d)));
        }

        moq_locmaf_encoder_t e;
        memset(&e, POISON, sizeof(e));
        ec.track = &t;
        ec.storage = emem;
        ec.storage_size = eneed;
        CHECK_RC(moq_locmaf_encoder_init(&e, sizeof(e), &ec), rows[i].enc);
        if (rows[i].enc == MOQ_OK) {
            uint8_t obj[256];
            size_t on = 0;
            CHECK_RC(moq_locmaf_encode_chunk(&e, 0, 0, (moq_bytes_t){ src, sn }, obj,
                                             sizeof(obj), &on, NULL), MOQ_OK);
            CHECK_EQ(seq_decoded(&t04, obj, on), seq);
        } else {
            CHECK(all_poison((const unsigned char *)&e, sizeof(e)));
        }

        uint8_t out[256];
        size_t out_len = 0;
        memset(out, POISON, sizeof(out));
        CHECK_RC(moq_locmaf_write_cmaf(&t, &ch, out, sizeof(out), &out_len), rows[i].wr);
        if (rows[i].wr != MOQ_OK)
            CHECK(all_poison(out, sizeof(out)));
    }
    free(dmem);
    free(emem);
}

int main(void)
{
    test_init_sized();
    test_decoder_extents();
    test_encoder_extents();
    test_track_from_cmaf_extents();
    test_version_names();
    test_track_versions();
    return lm_finish("locmaf_abi");
}
