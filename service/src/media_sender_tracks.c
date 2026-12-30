#include "media_sender_internal.h"
#include "media_sender_tracks_internal.h"
#include "media_sender_catalog_internal.h"
#include "media_sender_complete_internal.h"
#include "media_sender_mpeg2ts_internal.h"
#include "media_sender_locmaf_internal.h"
#include "media_sender_write_internal.h"
#include <moq/vi64.h>

moq_bytes_t default_role(moq_media_type_t t)
{
    if (t == MOQ_MEDIA_TYPE_AUDIO)
        return (moq_bytes_t){ (const uint8_t *)"audio", 5 };
    return (moq_bytes_t){ (const uint8_t *)"video", 5 };
}


/* -- Track lookup ---------------------------------------------------- */

bool removed_pubtrack_with_name(moq_media_sender_t *s,
                                moq_media_track_t *const *tracks,
                                size_t n, moq_bytes_t name);  /* below */

#ifdef MOQ_MEDIA_SENDER_TESTING
/* Test-only gap observation in add_track: called after argument validation
 * and the initial state checks, before any allocation or the registration
 * critical section, so a test can drive a terminal transition into the gap. */
static void (*g_test_add_gap)(void *ctx);

static void *g_test_add_gap_ctx;

void moq_media_sender_test_set_add_track_gap_hook(void (*fn)(void *), void *ctx);

void moq_media_sender_test_set_add_track_gap_hook(void (*fn)(void *), void *ctx)
{
    g_test_add_gap = fn;
    g_test_add_gap_ctx = ctx;
}

#define SENDER_ADD_TRACK_GAP_HOOK() \
    do { if (g_test_add_gap) g_test_add_gap(g_test_add_gap_ctx); } while (0)

/* Test-only pre-traversal observation for add_track's content-protection
 * ref-id walk: called with the ref count immediately before the ids are
 * read. Returning false stops add_track with MOQ_ERR_INVAL, which keeps a
 * fixture with an intrinsically unrepresentable count bounded (no element is
 * read) while still recording that the walk was about to start. */
static bool (*g_test_refs_walk)(size_t count, void *ctx);

static void *g_test_refs_walk_ctx;

void moq_media_sender_test_set_refs_walk_hook(bool (*fn)(size_t, void *), void *ctx);

void moq_media_sender_test_set_refs_walk_hook(bool (*fn)(size_t, void *), void *ctx)
{
    g_test_refs_walk = fn;
    g_test_refs_walk_ctx = ctx;
}

#define SENDER_REFS_WALK_HOOK(count) \
    do { if (g_test_refs_walk && !g_test_refs_walk((count), g_test_refs_walk_ctx)) \
             return MOQ_ERR_INVAL; } while (0)


#else
#define SENDER_ADD_TRACK_GAP_HOOK() ((void)0)

#define SENDER_REFS_WALK_HOOK(count) ((void)0)


#endif


void track_free(moq_media_sender_t *s, moq_media_track_t *t)
{
    if (!t) return;
    moq_media_auth_operation_clear(&t->publish_auth, &s->alloc);
    sender_ts_free(s, t);
    sender_lm_free(s, t);
    if (t->ext)
        s->alloc.free(t->ext, t->ext_block_size, s->alloc.ctx);
    if (t->cp_ref_ids)
        s->alloc.free(t->cp_ref_ids,
            t->cp_ref_id_count * sizeof(moq_bytes_t), s->alloc.ctx);
    /* Generated timeline allocations (the depends bytes themselves belong to
     * the media track's `strings`, so only the index array is freed here). */
    if (t->depends)
        s->alloc.free(t->depends,
            t->depends_count * sizeof(moq_bytes_t), s->alloc.ctx);
    if (t->sap_recs)
        s->alloc.free(t->sap_recs,
            t->sap_rec_cap * sizeof(sender_sap_rec_t), s->alloc.ctx);
    if (t->mt_recs)
        s->alloc.free(t->mt_recs,
            t->mt_rec_cap * sizeof(moq_msf_media_timeline_record_t),
            s->alloc.ctx);
    if (t->tl_pend) moq_rcbuf_decref(t->tl_pend);
    if (t->ev_q) {
        for (uint32_t i = 0; i < t->ev_count; i++)
            moq_rcbuf_decref(t->ev_q[(t->ev_head + i) % t->ev_cap]);
        s->alloc.free(t->ev_q, t->ev_cap * sizeof(*t->ev_q), s->alloc.ctx);
    }
    if (t->init_ref_alloc)
        s->alloc.free(t->init_ref_alloc, t->init_ref_alloc_size, s->alloc.ctx);
    if (t->strings) s->alloc.free(t->strings, t->strings_size, s->alloc.ctx);
    s->alloc.free(t, sizeof(*t), s->alloc.ctx);
}


/* Build (but do not register) a generated timeline track for `media`. With
 * media_timeline=false this is the SAP eventtimeline "<media>.sap"; with
 * media_timeline=true it is the MSF §7 mediatimeline "<media>.timeline". Both
 * 'depend' on the media track. Returns NULL on allocation failure. Borrows
 * media->name (stable for the sender's life). */
/* The generated sibling names are the media name plus one of these suffixes.
 * add_track derives and CHECKS each enabled sibling's name length before any
 * allocation and passes it in, so the addition is computed once. */
static const char SENDER_SAP_SUFFIX[4] = { '.', 's', 'a', 'p' };

static const char SENDER_MT_SUFFIX[9] =
    { '.', 't', 'i', 'm', 'e', 'l', 'i', 'n', 'e' };


static moq_media_track_t *sender_make_timeline(moq_media_sender_t *s,
                                               moq_media_track_t *media,
                                               uint32_t history_groups,
                                               bool media_timeline,
                                               size_t namelen)
{
    const char *suffix = media_timeline ? SENDER_MT_SUFFIX : SENDER_SAP_SUFFIX;
    size_t suffixlen = media_timeline ? sizeof(SENDER_MT_SUFFIX)
                                      : sizeof(SENDER_SAP_SUFFIX);
    moq_media_track_t *tl = (moq_media_track_t *)s->alloc.alloc(
        sizeof(*tl), s->alloc.ctx);
    uint8_t *nbuf = (uint8_t *)s->alloc.alloc(namelen, s->alloc.ctx);
    moq_bytes_t *deps = (moq_bytes_t *)s->alloc.alloc(
        sizeof(moq_bytes_t), s->alloc.ctx);
    if (!tl || !nbuf || !deps) {
        if (tl) s->alloc.free(tl, sizeof(*tl), s->alloc.ctx);
        if (nbuf) s->alloc.free(nbuf, namelen, s->alloc.ctx);
        if (deps) s->alloc.free(deps, sizeof(moq_bytes_t), s->alloc.ctx);
        return NULL;
    }
    memset(tl, 0, sizeof(*tl));
    memcpy(nbuf, media->name.data, media->name.len);
    memcpy(nbuf + media->name.len, suffix, suffixlen);
    tl->strings = nbuf;
    tl->strings_size = namelen;
    tl->name = (moq_bytes_t){ nbuf, namelen };
    tl->is_live = media->is_live;
    if (media_timeline) {
        tl->is_media_timeline = true;
        tl->mt_history_groups = history_groups ? history_groups
                            : SENDER_DEFAULT_MEDIA_TIMELINE_HISTORY_GROUPS;
    } else {
        tl->is_event_timeline = true;
        tl->sap_history_groups = history_groups ? history_groups
                                                : SENDER_DEFAULT_SAP_HISTORY_GROUPS;
    }
    deps[0] = media->name;   /* borrows the media track's stable name bytes */
    tl->depends = deps;
    tl->depends_count = 1;
    return tl;
}


/* True if a track named `name` is already registered (mu held). Catalog track
 * names must be unique, so this guards both app tracks and generated ones. */
static bool sender_init_ref_taken(const moq_media_sender_t *s, moq_bytes_t id)
{
    for (size_t i = 0; i < s->track_count; i++) {
        moq_bytes_t r = s->tracks[i]->init_ref;
        if (r.len == id.len && r.len > 0 && memcmp(r.data, id.data, r.len) == 0)
            return true;
    }
    return false;
}


/* Assign t's initDataList id (see moq_media_track.init_ref). Every track ever
 * registered on this sender -- removed ones included, since their objects and
 * ids outlive removal -- is considered, so an id is never rebound to
 * different bytes: identical init bytes share the existing id; otherwise the
 * id is the track's name, or "<name>~<n>" with the least n that is free when
 * the name already identifies other bytes (a removed name reused for new
 * init data). Returns false on allocation failure.
 * CALLER MUST HOLD s->mu; t is not yet registered. */
static bool sender_assign_init_ref(moq_media_sender_t *s, moq_media_track_t *t)
{
    if (!sender_init_by_reference(t))
        return true;
    for (size_t i = 0; i < s->track_count; i++) {
        const moq_media_track_t *u = s->tracks[i];
        if (u->init_ref.len > 0 && u->init_data.len == t->init_data.len &&
            memcmp(u->init_data.data, t->init_data.data,
                   t->init_data.len) == 0) {
            t->init_ref = u->init_ref;
            return true;
        }
    }
    if (!sender_init_ref_taken(s, t->name)) {
        t->init_ref = t->name;
        return true;
    }
    /* name + '~' + up to 20 decimal digits. A free suffix exists within
     * track_count + 1 tries, since at most track_count ids are taken. */
    size_t cap = t->name.len + 1 + 20;
    uint8_t *buf = (uint8_t *)s->alloc.alloc(cap, s->alloc.ctx);
    if (!buf) return false;
    memcpy(buf, t->name.data, t->name.len);
    for (uint64_t n = 1;; n++) {
        uint8_t digits[20];
        size_t nd = 0;
        for (uint64_t v = n; v > 0; v /= 10)
            digits[nd++] = (uint8_t)('0' + v % 10);
        size_t w = t->name.len;
        buf[w++] = '~';
        while (nd > 0) buf[w++] = digits[--nd];
        moq_bytes_t id = { buf, w };
        if (!sender_init_ref_taken(s, id)) {
            t->init_ref = id;
            t->init_ref_alloc = buf;
            t->init_ref_alloc_size = cap;
            return true;
        }
    }
}


static bool sender_name_taken(const moq_media_sender_t *s, moq_bytes_t name)
{
    for (size_t i = 0; i < s->track_count; i++) {
        if (s->tracks[i]->removed) continue;   /* a removed name may be reused */
        moq_bytes_t n = s->tracks[i]->name;
        if (n.len == name.len && memcmp(n.data, name.data, n.len) == 0)
            return true;
    }
    return false;
}


/* MSF-02 5.2.45: the tracks of one altGroup carry one accessibleWindowTime.
 * Judged against every track that is or will be in the catalog (removed
 * and refused tracks never return to it), so no later removal can break it.
 * CALLER MUST HOLD s->mu; t is not yet registered. */
static bool sender_alt_window_ok(const moq_media_sender_t *s,
                                 const moq_media_track_t *t)
{
    if (!t->has_alt_group) return true;
    const moq_msf_track_supplement_t *a = moq_msf_ext_supplement(t->ext,
                                                                 t->ext_count);
    bool ah = a && a->has_accessible_window_ms;
    for (size_t i = 0; i < s->track_count; i++) {
        const moq_media_track_t *u = s->tracks[i];
        if (u->removed || u->auth_failed || !u->has_alt_group ||
            u->alt_group != t->alt_group)
            continue;
        const moq_msf_track_supplement_t *b =
            moq_msf_ext_supplement(u->ext, u->ext_count);
        bool bh = b && b->has_accessible_window_ms;
        if (ah != bh || (ah && a->accessible_window_ms != b->accessible_window_ms))
            return false;
    }
    return true;
}


/* True if a REMOVED track named `name` still holds a publisher track (its
 * teardown -- end + remove -- has not finished). A replacement same-name track
 * must defer its own registration until the old publisher track is gone, or
 * moq_pub_add_track would reject the duplicate identity. Network thread: walks a
 * caller-held track snapshot (so a concurrent app-thread realloc cannot free the
 * vector mid-scan) and reads `removed` (app-written under s->mu) under the lock.
 * pub_track is network-confined and name bytes are immutable. The caller does not
 * hold s->mu, so taking it here is safe. */
bool removed_pubtrack_with_name(moq_media_sender_t *s,
                                moq_media_track_t *const *tracks,
                                size_t n, moq_bytes_t name)
{
    bool found = false;
    pthread_mutex_lock(&s->mu);
    for (size_t i = 0; i < n; i++) {
        const moq_media_track_t *t = tracks[i];
        if (!t->removed || !t->pub_track) continue;
        if (t->name.len == name.len &&
            memcmp(t->name.data, name.data, name.len) == 0) {
            found = true;
            break;
        }
    }
    pthread_mutex_unlock(&s->mu);
    return found;
}


/* True if a removed track named `name` has not finished tearing down (mu held).
 * A post-ready same-name re-add must wait (retryable) until the old track is
 * fully gone, so the removal generation is published before the replacement and
 * the receiver sees remove-then-add rather than a changed tuple. */
static bool removed_samename_pending(const moq_media_sender_t *s,
                                     moq_bytes_t name)
{
    for (size_t i = 0; i < s->track_count; i++) {
        const moq_media_track_t *t = s->tracks[i];
        if (!t->removed || t->teardown_done) continue;
        if (t->name.len == name.len &&
            memcmp(t->name.data, name.data, name.len) == 0)
            return true;
    }
    return false;
}


/* Append one moq_media_track_t* to s->tracks (mu held). Returns false on
 * realloc failure (the track is NOT freed -- the caller owns cleanup). */
static bool sender_tracks_push(moq_media_sender_t *s, moq_media_track_t *t)
{
    if (s->track_count == s->track_cap) {
        size_t nc = s->track_cap ? s->track_cap * 2 : 4;
        moq_media_track_t **nt = (moq_media_track_t **)s->alloc.realloc(
            s->tracks, s->track_cap * sizeof(*nt), nc * sizeof(*nt),
            s->alloc.ctx);
        if (!nt) return false;
        s->tracks = nt;
        s->track_cap = nc;
    }
    s->tracks[s->track_count++] = t;
    return true;
}


/* Every size add_track derives from a validated track cfg, each checked for
 * representability BEFORE the first allocation, copy or registration: the
 * media spans plus the resolved ref-id bytes (one strings buffer), the
 * ref-id index product, and each ENABLED generated sibling's name. An
 * unrepresentable configuration is a cfg error (MOQ_ERR_INVAL), never a
 * wrapped request. */
typedef struct track_sizes {
    size_t strings;       /* media spans + resolved ref-id bytes */
    size_t cpref_bytes;
    size_t cpref_index;   /* count * sizeof(moq_bytes_t) */
    size_t sap_name;      /* 0 when the sibling is disabled */
    size_t mt_name;
} track_sizes_t;


static moq_result_t track_derive_sizes(const moq_media_track_cfg_t *cfg,
                                       track_sizes_t *sz)
{
    memset(sz, 0, sizeof(*sz));
    size_t media = 0;
    if (!sender_sum_fits(&media, cfg->name.len) ||
        !sender_sum_fits(&media, cfg->codec.len) ||
        !sender_sum_fits(&media, cfg->init_data.len) ||
        !sender_sum_fits(&media, cfg->role.len) ||
        !sender_sum_fits(&media, cfg->lang.len) ||
        !sender_sum_fits(&media, cfg->label.len) ||
        !sender_sum_fits(&media, cfg->channel_config.len) ||
        !sender_sum_fits(&media, cfg->track_properties.len))
        return MOQ_ERR_INVAL;
    /* Each resolved ref id contributes its bytes to the SAME buffer. Every
     * subtotal addition is checked, so the final sum below can never receive
     * an already-wrapped subtotal. */
    for (size_t i = 0; i < cfg->content_protection_ref_id_count; i++)
        if (!sender_sum_fits(&sz->cpref_bytes,
                             cfg->content_protection_ref_ids[i].len))
            return MOQ_ERR_INVAL;
    sz->strings = media;
    if (!sender_sum_fits(&sz->strings, sz->cpref_bytes))
        return MOQ_ERR_INVAL;
    /* The count product was checked before the ids were traversed. */
    sz->cpref_index = cfg->content_protection_ref_id_count * sizeof(moq_bytes_t);
    if (cfg->emit_sap_timeline) {
        sz->sap_name = cfg->name.len;
        if (!sender_sum_fits(&sz->sap_name, sizeof(SENDER_SAP_SUFFIX)))
            return MOQ_ERR_INVAL;
    }
    if (cfg->emit_media_timeline) {
        sz->mt_name = cfg->name.len;
        if (!sender_sum_fits(&sz->mt_name, sizeof(SENDER_MT_SUFFIX)))
            return MOQ_ERR_INVAL;
    }
    return MOQ_OK;
}


/* Read a caller's track cfg into a full current struct by byte offset (the
 * caller's object may be an older, smaller struct, never read through this
 * type): the v0 prefix, then each appended field only when struct_size covers
 * all of it, and a has_X / X pair or an array / count pair only when it covers
 * the whole pair. Fields left out keep their zero default. The caller has
 * checked struct_size >= MEDIA_TRACK_CFG_MIN_SIZE. */
static void sender_track_cfg_read(const moq_media_track_cfg_t *in,
                                  moq_media_track_cfg_t *out)
{
    const uint8_t *src = (const uint8_t *)in;
    uint32_t size;
    memcpy(&size, src, sizeof(size));
    memset(out, 0, sizeof(*out));
    memcpy(out, src, MEDIA_TRACK_CFG_MIN_SIZE);
#define TCFG_HAS(f) \
    (size >= offsetof(moq_media_track_cfg_t, f) + sizeof(out->f))
#define TCFG_COPY(f) \
    memcpy(&out->f, src + offsetof(moq_media_track_cfg_t, f), sizeof(out->f))
    if (TCFG_HAS(track_duration_ms)) {
        TCFG_COPY(has_track_duration);
        TCFG_COPY(track_duration_ms);
    }
    if (TCFG_HAS(emit_media_timeline))
        TCFG_COPY(emit_media_timeline);
    if (TCFG_HAS(media_timeline_history_groups))
        TCFG_COPY(media_timeline_history_groups);
    if (TCFG_HAS(alt_group)) {
        TCFG_COPY(has_alt_group);
        TCFG_COPY(alt_group);
    }
    if (TCFG_HAS(publisher_priority)) {
        TCFG_COPY(has_publisher_priority);
        TCFG_COPY(publisher_priority);
    }
    if (TCFG_HAS(extension_count)) {
        TCFG_COPY(extensions);
        TCFG_COPY(extension_count);
    }
    if (TCFG_HAS(mpeg2ts_app_objects))
        TCFG_COPY(mpeg2ts_app_objects);
    if (TCFG_HAS(mpeg2ts_object_packets))
        TCFG_COPY(mpeg2ts_object_packets);
    if (TCFG_HAS(mpeg2ts_min_group_ms))
        TCFG_COPY(mpeg2ts_min_group_ms);
    if (TCFG_HAS(mpeg2ts_forward_before_random_access))
        TCFG_COPY(mpeg2ts_forward_before_random_access);
    if (TCFG_HAS(track_properties))
        TCFG_COPY(track_properties);
    if (TCFG_HAS(dynamic_groups))
        TCFG_COPY(dynamic_groups);
    /* A render group or label counts only with its flag set; a clear flag
     * leaves the value at its default. */
    if (TCFG_HAS(render_group)) {
        bool has;
        memcpy(&has, src + offsetof(moq_media_track_cfg_t, has_render_group),
               sizeof(has));
        if (has) {
            out->has_render_group = true;
            TCFG_COPY(render_group);
        }
    }
    if (TCFG_HAS(label)) {
        bool has;
        memcpy(&has, src + offsetof(moq_media_track_cfg_t, has_label),
               sizeof(has));
        if (has) {
            out->has_label = true;
            TCFG_COPY(label);
        }
    }
    if (TCFG_HAS(group_order))
        TCFG_COPY(group_order);
    if (TCFG_HAS(track_loc_ext))
        TCFG_COPY(track_loc_ext);
    if (TCFG_HAS(locmaf_version))
        TCFG_COPY(locmaf_version);
#undef TCFG_COPY
#undef TCFG_HAS
    out->struct_size = (uint32_t)sizeof(*out);
}


/* -- Typed LOC-05 Track Properties ----------------------------------- */

/* The Codec String (LOC-05 0x11) joins a well-formed draft-22 Track
 * Properties block in type order: before its first property of a higher
 * type. Only that property's Delta Type is re-encoded; every other byte,
 * including any Immutable Properties block, is kept. */
#define TRACK_LOC05_CODEC_STRING 0x11u

typedef struct track_codec_insert {
    size_t   at;           /* insertion offset */
    uint64_t prev_type;    /* type before it, or 0 */
    bool     has_next;     /* a higher-typed property follows */
    uint64_t next_type;
    size_t   next_rest;    /* offset just past that property's Delta Type */
} track_codec_insert_t;

static bool track_codec_insert_plan(moq_bytes_t raw, track_codec_insert_t *p)
{
    memset(p, 0, sizeof(*p));
    size_t off = 0;
    uint64_t prev = 0;
    while (off < raw.len) {
        uint64_t delta = 0, v = 0;
        size_t n = moq_vi64_decode(raw.data + off, raw.len - off, &delta);
        if (n == 0 || delta > UINT64_MAX - prev) return false;
        uint64_t type = prev + delta;
        if (type > TRACK_LOC05_CODEC_STRING) {
            p->at = off;
            p->prev_type = prev;
            p->has_next = true;
            p->next_type = type;
            p->next_rest = off + n;
            return true;
        }
        size_t pos = off + n;
        n = moq_vi64_decode(raw.data + pos, raw.len - pos, &v);
        if (n == 0) return false;
        pos += n;
        if (type & 1u) {
            if (v > raw.len - pos) return false;
            pos += (size_t)v;
        }
        off = pos;
        prev = type;
    }
    p->at = raw.len;
    p->prev_type = prev;
    return true;
}

static bool track_codec_merged_len(moq_bytes_t raw,
                                   const track_codec_insert_t *p,
                                   moq_bytes_t codec, size_t *out)
{
    size_t n = p->at;
    if (!sender_sum_fits(&n, moq_vi64_len(TRACK_LOC05_CODEC_STRING - p->prev_type)) ||
        !sender_sum_fits(&n, moq_vi64_len((uint64_t)codec.len)) ||
        !sender_sum_fits(&n, codec.len))
        return false;
    if (p->has_next &&
        (!sender_sum_fits(&n, moq_vi64_len(p->next_type - TRACK_LOC05_CODEC_STRING)) ||
         !sender_sum_fits(&n, raw.len - p->next_rest)))
        return false;
    *out = n;
    return true;
}

/* Writes exactly track_codec_merged_len bytes. */
static void track_codec_merge(moq_bytes_t raw, const track_codec_insert_t *p,
                              moq_bytes_t codec, uint8_t *out, size_t out_len)
{
    size_t pos = 0;
    if (p->at) memcpy(out, raw.data, p->at);
    pos = p->at;
    pos += moq_vi64_encode(TRACK_LOC05_CODEC_STRING - p->prev_type,
                           out + pos, out_len - pos);
    pos += moq_vi64_encode((uint64_t)codec.len, out + pos, out_len - pos);
    memcpy(out + pos, codec.data, codec.len);
    pos += codec.len;
    if (p->has_next) {
        pos += moq_vi64_encode(p->next_type - TRACK_LOC05_CODEC_STRING,
                               out + pos, out_len - pos);
        if (raw.len > p->next_rest)
            memcpy(out + pos, raw.data + p->next_rest, raw.len - p->next_rest);
    }
}

moq_result_t moq_media_sender_add_track(moq_media_sender_t *s,
                                        const moq_media_track_cfg_t *cfg,
                                        moq_media_track_t **out)
{
    if (out) *out = NULL;
    if (!s || !cfg || !out) return MOQ_ERR_INVAL;
    uint32_t cfg_size;
    memcpy(&cfg_size, cfg, sizeof(cfg_size));
    if (cfg_size < MEDIA_TRACK_CFG_MIN_SIZE)
        return MOQ_ERR_INVAL;
    /* Prefix-safe by struct_size: read the caller's (possibly older/smaller,
     * or newer/larger) cfg into a zero-filled local, so appended fields an
     * older caller lacks default to absent and a newer caller's unknown
     * trailing fields are ignored. All reads below use the local copy. */
    moq_media_track_cfg_t cfg_local;
    sender_track_cfg_read(cfg, &cfg_local);
    cfg = &cfg_local;
    if (cfg->name.len == 0 || !cfg->name.data) return MOQ_ERR_INVAL;
    if (cfg->media_type != MOQ_MEDIA_TYPE_VIDEO &&
        cfg->media_type != MOQ_MEDIA_TYPE_AUDIO)
        return MOQ_ERR_INVAL;
    bool is_ts = cfg->packaging == MOQ_MEDIA_PACKAGING_MPEG2TS;
    bool is_lm = cfg->packaging == MOQ_MEDIA_PACKAGING_LOCMAF;
    if (cfg->packaging != MOQ_MEDIA_PACKAGING_RAW &&
        cfg->packaging != MOQ_MEDIA_PACKAGING_CMAF && !is_ts && !is_lm)
        return MOQ_ERR_INVAL;
#ifndef MOQ_SERVICE_HAVE_MPEG2TS
    if (is_ts) return MOQ_ERR_UNSUPPORTED;   /* not in this build */
#endif
#ifndef MOQ_SERVICE_HAVE_LOCMAF
    if (is_lm) return MOQ_ERR_UNSUPPORTED;   /* not in this build */
#endif
    /* The LOCMAF packaging version (see moq_media_track_cfg_t.
     * locmaf_version). */
    uint32_t lm_version = 0;
    if (!is_lm && cfg->locmaf_version != 0) return MOQ_ERR_INVAL;
#ifdef MOQ_SERVICE_HAVE_LOCMAF
    if (is_lm) {
        lm_version = cfg->locmaf_version ? cfg->locmaf_version
                                         : MOQ_LOCMAF_VERSION_0_3;
        if (lm_version != MOQ_LOCMAF_VERSION_0_3 &&
            lm_version != MOQ_LOCMAF_VERSION_0_4)
            return MOQ_ERR_UNSUPPORTED;
        /* The revision is fixed at creation: read without the lock. */
        if (lm_version == MOQ_LOCMAF_VERSION_0_4 &&
            s->catalog_revision != MOQ_MSF_REVISION_02)
            return MOQ_ERR_INVAL;
    }
#endif
    const moq_msf_mpeg2ts_t *ts_rec = NULL;
    const moq_msf_track_supplement_t *supp_rec = NULL;
    {
        /* The revision is fixed at creation: read without the lock. */
        moq_result_t erc = sender_check_extensions(cfg, s->catalog_revision,
                                                   &ts_rec, &supp_rec);
        if (erc < 0) return erc;
    }
    /* Every optional span must be coherent: a non-zero length with a NULL
     * data pointer would crash the deep-copy below. */
    if ((cfg->codec.len && !cfg->codec.data) ||
        (cfg->init_data.len && !cfg->init_data.data) ||
        (cfg->role.len && !cfg->role.data) ||
        (cfg->lang.len && !cfg->lang.data) ||
        (cfg->label.len && !cfg->label.data) ||
        (cfg->channel_config.len && !cfg->channel_config.data) ||
        (cfg->track_properties.len && !cfg->track_properties.data))
        return MOQ_ERR_INVAL;
    /* MSF-01: an audio/video track has an inherent codec, so it MUST carry the
     * conditional catalog fields for that codec -- the sender never emits a
     * track that is invalid by construction. codec (5.2.18) and maximum bitrate
     * (5.2.22) are required for both media types; samplerate (5.2.28) and
     * channelConfig (5.2.29) are additionally required for audio. media_type is
     * always VIDEO or AUDIO here (checked above). Generated timeline tracks
     * (.sap/.timeline) are synthesized on a separate internal path and never
     * reach this public entry, so they remain exempt. */
    /* A catalog role of "audio" (5.2.6) makes it an audio track too, the
     * way the catalog encoder judges it. */
    bool audio = cfg->media_type == MOQ_MEDIA_TYPE_AUDIO ||
                 (cfg->role.len == 5 && memcmp(cfg->role.data, "audio", 5) == 0);
    /* An MPEG2TS track is a multiplex: it has no inherent codec, and
     * samplerate / channelConfig describe one elementary stream, not it. */
    if (cfg->codec.len == 0 && !is_ts) return MOQ_ERR_INVAL;   /* 5.2.18 */
    if (cfg->bitrate == 0) return MOQ_ERR_INVAL;         /* 5.2.22 max bitrate */
    if (audio && !is_ts) {
        if (cfg->samplerate == 0) return MOQ_ERR_INVAL;          /* 5.2.28 */
        if (cfg->channel_config.len == 0) return MOQ_ERR_INVAL;  /* 5.2.29 */
    }
    /* CMSF-01 3.1 requires the CMAF header in the catalog on every
     * transport. Refuse missing init before allocation or registration,
     * including unresolved AUTO. Object validation opt-out does not waive it. */
    /* A LOCMAF track's header is a CMAF Header, carried the same way
     * (draft-einarsson-moq-locmaf-01 and -02 section 6). */
    if ((cfg->packaging == MOQ_MEDIA_PACKAGING_CMAF || is_lm) &&
        cfg->init_data.len == 0)
        return MOQ_ERR_INVAL;
    /* contentProtectionRefIDs: each id must be coherent AND resolve to a
     * configured root contentProtections entry (catalog coherence, not DRM
     * semantics). Root entries are immutable after construction, so this read
     * needs no lock. */
    if (cfg->content_protection_ref_id_count > 0 &&
        !cfg->content_protection_ref_ids)
        return MOQ_ERR_INVAL;
    /* The index product must be representable before a single id is read: an
     * intrinsically impossible count is refused, not traversed. */
    if (!sender_product_fits(cfg->content_protection_ref_id_count,
                             sizeof(moq_bytes_t)))
        return MOQ_ERR_INVAL;
    SENDER_REFS_WALK_HOOK(cfg->content_protection_ref_id_count);
    for (size_t i = 0; i < cfg->content_protection_ref_id_count; i++) {
        moq_bytes_t ref = cfg->content_protection_ref_ids[i];
        if (ref.len == 0 || !ref.data) return MOQ_ERR_INVAL;
        if (!sender_has_cp_ref(s, ref)) return MOQ_ERR_INVAL;
    }
    /* Derive every allocation size now, with the other cfg-shape checks and
     * before any state check, allocation, copy or registration. */
    track_sizes_t sz;
    {
        moq_result_t drc = track_derive_sizes(cfg, &sz);
        if (drc < 0) return drc;
    }
    if (!sender_utf8_valid(cfg->label)) return MOQ_ERR_INVAL;
    /* MSF §5.2.35: trackDuration MUST NOT appear on a live track. */
    if (cfg->has_track_duration && cfg->is_live) return MOQ_ERR_INVAL;
    /* Also when no version is known yet to check the properties against. */
    if (cfg->group_order > MOQ_GROUP_ORDER_DESCENDING) return MOQ_ERR_INVAL;

    /* A terminal sender (fatal, or its endpoint closed) registers nothing:
     * checked here outside s->mu (sender_terminal takes it), and again inside
     * the registration critical section below with the ep->mu-free probe, so
     * a transition in between cannot slip a track in. */
    if (sender_terminal(s)) return MOQ_ERR_CLOSED;

    /* add_track is legal both before and after READY : a post-ready add
     * registers the track and triggers an independent catalog republish. Once
     * completion has been requested (§11.3) the sender is terminal. */
    pthread_mutex_lock(&s->mu);
    if (s->fatal) { pthread_mutex_unlock(&s->mu); return MOQ_ERR_CLOSED; }
    if (s->completing || s->unpublishing) {
        pthread_mutex_unlock(&s->mu);
        return MOQ_ERR_WRONG_STATE;
    }
    moq_version_t negotiated = s->transport_version;
    bool loc05_ok = sender_loc05_track_input_ok_locked(s);
    pthread_mutex_unlock(&s->mu);
    SENDER_ADD_TRACK_GAP_HOOK();

    /* Typed LOC-05 Track Properties, refused before anything is allocated
     * or registered (see moq_media_track_cfg_t.track_loc_ext). Whenever such
     * input is acceptable the properties are certainly draft-22 LOC-05, so the
     * app's own track_properties are checked as LOC-05 as well. */
    const moq_loc_ext_t *tx = cfg->track_loc_ext;
    if (tx) {
        if (tx->struct_size < MOQ_LOC_EXT_V0_SIZE ||
            (tx->present & ~MOQ_LOC_EXT_PRESENT_MASK))
            return MOQ_ERR_INVAL;
        if (!(tx->present & MOQ_LOC_EXT_HAS_CODEC_STRING)) tx = NULL;
    }
    if (tx) {
        if (cfg->packaging != MOQ_MEDIA_PACKAGING_RAW) return MOQ_ERR_INVAL;
        if (!loc05_ok) return MOQ_ERR_UNSUPPORTED;
        moq_bytes_t c = tx->codec_string;
        if (c.len != cfg->codec.len ||
            (c.len && (!c.data || memcmp(c.data, cfg->codec.data, c.len) != 0)))
            return MOQ_ERR_INVAL;
        /* The LOC encoder is the one authority on an acceptable Codec String. */
        moq_loc_metadata_t none;
        moq_loc_metadata_init_sized(&none, sizeof(none));
        moq_rcbuf_t *probe = NULL;
        moq_result_t prc = moq_loc_encode_metadata_ex(&s->alloc,
            MOQ_VERSION_DRAFT_22, MOQ_LOC_PROFILE_05, &none, tx, &probe);
        if (probe) moq_rcbuf_decref(probe);
        if (prc != MOQ_OK) return prc == MOQ_ERR_NOMEM ? prc : MOQ_ERR_INVAL;
    }
    if (loc05_ok && cfg->track_properties.len) {
        moq_loc_metadata_t pm;
        moq_loc_ext_t pe;
        if (moq_loc_parse_metadata_ex(MOQ_VERSION_DRAFT_22, MOQ_LOC_PROFILE_05,
                                      cfg->track_properties, &pm, sizeof(pm),
                                      &pe, sizeof(pe)) != MOQ_OK)
            return MOQ_ERR_INVAL;
        if (tx && (pe.present & MOQ_LOC_EXT_HAS_CODEC_STRING))
            return MOQ_ERR_INVAL;
    }
    track_codec_insert_t ins = {0};
    size_t merged_len = cfg->track_properties.len;
    if (tx) {
        if (!track_codec_insert_plan(cfg->track_properties, &ins) ||
            !track_codec_merged_len(cfg->track_properties, &ins,
                                    tx->codec_string, &merged_len))
            return MOQ_ERR_INVAL;
        /* The merged block replaces the app's in the strings buffer. It may
         * be the shorter one: the following property's Delta Type is
         * re-encoded in its shortest form, and the app's need not be. */
        sz.strings -= cfg->track_properties.len;
        if (!sender_sum_fits(&sz.strings, merged_len)) return MOQ_ERR_INVAL;
    }

    /* Track Properties are checked here, as the publisher facade will check
     * them, so an unpublishable set is refused at the call rather than
     * failing the sender when the track activates: against the negotiated
     * version once known, before that against every version the endpoint
     * offers (any may be negotiated). */
    if (merged_len > 0 || cfg->dynamic_groups ||
        cfg->group_order != MOQ_GROUP_ORDER_DEFAULT) {
        /* What will be stated: the app's set, with a typed Codec String
         * merged in (a scratch copy freed before anything else happens). */
        moq_bytes_t props = cfg->track_properties;
        uint8_t *merged = NULL;
        if (tx) {
            merged = (uint8_t *)s->alloc.alloc(merged_len, s->alloc.ctx);
            if (!merged) return MOQ_ERR_NOMEM;
            track_codec_merge(cfg->track_properties, &ins, tx->codec_string,
                              merged, merged_len);
            props = (moq_bytes_t){ merged, merged_len };
        }
        moq_version_t versions[MOQ_ENDPOINT_MAX_VERSIONS];
        size_t nv = 1;
        if (negotiated) versions[0] = negotiated;
        else nv = moq_endpoint_offered_versions_internal(s->ep, versions,
                                                         MOQ_ENDPOINT_MAX_VERSIONS);
        moq_result_t vrc = MOQ_OK;
        for (size_t i = 0; i < nv && i < MOQ_ENDPOINT_MAX_VERSIONS; i++) {
            vrc = moq_core_internal_track_properties_validate(
                versions[i], props.data, props.len, cfg->dynamic_groups,
                cfg->group_order);
            if (vrc == MOQ_ERR_INVAL || vrc == MOQ_ERR_NOMEM) break;
            vrc = MOQ_OK;
        }
        if (merged) s->alloc.free(merged, merged_len, s->alloc.ctx);
        if (vrc != MOQ_OK) return vrc;
    }

    /* Deep-copy every span into one buffer so the cfg need not outlive the
     * call and the catalog encode borrows stable bytes. The contentProtection
     * ref-id bytes share that buffer; their moq_bytes_t[] index is a separate
     * (aligned) allocation. */
    size_t ncpref = cfg->content_protection_ref_id_count;
    size_t need = sz.strings;          /* derived and checked above */
    moq_media_track_t *t = (moq_media_track_t *)s->alloc.alloc(
        sizeof(*t), s->alloc.ctx);
    uint8_t *buf = need ? (uint8_t *)s->alloc.alloc(need, s->alloc.ctx) : NULL;
    moq_bytes_t *cprefs = ncpref
        ? (moq_bytes_t *)s->alloc.alloc(sz.cpref_index, s->alloc.ctx)
        : NULL;
    if (!t || (need && !buf) || (ncpref && !cprefs)) {
        if (t) s->alloc.free(t, sizeof(*t), s->alloc.ctx);
        if (buf) s->alloc.free(buf, need, s->alloc.ctx);
        if (cprefs) s->alloc.free(cprefs, sz.cpref_index, s->alloc.ctx);
        return MOQ_ERR_NOMEM;
    }
    memset(t, 0, sizeof(*t));
    t->strings = buf;
    t->strings_size = need;
    t->cp_ref_ids = cprefs;
    t->cp_ref_id_count = ncpref;
    size_t off = 0;
#define COPY_SPAN(dst, src) do { \
        if ((src).len) { memcpy(buf + off, (src).data, (src).len); \
            (dst) = (moq_bytes_t){ buf + off, (src).len }; off += (src).len; } \
    } while (0)
    COPY_SPAN(t->name, cfg->name);
    COPY_SPAN(t->codec, cfg->codec);
    COPY_SPAN(t->init_data, cfg->init_data);
    COPY_SPAN(t->role, cfg->role);
    COPY_SPAN(t->lang, cfg->lang);
    COPY_SPAN(t->label, cfg->label);
    COPY_SPAN(t->channel_config, cfg->channel_config);
    if (tx) {
        track_codec_merge(cfg->track_properties, &ins, tx->codec_string,
                          buf + off, merged_len);
        t->track_properties = (moq_bytes_t){ buf + off, merged_len };
        off += merged_len;
    } else {
        COPY_SPAN(t->track_properties, cfg->track_properties);
    }
#undef COPY_SPAN
    /* Read from the owned copy. Only a RAW track of a sender that can
     * synthesize LOC-04 (AUTO) needs it; it gates typed capture times in
     * write(). */
    if (cfg->packaging == MOQ_MEDIA_PACKAGING_RAW && s->companion_auto)
        t->track_scale = sender_track_scale_of(t->track_properties);
    /* contentProtection ref ids: copy bytes into the shared buffer, index via
     * the dedicated array (validated above; each ref.len > 0). */
    for (size_t i = 0; i < ncpref; i++) {
        moq_bytes_t r = cfg->content_protection_ref_ids[i];
        memcpy(buf + off, r.data, r.len);
        cprefs[i] = (moq_bytes_t){ buf + off, r.len };
        off += r.len;
    }
    t->media_type = cfg->media_type;
    t->packaging = cfg->packaging;
    /* A TS track's timing travels in the packets: its catalog carries a
     * timescale only when the app gives one. */
    t->timescale = cfg->timescale ? cfg->timescale : is_ts ? 0u : 1000000u;
    t->is_live = cfg->is_live;
    t->has_track_duration = cfg->has_track_duration;
    t->track_duration_ms = cfg->track_duration_ms;
    t->has_alt_group = cfg->has_alt_group;
    t->alt_group = cfg->alt_group;
    t->has_publisher_priority = cfg->has_publisher_priority;
    t->publisher_priority = cfg->publisher_priority;
    t->has_render_group = cfg->has_render_group;
    t->render_group = cfg->render_group;
    t->has_label = cfg->has_label;
    t->group_order = cfg->group_order;
    t->has_max_grp_sap = cfg->has_max_grp_sap;
    t->max_grp_sap = cfg->max_grp_sap;
    t->has_max_obj_sap = cfg->has_max_obj_sap;
    t->max_obj_sap = cfg->max_obj_sap;
    t->dynamic_groups = cfg->dynamic_groups;

    /* Parse a CMAF init segment once to cache its track_ID, so CMAF
     * validation can check object track_IDs against the init (CMSF §3.3), and
     * to enforce protected-track coherence (below). A non-CMAF track or an
     * unparseable init simply leaves the track_ID absent. */
    bool cmaf_init_parsed = false;
    moq_cmaf_init_info_t ii;
    moq_cmaf_init_info_init(&ii);
    if ((t->packaging == MOQ_MEDIA_PACKAGING_CMAF || is_lm) && t->init_data.len > 0) {
        cmaf_init_parsed = (moq_cmaf_parse_init_sized(t->init_data, &ii, sizeof(ii)) == MOQ_OK);
        if (cmaf_init_parsed && ii.track_id != 0) {
            t->has_cmaf_init_track_id = true;
            t->cmaf_init_track_id = ii.track_id;
        }
    }

    /* CMSF §4.2: a CMAF track that declares contentProtectionRefIDs is
     * CENC-encrypted (§4.1.2), so its init data MUST carry the CENC boxes
     * (sinf/schm/schi/tenc). Authoring an encrypted track without protected
     * init would emit an internally inconsistent catalog, so this is always-on
     * catalog coherence -- like the ref-id-resolution check above -- not gated
     * under validate_cmaf. (No defaultKID<->tenc comparison or DRM semantics.) */
    if ((t->packaging == MOQ_MEDIA_PACKAGING_CMAF || is_lm) && ncpref > 0) {
        if (t->init_data.len == 0 || !cmaf_init_parsed || !ii.has_cenc) {
            track_free(s, t);
            return MOQ_ERR_INVAL;
        }
    }
    t->width = cfg->width;
    t->height = cfg->height;
    t->framerate_millis = cfg->framerate_millis;
    t->samplerate = cfg->samplerate;
    t->bitrate = cfg->bitrate;

    /* The packaging-extension records, and an MPEG2TS track's own rules. */
    t->lm_version = lm_version;
    {
        moq_result_t xrc = sender_copy_extensions(s, t, ts_rec, supp_rec);
        if (xrc == MOQ_OK && is_ts) xrc = sender_ts_prepare(s, t, cfg);
        /* A LOCMAF track's encoder, from its CMAF Header, before anything
         * is registered. */
        if (xrc == MOQ_OK && is_lm) xrc = sender_lm_prepare(s, t);
        if (xrc < 0) { track_free(s, t); return xrc; }
    }

    /* Build the generated timeline siblings before the lock (they borrow the
     * media track's stable name bytes). A media track may opt into both the SAP
     * eventtimeline and the MSF media timeline; each is an independent generated
     * track. Registered atomically with the media track below so a collision /
     * NOMEM leaves the sender unchanged. */
    moq_media_track_t *tl = NULL;    /* SAP eventtimeline "<name>.sap" */
    moq_media_track_t *mtl = NULL;   /* media timeline "<name>.timeline" */
    if (cfg->emit_sap_timeline) {
        tl = sender_make_timeline(s, t, cfg->sap_timeline_history_groups, false,
                                  sz.sap_name);
        if (!tl) { track_free(s, t); return MOQ_ERR_NOMEM; }
        t->sap_timeline = tl;
    }
    if (cfg->emit_media_timeline) {
        mtl = sender_make_timeline(s, t, cfg->media_timeline_history_groups,
                                   true, sz.mt_name);
        if (!mtl) {
            if (tl) track_free(s, tl);
            track_free(s, t);
            return MOQ_ERR_NOMEM;
        }
        t->media_timeline = mtl;
    }

    /* An MSF-02 sender refuses, before registering anything, a track that
     * its catalog could not carry, and ties each generated timeline to its
     * media track (track_in_catalog). */
    if (s->catalog_revision == MOQ_MSF_REVISION_02) {
        moq_media_track_t *probe[3] = { t, NULL, NULL };
        size_t np = 1;
        if (tl) probe[np++] = tl;
        if (mtl) probe[np++] = mtl;
        moq_result_t prc = sender_catalog_probe_r02(s, probe, np);
        if (prc != MOQ_OK) {
            if (mtl) track_free(s, mtl);
            if (tl) track_free(s, tl);
            track_free(s, t);
            return prc;
        }
        if (tl) tl->catalog_needs = t;
        if (mtl) mtl->catalog_needs = t;
    }

    pthread_mutex_lock(&s->mu);
    /* Re-check terminal state under the lock (ep->mu-free probe: s->mu is
     * held and the hook order is ep->mu -> s->mu). */
    if (s->fatal || sender_ep_closed(s)) {
        pthread_mutex_unlock(&s->mu);
        if (mtl) track_free(s, mtl);
        if (tl) track_free(s, tl);
        track_free(s, t);
        return MOQ_ERR_CLOSED;
    }
    /* Post-ready same-name reuse: if a removed track with this name is still
     * tearing down, the replacement must wait so the removal generation is
     * published first (and its publisher track is freed before the new one
     * registers). Retryable -- the caller re-adds once teardown completes. */
    if (s->ready &&
        (removed_samename_pending(s, t->name) ||
         (tl && removed_samename_pending(s, tl->name)) ||
         (mtl && removed_samename_pending(s, mtl->name)))) {
        pthread_mutex_unlock(&s->mu);
        if (mtl) track_free(s, mtl);
        if (tl) track_free(s, tl);
        track_free(s, t);
        return MOQ_ERR_WOULD_BLOCK;
    }
    /* Catalog coherence: no duplicate track names. This rejects both an app
     * track whose name collides with an existing track (including a previously
     * generated "<x>.sap" / "<x>.timeline") and a generated timeline name that
     * collides with an existing app track. An MSF-02 catalog also carries one
     * accessibleWindowTime per altGroup. */
    if (sender_name_taken(s, t->name) ||
        (tl && sender_name_taken(s, tl->name)) ||
        (mtl && sender_name_taken(s, mtl->name)) ||
        (s->catalog_revision == MOQ_MSF_REVISION_02 &&
         !sender_alt_window_ok(s, t))) {
        pthread_mutex_unlock(&s->mu);
        if (mtl) track_free(s, mtl);
        if (tl) track_free(s, tl);
        track_free(s, t);
        return MOQ_ERR_INVAL;
    }
    /* A post-ready add needs a catalog generation to advertise it. */
    if (!sender_catalog_group_available(s)) {
        pthread_mutex_unlock(&s->mu);
        if (mtl) track_free(s, mtl);
        if (tl) track_free(s, tl);
        track_free(s, t);
        return MOQ_ERR_LIMIT;
    }
    if (!sender_assign_init_ref(s, t) || !sender_tracks_push(s, t)) {
        pthread_mutex_unlock(&s->mu);
        if (mtl) track_free(s, mtl);
        if (tl) track_free(s, tl);
        track_free(s, t);
        return MOQ_ERR_NOMEM;
    }
    if (tl && !sender_tracks_push(s, tl)) {
        /* Roll the media track back out so nothing is half-registered. */
        s->track_count--;
        pthread_mutex_unlock(&s->mu);
        if (mtl) track_free(s, mtl);
        track_free(s, tl);
        track_free(s, t);
        return MOQ_ERR_NOMEM;
    }
    if (mtl && !sender_tracks_push(s, mtl)) {
        /* Roll back the media track (and the SAP sibling if pushed). */
        s->track_count -= tl ? 2 : 1;
        pthread_mutex_unlock(&s->mu);
        track_free(s, mtl);
        if (tl) track_free(s, tl);
        track_free(s, t);
        return MOQ_ERR_NOMEM;
    }
    /* Startup can retain the initial catalog before a blocked PUBLISH. Keep
     * mutations in that interval just like post-ready mutations. */
    bool wake = s->ready || s->tracks_frozen;
    if (s->ready || s->tracks_frozen) s->catalog_dirty = true;
    pthread_mutex_unlock(&s->mu);
    if (wake && s->ep) moq_endpoint_wake(s->ep);
    *out = t;
    return MOQ_OK;
}


moq_result_t moq_media_sender_end_track(moq_media_sender_t *s,
                                        moq_media_track_t *track)
{
    if (!s || !track) return MOQ_ERR_INVAL;
    if (moq_endpoint_interrupted_internal(s->ep)) return MOQ_ERR_INTERRUPTED;
    if (sender_terminal(s)) return MOQ_ERR_CLOSED;

    pthread_mutex_lock(&s->mu);
    if (s->fatal) { pthread_mutex_unlock(&s->mu); return MOQ_ERR_CLOSED; }

    bool owned = false;
    for (size_t i = 0; i < s->track_count; i++)
        if (s->tracks[i] == track) { owned = true; break; }
    /* A generated timeline ends with its media track. */
    if (!owned || track_is_generated_timeline(track)) {
        pthread_mutex_unlock(&s->mu);
        return MOQ_ERR_INVAL;
    }

    /* A removed track is terminal: it is being torn down (END_OF_TRACK + pub
     * removal) by the hook, so end_track is refused rather than queuing a
     * terminal marker the drain would drop. */
    if (track->removed || track->auth_failed || s->completing ||
        s->unpublishing) {
        pthread_mutex_unlock(&s->mu);
        return MOQ_ERR_WRONG_STATE;
    }

    /* Idempotent: a second end_track is a no-op success (the terminal is
     * already queued/sent). */
    if (track->end_requested) { pthread_mutex_unlock(&s->mu); return MOQ_OK; }

#ifdef MOQ_SERVICE_HAVE_MPEG2TS
    /* A byte-stream TS track ends its source first: the Objects held back,
     * then the packetizer's last ones, each through the normal admission. A
     * WOULD_BLOCK on the way is retried by the next end_track. */
    if (track->ts) {
        sender_ts_t *ts = (sender_ts_t *)track->ts;
        if (ts->busy) { pthread_mutex_unlock(&s->mu); return MOQ_ERR_WRONG_STATE; }
        ts->busy = true;
        bool queued_any = false;
        moq_result_t rc = sender_ts_queue(s, track, ts->parked, &ts->parked_n,
                                          &queued_any);
        if (rc == MOQ_OK && !ts->ending) {
            ts->ending = true;
            if (moq_mpeg2ts_packetizer_flush(&ts->pz) != MOQ_OK)
                rc = MOQ_ERR_INTERNAL;
            else
                rc = sender_ts_queue_staged(s, track, &queued_any);
        }
        ts->busy = false;
        /* MOQ_ERR_NOMEM (a last Object lost) is reported like any other
         * failure: the track is not ended yet, and the next end_track
         * queues the END_OF_TRACK. */
        if (rc != MOQ_OK) {
            bool wake = queued_any && s->ready;
            pthread_mutex_unlock(&s->mu);
            if (wake) moq_endpoint_wake(s->ep);
            return rc;
        }
        /* A partial packet is not a packet: discarded and counted. */
        ts->partial_bytes_discarded += ts->carry_len;
        ts->carry_len = 0;
    }
#endif

    /* The terminal marker needs one slot against the ACTIVE queue OBJECT bound
     * -- the same bound write() is held to (preq_fits) -- not against the
     * larger physical allocation, which is an implementation detail. It is a
     * zero-byte entry, so the byte budget does not apply. Nothing is latched
     * on refusal: end_requested stays clear and the caller retries. */
    if ((s->preq_tail - s->preq_head) >= active_obj_cap(s)) {
        pthread_mutex_unlock(&s->mu);
        return MOQ_ERR_WOULD_BLOCK;   /* queue full; retry after it drains */
    }

    sender_preq_entry_t *e = &s->preq[s->preq_tail % s->ring_cap];
    memset(e, 0, sizeof(*e));
    e->track = track;
    e->is_end = true;
    e->group_seq = track->group_seq;
    s->preq_tail++;
    preq_note_enqueued(s, e);   /* a marker is not queued media */

    track->end_requested = true;
    track->group_open = false;   /* no further objects open a group */
    bool wake = s->ready;
    pthread_mutex_unlock(&s->mu);

    moq_endpoint_note_end(s->ep);
    if (wake)
        moq_endpoint_wake(s->ep);
    return MOQ_OK;
}


moq_result_t moq_media_sender_remove_track(moq_media_sender_t *s,
                                           moq_media_track_t *track)
{
    if (!s || !track) return MOQ_ERR_INVAL;
    if (s->ep && moq_endpoint_interrupted_internal(s->ep)) return MOQ_ERR_INTERRUPTED;
    if (sender_terminal(s)) return MOQ_ERR_CLOSED;

    pthread_mutex_lock(&s->mu);
    if (s->fatal) { pthread_mutex_unlock(&s->mu); return MOQ_ERR_CLOSED; }

    bool owned = false;
    for (size_t i = 0; i < s->track_count; i++)
        if (s->tracks[i] == track) { owned = true; break; }
    if (!owned) { pthread_mutex_unlock(&s->mu); return MOQ_ERR_INVAL; }

    /* A generated/internal track (SAP or media timeline) is not user-removable:
     * it is coupled to its media track and removed with it. */
    if (track_is_generated_timeline(track)) {
        pthread_mutex_unlock(&s->mu);
        return MOQ_ERR_INVAL;
    }
    /* Removing an already-removed handle is a terminal-state error (the handle
     * stays valid but inert until sender destroy), and so is removing one
     * after complete(). */
    if (track->removed || s->completing || s->unpublishing) {
        pthread_mutex_unlock(&s->mu);
        return MOQ_ERR_WRONG_STATE;
    }
    if (!sender_catalog_group_available(s)) {
        pthread_mutex_unlock(&s->mu);
        return MOQ_ERR_LIMIT;   /* no Group ID left for the removal catalog */
    }

    track->removed = true;
    if (track->sap_timeline) track->sap_timeline->removed = true;  /* couple */
    if (track->media_timeline) track->media_timeline->removed = true;  /* couple */
    if (track->app_timeline) track->app_timeline->removed = true;  /* couple */
    /* A startup PUBLISH can be admission-blocked after retaining the initial
     * catalog. Remember changes in that interval as well as after readiness. */
    bool wake = s->ready || s->tracks_frozen;
    if (s->ready || s->tracks_frozen) s->catalog_dirty = true;
    pthread_mutex_unlock(&s->mu);

    if (wake && s->ep)
        moq_endpoint_wake(s->ep);
    return MOQ_OK;
}


#define SENDER_DEFAULT_EVENT_HISTORY 16u

void moq_media_event_track_cfg_init_sized(moq_media_event_track_cfg_t *cfg,
                                          size_t cfg_size)
{
    if (!cfg) return;
    size_t n = cfg_size < sizeof(*cfg) ? cfg_size : sizeof(*cfg);
    if (n < sizeof(cfg->struct_size)) return;  /* too small to even stamp */
    memset(cfg, 0, n);
    cfg->struct_size = (uint32_t)n;
}

moq_result_t moq_media_sender_add_event_track(
    moq_media_sender_t *s, moq_media_track_t *media,
    const moq_media_event_track_cfg_t *cfg_in, moq_media_track_t **out)
{
    if (out) *out = NULL;
    if (!s || !media || !cfg_in || !out) return MOQ_ERR_INVAL;
    moq_media_event_track_cfg_t cfg;
    memset(&cfg, 0, sizeof(cfg));
    uint32_t sz;
    memcpy(&sz, cfg_in, sizeof(sz));
    if (sz < MOQ_MEDIA_EVENT_TRACK_CFG_V0_SIZE) return MOQ_ERR_INVAL;
    memcpy(&cfg, cfg_in, sz < sizeof(cfg) ? sz : sizeof(cfg));
    if (!cfg.name.data || cfg.name.len == 0 ||
        !cfg.event_type.data || cfg.event_type.len == 0)
        return MOQ_ERR_INVAL;
    if (cfg.name.len > SIZE_MAX / 2 || cfg.event_type.len > SIZE_MAX / 2)
        return MOQ_ERR_INVAL;
    /* MSF-01 8.3: each Group MUST start with all the records so far. The
     * revision is fixed at creation: read without the lock. */
    if (s->catalog_revision != MOQ_MSF_REVISION_02) return MOQ_ERR_INVAL;
    if (s->ep && moq_endpoint_interrupted_internal(s->ep))
        return MOQ_ERR_INTERRUPTED;
    if (sender_terminal(s)) return MOQ_ERR_CLOSED;

    uint32_t hist = cfg.history ? cfg.history : SENDER_DEFAULT_EVENT_HISTORY;
    if (!sender_product_fits(hist, sizeof(moq_rcbuf_t *))) return MOQ_ERR_INVAL;
    size_t slen = cfg.name.len + cfg.event_type.len;
    moq_media_track_t *tl = (moq_media_track_t *)s->alloc.alloc(sizeof(*tl), s->alloc.ctx);
    uint8_t *nbuf = (uint8_t *)s->alloc.alloc(slen, s->alloc.ctx);
    moq_bytes_t *deps = (moq_bytes_t *)s->alloc.alloc(sizeof(moq_bytes_t), s->alloc.ctx);
    moq_rcbuf_t **q = (moq_rcbuf_t **)s->alloc.alloc(hist * sizeof(*q), s->alloc.ctx);
    if (!tl || !nbuf || !deps || !q) {
        if (tl) s->alloc.free(tl, sizeof(*tl), s->alloc.ctx);
        if (nbuf) s->alloc.free(nbuf, slen, s->alloc.ctx);
        if (deps) s->alloc.free(deps, sizeof(moq_bytes_t), s->alloc.ctx);
        if (q) s->alloc.free(q, hist * sizeof(*q), s->alloc.ctx);
        return MOQ_ERR_NOMEM;
    }
    memset(tl, 0, sizeof(*tl));
    memset(q, 0, hist * sizeof(*q));
    memcpy(nbuf, cfg.name.data, cfg.name.len);
    memcpy(nbuf + cfg.name.len, cfg.event_type.data, cfg.event_type.len);
    tl->strings = nbuf;
    tl->strings_size = slen;
    tl->name = (moq_bytes_t){ nbuf, cfg.name.len };
    tl->app_event_type = (moq_bytes_t){ nbuf + cfg.name.len, cfg.event_type.len };
    tl->is_app_timeline = true;
    tl->ev_q = q;
    tl->ev_cap = hist;
    tl->depends = deps;
    tl->depends_count = 1;

    pthread_mutex_lock(&s->mu);
    bool owned = false;
    for (size_t i = 0; i < s->track_count; i++)
        if (s->tracks[i] == media) { owned = true; break; }
    moq_result_t rc = MOQ_OK;
    if (s->fatal || sender_ep_closed(s))
        rc = MOQ_ERR_CLOSED;
    else if (s->completing || s->unpublishing)
        rc = MOQ_ERR_WRONG_STATE;
    else if (!owned || media->is_catalog || track_is_generated_timeline(media) ||
             media->removed || media->auth_failed || media->app_timeline)
        rc = MOQ_ERR_INVAL;
    else if (s->ready && removed_samename_pending(s, tl->name))
        rc = MOQ_ERR_WOULD_BLOCK;
    else if (sender_name_taken(s, tl->name))
        rc = MOQ_ERR_INVAL;
    else if (!sender_catalog_group_available(s))
        rc = MOQ_ERR_LIMIT;
    if (rc == MOQ_OK) {
        deps[0] = media->name;   /* stable for the sender's life */
        tl->is_live = media->is_live;
        tl->ev_media = media;
        /* As in add_track: refuse here what the MSF-02 catalog could not
         * carry, not on the network thread. */
        moq_media_track_t *probe[2] = { media, tl };
        rc = sender_catalog_probe_r02(s, probe, 2);
        tl->catalog_needs = media;
        if (rc == MOQ_OK && !sender_tracks_push(s, tl)) rc = MOQ_ERR_NOMEM;
    }
    if (rc != MOQ_OK) {
        pthread_mutex_unlock(&s->mu);
        track_free(s, tl);
        return rc;
    }
    media->app_timeline = tl;
    bool wake = s->ready || s->tracks_frozen;
    if (wake) s->catalog_dirty = true;
    pthread_mutex_unlock(&s->mu);
    if (wake && s->ep) moq_endpoint_wake(s->ep);
    *out = tl;
    return MOQ_OK;
}


moq_result_t moq_media_sender_write_event(
    moq_media_sender_t *s, moq_media_track_t *track,
    const uint8_t *payload, size_t len)
{
    if (!s || !track || !payload || len == 0) return MOQ_ERR_INVAL;
    if (s->ep && moq_endpoint_interrupted_internal(s->ep))
        return MOQ_ERR_INTERRUPTED;
    if (sender_terminal(s)) return MOQ_ERR_CLOSED;
    moq_rcbuf_t *buf = NULL;
    moq_result_t rc = moq_rcbuf_create(&s->alloc, payload, len, &buf);
    if (rc != MOQ_OK) return rc;

    pthread_mutex_lock(&s->mu);
    bool owned = false;
    for (size_t i = 0; i < s->track_count; i++)
        if (s->tracks[i] == track) { owned = true; break; }
    if (!owned || !track->is_app_timeline) rc = MOQ_ERR_INVAL;
    else if (s->fatal) rc = MOQ_ERR_CLOSED;
    else if (track->removed || track->auth_failed || s->completing ||
             s->unpublishing)
        rc = MOQ_ERR_WRONG_STATE;
    else {
        bool full = track->ev_count == track->ev_cap;
        uint64_t next = track->ev_started ? track->ev_next_group
                                          : sender_group_base(s);
        /* What goes out before this record, once a full queue has dropped
         * its oldest. */
        uint64_t ahead = (uint64_t)track->ev_count - (full ? 1 : 0) +
                         (track->tl_pend ? 1 : 0);
        if (full && track->ev_demand) rc = MOQ_ERR_WOULD_BLOCK;
        else if (next > MOQ_QUIC_VARINT_MAX ||
                 ahead > MOQ_QUIC_VARINT_MAX - next)
            rc = MOQ_ERR_LIMIT;
    }
    if (rc != MOQ_OK) {
        pthread_mutex_unlock(&s->mu);
        moq_rcbuf_decref(buf);
        return rc;
    }
    if (track->ev_count == track->ev_cap) {   /* no demand: drop the oldest */
        moq_rcbuf_decref(track->ev_q[track->ev_head]);
        track->ev_q[track->ev_head] = NULL;
        track->ev_head = (track->ev_head + 1) % track->ev_cap;
        track->ev_count--;
    }
    track->ev_q[(track->ev_head + track->ev_count) % track->ev_cap] = buf;
    track->ev_count++;
    bool wake = s->ready;
    pthread_mutex_unlock(&s->mu);
    if (wake && s->ep) moq_endpoint_wake(s->ep);
    return MOQ_OK;
}
