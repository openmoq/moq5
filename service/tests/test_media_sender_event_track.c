/* Application event timelines (moq_media_sender_add_event_track) through the
 * production hook, publisher and a SimPair subscriber:
 *   - with no media Group open the first record takes the sender's first Group
 *     ID, and records follow at consecutive Groups;
 *   - a full queue refuses a record while the track has demand, and drops the
 *     oldest when it has none;
 *   - end_track() refuses the event track, which keeps working;
 *   - unpublish() refuses new event tracks and records, and finishes the event
 *     track after its media track;
 *   - a written Group's end that was refused goes out without demand, so
 *     complete() finishes after the last subscriber left;
 *   - no record is accepted past the last Group ID;
 *   - the cfg's sizes, and a name the MSF-02 catalog cannot carry. */
#include <moq/media_sender.h>
#include <moq/msf.h>
#include <moq/publisher.h>
#include <moq/rcbuf.h>
#include <moq/session.h>
#include <moq/sim.h>
#include <moq/types.h>
#include <moq/wire.h>
#include "test_support.h"

#include <stdint.h>
#include <stdio.h>
#include <string.h>

static int failures;

moq_media_sender_t *moq_media_sender_test_new_cfg(const moq_media_sender_cfg_t *cfg);
void moq_media_sender_test_pump(moq_media_sender_t *s, moq_session_t *session,
                               uint64_t now_us);
void moq_media_sender_test_free(moq_media_sender_t *s);
void moq_media_sender_test_set_clock_ms(moq_media_sender_t *s, bool set, uint64_t ms);
bool moq_media_sender_test_has_pending_output(moq_media_sender_t *s);
void moq_media_sender_test_refuse_event_end(moq_media_sender_t *s, uint32_t n);
void moq_media_sender_test_set_emit_hook(moq_media_sender_t *s,
    moq_result_t (*fn)(void *ctx, const moq_pub_object_cfg_t *ocfg), void *ctx);

enum { SUB_EVENTS, SUB_MEDIA, MAX_SUBS, MAX_RECORDS = 16 };

typedef struct {
    moq_simpair_t      *pair;
    moq_media_sender_t *sender;
    moq_media_track_t  *video, *events;
    moq_bytes_t         ns_part;
    moq_namespace_t     ns;
    moq_subscription_t  sub[MAX_SUBS];
    unsigned            oks, ends[MAX_SUBS], finish_order[MAX_SUBS], finishes;
    struct { uint64_t group, object; char text[8]; } rec[MAX_RECORDS];
    unsigned            recs;
    uint64_t            now_us;
} fixture_t;

static int sub_index(const fixture_t *f, moq_subscription_t sub)
{
    for (int i = 0; i < MAX_SUBS; i++)
        if (f->sub[i]._opaque && moq_subscription_eq(f->sub[i], sub)) return i;
    return -1;
}

static void collect(fixture_t *f)
{
    moq_session_t *peer = moq_simpair_server(f->pair);
    moq_event_t ev;
    while (moq_session_poll_events(peer, &ev, 1) == 1) {
        if (ev.kind == MOQ_EVENT_NAMESPACE_PUBLISHED) {
            moq_accept_namespace_cfg_t ac;
            moq_accept_namespace_cfg_init(&ac);
            (void)moq_session_accept_namespace(peer, ev.u.namespace_published.ann,
                                               &ac, f->now_us);
        } else if (ev.kind == MOQ_EVENT_SUBSCRIBE_OK) {
            f->oks++;
        } else if (ev.kind == MOQ_EVENT_SUBSCRIBE_DONE) {
            int i = sub_index(f, ev.u.subscribe_done.sub);
            if (i >= 0) f->finish_order[i] = ++f->finishes;
        } else if (ev.kind == MOQ_EVENT_OBJECT_RECEIVED) {
            int i = sub_index(f, ev.u.object_received.sub);
            if (i >= 0 && ev.u.object_received.status == MOQ_OBJECT_END_OF_TRACK) {
                f->ends[i]++;
            } else if (i == SUB_EVENTS && ev.u.object_received.payload &&
                       f->recs < MAX_RECORDS) {
                size_t n = moq_rcbuf_len(ev.u.object_received.payload);
                if (n > sizeof(f->rec[0].text) - 1) n = sizeof(f->rec[0].text) - 1;
                memcpy(f->rec[f->recs].text,
                       moq_rcbuf_data(ev.u.object_received.payload), n);
                f->rec[f->recs].group = ev.u.object_received.group_id;
                f->rec[f->recs].object = ev.u.object_received.object_id;
                f->recs++;
            }
        }
        moq_event_cleanup(&ev);
    }
}

static void drive(fixture_t *f, int n)
{
    while (n-- > 0) {
        moq_media_sender_test_pump(f->sender, moq_simpair_client(f->pair), f->now_us);
        MOQ_TEST_CHECK_EQ_INT(moq_simpair_run_until_quiescent(f->pair, 64, NULL), MOQ_OK);
        collect(f);
    }
}

static void discard_events(moq_session_t *session)
{
    moq_event_t ev;
    while (moq_session_poll_events(session, &ev, 1) == 1) moq_event_cleanup(&ev);
}

static bool subscribe(fixture_t *f, int i, const char *name)
{
    unsigned before = f->oks;
    moq_subscribe_cfg_t cfg;
    moq_subscribe_cfg_init(&cfg);
    cfg.track_namespace = f->ns;
    cfg.track_name = (moq_bytes_t){ (const uint8_t *)name, strlen(name) };
    cfg.filter = MOQ_SUBSCRIBE_FILTER_LARGEST_OBJECT;
    cfg.has_forward = true;
    cfg.forward = true;
    MOQ_TEST_CHECK_EQ_INT(moq_session_subscribe(moq_simpair_server(f->pair), &cfg,
                                                f->now_us, &f->sub[i]), MOQ_OK);
    for (int k = 0; k < 16 && f->oks == before; k++) drive(f, 1);
    MOQ_TEST_CHECK(f->oks == before + 1);
    return f->oks == before + 1;
}

static void unsubscribe(fixture_t *f, int i)
{
    MOQ_TEST_CHECK_EQ_INT(moq_session_unsubscribe(moq_simpair_server(f->pair),
                                                  f->sub[i], f->now_us), MOQ_OK);
    drive(f, 2);
}

static moq_media_event_track_cfg_t event_cfg(const char *name, uint32_t history)
{
    moq_media_event_track_cfg_t cfg;
    moq_media_event_track_cfg_init(&cfg);
    cfg.name = (moq_bytes_t){ (const uint8_t *)name, strlen(name) };
    cfg.event_type = MOQ_BYTES_LITERAL("urn:example:events");
    cfg.history = history;
    return cfg;
}

static moq_result_t record(fixture_t *f, const char *text)
{
    return moq_media_sender_write_event(f->sender, f->events,
                                        (const uint8_t *)text, strlen(text));
}

static bool rec_is(const fixture_t *f, unsigned i, uint64_t group, const char *text)
{
    return i < f->recs && f->rec[i].group == group && f->rec[i].object == 0 &&
           strcmp(f->rec[i].text, text) == 0;
}

static void write_media(fixture_t *f)
{
    static const uint8_t payload[] = { 0x31, 0x72, 0xa5 };
    moq_rcbuf_t *buf = NULL;
    MOQ_TEST_CHECK_EQ_INT(moq_rcbuf_create(moq_alloc_default(), payload,
                                          sizeof(payload), &buf), MOQ_OK);
    moq_media_send_object_t obj;
    memset(&obj, 0, sizeof(obj));
    obj.struct_size = sizeof(obj);
    obj.payload = buf;
    obj.is_sync = obj.starts_group = true;
    obj.presentation_time_us = 1000;
    moq_result_t rc = moq_media_sender_write(f->sender, f->video, &obj);
    MOQ_TEST_CHECK_EQ_INT(rc, MOQ_OK);
    if (rc != MOQ_OK) moq_rcbuf_decref(buf);
}

/* A ready sender whose first Group ID is `first`, with media track "v" and
 * its event track "v.events" holding up to `history` records. */
static bool setup(fixture_t *f, moq_version_t version, uint64_t first,
                  uint32_t history)
{
    memset(f, 0, sizeof(*f));
    f->ns_part = MOQ_BYTES_LITERAL("events");
    f->ns = (moq_namespace_t){ &f->ns_part, 1 };
    moq_simpair_cfg_t sc = MOQ_SIMPAIR_CFG_INIT;
    sc.alloc = moq_alloc_default();
    sc.seed = 11;
    sc.initial_now_us = 1000;
    sc.version = version;
    sc.client_send_request_capacity = sc.server_send_request_capacity = true;
    sc.client_initial_request_capacity = sc.server_initial_request_capacity = 32;
    MOQ_TEST_CHECK_EQ_INT(moq_simpair_create(&sc, &f->pair), MOQ_OK);
    if (!f->pair) return false;
    moq_simpair_start(f->pair);
    MOQ_TEST_CHECK_EQ_INT(moq_simpair_run_until_quiescent(f->pair, 64, NULL), MOQ_OK);
    discard_events(moq_simpair_client(f->pair));
    discard_events(moq_simpair_server(f->pair));
    f->now_us = moq_simpair_now_us(f->pair);
    moq_media_sender_cfg_t cfg;
    moq_media_sender_cfg_init_live_sized(&cfg, sizeof(cfg));
    cfg.namespace_ = f->ns;
    cfg.has_initial_group_id = true;
    cfg.initial_group_id = first;
    cfg.catalog_revision = MOQ_MSF_REVISION_02;
    f->sender = moq_media_sender_test_new_cfg(&cfg);
    MOQ_TEST_CHECK(f->sender != NULL);
    if (!f->sender) return false;
    moq_media_sender_test_set_clock_ms(f->sender, true, 1700000000000ull);

    moq_media_track_cfg_t tc;
    moq_media_track_cfg_init_sized(&tc, sizeof(tc));
    tc.name = MOQ_BYTES_LITERAL("v");
    tc.media_type = MOQ_MEDIA_TYPE_VIDEO;
    tc.packaging = MOQ_MEDIA_PACKAGING_RAW;
    tc.codec = MOQ_BYTES_LITERAL("av01");
    tc.bitrate = 1500000;
    tc.framerate_millis = 30000;
    MOQ_TEST_CHECK_EQ_INT(moq_media_sender_add_track(f->sender, &tc, &f->video), MOQ_OK);
    moq_media_event_track_cfg_t ec = event_cfg("v.events", history);
    MOQ_TEST_CHECK_EQ_INT(moq_media_sender_add_event_track(f->sender, f->video,
                                                           &ec, &f->events), MOQ_OK);
    if (!f->video || !f->events) return false;
    for (int i = 0; i < 16 && !moq_media_sender_is_ready(f->sender); i++) drive(f, 1);
    MOQ_TEST_CHECK(moq_media_sender_is_ready(f->sender));
    drive(f, 4);
    return moq_media_sender_is_ready(f->sender);
}

static void teardown(fixture_t *f)
{
    if (f->sender) moq_media_sender_test_free(f->sender);
    if (f->pair) moq_simpair_destroy(f->pair);
}

static void report(int before, const char *row, moq_version_t version)
{
    printf("%s: event track %s version=%llu\n", failures == before ? "PASS" : "FAIL",
           row, (unsigned long long)version);
}

static void run_first_group(moq_version_t version)
{
    int before = failures;
    fixture_t f;
    if (setup(&f, version, 1000, 0) &&
        subscribe(&f, SUB_EVENTS, "v.events")) {
        MOQ_TEST_CHECK_EQ_INT(record(&f, "[1]"), MOQ_OK);
        drive(&f, 2);
        MOQ_TEST_CHECK_EQ_INT(record(&f, "[2]"), MOQ_OK);
        drive(&f, 2);
        MOQ_TEST_CHECK_EQ_INT(f.recs, 2);
        MOQ_TEST_CHECK(rec_is(&f, 0, 1000, "[1]"));
        MOQ_TEST_CHECK(rec_is(&f, 1, 1001, "[2]"));
    }
    teardown(&f);
    report(before, "first_group", version);
}

static void run_full_queue(moq_version_t version)
{
    int before = failures;
    fixture_t f;
    if (setup(&f, version, 0, 2) &&
        subscribe(&f, SUB_EVENTS, "v.events")) {
        drive(&f, 1);
        MOQ_TEST_CHECK_EQ_INT(record(&f, "[1]"), MOQ_OK);
        MOQ_TEST_CHECK_EQ_INT(record(&f, "[2]"), MOQ_OK);
        MOQ_TEST_CHECK_EQ_INT(record(&f, "[3]"), MOQ_ERR_WOULD_BLOCK);
        drive(&f, 2);
        MOQ_TEST_CHECK_EQ_INT(record(&f, "[3]"), MOQ_OK);
        drive(&f, 2);
        MOQ_TEST_CHECK_EQ_INT(f.recs, 3);
        for (unsigned i = 0; i < 3; i++) {
            const char text[] = { '[', (char)('1' + i), ']', 0 };
            MOQ_TEST_CHECK(rec_is(&f, i, i, text));
        }
        /* Nobody receives: the newest two are kept for the next subscriber. */
        unsubscribe(&f, SUB_EVENTS);
        MOQ_TEST_CHECK_EQ_INT(record(&f, "[4]"), MOQ_OK);
        MOQ_TEST_CHECK_EQ_INT(record(&f, "[5]"), MOQ_OK);
        MOQ_TEST_CHECK_EQ_INT(record(&f, "[6]"), MOQ_OK);
        if (subscribe(&f, SUB_EVENTS, "v.events")) {
            drive(&f, 2);
            MOQ_TEST_CHECK_EQ_INT(f.recs, 5);
            MOQ_TEST_CHECK(rec_is(&f, 3, 3, "[5]"));
            MOQ_TEST_CHECK(rec_is(&f, 4, 4, "[6]"));
        }
    }
    teardown(&f);
    report(before, "full_queue", version);
}

static void run_end_track_refused(moq_version_t version)
{
    int before = failures;
    fixture_t f;
    if (setup(&f, version, 0, 0) &&
        subscribe(&f, SUB_EVENTS, "v.events")) {
        MOQ_TEST_CHECK_EQ_INT(moq_media_sender_end_track(f.sender, f.events), MOQ_ERR_INVAL);
        drive(&f, 2);
        MOQ_TEST_CHECK_EQ_INT(record(&f, "[1]"), MOQ_OK);
        drive(&f, 2);
        MOQ_TEST_CHECK(!moq_media_sender_is_fatal(f.sender));
        MOQ_TEST_CHECK_EQ_INT(f.recs, 1);
        MOQ_TEST_CHECK_EQ_INT(f.ends[SUB_EVENTS], 0);
    }
    teardown(&f);
    report(before, "end_track_refused", version);
}

static moq_result_t hold_media(void *ctx, const moq_pub_object_cfg_t *ocfg)
{
    (void)ctx; (void)ocfg;
    return MOQ_ERR_WOULD_BLOCK;
}

static void run_unpublish(moq_version_t version)
{
    int before = failures;
    fixture_t f;
    if (setup(&f, version, 0, 0) &&
        subscribe(&f, SUB_MEDIA, "v") && subscribe(&f, SUB_EVENTS, "v.events")) {
        moq_media_track_t *other = NULL;
        moq_media_sender_test_set_emit_hook(f.sender, hold_media, NULL);
        write_media(&f);
        MOQ_TEST_CHECK_EQ_INT(record(&f, "[1]"), MOQ_OK);
        MOQ_TEST_CHECK_EQ_INT(moq_media_sender_unpublish(f.sender), MOQ_OK);
        MOQ_TEST_CHECK_EQ_INT(record(&f, "[2]"), MOQ_ERR_WRONG_STATE);
        moq_media_event_track_cfg_t ec = event_cfg("v.more", 0);
        MOQ_TEST_CHECK_EQ_INT(moq_media_sender_add_event_track(f.sender, f.video,
                                                               &ec, &other),
                              MOQ_ERR_WRONG_STATE);
        drive(&f, 4);
        /* The media track still has an Object to send. */
        MOQ_TEST_CHECK_EQ_INT(f.recs, 1);
        MOQ_TEST_CHECK_EQ_INT(f.finishes, 0);
        moq_media_sender_test_set_emit_hook(f.sender, NULL, NULL);
        drive(&f, 8);
        MOQ_TEST_CHECK_EQ_INT(f.finish_order[SUB_MEDIA], 1);
        MOQ_TEST_CHECK_EQ_INT(f.finish_order[SUB_EVENTS], 2);
        MOQ_TEST_CHECK(!moq_media_sender_is_fatal(f.sender));
    }
    teardown(&f);
    report(before, "unpublish", version);
}

static void run_owed_group_end(moq_version_t version)
{
    int before = failures;
    fixture_t f;
    if (setup(&f, version, 0, 0) &&
        subscribe(&f, SUB_EVENTS, "v.events")) {
        moq_media_sender_test_refuse_event_end(f.sender, UINT32_MAX);
        MOQ_TEST_CHECK_EQ_INT(record(&f, "[1]"), MOQ_OK);
        drive(&f, 2);
        MOQ_TEST_CHECK_EQ_INT(f.recs, 1);
        unsubscribe(&f, SUB_EVENTS);
        MOQ_TEST_CHECK(moq_media_sender_test_has_pending_output(f.sender));
        MOQ_TEST_CHECK_EQ_INT(moq_media_sender_complete(f.sender), MOQ_OK);
        drive(&f, 4);
        MOQ_TEST_CHECK(moq_media_sender_test_has_pending_output(f.sender));
        moq_media_sender_test_refuse_event_end(f.sender, 0);
        drive(&f, 8);
        /* Completed: the tracks are removed and nothing is owed. */
        MOQ_TEST_CHECK(!moq_media_sender_test_has_pending_output(f.sender));
        MOQ_TEST_CHECK(!moq_media_sender_is_fatal(f.sender));
    }
    teardown(&f);
    report(before, "owed_group_end", version);
}

static void run_last_group(moq_version_t version)
{
    int before = failures;
    fixture_t f;
    if (setup(&f, version, MOQ_QUIC_VARINT_MAX, 0) &&
        subscribe(&f, SUB_EVENTS, "v.events")) {
        MOQ_TEST_CHECK_EQ_INT(record(&f, "[1]"), MOQ_OK);
        MOQ_TEST_CHECK_EQ_INT(record(&f, "[2]"), MOQ_ERR_LIMIT);
        drive(&f, 2);
        MOQ_TEST_CHECK_EQ_INT(record(&f, "[2]"), MOQ_ERR_LIMIT);
        drive(&f, 2);
        MOQ_TEST_CHECK_EQ_INT(f.recs, 1);
        MOQ_TEST_CHECK(rec_is(&f, 0, MOQ_QUIC_VARINT_MAX, "[1]"));
        MOQ_TEST_CHECK(!moq_media_sender_is_fatal(f.sender));
    }
    teardown(&f);
    report(before, "last_group", version);
}

static void run_cfg(void)
{
    int before = failures;
    fixture_t f;
    moq_media_event_track_cfg_t cfg;
    memset(&cfg, 0xa5, sizeof(cfg));
    moq_media_event_track_cfg_init_sized(&cfg, 3);
    MOQ_TEST_CHECK_EQ_INT(((const uint8_t *)&cfg)[0], 0xa5);
    moq_media_event_track_cfg_init_sized(&cfg,
        offsetof(moq_media_event_track_cfg_t, history));
    MOQ_TEST_CHECK(cfg.history == 0xa5a5a5a5u && cfg.name.data == NULL);
    moq_media_event_track_cfg_init_sized(&cfg, sizeof(cfg) + 8);
    MOQ_TEST_CHECK(cfg.struct_size == sizeof(cfg) && cfg.history == 0);
    moq_media_event_track_cfg_init_sized(NULL, sizeof(cfg));

    if (setup(&f, MOQ_VERSION_DRAFT_18, 0, 0)) {
        moq_media_track_cfg_t tc;
        moq_media_track_cfg_init_sized(&tc, sizeof(tc));
        tc.name = MOQ_BYTES_LITERAL("w");
        tc.media_type = MOQ_MEDIA_TYPE_VIDEO;
        tc.packaging = MOQ_MEDIA_PACKAGING_RAW;
        tc.codec = MOQ_BYTES_LITERAL("av01");
        tc.bitrate = 1500000;
        tc.framerate_millis = 30000;
        moq_media_track_t *w = NULL, *ev = NULL;
        MOQ_TEST_CHECK_EQ_INT(moq_media_sender_add_track(f.sender, &tc, &w), MOQ_OK);
        cfg = event_cfg("w.events", 0);
        cfg.struct_size = MOQ_MEDIA_EVENT_TRACK_CFG_V0_SIZE - 1;
        MOQ_TEST_CHECK_EQ_INT(moq_media_sender_add_event_track(f.sender, w, &cfg, &ev),
                              MOQ_ERR_INVAL);
        /* MSF-02 11.2.1: a track name is valid UTF-8 without NUL. */
        cfg = event_cfg("w\xff", 0);
        MOQ_TEST_CHECK_EQ_INT(moq_media_sender_add_event_track(f.sender, w, &cfg, &ev),
                              MOQ_ERR_INVAL);
        if (sizeof(size_t) == 4) {
            cfg = event_cfg("w.events", UINT32_C(0x40000001));
            MOQ_TEST_CHECK_EQ_INT(moq_media_sender_add_event_track(f.sender, w, &cfg,
                                                                   &ev), MOQ_ERR_INVAL);
        }
        MOQ_TEST_CHECK(ev == NULL);
        cfg = event_cfg("w.events", 0);
        MOQ_TEST_CHECK_EQ_INT(moq_media_sender_add_event_track(f.sender, w, &cfg, &ev),
                              MOQ_OK);
        drive(&f, 4);
        MOQ_TEST_CHECK(!moq_media_sender_is_fatal(f.sender));
    }
    teardown(&f);
    report(before, "cfg", MOQ_VERSION_DRAFT_18);
}

int main(void)
{
    const moq_version_t versions[] = { MOQ_VERSION_DRAFT_16, MOQ_VERSION_DRAFT_18,
                                       MOQ_VERSION_DRAFT_22 };
    for (size_t i = 0; i < sizeof(versions) / sizeof(versions[0]); i++) {
        run_first_group(versions[i]);
        run_full_queue(versions[i]);
        run_end_track_refused(versions[i]);
        run_unpublish(versions[i]);
        run_owed_group_end(versions[i]);
        run_last_group(versions[i]);
    }
    run_cfg();
    return failures ? 1 : 0;
}
