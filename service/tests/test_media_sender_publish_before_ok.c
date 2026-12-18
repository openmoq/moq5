/*
 * publish_before_ok: a publish_tracks sender sends media and the catalog on
 * each publication as soon as its PUBLISH (Forward 1) is out, before the peer
 * answers (MOQT draft-16 5.1, draft-18 5.1, draft-22 3.1: "Publishers MAY
 * start sending Objects on PUBLISH-initiated subscriptions before receiving a
 * PUBLISH_OK"). It is ready once the catalog's PUBLISH is sent. "The publisher
 * does not send Objects if the Forward State is 0": publish_paused still wins,
 * and an answer with Forward 0 stops the track. A refused PUBLISH stays fatal.
 * Drives the production sender_hook against a SimPair session whose
 * subscriber answers only when the test says so.
 */
#include <moq/media_sender.h>
#include <moq/rcbuf.h>
#include <moq/sim.h>
#include <moq/session.h>
#include "test_support.h"
#include "test_alloc_support.h"

#include <stdbool.h>
#include <stddef.h>
#include <stdint.h>
#include <string.h>

#ifndef MOQ_MEDIA_SENDER_HAS_PUBLISH_BEFORE_OK
#error "media_sender.h must advertise publish_before_ok to source consumers"
#endif

static int failures = 0;

/* Test seam (media_sender.c, MOQ_MEDIA_SENDER_TESTING). */
moq_media_sender_t *moq_media_sender_test_new_cfg(
    const moq_media_sender_cfg_t *cfg);
void moq_media_sender_test_pump(moq_media_sender_t *s,
                                moq_session_t *session, uint64_t now_us);
void moq_media_sender_test_free(moq_media_sender_t *s);

typedef struct {
    moq_publication_t pub;
    bool seen;
    bool forward;      /* as PUBLISH carried it */
    bool answered;
    int  objects;
} peer_track_t;

typedef struct {
    moq_media_sender_t *s;
    moq_simpair_t      *sp;
    moq_version_t       version;
    peer_track_t        video;
    peer_track_t        catalog;
    moq_announcement_t  ann;
    bool                ann_seen;
} fix_t;

static bool name_is(moq_bytes_t name, const char *want)
{
    return name.len == strlen(want) && memcmp(name.data, want, name.len) == 0;
}

/* The peer records requests and objects; it answers nothing on its own. */
static void peer_drain(fix_t *f)
{
    moq_session_t *srv = moq_simpair_server(f->sp);
    moq_event_t ev;
    while (moq_session_poll_events(srv, &ev, 1) == 1) {
        if (ev.kind == MOQ_EVENT_NAMESPACE_PUBLISHED) {
            f->ann = ev.u.namespace_published.ann;
            f->ann_seen = true;
        } else if (ev.kind == MOQ_EVENT_PUBLISH_REQUEST) {
            peer_track_t *t = name_is(ev.u.publish_request.track_name, "v")
                            ? &f->video : &f->catalog;
            t->pub = ev.u.publish_request.pub;
            t->seen = true;
            t->forward = ev.u.publish_request.forward;
        } else if (ev.kind == MOQ_EVENT_OBJECT_RECEIVED) {
            uint64_t p = ev.u.object_received.pub._opaque;
            if (f->video.seen && p == f->video.pub._opaque) f->video.objects++;
            else if (f->catalog.seen && p == f->catalog.pub._opaque)
                f->catalog.objects++;
        }
        moq_event_cleanup(&ev);
    }
}

static void pump(fix_t *f)
{
    for (int i = 0; i < 8; i++) {
        moq_media_sender_test_pump(f->s, moq_simpair_client(f->sp),
                                   moq_simpair_now_us(f->sp));
        moq_simpair_run_until_quiescent(f->sp, 8, NULL);
        peer_drain(f);
        moq_simpair_run_until_quiescent(f->sp, 8, NULL);
    }
}

static void accept_namespace(fix_t *f)
{
    MOQ_TEST_CHECK(f->ann_seen);
    moq_accept_namespace_cfg_t ac;
    moq_accept_namespace_cfg_init(&ac);
    MOQ_TEST_CHECK(moq_session_accept_namespace(moq_simpair_server(f->sp),
        f->ann, &ac, moq_simpair_now_us(f->sp)) == MOQ_OK);
}

/* PUBLISH_OK. Draft-22's carries no Forward State: the PUBLISH's stands. */
static void accept(fix_t *f, peer_track_t *t, bool forward)
{
    moq_accept_publish_cfg_t ac;
    moq_accept_publish_cfg_init_sized(&ac, sizeof(ac));
    ac.has_forward = f->version != MOQ_VERSION_DRAFT_22;
    ac.forward = forward;
    MOQ_TEST_CHECK(moq_session_accept_publish(moq_simpair_server(f->sp),
        t->pub, &ac, moq_simpair_now_us(f->sp)) == MOQ_OK);
    t->answered = true;
}

static void reject(fix_t *f, peer_track_t *t)
{
    moq_reject_publish_cfg_t rj;
    moq_reject_publish_cfg_init(&rj);
    rj.error_code = MOQ_REQUEST_ERROR_UNINTERESTED;
    MOQ_TEST_CHECK(moq_session_reject_publish(moq_simpair_server(f->sp),
        t->pub, &rj, moq_simpair_now_us(f->sp)) == MOQ_OK);
    t->answered = true;
}

static void write_video(moq_media_sender_t *s, moq_media_track_t *v,
                        uint64_t pts)
{
    uint8_t d[8];
    memset(d, 0x11, sizeof(d));
    moq_rcbuf_t *b = NULL;
    MOQ_TEST_CHECK(moq_rcbuf_create(moq_alloc_default(), d, sizeof(d), &b)
                   == MOQ_OK);
    moq_media_send_object_t o;
    memset(&o, 0, sizeof(o));
    o.struct_size = sizeof(o);
    o.payload = b;
    o.is_sync = true;
    o.starts_group = true;
    o.presentation_time_us = pts;
    if (moq_media_sender_write(s, v, &o) != MOQ_OK)
        moq_rcbuf_decref(b);
}

static moq_simpair_t *pair(moq_alloc_t *alloc, moq_version_t ver)
{
    moq_simpair_cfg_t cfg = MOQ_SIMPAIR_CFG_INIT;
    cfg.alloc = alloc; cfg.seed = 42; cfg.initial_now_us = 1000;
    cfg.client_send_request_capacity = true;
    cfg.client_initial_request_capacity = 16;
    cfg.server_send_request_capacity = true;
    cfg.server_initial_request_capacity = 16;
    cfg.version = ver;
    moq_simpair_t *sp = NULL;
    moq_simpair_create(&cfg, &sp);
    moq_simpair_start(sp);
    moq_simpair_run_until_quiescent(sp, 8, NULL);
    moq_event_t ev;
    if (moq_session_poll_events(moq_simpair_client(sp), &ev, 1) == 1)
        moq_event_cleanup(&ev);
    if (moq_session_poll_events(moq_simpair_server(sp), &ev, 1) == 1)
        moq_event_cleanup(&ev);
    return sp;
}

static moq_media_track_t *start(fix_t *f, moq_alloc_t *alloc,
                                moq_version_t ver, bool before_ok,
                                bool paused)
{
    memset(f, 0, sizeof(*f));
    f->sp = pair(alloc, ver);
    f->version = ver;

    static moq_bytes_t ns_parts[2] = {
        MOQ_BYTES_LITERAL("svc"), MOQ_BYTES_LITERAL("demo") };
    moq_media_sender_cfg_t cfg;
    moq_media_sender_cfg_init_live_sized(&cfg, sizeof(cfg));
    cfg.namespace_ = (moq_namespace_t){ ns_parts, 2 };
    cfg.publish_tracks = true;
    cfg.publish_paused = paused;
    cfg.publish_before_ok = before_ok;
    f->s = moq_media_sender_test_new_cfg(&cfg);
    MOQ_TEST_CHECK(f->s != NULL);

    moq_media_track_cfg_t tc;
    moq_media_track_cfg_init(&tc);
    tc.name = (moq_bytes_t){ (const uint8_t *)"v", 1 };
    tc.media_type = MOQ_MEDIA_TYPE_VIDEO;
    tc.packaging = MOQ_MEDIA_PACKAGING_RAW;
    tc.codec = (moq_bytes_t){ (const uint8_t *)"av01", 4 };
    tc.bitrate = 1500000;
    tc.is_live = true;
    moq_media_track_t *v = NULL;
    MOQ_TEST_CHECK(moq_media_sender_add_track(f->s, &tc, &v) == MOQ_OK);
    pump(f);
    MOQ_TEST_CHECK(f->video.seen && f->catalog.seen);
    return v;
}

static void finish(fix_t *f, test_alloc_state_t *as)
{
    moq_media_sender_test_free(f->s);
    moq_event_t ev;
    while (moq_session_poll_events(moq_simpair_client(f->sp), &ev, 1) == 1)
        moq_event_cleanup(&ev);
    while (moq_session_poll_events(moq_simpair_server(f->sp), &ev, 1) == 1)
        moq_event_cleanup(&ev);
    moq_simpair_destroy(f->sp);
    MOQ_TEST_CHECK(as->balance == 0);
}

/* Media and the catalog reach the peer while it has answered nothing; its
 * later Forward 1 answers change nothing for delivery. */
static void run_before_answer(moq_version_t ver)
{
    test_alloc_state_t as = {0};
    moq_alloc_t alloc = test_allocator(&as);
    fix_t f;
    moq_media_track_t *v = start(&f, &alloc, ver, true, false);

    MOQ_TEST_CHECK(f.video.forward && f.catalog.forward);
    MOQ_TEST_CHECK(moq_media_sender_is_ready(f.s));
    MOQ_TEST_CHECK(moq_media_sender_has_media_demand(f.s));
    write_video(f.s, v, 1000);
    pump(&f);
    MOQ_TEST_CHECK(f.video.objects > 0);
    MOQ_TEST_CHECK(f.catalog.objects > 0);

    accept_namespace(&f);
    accept(&f, &f.catalog, true);
    accept(&f, &f.video, true);
    pump(&f);
    int before = f.video.objects;
    write_video(f.s, v, 34000);
    pump(&f);
    MOQ_TEST_CHECK(f.video.objects > before);
    MOQ_TEST_CHECK(moq_media_sender_has_media_demand(f.s));
    MOQ_TEST_CHECK(!moq_media_sender_is_fatal(f.s));
    finish(&f, &as);
    printf("ran before answer: version=0x%llx\n", (unsigned long long)ver);
}

/* Without the opt-in, or with publish_paused, nothing goes out and the
 * sender is not ready before the answers. */
static void run_waits_for_answer(moq_version_t ver, bool before_ok,
                                 bool paused)
{
    test_alloc_state_t as = {0};
    moq_alloc_t alloc = test_allocator(&as);
    fix_t f;
    moq_media_track_t *v = start(&f, &alloc, ver, before_ok, paused);

    MOQ_TEST_CHECK(f.video.forward == !paused);
    MOQ_TEST_CHECK(!moq_media_sender_is_ready(f.s));
    MOQ_TEST_CHECK(!moq_media_sender_has_media_demand(f.s));
    write_video(f.s, v, 1000);
    pump(&f);
    MOQ_TEST_CHECK_EQ_INT(f.video.objects, 0);
    MOQ_TEST_CHECK_EQ_INT(f.catalog.objects, 0);

    accept_namespace(&f);
    accept(&f, &f.catalog, !paused);
    accept(&f, &f.video, !paused);
    pump(&f);
    MOQ_TEST_CHECK(moq_media_sender_is_ready(f.s));
    write_video(f.s, v, 34000);
    pump(&f);
    MOQ_TEST_CHECK((f.video.objects > 0) == !paused);
    MOQ_TEST_CHECK(!moq_media_sender_is_fatal(f.s));
    finish(&f, &as);
    printf("ran waits for answer: version=0x%llx before_ok=%d paused=%d\n",
           (unsigned long long)ver, before_ok, paused);
}

/* Drafts 16 and 18: the video PUBLISH_OK asks for Forward 0 after media went
 * out; that track sends nothing more and is no longer demand. */
static void run_answer_pauses(moq_version_t ver)
{
    test_alloc_state_t as = {0};
    moq_alloc_t alloc = test_allocator(&as);
    fix_t f;
    moq_media_track_t *v = start(&f, &alloc, ver, true, false);

    write_video(f.s, v, 1000);
    pump(&f);
    MOQ_TEST_CHECK(f.video.objects > 0);

    accept_namespace(&f);
    accept(&f, &f.catalog, true);
    accept(&f, &f.video, false);
    pump(&f);
    MOQ_TEST_CHECK(!moq_media_sender_has_media_demand(f.s));
    int before = f.video.objects;
    write_video(f.s, v, 34000);
    pump(&f);
    MOQ_TEST_CHECK_EQ_INT(f.video.objects, before);
    MOQ_TEST_CHECK(!moq_media_sender_is_fatal(f.s));
    finish(&f, &as);
    printf("ran answer pauses: version=0x%llx\n", (unsigned long long)ver);
}

/* The peer refuses the video PUBLISH after media went out: as without the
 * opt-in, a refused PUBLISH is fatal to the sender. */
static void run_refused(moq_version_t ver)
{
    test_alloc_state_t as = {0};
    moq_alloc_t alloc = test_allocator(&as);
    fix_t f;
    moq_media_track_t *v = start(&f, &alloc, ver, true, false);

    write_video(f.s, v, 1000);
    pump(&f);
    MOQ_TEST_CHECK(f.video.objects > 0);

    reject(&f, &f.video);
    pump(&f);
    MOQ_TEST_CHECK(moq_media_sender_is_fatal(f.s));
    MOQ_TEST_CHECK_EQ_INT((int)moq_session_state(moq_simpair_client(f.sp)),
                          (int)MOQ_SESS_ESTABLISHED);
    finish(&f, &as);
    printf("ran refused: version=0x%llx\n", (unsigned long long)ver);
}

int main(void)
{
    const moq_version_t versions[3] = {
        MOQ_VERSION_DRAFT_16, MOQ_VERSION_DRAFT_18, MOQ_VERSION_DRAFT_22 };
    for (int i = 0; i < 3; i++) {
        run_before_answer(versions[i]);
        run_waits_for_answer(versions[i], false, false);
        run_waits_for_answer(versions[i], true, true);
        run_refused(versions[i]);
    }
    run_answer_pauses(MOQ_VERSION_DRAFT_16);
    run_answer_pauses(MOQ_VERSION_DRAFT_18);
    printf("%s: %d failures\n", failures ? "FAIL" : "PASS", failures);
    return failures ? 1 : 0;
}
