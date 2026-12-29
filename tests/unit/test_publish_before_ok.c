/*
 * Objects before PUBLISH_OK (draft-16 5.1 and 9.13, draft-18 5.1, draft-22
 * 3.1 and 9.7): "Publishers MAY start sending Objects on PUBLISH-initiated
 * subscriptions before receiving a PUBLISH_OK response"; a PUBLISH that pauses
 * the subscription (Forward 0) "will not transmit any objects until the
 * subscriber" resumes it; "The publisher does not send Objects if the Forward
 * State is 0". The publisher opts in with
 * moq_publish_cfg_t.send_before_publish_ok; without it nothing is sent before
 * the answer. Drives a publisher session against a subscriber session over a
 * SimPair on drafts 16, 18 and 22.
 */
#include <moq/moq.h>
#include <moq/sim.h>
#include "test_support.h"
#include "test_alloc_support.h"
#include "../../core/src/session/session_internal.h"

#include <stdbool.h>
#include <stddef.h>
#include <stdint.h>
#include <string.h>

static int failures = 0;

typedef struct {
    moq_simpair_t    *sp;
    moq_session_t    *cl;          /* publisher */
    moq_session_t    *sv;          /* subscriber */
    moq_publication_t cpub;
    moq_publication_t spub;
    bool              requested;   /* the subscriber saw the PUBLISH */
    int               objects;     /* objects the subscriber received */
    bool              publish_ok;  /* the publisher saw PUBLISH_OK */
    bool              ok_forward;
    bool              publish_error;
} fix_t;

static moq_simpair_t *pair(moq_alloc_t *alloc, moq_version_t ver)
{
    moq_simpair_cfg_t cfg = MOQ_SIMPAIR_CFG_INIT;
    cfg.alloc = alloc;
    cfg.seed = 7;
    cfg.initial_now_us = 1000;
    cfg.client_send_request_capacity = true;
    cfg.client_initial_request_capacity = 16;
    cfg.server_send_request_capacity = true;
    cfg.server_initial_request_capacity = 16;
    cfg.version = ver;
    moq_simpair_t *sp = NULL;
    if (moq_simpair_create(&cfg, &sp) < 0) return NULL;
    moq_simpair_start(sp);
    moq_simpair_run_until_quiescent(sp, 16, NULL);
    moq_event_t ev;
    while (moq_session_poll_events(moq_simpair_client(sp), &ev, 1) == 1)
        moq_event_cleanup(&ev);
    while (moq_session_poll_events(moq_simpair_server(sp), &ev, 1) == 1)
        moq_event_cleanup(&ev);
    return sp;
}

static uint64_t now(const fix_t *f) { return moq_simpair_now_us(f->sp); }

/* Run the pair and record what each side observed. */
static void run(fix_t *f)
{
    moq_simpair_run_until_quiescent(f->sp, 32, NULL);
    moq_event_t ev;
    while (moq_session_poll_events(f->sv, &ev, 1) == 1) {
        if (ev.kind == MOQ_EVENT_PUBLISH_REQUEST) {
            f->requested = true;
            f->spub = ev.u.publish_request.pub;
        } else if (ev.kind == MOQ_EVENT_OBJECT_RECEIVED &&
                   f->requested &&
                   ev.u.object_received.pub._opaque == f->spub._opaque) {
            f->objects++;
        }
        moq_event_cleanup(&ev);
    }
    while (moq_session_poll_events(f->cl, &ev, 1) == 1) {
        if (ev.kind == MOQ_EVENT_PUBLISH_OK &&
            ev.u.publish_ok.pub._opaque == f->cpub._opaque) {
            f->publish_ok = true;
            f->ok_forward = ev.u.publish_ok.send_allowed;
        } else if (ev.kind == MOQ_EVENT_PUBLISH_ERROR &&
                   ev.u.publish_error.pub._opaque == f->cpub._opaque) {
            f->publish_error = true;
        }
        moq_event_cleanup(&ev);
    }
}

static void setup(fix_t *f, moq_alloc_t *alloc, moq_version_t ver)
{
    memset(f, 0, sizeof(*f));
    f->sp = pair(alloc, ver);
    MOQ_TEST_CHECK(f->sp != NULL);
    f->cl = moq_simpair_client(f->sp);
    f->sv = moq_simpair_server(f->sp);
}

static void teardown(fix_t *f, test_alloc_state_t *as)
{
    moq_event_t ev;
    while (moq_session_poll_events(f->cl, &ev, 1) == 1) moq_event_cleanup(&ev);
    while (moq_session_poll_events(f->sv, &ev, 1) == 1) moq_event_cleanup(&ev);
    moq_simpair_destroy(f->sp);
    MOQ_TEST_CHECK(as->balance == 0);
}

/* cfg_size: how much of moq_publish_cfg_t the caller's build knows. */
static moq_result_t publish(fix_t *f, size_t cfg_size, bool early,
                            bool has_forward, bool forward)
{
    moq_bytes_t parts[] = { MOQ_BYTES_LITERAL("live") };
    moq_publish_cfg_t pc;
    moq_publish_cfg_init_sized(&pc, cfg_size);
    pc.track_namespace = (moq_namespace_t){ parts, 1 };
    pc.track_name = MOQ_BYTES_LITERAL("v");
    pc.has_forward = has_forward;
    pc.forward = forward;
    if (cfg_size >= offsetof(moq_publish_cfg_t, send_before_publish_ok) +
                    sizeof(pc.send_before_publish_ok))
        pc.send_before_publish_ok = early;
    return moq_session_publish(f->cl, &pc, now(f), &f->cpub);
}

static moq_result_t open_subgroup(fix_t *f, uint64_t group,
                                  moq_subgroup_handle_t *sg)
{
    moq_subgroup_cfg_t c;
    moq_subgroup_cfg_init(&c);
    c.group_id = group;
    c.subgroup_id = 0;
    c.publisher_priority = 128;
    return moq_session_open_pub_subgroup(f->cl, f->cpub, &c, now(f), sg);
}

static moq_result_t write_object(fix_t *f, moq_subgroup_handle_t sg,
                                 uint64_t object)
{
    moq_rcbuf_t *b = NULL;
    MOQ_TEST_CHECK(moq_rcbuf_create(moq_alloc_default(),
        (const uint8_t *)"obj", 3, &b) == MOQ_OK);
    moq_result_t rc = moq_session_write_object(f->cl, sg, object, b, now(f));
    moq_rcbuf_decref(b);
    return rc;
}

static moq_result_t send_datagram(fix_t *f, uint64_t group)
{
    moq_rcbuf_t *b = NULL;
    MOQ_TEST_CHECK(moq_rcbuf_create(moq_alloc_default(),
        (const uint8_t *)"dg", 2, &b) == MOQ_OK);
    moq_result_t rc = moq_session_send_pub_object_datagram(f->cl, f->cpub,
        group, 0, 128, false, b, NULL, 0, now(f));
    moq_rcbuf_decref(b);
    return rc;
}

static void accept(fix_t *f, bool has_forward, bool forward)
{
    moq_accept_publish_cfg_t ac;
    moq_accept_publish_cfg_init_sized(&ac, sizeof(ac));
    ac.has_forward = has_forward;
    ac.forward = forward;
    MOQ_TEST_CHECK_EQ_INT((int)moq_session_accept_publish(f->sv, f->spub, &ac,
                                                           now(f)), (int)MOQ_OK);
    run(f);
}

/* Whether the publisher still holds an open subgroup for its publication. */
static bool publisher_has_open_subgroup(const fix_t *f)
{
    for (size_t i = 0; i < f->cl->sg_cap; i++) {
        const moq_sg_entry_t *e = &f->cl->subgroups[i];
        if ((e->state == MOQ_SG_OPEN || e->state == MOQ_SG_STREAMING) &&
            moq_publication_eq(e->pub, f->cpub))
            return true;
    }
    return false;
}

/* Opted in with Forward 1: a subgroup and a datagram go out at once and reach
 * the subscriber while it has not answered; after its PUBLISH_OK (Forward 1)
 * the same subgroup keeps carrying objects. */
static void objects_before_the_answer(moq_version_t ver)
{
    test_alloc_state_t as = {0};
    moq_alloc_t alloc = test_allocator(&as);
    fix_t f;
    setup(&f, &alloc, ver);

    MOQ_TEST_CHECK_EQ_INT((int)publish(&f, sizeof(moq_publish_cfg_t), true,
                                       false, false), (int)MOQ_OK);
    moq_subgroup_handle_t sg;
    MOQ_TEST_CHECK_EQ_INT((int)open_subgroup(&f, 0, &sg), (int)MOQ_OK);
    MOQ_TEST_CHECK_EQ_INT((int)write_object(&f, sg, 0), (int)MOQ_OK);
    MOQ_TEST_CHECK_EQ_INT((int)send_datagram(&f, 1), (int)MOQ_OK);
    run(&f);
    MOQ_TEST_CHECK(f.requested);
    MOQ_TEST_CHECK(!f.publish_ok);
    MOQ_TEST_CHECK_EQ_INT(f.objects, 2);

    accept(&f, false, false);
    MOQ_TEST_CHECK(f.publish_ok && f.ok_forward);
    MOQ_TEST_CHECK_EQ_INT((int)write_object(&f, sg, 1), (int)MOQ_OK);
    MOQ_TEST_CHECK_EQ_INT((int)moq_session_close_subgroup(f.cl, sg, now(&f)),
                          (int)MOQ_OK);
    run(&f);
    MOQ_TEST_CHECK_EQ_INT(f.objects, 3);
    MOQ_TEST_CHECK_EQ_INT((int)moq_session_state(f.cl), (int)MOQ_SESS_ESTABLISHED);
    MOQ_TEST_CHECK_EQ_INT((int)moq_session_state(f.sv), (int)MOQ_SESS_ESTABLISHED);
    teardown(&f, &as);
}

/* Without the opt-in, or from a caller built before it, or with Forward 0,
 * nothing is sent before the answer. */
static void nothing_before_the_answer(moq_version_t ver, size_t cfg_size,
                                      bool early, bool forward)
{
    test_alloc_state_t as = {0};
    moq_alloc_t alloc = test_allocator(&as);
    fix_t f;
    setup(&f, &alloc, ver);

    MOQ_TEST_CHECK_EQ_INT((int)publish(&f, cfg_size, early, true, forward),
                          (int)MOQ_OK);
    moq_subgroup_handle_t sg;
    MOQ_TEST_CHECK_EQ_INT((int)open_subgroup(&f, 0, &sg),
                          (int)MOQ_ERR_WRONG_STATE);
    MOQ_TEST_CHECK_EQ_INT((int)send_datagram(&f, 0), (int)MOQ_ERR_WRONG_STATE);
    run(&f);
    MOQ_TEST_CHECK(f.requested);
    MOQ_TEST_CHECK_EQ_INT(f.objects, 0);

    /* Draft-22 PUBLISH_OK carries no Forward State: the PUBLISH's stands. */
    accept(&f, ver != MOQ_VERSION_DRAFT_22, forward);
    MOQ_TEST_CHECK(f.publish_ok && f.ok_forward == forward);
    if (forward) {
        MOQ_TEST_CHECK_EQ_INT((int)open_subgroup(&f, 0, &sg), (int)MOQ_OK);
        MOQ_TEST_CHECK_EQ_INT((int)write_object(&f, sg, 0), (int)MOQ_OK);
        MOQ_TEST_CHECK_EQ_INT((int)moq_session_close_subgroup(f.cl, sg, now(&f)),
                              (int)MOQ_OK);
        run(&f);
        MOQ_TEST_CHECK_EQ_INT(f.objects, 1);
    }
    teardown(&f, &as);
}

/* Drafts 16 and 18: a PUBLISH_OK with Forward 0 ends delivery of the objects
 * sent before it -- neither the open subgroup nor a new one carries more. */
static void answer_pauses(moq_version_t ver)
{
    test_alloc_state_t as = {0};
    moq_alloc_t alloc = test_allocator(&as);
    fix_t f;
    setup(&f, &alloc, ver);

    MOQ_TEST_CHECK_EQ_INT((int)publish(&f, sizeof(moq_publish_cfg_t), true,
                                       true, true), (int)MOQ_OK);
    moq_subgroup_handle_t sg;
    MOQ_TEST_CHECK_EQ_INT((int)open_subgroup(&f, 0, &sg), (int)MOQ_OK);
    MOQ_TEST_CHECK_EQ_INT((int)write_object(&f, sg, 0), (int)MOQ_OK);
    run(&f);
    MOQ_TEST_CHECK_EQ_INT(f.objects, 1);

    accept(&f, true, false);
    MOQ_TEST_CHECK(f.publish_ok && !f.ok_forward);
    MOQ_TEST_CHECK_EQ_INT((int)write_object(&f, sg, 1), (int)MOQ_ERR_WRONG_STATE);
    moq_subgroup_handle_t sg2;
    MOQ_TEST_CHECK_EQ_INT((int)open_subgroup(&f, 1, &sg2),
                          (int)MOQ_ERR_WRONG_STATE);
    MOQ_TEST_CHECK_EQ_INT((int)send_datagram(&f, 1), (int)MOQ_ERR_WRONG_STATE);
    MOQ_TEST_CHECK_EQ_INT((int)moq_session_reset_subgroup(f.cl, sg, 0, now(&f)),
                          (int)MOQ_OK);
    run(&f);
    MOQ_TEST_CHECK_EQ_INT(f.objects, 1);
    MOQ_TEST_CHECK_EQ_INT((int)moq_session_state(f.cl), (int)MOQ_SESS_ESTABLISHED);
    teardown(&f, &as);
}

/* The subscriber refuses the PUBLISH after objects went out: the
 * publication ends and so does every subgroup it had open. */
static void refused_after_objects(moq_version_t ver)
{
    test_alloc_state_t as = {0};
    moq_alloc_t alloc = test_allocator(&as);
    fix_t f;
    setup(&f, &alloc, ver);

    MOQ_TEST_CHECK_EQ_INT((int)publish(&f, sizeof(moq_publish_cfg_t), true,
                                       true, true), (int)MOQ_OK);
    moq_subgroup_handle_t sg;
    MOQ_TEST_CHECK_EQ_INT((int)open_subgroup(&f, 0, &sg), (int)MOQ_OK);
    MOQ_TEST_CHECK_EQ_INT((int)write_object(&f, sg, 0), (int)MOQ_OK);
    run(&f);
    MOQ_TEST_CHECK(f.requested);

    moq_reject_publish_cfg_t rj;
    moq_reject_publish_cfg_init(&rj);
    rj.error_code = MOQ_REQUEST_ERROR_UNINTERESTED;
    MOQ_TEST_CHECK_EQ_INT((int)moq_session_reject_publish(f.sv, f.spub, &rj,
                                                           now(&f)), (int)MOQ_OK);
    run(&f);
    MOQ_TEST_CHECK(f.publish_error);
    MOQ_TEST_CHECK(!publisher_has_open_subgroup(&f));
    MOQ_TEST_CHECK(write_object(&f, sg, 1) != MOQ_OK);
    MOQ_TEST_CHECK(open_subgroup(&f, 1, &sg) != MOQ_OK);
    MOQ_TEST_CHECK_EQ_INT((int)moq_session_state(f.cl), (int)MOQ_SESS_ESTABLISHED);
    MOQ_TEST_CHECK_EQ_INT((int)moq_session_state(f.sv), (int)MOQ_SESS_ESTABLISHED);
    teardown(&f, &as);
}

int main(void)
{
    const moq_version_t versions[3] = {
        MOQ_VERSION_DRAFT_16, MOQ_VERSION_DRAFT_18, MOQ_VERSION_DRAFT_22 };
    const size_t full = sizeof(moq_publish_cfg_t);
    const size_t before = offsetof(moq_publish_cfg_t, send_before_publish_ok);
    for (int i = 0; i < 3; i++) {
        objects_before_the_answer(versions[i]);
        nothing_before_the_answer(versions[i], full, false, true);
        nothing_before_the_answer(versions[i], before, true, true);
        nothing_before_the_answer(versions[i], full, true, false);
        refused_after_objects(versions[i]);
    }
    answer_pauses(MOQ_VERSION_DRAFT_16);
    answer_pauses(MOQ_VERSION_DRAFT_18);
    printf("%s: %d failures\n", failures ? "FAIL" : "PASS", failures);
    return failures ? 1 : 0;
}
