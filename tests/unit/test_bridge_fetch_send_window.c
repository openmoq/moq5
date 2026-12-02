/*
 * The fetch send window: one FETCH response the receiver reads slowly must
 * not hold back the other streams of its connection.
 *
 * The bridge keeps data its endpoint refuses in one budget for the whole
 * connection (max_retained_bytes), and at that budget it takes no new work.
 * A FETCH response has no deadline, so without a limit of its own a response
 * whose stream is flow-control blocked fills the budget and every other
 * stream waits for the fetcher to read.
 *
 * Pinned, through two real bridges over fake endpoints, on drafts 16, 18
 * and 22, with the response stream refusing every write:
 * - moq_session_write_fetch_object returns MOQ_ERR_WOULD_BLOCK once the
 *   response holds a window (max_retained_bytes / BRIDGE_FETCH_WINDOW_DIVISOR)
 *   of bytes the endpoint has not accepted, long before the budget or the
 *   action queue is full;
 * - a subgroup opened, written and closed after that reaches the endpoint
 *   in the next service pass;
 * - moq_session_end_fetch is not refused by the window;
 * - once the endpoint accepts the response's bytes the writer is admitted
 *   again;
 * - a response with nothing unaccepted takes one Object larger than the
 *   window, and neither an Object nor a range marker after it until that
 *   Object is accepted;
 * - with the bridge destroyed the session has no window.
 */
#include <moq/moq.h>
#include <moq/transport_bridge.h>
#include "test_support.h"

#include <stdbool.h>
#include <stdlib.h>

static int failures = 0;

#include "../support/bridge_wire_pair.h"
#include "test_binding_support.h"
#include "../../core/src/bridge/transport_bridge_internal.h"

#define WINDOW ((size_t)(MOQ_TRANSPORT_BRIDGE_RETAINED_DEFAULT / \
                         BRIDGE_FETCH_WINDOW_DIVISOR))
/* A few Objects fit a window. */
#define OBJECT_BYTES (WINDOW / 4)
/* More than the bytes any Object header takes. */
#define HEADER_SLACK 64u

static moq_bytes_t ns_part = { (const uint8_t *)"live", 4 };

/* Everything created so far, in reverse; safe on a partly opened pair. */
static void close_partial(rl_pair_t *p)
{
    if (p->cb) moq_transport_bridge_destroy(p->cb);
    if (p->sb) moq_transport_bridge_destroy(p->sb);
    if (p->c) moq_session_destroy(p->c);
    if (p->s) moq_session_destroy(p->s);
    memset(p, 0, sizeof(*p));
}

/* The pair, as bridge_wire_pair's pair_open, with the draft-22 binding and
 * server start that pair_open does not do. Every limit is the default. */
static bool open_pair(rl_pair_t *p, moq_version_t ver)
{
    memset(p, 0, sizeof(*p));
    p->ver = ver;
    p->now = 1000;
    p->client_control_sid = UINT64_MAX;
    p->server_control_uni = UINT64_MAX;
    p->calloc = test_allocator(&p->cas);
    p->salloc = test_allocator(&p->sas);
    moq_session_cfg_t cc, sc;
    moq_session_cfg_init_sized(&cc, sizeof(cc), &p->calloc, MOQ_PERSPECTIVE_CLIENT);
    moq_session_cfg_init_sized(&sc, sizeof(sc), &p->salloc, MOQ_PERSPECTIVE_SERVER);
    cc.version = sc.version = ver;
    cc.send_request_capacity = sc.send_request_capacity = true;
    cc.initial_request_capacity = sc.initial_request_capacity = 64;
    if (moq_session_create(&cc, p->now, &p->c) < 0) return false;
    if (moq_session_create(&sc, p->now, &p->s) < 0) return false;
    fake_endpoint_init(&p->cep, 1000, 2000);
    fake_endpoint_init(&p->sep, 3000, 4000);
    p->cep.vtable.capabilities |= MOQ_TRANSPORT_CAP_HOLD_INPUT;
    p->sep.vtable.capabilities |= MOQ_TRANSPORT_CAP_HOLD_INPUT;
    moq_transport_bridge_cfg_t bc, sbc;
    moq_transport_bridge_cfg_init(&bc, &p->calloc);
    moq_transport_bridge_cfg_init(&sbc, &p->salloc);
    if (moq_transport_bridge_create(&bc, p->c, &p->cep.vtable, &p->cep, &p->cb) < 0) return false;
    if (moq_transport_bridge_create(&sbc, p->s, &p->sep.vtable, &p->sep, &p->sb) < 0) return false;
    if (test_bind_if_required(p->c) != MOQ_OK || test_bind_if_required(p->s) != MOQ_OK) return false;
    if (moq_session_start(p->c, p->now) < 0) return false;
    if (moq_session_uses_uni_control(p->s) && moq_session_start(p->s, p->now) < 0) return false;
    shuttle(p);
    obs_t ob;
    memset(&ob, 0, sizeof(ob));
    drain(p->c, &ob);
    drain(p->s, &ob);
    return moq_session_state(p->c) == MOQ_SESS_ESTABLISHED &&
           moq_session_state(p->s) == MOQ_SESS_ESTABLISHED;
}

static bool accepted_subscription(rl_pair_t *p, moq_subscription_t *ssub)
{
    moq_subscribe_cfg_t sc;
    moq_subscribe_cfg_init(&sc);
    sc.track_namespace = (moq_namespace_t){ &ns_part, 1 };
    sc.track_name = MOQ_BYTES_LITERAL("t");
    sc.filter = MOQ_SUBSCRIBE_FILTER_ABSOLUTE_START;
    moq_subscription_t csub;
    if (moq_session_subscribe(p->c, &sc, p->now, &csub) != MOQ_OK) return false;
    shuttle(p);
    moq_event_t ev;
    *ssub = MOQ_SUBSCRIPTION_INVALID;
    while (moq_session_poll_events(p->s, &ev, 1) > 0) {
        if (ev.kind == MOQ_EVENT_SUBSCRIBE_REQUEST) *ssub = ev.u.subscribe_request.sub;
        moq_event_cleanup(&ev);
    }
    if (!moq_subscription_is_valid(*ssub)) return false;
    moq_accept_subscribe_cfg_t ac;
    moq_accept_subscribe_cfg_init(&ac);
    if (moq_session_accept_subscribe(p->s, *ssub, &ac, p->now) != MOQ_OK) return false;
    shuttle(p);
    obs_t ob;
    memset(&ob, 0, sizeof(ob));
    drain(p->c, &ob);
    return true;
}

/* A FETCH the server accepted, with its response stream open at the
 * server's endpoint (*data_sid) and nothing of it left to hand over. */
static bool accepted_fetch(rl_pair_t *p, moq_fetch_t *sfetch, uint64_t *data_sid)
{
    moq_fetch_cfg_t fc;
    moq_fetch_cfg_init(&fc);
    fc.track_namespace = (moq_namespace_t){ &ns_part, 1 };
    fc.track_name = MOQ_BYTES_LITERAL("past");
    fc.end_group = 1000;
    moq_fetch_t cfetch;
    if (moq_session_fetch(p->c, &fc, p->now, &cfetch) != MOQ_OK) return false;
    shuttle(p);
    obs_t ob;
    memset(&ob, 0, sizeof(ob));
    drain(p->s, &ob);
    if (ob.fetch_request != 1) return false;
    *sfetch = ob.fetch;
    moq_accept_fetch_cfg_t ac;
    moq_accept_fetch_cfg_init(&ac);
    ac.end_group = 1000;
    if (moq_session_accept_fetch(p->s, *sfetch, &ac, p->now) != MOQ_OK) return false;
    fake_endpoint_clear_ops(&p->sep);
    if (moq_transport_bridge_service(p->sb, p->now) != MOQ_OK) return false;
    bool found = false;
    for (size_t i = 0; i < p->sep.count; i++)
        if (p->sep.ops[i].kind == FAKE_OP_OPEN_UNI) {
            *data_sid = p->sep.ops[i].stream_id;
            found = true;
        }
    shuttle(p);
    drain(p->c, &ob);
    return found;
}

static moq_result_t write_object(rl_pair_t *p, moq_fetch_t f, uint64_t object_id,
                                 size_t len)
{
    uint8_t *bytes = calloc(1, len);
    moq_rcbuf_t *b = NULL;
    if (!bytes || moq_rcbuf_create(moq_alloc_default(), bytes, len, &b) != MOQ_OK) {
        free(bytes);
        return MOQ_ERR_NOMEM;
    }
    free(bytes);
    moq_fetch_object_cfg_t oc;
    moq_fetch_object_cfg_init(&oc);
    oc.group_id = 0;
    oc.object_id = object_id;
    oc.payload = b;
    moq_result_t rc = moq_session_write_fetch_object(p->s, f, &oc, p->now);
    moq_rcbuf_decref(b);
    return rc;
}

/* One service pass of the server's bridge; nothing is delivered to the
 * client, and the endpoint's bounded recorder starts empty. */
static void serve(rl_pair_t *p)
{
    fake_endpoint_clear_ops(&p->sep);
    p->now += 10;
    MOQ_TEST_CHECK_EQ_INT(moq_transport_bridge_service(p->sb, p->now), MOQ_OK);
}

static size_t writes_to_other_streams(const rl_pair_t *p, uint64_t data_sid)
{
    size_t n = 0;
    for (size_t i = 0; i < p->sep.count; i++)
        if (p->sep.ops[i].kind == FAKE_OP_WRITE && p->sep.ops[i].stream_id != data_sid)
            n++;
    return n;
}

static size_t writes_to_stream(const rl_pair_t *p, uint64_t sid)
{
    size_t n = 0;
    for (size_t i = 0; i < p->sep.count; i++)
        if (p->sep.ops[i].kind == FAKE_OP_WRITE && p->sep.ops[i].stream_id == sid)
            n++;
    return n;
}

/* Write Objects until the first refusal, serving between them so each one
 * reaches the bridge. Returns how many were taken. */
static int fill_window(rl_pair_t *p, moq_fetch_t f, uint64_t *next_object)
{
    int taken = 0;
    for (int i = 0; i < 256; i++) {
        moq_result_t rc = write_object(p, f, *next_object, OBJECT_BYTES);
        if (rc == MOQ_ERR_WOULD_BLOCK) break;
        MOQ_TEST_CHECK_EQ_INT(rc, MOQ_OK);
        if (rc != MOQ_OK) break;
        (*next_object)++;
        taken++;
        serve(p);
    }
    return taken;
}

static void run(moq_version_t ver)
{
    int before = failures;
    rl_pair_t p;
    moq_subscription_t ssub = MOQ_SUBSCRIPTION_INVALID;
    moq_fetch_t sfetch = MOQ_FETCH_INVALID;
    uint64_t data_sid = 0;
    if (!open_pair(&p, ver)) {
        MOQ_TEST_CHECK(!"pair opened");
        close_partial(&p);
        goto report;
    }
    if (!accepted_subscription(&p, &ssub) || !accepted_fetch(&p, &sfetch, &data_sid)) {
        MOQ_TEST_CHECK(!"subscription and fetch accepted");
        pair_close(&p);
        goto report;
    }

    /* The fetcher stops reading: the response stream refuses every write. */
    fake_block_stream(&p.sep, data_sid);
    uint64_t object_id = 0;
    int taken = fill_window(&p, sfetch, &object_id);
    MOQ_TEST_CHECK(taken >= 1);
    MOQ_TEST_CHECK((size_t)taken * OBJECT_BYTES <= WINDOW);
    MOQ_TEST_CHECK(((size_t)taken + 1) * (OBJECT_BYTES + HEADER_SLACK) > WINDOW);
    /* Refused again: nothing was accepted. */
    serve(&p);
    MOQ_TEST_CHECK_EQ_INT(write_object(&p, sfetch, object_id, OBJECT_BYTES),
                          MOQ_ERR_WOULD_BLOCK);
    MOQ_TEST_CHECK(moq_session_action_capacity(p.s) > 8);

    /* Another stream of the connection still goes out. */
    moq_subgroup_cfg_t sgc;
    moq_subgroup_cfg_init(&sgc);
    sgc.group_id = 7;
    moq_subgroup_handle_t sg;
    MOQ_TEST_CHECK_EQ_INT(moq_session_open_subgroup(p.s, ssub, &sgc, p.now, &sg), MOQ_OK);
    static const uint8_t live[] = { 1, 2, 3, 4 };
    moq_rcbuf_t *lb = NULL;
    MOQ_TEST_CHECK_EQ_INT(moq_rcbuf_create(moq_alloc_default(), live, sizeof(live), &lb),
                          MOQ_OK);
    MOQ_TEST_CHECK_EQ_INT(moq_session_write_object(p.s, sg, 0, lb, p.now), MOQ_OK);
    moq_rcbuf_decref(lb);
    MOQ_TEST_CHECK_EQ_INT(moq_session_close_subgroup(p.s, sg, p.now), MOQ_OK);
    serve(&p);
    MOQ_TEST_CHECK(writes_to_other_streams(&p, data_sid) >= 1);
    MOQ_TEST_CHECK_EQ_INT((int)writes_to_stream(&p, data_sid), 0);
    MOQ_TEST_CHECK(!moq_session_has_pending_output(p.s));

    /* The fetcher reads again: the endpoint takes what the bridge held, and
     * the writer is admitted. */
    fake_unblock_stream(&p.sep);
    serve(&p);
    MOQ_TEST_CHECK(writes_to_stream(&p, data_sid) >= (size_t)taken);
    MOQ_TEST_CHECK_EQ_INT(write_object(&p, sfetch, object_id++, OBJECT_BYTES), MOQ_OK);
    serve(&p);

    /* Nothing is unaccepted: one Object larger than the window is taken,
     * and nothing more until the endpoint accepts it. */
    fake_block_stream(&p.sep, data_sid);
    MOQ_TEST_CHECK_EQ_INT(write_object(&p, sfetch, object_id++, WINDOW + 1000), MOQ_OK);
    serve(&p);
    MOQ_TEST_CHECK_EQ_INT(write_object(&p, sfetch, object_id, 1), MOQ_ERR_WOULD_BLOCK);
    MOQ_TEST_CHECK_EQ_INT(moq_session_write_fetch_range(p.s, sfetch,
                              MOQ_FETCH_RANGE_UNKNOWN, 0, object_id, p.now),
                          MOQ_ERR_WOULD_BLOCK);
    fake_unblock_stream(&p.sep);
    serve(&p);
    MOQ_TEST_CHECK_EQ_INT(write_object(&p, sfetch, object_id++, 1), MOQ_OK);
    serve(&p);

    /* The window never refuses the end of the response. */
    fake_block_stream(&p.sep, data_sid);
    (void)fill_window(&p, sfetch, &object_id);
    MOQ_TEST_CHECK_EQ_INT(write_object(&p, sfetch, object_id, OBJECT_BYTES),
                          MOQ_ERR_WOULD_BLOCK);
    MOQ_TEST_CHECK_EQ_INT(moq_session_end_fetch(p.s, sfetch, p.now), MOQ_OK);
    fake_unblock_stream(&p.sep);
    serve(&p);

    pair_close(&p);
report:
    printf("%s: bridge fetch send window draft=%llu\n",
           failures == before ? "PASS" : "FAIL", (unsigned long long)ver);
}

/* Without a transport owner the session has no window: a host that polls
 * actions itself is bounded by the action queue, as before. */
static void run_unowned(moq_version_t ver)
{
    int before = failures;
    rl_pair_t p;
    moq_subscription_t ssub = MOQ_SUBSCRIPTION_INVALID;
    moq_fetch_t sfetch = MOQ_FETCH_INVALID;
    uint64_t data_sid = 0;
    if (!open_pair(&p, ver)) {
        MOQ_TEST_CHECK(!"pair opened");
        close_partial(&p);
        goto report;
    }
    if (!accepted_subscription(&p, &ssub) || !accepted_fetch(&p, &sfetch, &data_sid)) {
        MOQ_TEST_CHECK(!"subscription and fetch accepted");
        pair_close(&p);
        goto report;
    }
    fake_block_stream(&p.sep, data_sid);
    uint64_t object_id = 0;
    (void)fill_window(&p, sfetch, &object_id);
    MOQ_TEST_CHECK_EQ_INT(write_object(&p, sfetch, object_id, OBJECT_BYTES),
                          MOQ_ERR_WOULD_BLOCK);

    moq_transport_bridge_destroy(p.sb);
    p.sb = NULL;
    for (int i = 0; i < 8; i++)
        MOQ_TEST_CHECK_EQ_INT(write_object(&p, sfetch, object_id++, OBJECT_BYTES), MOQ_OK);

    pair_close(&p);
report:
    printf("%s: bridge fetch send window unowned draft=%llu\n",
           failures == before ? "PASS" : "FAIL", (unsigned long long)ver);
}

int main(void)
{
    run(MOQ_VERSION_DRAFT_16);
    run(MOQ_VERSION_DRAFT_18);
    run(MOQ_VERSION_DRAFT_22);
    run_unowned(MOQ_VERSION_DRAFT_16);
    run_unowned(MOQ_VERSION_DRAFT_18);
    run_unowned(MOQ_VERSION_DRAFT_22);
    return failures ? 1 : 0;
}
