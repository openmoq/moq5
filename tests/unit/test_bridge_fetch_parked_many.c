/*
 * Many FETCH responses and fills whose receivers stopped reading: live data
 * and control must still go out on their connection.
 *
 * The bridge holds the data its endpoint refuses in one budget for the whole
 * connection (max_retained_bytes) and at that budget takes no new work. A
 * FETCH response or fill has no deadline, so the session refuses its writer
 * once it holds a window of bytes the endpoint has not accepted, and refuses
 * every such writer once all of them together, ended ones included, hold half
 * the budget: the other half stays for live data and control, however many
 * responses are parked.
 *
 * Two real bridges over fake endpoints; the server's endpoint refuses every
 * write to a stream its receiver does not read. Pinned:
 * - drafts 16, 18 and 22: twelve parked FETCH responses, more than the
 *   budget holds at one window each, every other one ended once its writer
 *   was refused. Every writer is refused with the
 *   action queue far from full, the bridge holds no more than half its
 *   budget and one Object, a subgroup opened, written and closed after that
 *   reaches the subscriber, and so does the SUBSCRIBE_OK of a new
 *   subscription. Once the receivers read again everything goes out and the
 *   responses still open are admitted again.
 * - draft 22: the same with twelve parked fills.
 * - drafts 16, 18 and 22: twelve FETCH responses written in turn with no
 *   service pass between the writes take no more than half the budget and
 *   one Object, all of it still in the action queue.
 * - draft 22: a parked fill is refused once it holds its window, and another
 *   fill of the connection still takes Objects.
 * - drafts 16, 18 and 22: with three responses parked at their windows, a
 *   fourth response still takes Objects.
 */
#include <moq/moq.h>
#include <moq/transport_bridge.h>
#include "test_support.h"

#include <stdbool.h>
#include <stdio.h>
#include <stdlib.h>

static int failures = 0;

#include "../support/bridge_wire_pair.h"
#include "test_binding_support.h"
#include "../../core/src/bridge/transport_bridge_internal.h"

#define BUDGET ((uint64_t)MOQ_TRANSPORT_BRIDGE_RETAINED_DEFAULT)
#define WINDOW (BUDGET / BRIDGE_FETCH_WINDOW_DIVISOR)
#define LIMIT (BUDGET / 2u)
#define OBJECT_BYTES 16384u
/* More than the bytes any Object header takes. */
#define HEADER_SLACK 64u
#define PARKED 12

static moq_bytes_t ns_part = { (const uint8_t *)"live", 4 };

/* -- the server's endpoint: streams whose receiver does not read --------- */

static struct {
    uint64_t sids[PARKED];
    size_t n;
} g_parked;

static bool is_parked(uint64_t sid)
{
    for (size_t i = 0; i < g_parked.n; i++)
        if (g_parked.sids[i] == sid) return true;
    return false;
}

static void park(uint64_t sid)
{
    MOQ_TEST_CHECK(g_parked.n < PARKED);
    if (g_parked.n < PARKED) g_parked.sids[g_parked.n++] = sid;
}

static moq_transport_result_t parked_write(void *ctx, uint64_t sid, const uint8_t *data,
                                           size_t len, bool fin)
{
    if (is_parked(sid)) {
        ((fake_endpoint_t *)ctx)->block_count++;
        return MOQ_TRANSPORT_WOULD_BLOCK;
    }
    return fake_write(ctx, sid, data, len, fin);
}

/* -- the pair ------------------------------------------------------------- */

static void close_partial(rl_pair_t *p)
{
    if (p->cb) moq_transport_bridge_destroy(p->cb);
    if (p->sb) moq_transport_bridge_destroy(p->sb);
    if (p->c) moq_session_destroy(p->c);
    if (p->s) moq_session_destroy(p->s);
    memset(p, 0, sizeof(*p));
}

/* As bridge_wire_pair's pair_open, with the draft-22 binding and server
 * start, and the server's endpoint refusing parked streams. */
static bool open_pair(rl_pair_t *p, moq_version_t ver)
{
    memset(&g_parked, 0, sizeof(g_parked));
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
    p->sep.vtable.write = parked_write;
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

/* A subscription to `track` the server accepted, with a fill of the past
 * when `fill` is set; the server's FILL_REQUEST is left in its queue.
 * Returns whether the subscriber saw SUBSCRIBE_OK. */
static bool subscribed(rl_pair_t *p, const char *track, bool fill,
                       moq_subscription_t *ssub)
{
    moq_location_filter_cfg_t loc;
    moq_location_filter_cfg_init(&loc);
    loc.kind = MOQ_LOCATION_FILTER_ABSOLUTE_START;
    moq_fill_cfg_t fc;
    moq_fill_cfg_init(&fc);
    fc.location = &loc;
    moq_subscribe_cfg_t sc;
    moq_subscribe_cfg_init(&sc);
    sc.track_namespace = (moq_namespace_t){ &ns_part, 1 };
    sc.track_name = (moq_bytes_t){ (const uint8_t *)track, strlen(track) };
    sc.filter = fill ? MOQ_SUBSCRIBE_FILTER_LARGEST_OBJECT
                     : MOQ_SUBSCRIBE_FILTER_ABSOLUTE_START;
    if (fill) sc.fill = &fc;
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
    if (fill) {
        ac.has_largest = true;
        ac.largest_group = 2;
        ac.largest_object = 0;
    }
    if (moq_session_accept_subscribe(p->s, *ssub, &ac, p->now) != MOQ_OK) return false;
    shuttle(p);
    bool ok = false;
    while (moq_session_poll_events(p->c, &ev, 1) > 0) {
        if (ev.kind == MOQ_EVENT_SUBSCRIBE_OK) ok = true;
        moq_event_cleanup(&ev);
    }
    return ok;
}

/* The uni stream the server's endpoint opened in the last pass. */
static bool opened_uni(const rl_pair_t *p, uint64_t *sid)
{
    bool found = false;
    for (size_t i = 0; i < p->sep.count; i++)
        if (p->sep.ops[i].kind == FAKE_OP_OPEN_UNI) {
            *sid = p->sep.ops[i].stream_id;
            found = true;
        }
    return found;
}

/* A FETCH the server accepted, its response stream open (*sid). */
static bool accepted_fetch(rl_pair_t *p, moq_fetch_t *sfetch, uint64_t *sid)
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
    bool found = opened_uni(p, sid);
    shuttle(p);
    drain(p->c, &ob);
    return found;
}

/* A fill of a new subscription to `track`, opened by the server (*sid). */
static bool opened_fill(rl_pair_t *p, const char *track, moq_fill_t *sfill, uint64_t *sid)
{
    moq_subscription_t ssub;
    if (!subscribed(p, track, true, &ssub)) return false;
    bool got = false;
    moq_event_t ev;
    while (moq_session_poll_events(p->s, &ev, 1) > 0) {
        if (ev.kind == MOQ_EVENT_FILL_REQUEST) {
            *sfill = ev.u.fill_request.fill;
            got = true;
        }
        moq_event_cleanup(&ev);
    }
    if (!got || moq_session_open_fill(p->s, *sfill, p->now) != MOQ_OK) return false;
    fake_endpoint_clear_ops(&p->sep);
    if (moq_transport_bridge_service(p->sb, p->now) != MOQ_OK) return false;
    bool found = opened_uni(p, sid);
    shuttle(p);
    obs_t ob;
    memset(&ob, 0, sizeof(ob));
    drain(p->c, &ob);
    return found;
}

/* One response: a FETCH or a fill. */
typedef struct {
    bool is_fill;
    moq_fetch_t fetch;
    moq_fill_t fill;
    uint64_t sid;
    uint64_t next;
    bool ended;
} resp_t;

static moq_result_t write_one(rl_pair_t *p, resp_t *r)
{
    uint8_t *bytes = calloc(1, OBJECT_BYTES);
    moq_rcbuf_t *b = NULL;
    if (!bytes || moq_rcbuf_create(moq_alloc_default(), bytes, OBJECT_BYTES, &b) != MOQ_OK) {
        free(bytes);
        return MOQ_ERR_NOMEM;
    }
    free(bytes);
    moq_fetch_object_cfg_t oc;
    moq_fetch_object_cfg_init(&oc);
    oc.group_id = 0;
    oc.object_id = r->next;
    oc.payload = b;
    moq_result_t rc = r->is_fill ? moq_session_write_fill_object(p->s, r->fill, &oc, p->now)
                                 : moq_session_write_fetch_object(p->s, r->fetch, &oc, p->now);
    moq_rcbuf_decref(b);
    if (rc == MOQ_OK) r->next++;
    return rc;
}

static moq_result_t end_one(rl_pair_t *p, resp_t *r)
{
    moq_result_t rc = r->is_fill ? moq_session_end_fill(p->s, r->fill, p->now)
                                 : moq_session_end_fetch(p->s, r->fetch, p->now);
    if (rc == MOQ_OK) r->ended = true;
    return rc;
}

/* One service pass of the server's bridge; nothing reaches the client. */
static void serve(rl_pair_t *p)
{
    fake_endpoint_clear_ops(&p->sep);
    p->now += 10;
    MOQ_TEST_CHECK_EQ_INT(moq_transport_bridge_service(p->sb, p->now), MOQ_OK);
}

/* The receivers read again: the endpoint takes everything held for them.
 * Response Objects are larger than the fake endpoint's recorder keeps whole,
 * so from here on they are taken without reaching the client. */
static void unpark_all(rl_pair_t *p)
{
    g_parked.n = 0;
    for (int i = 0; i < 64 && moq_transport_bridge_has_outbound_pending(p->sb); i++)
        serve(p);
}

/* Objects until the session refuses one, served between them. Returns how
 * many it took. */
static int write_until_refused(rl_pair_t *p, resp_t *r)
{
    int taken = 0;
    for (int i = 0; i < 256; i++) {
        moq_result_t rc = write_one(p, r);
        if (rc == MOQ_ERR_WOULD_BLOCK) break;
        MOQ_TEST_CHECK_EQ_INT(rc, MOQ_OK);
        if (rc != MOQ_OK) break;
        taken++;
        serve(p);
    }
    return taken;
}

/* `n` responses of one kind, opened before any is parked. */
static bool open_responses(rl_pair_t *p, resp_t *r, int n, bool fills)
{
    for (int i = 0; i < n; i++) {
        memset(&r[i], 0, sizeof(r[i]));
        r[i].is_fill = fills;
        char track[16];
        snprintf(track, sizeof(track), "f%d", i);
        bool ok = fills ? opened_fill(p, track, &r[i].fill, &r[i].sid)
                        : accepted_fetch(p, &r[i].fetch, &r[i].sid);
        if (!ok) return false;
    }
    return true;
}

/* Live Objects of group 7 the subscriber has received; other events dropped. */
static int live_received(rl_pair_t *p)
{
    int n = 0;
    moq_event_t ev;
    while (moq_session_poll_events(p->c, &ev, 1) > 0) {
        if (ev.kind == MOQ_EVENT_OBJECT_RECEIVED && ev.u.object_received.group_id == 7)
            n++;
        moq_event_cleanup(&ev);
    }
    return n;
}

/* A group on the live subscription, then whether it reached the subscriber. */
static bool live_goes_out(rl_pair_t *p, moq_subscription_t ssub)
{
    moq_subgroup_cfg_t sgc;
    moq_subgroup_cfg_init(&sgc);
    sgc.group_id = 7;
    moq_subgroup_handle_t sg;
    moq_result_t rc = moq_session_open_subgroup(p->s, ssub, &sgc, p->now, &sg);
    MOQ_TEST_CHECK_EQ_INT(rc, MOQ_OK);
    if (rc != MOQ_OK) return false;
    static const uint8_t live[] = { 1, 2, 3, 4 };
    moq_rcbuf_t *lb = NULL;
    MOQ_TEST_CHECK_EQ_INT(moq_rcbuf_create(moq_alloc_default(), live, sizeof(live), &lb),
                          MOQ_OK);
    MOQ_TEST_CHECK_EQ_INT(moq_session_write_object(p->s, sg, 0, lb, p->now), MOQ_OK);
    moq_rcbuf_decref(lb);
    MOQ_TEST_CHECK_EQ_INT(moq_session_close_subgroup(p->s, sg, p->now), MOQ_OK);
    shuttle(p);
    return live_received(p) == 1;
}

static void run_many(moq_version_t ver, bool fills)
{
    int before = failures;
    rl_pair_t p;
    moq_subscription_t ssub = MOQ_SUBSCRIPTION_INVALID;
    resp_t r[PARKED];
    if (!open_pair(&p, ver)) {
        MOQ_TEST_CHECK(!"pair opened");
        close_partial(&p);
        goto report;
    }
    if (!subscribed(&p, "t", false, &ssub) || !open_responses(&p, r, PARKED, fills)) {
        MOQ_TEST_CHECK(!"subscription and responses set up");
        pair_close(&p);
        goto report;
    }

    /* Every receiver stops reading. Each writer runs until the session
     * refuses it; every other response then ends. */
    for (int i = 0; i < PARKED; i++) park(r[i].sid);
    uint64_t taken = 0;
    for (int i = 0; i < PARKED; i++) {
        taken += (uint64_t)write_until_refused(&p, &r[i]);
        if (i % 2) MOQ_TEST_CHECK_EQ_INT(end_one(&p, &r[i]), MOQ_OK);
        serve(&p);
    }
    for (int i = 0; i < PARKED; i++)
        if (!r[i].ended)
            MOQ_TEST_CHECK_EQ_INT(write_one(&p, &r[i]), MOQ_ERR_WOULD_BLOCK);
    MOQ_TEST_CHECK(moq_session_action_capacity(p.s) > 8);
    MOQ_TEST_CHECK(taken * OBJECT_BYTES <= LIMIT + OBJECT_BYTES);
    MOQ_TEST_CHECK(p.sb->dq_bytes <= LIMIT + OBJECT_BYTES + PARKED * HEADER_SLACK);

    /* Live data and control still go out. */
    MOQ_TEST_CHECK(live_goes_out(&p, ssub));
    moq_subscription_t ssub2;
    MOQ_TEST_CHECK(subscribed(&p, "t2", false, &ssub2));

    /* The receivers read again: everything goes out, and the responses still
     * open are admitted again. */
    unpark_all(&p);
    MOQ_TEST_CHECK(!moq_transport_bridge_has_outbound_pending(p.sb));
    for (int i = 0; i < PARKED; i++)
        if (!r[i].ended) {
            MOQ_TEST_CHECK_EQ_INT(write_one(&p, &r[i]), MOQ_OK);
            MOQ_TEST_CHECK_EQ_INT(end_one(&p, &r[i]), MOQ_OK);
        }
    serve(&p);
    MOQ_TEST_CHECK(!moq_transport_bridge_has_outbound_pending(p.sb));

    pair_close(&p);
report:
    printf("%s: %d parked %s draft=%llu\n", failures == before ? "PASS" : "FAIL",
           PARKED, fills ? "fills" : "FETCH responses", (unsigned long long)ver);
}

/* Writes with no service pass between them: what the action queue holds
 * counts towards the limit too. */
static void run_burst(moq_version_t ver)
{
    int before = failures;
    rl_pair_t p;
    resp_t r[PARKED];
    if (!open_pair(&p, ver)) {
        MOQ_TEST_CHECK(!"pair opened");
        close_partial(&p);
        goto report;
    }
    if (!open_responses(&p, r, PARKED, false)) {
        MOQ_TEST_CHECK(!"fetches accepted");
        pair_close(&p);
        goto report;
    }
    uint64_t taken = 0;
    for (bool more = true; more;) {
        more = false;
        for (int i = 0; i < PARKED; i++)
            if (write_one(&p, &r[i]) == MOQ_OK) {
                taken++;
                more = true;
            }
    }
    MOQ_TEST_CHECK(taken * OBJECT_BYTES <= LIMIT + OBJECT_BYTES);
    MOQ_TEST_CHECK(moq_session_action_capacity(p.s) > 8);
    for (int i = 0; i < 64 && (moq_session_has_pending_output(p.s) ||
                                moq_transport_bridge_has_outbound_pending(p.sb)); i++)
        serve(&p);
    for (int i = 0; i < PARKED; i++) MOQ_TEST_CHECK_EQ_INT(end_one(&p, &r[i]), MOQ_OK);
    serve(&p);
    pair_close(&p);
report:
    printf("%s: %d FETCH responses written without a service pass draft=%llu\n",
           failures == before ? "PASS" : "FAIL", PARKED, (unsigned long long)ver);
}

/* A parked fill holds no more than its window; another fill still goes. */
static void run_fill_window(void)
{
    int before = failures;
    rl_pair_t p;
    resp_t r[2];
    if (!open_pair(&p, MOQ_VERSION_DRAFT_22)) {
        MOQ_TEST_CHECK(!"pair opened");
        close_partial(&p);
        goto report;
    }
    if (!open_responses(&p, r, 2, true)) {
        MOQ_TEST_CHECK(!"fills opened");
        pair_close(&p);
        goto report;
    }
    park(r[0].sid);
    int taken = write_until_refused(&p, &r[0]);
    MOQ_TEST_CHECK(taken >= 1);
    MOQ_TEST_CHECK((uint64_t)taken * OBJECT_BYTES <= WINDOW);
    MOQ_TEST_CHECK(((uint64_t)taken + 1) * (OBJECT_BYTES + HEADER_SLACK) > WINDOW);
    MOQ_TEST_CHECK(moq_session_action_capacity(p.s) > 8);
    for (int i = 0; i < 8; i++) {
        MOQ_TEST_CHECK_EQ_INT(write_one(&p, &r[1]), MOQ_OK);
        serve(&p);
    }
    MOQ_TEST_CHECK_EQ_INT(end_one(&p, &r[1]), MOQ_OK);
    unpark_all(&p);
    MOQ_TEST_CHECK_EQ_INT(end_one(&p, &r[0]), MOQ_OK);
    serve(&p);
    pair_close(&p);
report:
    printf("%s: parked fill window draft=%llu\n", failures == before ? "PASS" : "FAIL",
           (unsigned long long)MOQ_VERSION_DRAFT_22);
}

/* Three responses parked at their windows leave room for a fourth. */
static void run_three_parked(moq_version_t ver)
{
    int before = failures;
    rl_pair_t p;
    resp_t r[4];
    if (!open_pair(&p, ver)) {
        MOQ_TEST_CHECK(!"pair opened");
        close_partial(&p);
        goto report;
    }
    if (!open_responses(&p, r, 4, false)) {
        MOQ_TEST_CHECK(!"fetches accepted");
        pair_close(&p);
        goto report;
    }
    for (int i = 0; i < 3; i++) {
        park(r[i].sid);
        MOQ_TEST_CHECK(write_until_refused(&p, &r[i]) >= 1);
    }
    for (int i = 0; i < 8; i++) {
        MOQ_TEST_CHECK_EQ_INT(write_one(&p, &r[3]), MOQ_OK);
        serve(&p);
    }
    MOQ_TEST_CHECK_EQ_INT(end_one(&p, &r[3]), MOQ_OK);
    unpark_all(&p);
    for (int i = 0; i < 3; i++) MOQ_TEST_CHECK_EQ_INT(end_one(&p, &r[i]), MOQ_OK);
    serve(&p);
    pair_close(&p);
report:
    printf("%s: three parked FETCH responses and a fourth draft=%llu\n",
           failures == before ? "PASS" : "FAIL", (unsigned long long)ver);
}

int main(void)
{
    run_many(MOQ_VERSION_DRAFT_16, false);
    run_many(MOQ_VERSION_DRAFT_18, false);
    run_many(MOQ_VERSION_DRAFT_22, false);
    run_many(MOQ_VERSION_DRAFT_22, true);
    run_burst(MOQ_VERSION_DRAFT_16);
    run_burst(MOQ_VERSION_DRAFT_18);
    run_burst(MOQ_VERSION_DRAFT_22);
    run_fill_window();
    run_three_parked(MOQ_VERSION_DRAFT_16);
    run_three_parked(MOQ_VERSION_DRAFT_18);
    run_three_parked(MOQ_VERSION_DRAFT_22);
    return failures ? 1 : 0;
}
