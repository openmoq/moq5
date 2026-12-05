/*
 * A FETCH response its fetcher stopped reading, over an endpoint that holds
 * the bytes it accepts in one send queue for the whole connection
 * (MOQ_TRANSPORT_CAP_SHARED_ADMISSION), as the picoquic and picoquic
 * WebTransport endpoints do: the response must not hold that queue, or every
 * other stream of the connection waits for the fetcher to read.
 *
 * Two real bridges over fake endpoints. The server's endpoint puts every
 * write into the adapters' send queue (adapters/common/moq_pq_send_queue.c,
 * default budget), reports the budget through budget_spent and declares the
 * share per stream (MOQ_TRANSPORT_CAP_STREAM_SHARE), as those endpoints do.
 * After each service pass the transport takes every queued byte of every
 * stream except the response's, for which its peer gives no flow-control
 * credit.
 *
 * Pinned on drafts 16, 18 and 22, for an endpoint that leaves the response
 * unmarked (no set_stream_paced) and for one that marks it paced:
 * - the queue holds no more of the response than one stream's share of its
 *   budget and the write that crossed it (a paced stream's share when it is
 *   marked), and the budget is not spent;
 * - the session refuses the response at its send window, with the action
 *   queue far from full: the bridge holds the rest;
 * - a subgroup opened, written and closed after that reaches the queue,
 *   although the response's stream is offered first in every hand-off;
 * - once the transport takes the response's bytes again, the writer is
 *   admitted again, and the response ends with every byte taken.
 * And for set_stream_paced, appended after budget_spent: an ops object that
 * ends at budget_spent, followed by a poisoned set_stream_paced, is read as
 * f9b76bb1's struct (the op is never called and the response is unmarked);
 * with the op present but MOQ_TRANSPORT_CAP_STREAM_SHARE absent the op is
 * not read either.
 */
#include <moq/moq.h>
#include <moq/transport_bridge.h>
#include "test_support.h"

#include <stdbool.h>
#include <stddef.h>
#include <stdlib.h>

static int failures = 0;

#include "../support/bridge_wire_pair.h"
#include "test_binding_support.h"
#include "../../adapters/common/moq_pq_send_queue.h"

#define OBJECT_BYTES 16384u
/* More than the bytes any Object or stream header takes. */
#define HEADER_SLACK 64u
#define SHARE (MOQ_PQ_SEND_QUEUE_CAP_DEFAULT / 4u)
#define MAX_SIDS 16
/* What the endpoint offers its bridge for marking paced streams. */
typedef enum {
    OPS_UNMARKED,   /* set_stream_paced NULL: the response is not marked */
    OPS_PACED,      /* set_stream_paced marking the stream in the queue */
    OPS_OLD_SIZE,   /* struct_size ends at budget_spent, a poisoned op after it */
    OPS_NO_CAP,     /* a poisoned op, MOQ_TRANSPORT_CAP_STREAM_SHARE absent */
} ops_mode_t;

static moq_bytes_t ns_part = { (const uint8_t *)"live", 4 };

/* -- the server's endpoint: one send queue for the connection ------------- */

static struct {
    moq_pq_send_queue_t *q;
    uint64_t sids[MAX_SIDS];   /* streams that ever had bytes queued */
    size_t nsids;
    uint64_t unread;           /* the stream its peer gives no credit; 0 none */
    uint8_t out[1 << 16];
    ops_mode_t mode;
    uint8_t *ops_copy;         /* the bridge's ops object in OPS_OLD_SIZE */
    uint32_t paced_calls, poison_calls;
} g_ep;

static void note_sid(uint64_t sid)
{
    for (size_t i = 0; i < g_ep.nsids; i++)
        if (g_ep.sids[i] == sid) return;
    MOQ_TEST_CHECK(g_ep.nsids < MAX_SIDS);
    if (g_ep.nsids < MAX_SIDS) g_ep.sids[g_ep.nsids++] = sid;
}

/* The accepted write, in the fake endpoint's recorder the rows read. */
static void record(fake_endpoint_t *ep, uint64_t sid, const uint8_t *data, size_t len,
                   bool fin)
{
    ep->write_calls++;
    if (ep->count >= FAKE_EP_MAX_OPS) { ep->overflowed = true; return; }
    fake_op_t *o = &ep->ops[ep->count++];
    memset(o, 0, sizeof(*o));
    o->kind = FAKE_OP_WRITE;
    o->stream_id = sid;
    o->fin = fin;
    size_t copy = len < sizeof(o->data) ? len : sizeof(o->data);
    if (copy < len) ep->truncated = true;
    if (data && copy) memcpy(o->data, data, copy);
    o->data_len = copy;
}

static moq_transport_result_t q_result(fake_endpoint_t *ep, uint64_t sid, int r,
                                       const uint8_t *data, size_t len, bool fin)
{
    if (r < 0) return MOQ_TRANSPORT_ERROR;
    if (r == 0) { ep->block_count++; return MOQ_TRANSPORT_WOULD_BLOCK; }
    note_sid(sid);
    record(ep, sid, data, len, fin);
    return MOQ_TRANSPORT_OK;
}

static moq_transport_result_t q_write(void *ctx, uint64_t sid, const uint8_t *data,
                                      size_t len, bool fin)
{
    return q_result(ctx, sid, moq_pq_send_queue_push_copy(g_ep.q, sid, data, len, fin),
                    data, len, fin);
}

static moq_transport_result_t q_write_payload(void *ctx, uint64_t sid, moq_rcbuf_t *buf,
                                              bool fin)
{
    return q_result(ctx, sid, moq_pq_send_queue_push_rcbuf(g_ep.q, sid, buf, fin),
                    moq_rcbuf_data(buf), moq_rcbuf_len(buf), fin);
}

static bool q_budget_spent(void *ctx)
{
    (void)ctx;
    return moq_pq_send_queue_budget_full(g_ep.q);
}

static moq_transport_result_t q_set_paced(void *ctx, uint64_t sid)
{
    (void)ctx;
    g_ep.paced_calls++;
    return moq_pq_send_queue_set_paced(g_ep.q, sid) == 0 ? MOQ_TRANSPORT_OK
                                                         : MOQ_TRANSPORT_ERROR;
}

/* An op the bridge must never call: fatal if it does. */
static moq_transport_result_t q_paced_poison(void *ctx, uint64_t sid)
{
    (void)ctx;
    (void)sid;
    g_ep.poison_calls++;
    return MOQ_TRANSPORT_ERROR;
}

/* The transport sends: every queued byte of every stream with credit. */
static void transport_take(void)
{
    for (size_t i = 0; i < g_ep.nsids; i++) {
        const uint64_t sid = g_ep.sids[i];
        if (g_ep.unread && sid == g_ep.unread) continue;
        for (int guard = 0; guard < 4096; guard++) {
            size_t n = 0;
            bool fin = false, more = false;
            if (!moq_pq_send_queue_plan(g_ep.q, sid, sizeof(g_ep.out), &n, &fin, &more))
                break;
            moq_pq_send_queue_commit(g_ep.q, sid, g_ep.out, n);
            if (!more) break;
        }
    }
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

/* As bridge_wire_pair's pair_open, with the server's endpoint queued. */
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
    p->sep.vtable.capabilities |= MOQ_TRANSPORT_CAP_HOLD_INPUT |
                                  MOQ_TRANSPORT_CAP_WRITE_PAYLOAD |
                                  MOQ_TRANSPORT_CAP_SHARED_ADMISSION |
                                  MOQ_TRANSPORT_CAP_STREAM_SHARE;
    p->sep.vtable.write = q_write;
    p->sep.vtable.write_payload = q_write_payload;
    p->sep.vtable.budget_spent = q_budget_spent;
    const moq_transport_endpoint_ops_t *ops = &p->sep.vtable;
    if (g_ep.mode == OPS_PACED) p->sep.vtable.set_stream_paced = q_set_paced;
    if (g_ep.mode == OPS_NO_CAP) {
        p->sep.vtable.set_stream_paced = q_paced_poison;
        p->sep.vtable.capabilities &= ~(uint32_t)MOQ_TRANSPORT_CAP_STREAM_SHARE;
    }
    if (g_ep.mode == OPS_OLD_SIZE) {
        /* Exactly the struct as it ended at budget_spent, then a pointer to
         * the poisoned op where set_stream_paced now lies. */
        const size_t old = offsetof(moq_transport_endpoint_ops_t, set_stream_paced);
        moq_transport_result_t (*poison)(void *, uint64_t) = q_paced_poison;
        g_ep.ops_copy = malloc(old + sizeof(poison));
        if (!g_ep.ops_copy) return false;
        moq_transport_endpoint_ops_t prefix = p->sep.vtable;
        prefix.struct_size = (uint32_t)old;
        memcpy(g_ep.ops_copy, &prefix, old);
        memcpy(g_ep.ops_copy + old, &poison, sizeof(poison));
        ops = (const moq_transport_endpoint_ops_t *)(void *)g_ep.ops_copy;
    }
    moq_transport_bridge_cfg_t bc, sbc;
    moq_transport_bridge_cfg_init(&bc, &p->calloc);
    moq_transport_bridge_cfg_init(&sbc, &p->salloc);
    if (moq_transport_bridge_create(&bc, p->c, &p->cep.vtable, &p->cep, &p->cb) < 0) return false;
    if (moq_transport_bridge_create(&sbc, p->s, ops, &p->sep, &p->sb) < 0) return false;
    if (test_bind_if_required(p->c) != MOQ_OK || test_bind_if_required(p->s) != MOQ_OK) return false;
    if (moq_session_start(p->c, p->now) < 0) return false;
    if (moq_session_uses_uni_control(p->s) && moq_session_start(p->s, p->now) < 0) return false;
    shuttle(p);
    transport_take();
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
    transport_take();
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
    transport_take();
    obs_t ob;
    memset(&ob, 0, sizeof(ob));
    drain(p->c, &ob);
    return true;
}

/* A FETCH the server accepted, with its response stream open at the
 * server's endpoint (*data_sid) and nothing of it left to hand over. It is
 * more urgent than the subscription, so the bridge offers its stream first
 * in every hand-off of queued data. */
static bool accepted_fetch(rl_pair_t *p, moq_fetch_t *sfetch, uint64_t *data_sid)
{
    moq_fetch_cfg_t fc;
    moq_fetch_cfg_init(&fc);
    fc.track_namespace = (moq_namespace_t){ &ns_part, 1 };
    fc.track_name = MOQ_BYTES_LITERAL("past");
    fc.end_group = 1000;
    fc.has_subscriber_priority = true;
    fc.subscriber_priority = 0;
    moq_fetch_t cfetch;
    if (moq_session_fetch(p->c, &fc, p->now, &cfetch) != MOQ_OK) return false;
    shuttle(p);
    transport_take();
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
    transport_take();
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

/* One service pass of the server's bridge, the transport sending after it;
 * the endpoint's recorder starts empty. */
static void serve(rl_pair_t *p)
{
    fake_endpoint_clear_ops(&p->sep);
    p->now += 10;
    MOQ_TEST_CHECK_EQ_INT(moq_transport_bridge_service(p->sb, p->now), MOQ_OK);
    transport_take();
}

static size_t writes_to_stream(const rl_pair_t *p, uint64_t sid)
{
    size_t n = 0;
    for (size_t i = 0; i < p->sep.count; i++)
        if (p->sep.ops[i].kind == FAKE_OP_WRITE && p->sep.ops[i].stream_id == sid)
            n++;
    return n;
}

static size_t writes_to_other_streams(const rl_pair_t *p, uint64_t sid)
{
    size_t n = 0;
    for (size_t i = 0; i < p->sep.count; i++)
        if (p->sep.ops[i].kind == FAKE_OP_WRITE && p->sep.ops[i].stream_id != sid)
            n++;
    return n;
}

static const char *const k_mode_name[] = {
    "unmarked", "marked paced", "ops ending at budget_spent", "op without the cap",
};

static void run(moq_version_t ver, ops_mode_t mode)
{
    int before = failures;
    rl_pair_t p;
    moq_subscription_t ssub = MOQ_SUBSCRIPTION_INVALID;
    moq_fetch_t sfetch = MOQ_FETCH_INVALID;
    uint64_t data_sid = 0;
    memset(&g_ep, 0, sizeof(g_ep));
    g_ep.mode = mode;
    g_ep.q = moq_pq_send_queue_create(moq_alloc_default(), 0);
    MOQ_TEST_CHECK(g_ep.q != NULL);
    if (!g_ep.q) goto report;
    if (!open_pair(&p, ver)) {
        MOQ_TEST_CHECK(!"pair opened");
        close_partial(&p);
        goto out;
    }
    if (!accepted_subscription(&p, &ssub) || !accepted_fetch(&p, &sfetch, &data_sid)) {
        MOQ_TEST_CHECK(!"subscription and fetch accepted");
        pair_close(&p);
        goto out;
    }

    /* The fetcher stops reading: its response stream gets no more credit.
     * The writer runs until the session refuses it. */
    g_ep.unread = data_sid;
    uint64_t object_id = 0;
    int taken = 0;
    for (int i = 0; i < 256; i++) {
        moq_result_t rc = write_object(&p, sfetch, object_id, OBJECT_BYTES);
        if (rc == MOQ_ERR_WOULD_BLOCK) break;
        MOQ_TEST_CHECK_EQ_INT(rc, MOQ_OK);
        if (rc != MOQ_OK) break;
        object_id++;
        taken++;
        serve(&p);
    }
    MOQ_TEST_CHECK(taken > 0 && taken < 256);
    serve(&p);
    MOQ_TEST_CHECK_EQ_INT(write_object(&p, sfetch, object_id, OBJECT_BYTES),
                          MOQ_ERR_WOULD_BLOCK);
    MOQ_TEST_CHECK(moq_session_action_capacity(p.s) > 8);
    /* What the queue holds is the response's alone: no more than one
     * stream's share and the write that crossed it. Marked paced, the share
     * is a quarter of the paced streams' half, which one Object crosses;
     * unmarked, it takes the second Object too. */
    const uint64_t held = moq_pq_send_queue_queued_bytes(g_ep.q);
    MOQ_TEST_CHECK(held <= SHARE + OBJECT_BYTES + HEADER_SLACK);
    MOQ_TEST_CHECK(!moq_pq_send_queue_budget_full(g_ep.q));
    if (mode == OPS_PACED) {
        MOQ_TEST_CHECK(g_ep.paced_calls > 0);
        MOQ_TEST_CHECK(held < 2u * OBJECT_BYTES);
    } else {
        MOQ_TEST_CHECK(held >= 2u * OBJECT_BYTES);
    }
    /* An op past the caller's struct, or one its capability does not
     * declare, is never read. */
    MOQ_TEST_CHECK_EQ_INT((int)g_ep.poison_calls, 0);
    MOQ_TEST_CHECK(!moq_transport_bridge_is_fatal(p.sb));
    /* Another stream of the connection still goes out. Without
     * MOQ_TRANSPORT_CAP_STREAM_SHARE a stream's refusal reads as a spent
     * budget, as before the capability, so that is not this mode's case. */
    if (mode != OPS_NO_CAP) {
        moq_subgroup_cfg_t sgc;
        moq_subgroup_cfg_init(&sgc);
        sgc.group_id = 7;
        moq_subgroup_handle_t sg;
        MOQ_TEST_CHECK_EQ_INT(moq_session_open_subgroup(p.s, ssub, &sgc, p.now, &sg),
                              MOQ_OK);
        static const uint8_t live[] = { 1, 2, 3, 4 };
        moq_rcbuf_t *lb = NULL;
        MOQ_TEST_CHECK_EQ_INT(moq_rcbuf_create(moq_alloc_default(), live, sizeof(live),
                                               &lb), MOQ_OK);
        MOQ_TEST_CHECK_EQ_INT(moq_session_write_object(p.s, sg, 0, lb, p.now), MOQ_OK);
        moq_rcbuf_decref(lb);
        MOQ_TEST_CHECK_EQ_INT(moq_session_close_subgroup(p.s, sg, p.now), MOQ_OK);
        serve(&p);
        MOQ_TEST_CHECK(writes_to_other_streams(&p, data_sid) >= 1);
        MOQ_TEST_CHECK_EQ_INT((int)writes_to_stream(&p, data_sid), 0);
        MOQ_TEST_CHECK(!moq_session_has_pending_output(p.s));
    }

    /* The fetcher reads again: the transport takes the response's bytes, the
     * bridge hands over what it held, and the writer is admitted. */
    g_ep.unread = 0;
    for (int i = 0; i < 64 && moq_transport_bridge_has_outbound_pending(p.sb); i++)
        serve(&p);
    MOQ_TEST_CHECK(!moq_transport_bridge_has_outbound_pending(p.sb));
    MOQ_TEST_CHECK_EQ_INT(write_object(&p, sfetch, object_id++, OBJECT_BYTES), MOQ_OK);
    MOQ_TEST_CHECK_EQ_INT(moq_session_end_fetch(p.s, sfetch, p.now), MOQ_OK);
    for (int i = 0; i < 8; i++) serve(&p);
    MOQ_TEST_CHECK_EQ_INT((int)moq_pq_send_queue_queued_bytes(g_ep.q), 0);

    MOQ_TEST_CHECK_EQ_INT((int)g_ep.poison_calls, 0);
    pair_close(&p);
out:
    moq_pq_send_queue_destroy(g_ep.q);
    g_ep.q = NULL;
report:
    free(g_ep.ops_copy);
    g_ep.ops_copy = NULL;
    printf("%s: bridge fetch over a shared send queue, %s draft=%llu\n",
           failures == before ? "PASS" : "FAIL", k_mode_name[mode],
           (unsigned long long)ver);
}

int main(void)
{
    static const moq_version_t k_versions[] = {
        MOQ_VERSION_DRAFT_16, MOQ_VERSION_DRAFT_18, MOQ_VERSION_DRAFT_22,
    };
    for (int m = OPS_UNMARKED; m <= OPS_NO_CAP; m++)
        for (size_t v = 0; v < 3; v++) run(k_versions[v], (ops_mode_t)m);
    return failures ? 1 : 0;
}
