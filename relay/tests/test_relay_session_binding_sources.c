/*
 * A track with several matching publishers, through the production binding
 * on draft-16, draft-18 and draft-22. Publisher A announces (live);
 * publisher B announces (live, cam) and (live, cam, hd). A subscription to
 * (live, cam, hd)/v reaches both (draft-16 §8.5, draft-18 §9.5, draft-22
 * §7.6: "Relays MUST send SUBSCRIBE messages to all matching publishers"),
 * B once, at its longest prefix.
 *
 * Rows:
 *   fanout       one SUBSCRIBE each; a second subscriber adds none;
 *   refused      B refuses and A accepts: the subscriber is accepted and
 *                served by A;
 *   both         both refuse, in either order: the subscriber is refused
 *                with B's code, the publisher with the longest namespace;
 *   older        both accept; B's source is the older of the two, and its
 *                objects alone reach the subscriber, as A's do;
 *   copies       both send the same group: each object is delivered once;
 *   finish       A ends its subscription; B goes on serving, and its end
 *                ends the subscriber;
 *   props        whichever answers first, a later subscriber is answered
 *                with B's track properties: the longest established source
 *                leads;
 *   fetch        both accept and B sends a group: a standalone FETCH of it
 *                is served from the relay's cache, through B's source,
 *                which leads but is not the newest;
 *   differs_*    B's copy of a group is retained and A's differs in its
 *                payload, its priority or its subgroup (draft-16 §8.1,
 *                draft-18 §9.1, draft-22 §7.1): the subscriber ends with
 *                MALFORMED_TRACK and both upstream subscriptions are
 *                cancelled;
 *   streamed_*   the same with the relay receiving Objects in chunks: an
 *                identical copy is compared, dropped and counted; a copy
 *                differing at its first byte makes the Track malformed then,
 *                and the comparison of it, cut short, holds nothing after;
 *   datagram     the same datagram from both is delivered once and
 *                counted; a differing one makes the Track malformed;
 *   reset        A completes a subgroup; B's copy of it is reset part way:
 *                the subscriber's stream still ends with A's FIN;
 *   end_of_track A sends a group; B, which sent none of it, ends the Track:
 *                the subscriber receives B's END_OF_TRACK;
 *   leader_ends  B leads with its properties; when B ends, A leads and a
 *                later subscriber is answered with A's;
 *   fetch_ok_leads  A leads and a Joining FETCH is forwarded to it; B then
 *                leads, and A's FETCH_OK leaves B's properties the track's
 *                (draft-16 and draft-18: draft-22 joins with a fill);
 *   late_ok      B's SUBSCRIBE_OK arrives after the linger released its
 *                source, while the cancellation toward B waits behind a
 *                full queue: it changes nothing and is no session error;
 *   late_object  A says Object {2, 0} does not exist (End of Group); B's
 *                Object {2, 0} then arrives: not malformed (draft-22 §2.1),
 *                and not cached or forwarded (draft-16 §8.1, draft-18 §9.1,
 *                draft-22 §7.1);
 *   late_announce  only B announced at the subscription; A's later
 *                announce gets a SUBSCRIBE for the track (draft-16 §8.5,
 *                draft-18 §9.5, draft-22 §7.6), and A's Objects reach the
 *                subscriber once A answers;
 *   abort_cancels_pull  a PUBLISH and a late pull source from A share a
 *                track: the immediate end of a malformed track on the
 *                PUBLISH ends A's source, and the binding cancels A;
 *   subgroup_reset_copy  A is still delivering a subgroup when B, which
 *                sent only a copy of it, resets its stream: the subgroup
 *                goes on, and A's FIN ends it (the relay receiving Objects
 *                in chunks; subgroup_reset_whole, whole);
 *   late_longer_leads  A answered alone; B's later, longer announce gets a
 *                SUBSCRIBE, and once B answers it leads: later subscribers
 *                get B's properties.
 *   ack_close_*, ack_goaway_*, ack_malformed  the subscriber's SUBSCRIBE_OK,
 *                made when A answers, waits in the binding's ordered output
 *                (its session's one action slot is taken) when A's source
 *                ends -- its session closes, a GOAWAY ends A's
 *                subscription, or B's differing copy makes the Track
 *                malformed (read in a pump after the subscriber's session,
 *                so its output is not held for its events) -- with the
 *                intent ring full. No SUBSCRIBE_OK goes out without an
 *                Established upstream subscription (draft-16 §8.4, draft-18
 *                §9.4, draft-22 §7.4): with A alone (_alone) the end needs
 *                the ring, the binding drains its output before the core
 *                takes it, and the subscriber is refused (DOES_NOT_EXIST)
 *                with nothing else reaching it; with B also established
 *                (_kept) A's end needs no ring, and B's source authorizes the
 *                SUBSCRIBE_OK, which goes out, and B serves it. A malformed
 *                Track ends B too: refused.
 *   ack_after_finish  the subscriber's SUBSCRIBE_OK, made when A answers,
 *                waits in the binding's ordered output while A sends its
 *                objects and completes its subscription, so it goes out
 *                after A finished. A finished source still owes what it
 *                delivered: the subscriber gets the SUBSCRIBE_OK, every
 *                object, then the done with A's status.
 *   finish_one_pump  A answers, sends its objects and completes its
 *                subscription before the relay's next bind pump, which reads
 *                the SUBSCRIBE_OK, the objects and the done together: the
 *                done is taken first, then the fresh SUBSCRIBE_OK is
 *                executed. The subscriber gets the same as ack_after_finish.
 */

#include "relay_session_binding_harness.h"
#include "../src/bind/bind_internal.h"

/* Internal seams this suite drives directly: the core's immediate end of a
 * malformed track, and the binding's cancel of the sources it ended. */
MOQR_CORE_API moqr_result_t moqr_core_internal_source_abort(
    moqr_core_t *core, moqr_track_t track, uint64_t track_gen,
    moqr_pd_desc_t status);
void bind_cancel_track_sources(moqr_bind_t *b, moqr_track_t track,
                               uint64_t now_us);

typedef enum src_row {
    SRC_FANOUT,
    SRC_REFUSED,
    SRC_BOTH,
    SRC_OLDER,
    SRC_COPIES,
    SRC_FINISH,
    SRC_PROPS,
    SRC_FETCH,
    SRC_DIFFERS_PAYLOAD,
    SRC_DIFFERS_PRIORITY,
    SRC_DIFFERS_SUBGROUP,
    SRC_STREAMED_COPIES,
    SRC_STREAMED_DIFFERS,
    SRC_DATAGRAM,
    SRC_RESET,
    SRC_END_OF_TRACK,
    SRC_LEADER_ENDS,
    SRC_FETCH_OK_LEADS,
    SRC_LATE_OK,
    SRC_LATE_OBJECT,
    SRC_LATE_ANNOUNCE,
    SRC_ABORT_CANCELS_PULL,
    SRC_SUBGROUP_RESET_COPY,
    SRC_SUBGROUP_RESET_WHOLE,
    SRC_LATE_LONGER_LEADS,
    SRC_ACK_CLOSE_ALONE,
    SRC_ACK_CLOSE_KEPT,
    SRC_ACK_GOAWAY_ALONE,
    SRC_ACK_GOAWAY_KEPT,
    SRC_ACK_MALFORMED,
    SRC_ACK_AFTER_FINISH,
    SRC_FINISH_ONE_PUMP,
    SRC_ROWS
} src_row_t;

static const char *const src_row_names[SRC_ROWS] = {
    "fanout", "refused", "both", "older", "copies", "finish", "props", "fetch",
    "differs_payload", "differs_priority", "differs_subgroup", "streamed_copies",
    "streamed_differs", "datagram", "reset", "end_of_track", "leader_ends",
    "fetch_ok_leads", "late_ok", "late_object", "late_announce",
    "abort_cancels_pull", "subgroup_reset_copy", "subgroup_reset_whole",
    "late_longer_leads", "ack_close_alone", "ack_close_kept",
    "ack_goaway_alone", "ack_goaway_kept", "ack_malformed",
    "ack_after_finish",
    "finish_one_pump",
};

typedef struct src {
    ca_t a;
    rig_t rig;
    moq_version_t v;
    conn_t *pa, *pb, *sub;
    peer_state_t pa_ps, pb_ps, s_ps;
    moq_subscription_t sh;
    /* A answers FETCHes itself: its requests are kept here. */
    bool pa_fetches;
    int pa_fetch_n;
    moq_fetch_t pa_fetch;
    uint64_t pa_fetch_eg, pa_fetch_eo;
} src_t;

#define SRC_STREAMING  1u   /* the relay receives Objects in chunks       */
#define SRC_LARGEST    2u   /* the subscription starts at Largest Object  */
#define SRC_PB_DEPTH1  4u   /* the relay's session toward B queues one action */
#define SRC_A_LATE     8u   /* A announces only when the row says so      */
#define SRC_NO_SUB    16u   /* no subscription to (live, cam, hd)/v       */
#define SRC_B_LATE    32u   /* B announces only when the row says so      */
#define SRC_SUB_DEPTH1 64u  /* the relay's session toward the subscriber
                             * queues one action                          */
#define SRC_SUB_FIRST 128u  /* the subscriber connects first, so a pump
                             * reads its session before the publishers'   */

/* A's events while it answers FETCHes itself. */
static void
src_drain_pa_fetch(src_t *w)
{
    moq_event_t evs[16];
    size_t n;
    while ((n = moq_session_poll_events(w->pa->peer, evs, 16)) > 0) {
        for (size_t i = 0; i < n; i++) {
            if (evs[i].kind == MOQ_EVENT_FETCH_REQUEST) {
                w->pa_fetch = evs[i].u.fetch_request.fetch;
                w->pa_fetch_eg = evs[i].u.fetch_request.end_group;
                w->pa_fetch_eo = evs[i].u.fetch_request.end_object;
                w->pa_fetch_n++;
            } else if (evs[i].kind == MOQ_EVENT_UNSUBSCRIBED) {
                w->pa_ps.unsubscribed++;
            }
            moq_event_cleanup(&evs[i]);
        }
    }
}

static void
src_announce(src_t *w, conn_t *cn, moq_bytes_t *parts, size_t count)
{
    moq_publish_namespace_cfg_t pc;
    memset(&pc, 0, sizeof(pc));
    moq_publish_namespace_cfg_init(&pc);
    pc.track_namespace = (moq_namespace_t){ .parts = parts, .count = count };
    moq_announcement_t ann;
    R_CHECK(&w->rig, moq_session_publish_namespace(cn->peer, &pc, w->rig.now,
                                                   &ann) == MOQ_OK);
    relay_bind_test_rig_pump(&w->rig, 4);
}

static void
src_settle(src_t *w)
{
    for (int i = 0; i < 4; i++) {
        relay_bind_test_rig_pump(&w->rig, 4);
        if (w->pa_fetches) {
            src_drain_pa_fetch(w);
        } else {
            relay_bind_test_peer_drain(&w->rig, w->pa, &w->pa_ps, false, false,
                                       0, 0);
        }
        relay_bind_test_peer_drain(&w->rig, w->pb, &w->pb_ps, false, false, 0, 0);
        relay_bind_test_peer_drain(&w->rig, w->sub, &w->s_ps, false, false, 0, 0);
    }
}

static moq_result_t
src_subscribe_name(src_t *w, conn_t *cn, const char *name, bool largest,
                   moq_subscription_t *out)
{
    moq_bytes_t nsp[3] = { B("live"), B("cam"), B("hd") };
    moq_subscribe_cfg_t sc;
    memset(&sc, 0, sizeof(sc));
    moq_subscribe_cfg_init(&sc);
    sc.track_namespace = (moq_namespace_t){ .parts = nsp, .count = 3 };
    sc.track_name = B(name);
    sc.filter = largest ? MOQ_SUBSCRIBE_FILTER_LARGEST_OBJECT
                        : MOQ_SUBSCRIBE_FILTER_ABSOLUTE_START;
    return moq_session_subscribe(cn->peer, &sc, w->rig.now, out);
}

static moq_result_t
src_subscribe(src_t *w, conn_t *cn, moq_subscription_t *out)
{
    return src_subscribe_name(w, cn, "v", false, out);
}

static bool
src_open_ex(src_t *w, moq_version_t v, uint32_t flags)
{
    memset(w, 0, sizeof(*w));
    relay_bind_test_ca_init(&w->a);
    w->v = v;
    if (relay_bind_test_rig_create(&w->rig, &w->a) != MOQR_OK) {
        return false;
    }
    relay_bind_test_server_streaming_objects = (flags & SRC_STREAMING) != 0;
    if ((flags & SRC_SUB_FIRST) != 0) {
        relay_bind_test_max_actions = (flags & SRC_SUB_DEPTH1) != 0 ? 1u : 0u;
        w->sub = relay_bind_test_rig_connect(&w->rig, v);
        relay_bind_test_max_actions = 0;
    }
    w->pa = relay_bind_test_rig_connect(&w->rig, v);
    relay_bind_test_max_actions = (flags & SRC_PB_DEPTH1) != 0 ? 1u : 0u;
    w->pb = relay_bind_test_rig_connect(&w->rig, v);
    if ((flags & SRC_SUB_FIRST) == 0) {
        relay_bind_test_max_actions = (flags & SRC_SUB_DEPTH1) != 0 ? 1u : 0u;
        w->sub = relay_bind_test_rig_connect(&w->rig, v);
    }
    relay_bind_test_max_actions = 0;
    relay_bind_test_server_streaming_objects = false;
    if (w->pa == NULL || w->pb == NULL || w->sub == NULL) {
        return false;
    }
    relay_bind_test_rig_pump(&w->rig, 4);
    moq_bytes_t nsp[3] = { B("live"), B("cam"), B("hd") };
    if ((flags & SRC_A_LATE) == 0) {
        src_announce(w, w->pa, nsp, 1);
    }
    if ((flags & SRC_B_LATE) == 0) {
        src_announce(w, w->pb, nsp, 2);
        src_announce(w, w->pb, nsp, 3);
    }
    src_settle(w);
    if ((flags & SRC_NO_SUB) == 0) {
        R_CHECK(&w->rig, src_subscribe_name(w, w->sub, "v",
                                            (flags & SRC_LARGEST) != 0,
                                            &w->sh) == MOQ_OK);
        src_settle(w);
    }
    return w->rig.failures == 0;
}

static bool
src_open(src_t *w, moq_version_t v)
{
    return src_open_ex(w, v, 0);
}

static int
src_close(src_t *w, const char *row)
{
    relay_bind_test_rig_destroy(&w->rig);
    R_CHECK(&w->rig, w->a.live == 0);
    printf("%s: sources_%s d%u\n", w->rig.failures == 0 ? "PASS" : "FAIL", row,
           (unsigned)w->v);
    return w->rig.failures;
}

static void
src_accept(src_t *w, conn_t *cn, moq_subscription_t up, moq_bytes_t props)
{
    moq_accept_subscribe_cfg_t cfg;
    moq_accept_subscribe_cfg_init(&cfg);
    cfg.track_properties = props;
    R_CHECK(&w->rig, moq_session_accept_subscribe(cn->peer, up, &cfg,
                                                  w->rig.now) == MOQ_OK);
    src_settle(w);
}

static void
src_reject(src_t *w, conn_t *cn, moq_subscription_t up, uint64_t code)
{
    moq_reject_subscribe_cfg_t rj;
    moq_reject_subscribe_cfg_init(&rj);
    rj.error_code = code;
    R_CHECK(&w->rig, moq_session_reject_subscribe(cn->peer, up, &rj,
                                                  w->rig.now) == MOQ_OK);
    src_settle(w);
}

static void
src_done(src_t *w, conn_t *cn, moq_subscription_t up)
{
    moq_done_subscribe_cfg_t dc;
    moq_done_subscribe_cfg_init(&dc);
    dc.status_code = 0x2;   /* TRACK_ENDED */
    R_CHECK(&w->rig, moq_session_done_subscribe(cn->peer, up, &dc,
                                                w->rig.now) == MOQ_OK);
    src_settle(w);
}

/* Objects `base`..`base`+DP_O-1 of `group` on subgroup `sg` with priority
 * `prio`, each payload { seed, group, Object ID }, then the subgroup's FIN. */
static void
src_send(src_t *w, conn_t *cn, moq_subscription_t up, uint64_t group,
         uint64_t sg, uint64_t base, uint8_t prio, uint8_t seed)
{
    moq_subgroup_cfg_t sgc;
    moq_subgroup_cfg_init(&sgc);
    sgc.group_id = group;
    sgc.subgroup_id = sg;
    sgc.publisher_priority = prio;
    moq_subgroup_handle_t h;
    DP_RETRY(&w->rig, moq_session_open_subgroup(cn->peer, up, &sgc, w->rig.now, &h));
    for (uint64_t o = 0; o < DP_O; o++) {
        uint8_t body[3] = { seed, (uint8_t)group, (uint8_t)(base + o) };
        moq_rcbuf_t *pl = NULL;
        R_CHECK(&w->rig, moq_rcbuf_create(&w->rig.alloc->vt, body, sizeof(body),
                                          &pl) == MOQ_OK);
        DP_RETRY(&w->rig, moq_session_write_object(cn->peer, h, base + o, pl,
                                                   w->rig.now));
        moq_rcbuf_decref(pl);
    }
    DP_RETRY(&w->rig, moq_session_close_subgroup(cn->peer, h, w->rig.now));
}

static void
src_accept_largest(src_t *w, conn_t *cn, moq_subscription_t up, moq_bytes_t props,
                   uint64_t lg, uint64_t lo)
{
    moq_accept_subscribe_cfg_t cfg;
    moq_accept_subscribe_cfg_init(&cfg);
    cfg.track_properties = props;
    cfg.has_largest = true;
    cfg.largest_group = lg;
    cfg.largest_object = lo;
    R_CHECK(&w->rig, moq_session_accept_subscribe(cn->peer, up, &cfg,
                                                  w->rig.now) == MOQ_OK);
    src_settle(w);
}

/* A later subscriber's SUBSCRIBE_OK carries `props`. */
static void
src_late_props(src_t *w, moq_bytes_t props)
{
    conn_t *late = relay_bind_test_rig_connect(&w->rig, w->v);
    R_CHECK(&w->rig, late != NULL);
    if (late == NULL) {
        return;
    }
    relay_bind_test_rig_pump(&w->rig, 4);
    peer_state_t l_ps;
    memset(&l_ps, 0, sizeof(l_ps));
    moq_subscription_t lh;
    R_CHECK(&w->rig, src_subscribe(w, late, &lh) == MOQ_OK);
    for (int i = 0; i < 4; i++) {
        src_settle(w);
        relay_bind_test_peer_drain(&w->rig, late, &l_ps, false, false, 0, 0);
    }
    R_CHECK(&w->rig, l_ps.subscribe_ok && l_ps.ok_props_len == props.len &&
                     memcmp(l_ps.ok_props, props.data, props.len) == 0);
}

/* A differing copy ends the Track for its subscriber with MALFORMED_TRACK and
 * cancels both upstream subscriptions. */
static void
src_check_malformed(src_t *w)
{
    R_CHECK(&w->rig, w->s_ps.done_count == 1 && w->s_ps.done_code == 0x12);
    R_CHECK(&w->rig, w->pa_ps.unsubscribed == 1 && w->pb_ps.unsubscribed == 1);
    R_CHECK(&w->rig, !w->s_ps.session_closed);
    moqr_bind_stats_t bs;
    moqr_bind_get_stats(w->rig.bind, &bs);
    R_CHECK(&w->rig, bs.session_errors == 0);
}

/* Take the relay's one action slot toward the subscriber with a namespace
 * offer it does not transport yet (the subscriber's pair stays frozen):
 * whatever the binding sends it next waits in the ordered output. */
static void
src_hold_sub(src_t *w)
{
    moq_bytes_t filler = B("held");
    moq_publish_namespace_cfg_t pc;
    moq_publish_namespace_cfg_init(&pc);
    pc.track_namespace = (moq_namespace_t){ .parts = &filler, .count = 1 };
    moq_announcement_t ann;
    w->sub->frozen = true;
    R_CHECK(&w->rig, moq_session_publish_namespace(w->sub->rsess, &pc, w->rig.now,
                                                   &ann) == MOQ_OK);
    R_CHECK(&w->rig, moq_session_action_capacity(w->sub->rsess) == 0);
}

/* The binding's ordered output holds exactly the subscriber's ACK. */
static bool
src_ack_held(src_t *w)
{
    return w->rig.bind->pending_count == 1 &&
           w->rig.bind->pending[w->rig.bind->pending_head].kind ==
               MOQR_INTENT_ACCEPT_SUB;
}

/* The relay's upstream subscriptions its binding still tracks, over every
 * session: one is released when its done is taken. */
static uint32_t
src_upstreams(const src_t *w)
{
    const moqr_bind_t *b = w->rig.bind;
    uint32_t n = 0;
    for (uint32_t c = 0; c < b->max_conns; c++) {
        if (!b->conns[c].used || b->conns[c].usubs == NULL) {
            continue;
        }
        for (uint32_t i = 0; i < b->n_usubs; i++) {
            n += b->conns[c].usubs[i].used ? 1u : 0u;
        }
    }
    return n;
}

/* Free the subscriber's action slot without a bind pump, then fill the
 * core's intent ring with answers for a session that is not connected (so
 * they are moot when drained): the next core call that needs the ring
 * returns MOQR_ERR_WOULD_BLOCK and the binding drains, ordered output
 * first. */
static void
src_squeeze(src_t *w)
{
    w->sub->frozen = false;
    relay_bind_test_rig_step_pair(&w->rig, w->sub);
    w->sub->frozen = true;
    R_CHECK(&w->rig, moq_session_action_capacity(w->sub->rsess) == 1);
    moqr_binding_t observer;
    R_CHECK(&w->rig, moqr_core_binding_open(w->rig.core, 900, &observer) ==
                         MOQR_OK);
    moqr_core_limits_t lim;
    moqr_core_get_limits(w->rig.core, &lim);
    moq_bytes_t part = B("missing");
    moqr_ns_t ns = { .parts = &part, .count = 1 };
    uint32_t queued = 0;
    for (uint32_t i = 0; i <= lim.max_intents; i++) {
        moqr_result_t rc = moqr_core_track_status(w->rig.core, observer, ns,
                                                  B("none"), i);
        if (rc != MOQR_OK) {
            R_CHECK(&w->rig, rc == MOQR_ERR_WOULD_BLOCK);
            break;
        }
        queued++;
    }
    R_CHECK(&w->rig, queued == lim.max_intents);   /* it was empty */
}

/* The objects of `group` the subscriber was delivered, each counted once,
 * and whether any arrived twice. */
static int
src_group_objects(const peer_state_t *ps, uint64_t group, bool *twice)
{
    bool seen[DP_OPG];
    memset(seen, 0, sizeof(seen));
    int n = 0;
    *twice = false;
    for (int i = 0; i < ps->dlv_n; i++) {
        if (ps->dlv[i].group != group || ps->dlv[i].object_id >= DP_OPG) {
            continue;
        }
        if (seen[ps->dlv[i].object_id]) {
            *twice = true;
        } else {
            seen[ps->dlv[i].object_id] = true;
            n++;
        }
    }
    return n;
}

static int
src_case(moq_version_t v, src_row_t row)
{
    src_t w;
    uint32_t flags = row == SRC_STREAMED_COPIES || row == SRC_STREAMED_DIFFERS
                         ? SRC_STREAMING
                   : row == SRC_FETCH_OK_LEADS ? SRC_LARGEST
                   : row == SRC_LATE_OK ? SRC_PB_DEPTH1
                   : row == SRC_LATE_ANNOUNCE ? SRC_A_LATE
                   : row == SRC_ABORT_CANCELS_PULL ? (SRC_A_LATE | SRC_NO_SUB)
                   : row == SRC_SUBGROUP_RESET_COPY ? SRC_STREAMING
                   : row == SRC_LATE_LONGER_LEADS ? SRC_B_LATE
                   : row == SRC_ACK_CLOSE_ALONE || row == SRC_ACK_GOAWAY_ALONE
                       ? (SRC_NO_SUB | SRC_SUB_DEPTH1 | SRC_B_LATE)
                   : row == SRC_ACK_CLOSE_KEPT || row == SRC_ACK_GOAWAY_KEPT
                       ? (SRC_NO_SUB | SRC_SUB_DEPTH1)
                   : row == SRC_ACK_MALFORMED
                       ? (SRC_NO_SUB | SRC_SUB_DEPTH1 | SRC_SUB_FIRST)
                   : row == SRC_ACK_AFTER_FINISH
                       ? (SRC_NO_SUB | SRC_B_LATE | SRC_SUB_DEPTH1)
                   : row == SRC_FINISH_ONE_PUMP ? (SRC_NO_SUB | SRC_B_LATE) : 0u;
    if (!src_open_ex(&w, v, flags)) {
        printf("FAIL: sources_%s d%u fixture\n", src_row_names[row],
               (unsigned)v);
        relay_bind_test_rig_destroy(&w.rig);
        return 1;
    }
    /* Type 120 = 1 (A) or 2 (B): 40 78 0n in draft-16, 78 0n in vi64. */
    static const uint8_t pa16[] = { 0x40, 0x78, 0x01 }, pb16[] = { 0x40, 0x78, 0x02 };
    static const uint8_t pa64[] = { 0x78, 0x01 }, pb64[] = { 0x78, 0x02 };
    bool d16 = v == MOQ_VERSION_DRAFT_16;
    moq_bytes_t props_a = d16 ? (moq_bytes_t){ pa16, sizeof(pa16) }
                              : (moq_bytes_t){ pa64, sizeof(pa64) };
    moq_bytes_t props_b = d16 ? (moq_bytes_t){ pb16, sizeof(pb16) }
                              : (moq_bytes_t){ pb64, sizeof(pb64) };
    moq_bytes_t none = { NULL, 0 };
    bool twice = false;
    int failures = 0;
    switch (row) {
    case SRC_FANOUT: {
        R_CHECK(&w.rig, w.pa_ps.up_subs == 1 && w.pb_ps.up_subs == 1);
        conn_t *sub2 = relay_bind_test_rig_connect(&w.rig, v);
        R_CHECK(&w.rig, sub2 != NULL);
        relay_bind_test_rig_pump(&w.rig, 4);
        moq_subscription_t sh2;
        R_CHECK(&w.rig, src_subscribe(&w, sub2, &sh2) == MOQ_OK);
        src_settle(&w);
        R_CHECK(&w.rig, w.pa_ps.up_subs == 1 && w.pb_ps.up_subs == 1);
        break;
    }
    case SRC_REFUSED:
        src_reject(&w, w.pb, w.pb_ps.up_sub, MOQ_REQUEST_ERROR_UNAUTHORIZED);
        R_CHECK(&w.rig, !w.s_ps.subscribe_ok && w.s_ps.subscribe_errors == 0);
        src_accept(&w, w.pa, w.pa_ps.up_sub, none);
        R_CHECK(&w.rig, w.s_ps.subscribe_ok && w.s_ps.subscribe_errors == 0);
        relay_bind_test_dp_send_subgroup(&w.rig, w.pa, w.pa_ps.up_sub, 0, 0);
        src_settle(&w);
        R_CHECK(&w.rig, src_group_objects(&w.s_ps, 0, &twice) == (int)DP_O);
        break;
    case SRC_BOTH:
        for (int order = 0; order < 2; order++) {
            if (order == 1) {
                failures += src_close(&w, "both_shorter_first");
                if (!src_open(&w, v)) {
                    failures++;
                    break;
                }
            }
            if (order == 0) {
                src_reject(&w, w.pa, w.pa_ps.up_sub,
                           MOQ_REQUEST_ERROR_DOES_NOT_EXIST);
                R_CHECK(&w.rig, w.s_ps.subscribe_errors == 0);
                src_reject(&w, w.pb, w.pb_ps.up_sub,
                           MOQ_REQUEST_ERROR_UNAUTHORIZED);
            } else {
                src_reject(&w, w.pb, w.pb_ps.up_sub,
                           MOQ_REQUEST_ERROR_UNAUTHORIZED);
                R_CHECK(&w.rig, w.s_ps.subscribe_errors == 0);
                src_reject(&w, w.pa, w.pa_ps.up_sub,
                           MOQ_REQUEST_ERROR_DOES_NOT_EXIST);
            }
            R_CHECK(&w.rig, !w.s_ps.subscribe_ok && w.s_ps.subscribe_errors == 1);
            R_CHECK(&w.rig, w.s_ps.sub_error_code == MOQ_REQUEST_ERROR_UNAUTHORIZED);
        }
        break;
    case SRC_OLDER:
        src_accept(&w, w.pb, w.pb_ps.up_sub, none);
        src_accept(&w, w.pa, w.pa_ps.up_sub, none);
        R_CHECK(&w.rig, w.s_ps.subscribe_ok);
        relay_bind_test_dp_send_subgroup(&w.rig, w.pb, w.pb_ps.up_sub, 0, 0);
        src_settle(&w);
        R_CHECK(&w.rig, src_group_objects(&w.s_ps, 0, &twice) == (int)DP_O);
        relay_bind_test_dp_send_subgroup(&w.rig, w.pa, w.pa_ps.up_sub, 1, 0);
        src_settle(&w);
        R_CHECK(&w.rig, src_group_objects(&w.s_ps, 1, &twice) == (int)DP_O);
        break;
    case SRC_COPIES:
        src_accept(&w, w.pb, w.pb_ps.up_sub, none);
        src_accept(&w, w.pa, w.pa_ps.up_sub, none);
        relay_bind_test_dp_send_subgroup(&w.rig, w.pb, w.pb_ps.up_sub, 0, 0);
        src_settle(&w);
        relay_bind_test_dp_send_subgroup(&w.rig, w.pa, w.pa_ps.up_sub, 0, 0);
        src_settle(&w);
        R_CHECK(&w.rig, src_group_objects(&w.s_ps, 0, &twice) == (int)DP_O);
        R_CHECK(&w.rig, !twice);
        R_CHECK(&w.rig, w.s_ps.done_count == 0 && !w.s_ps.session_closed);
        break;
    case SRC_FINISH:
        src_accept(&w, w.pb, w.pb_ps.up_sub, none);
        src_accept(&w, w.pa, w.pa_ps.up_sub, none);
        src_done(&w, w.pa, w.pa_ps.up_sub);
        R_CHECK(&w.rig, w.s_ps.done_count == 0);
        relay_bind_test_dp_send_subgroup(&w.rig, w.pb, w.pb_ps.up_sub, 1, 0);
        src_settle(&w);
        R_CHECK(&w.rig, src_group_objects(&w.s_ps, 1, &twice) == (int)DP_O);
        src_done(&w, w.pb, w.pb_ps.up_sub);
        R_CHECK(&w.rig, w.s_ps.done_count == 1);
        break;
    case SRC_PROPS:
        for (int order = 0; order < 2; order++) {
            if (order == 1) {
                failures += src_close(&w, "props_shorter_first");
                if (!src_open(&w, v)) {
                    failures++;
                    break;
                }
            }
            if (order == 0) {
                src_accept(&w, w.pa, w.pa_ps.up_sub, props_a);
                /* The first answer is the leading one while B is unanswered. */
                R_CHECK(&w.rig, w.s_ps.subscribe_ok &&
                                w.s_ps.ok_props_len == props_a.len &&
                                memcmp(w.s_ps.ok_props, props_a.data,
                                       props_a.len) == 0);
                src_accept(&w, w.pb, w.pb_ps.up_sub, props_b);
            } else {
                src_accept(&w, w.pb, w.pb_ps.up_sub, props_b);
                src_accept(&w, w.pa, w.pa_ps.up_sub, props_a);
            }
            conn_t *late = relay_bind_test_rig_connect(&w.rig, v);
            R_CHECK(&w.rig, late != NULL);
            relay_bind_test_rig_pump(&w.rig, 4);
            peer_state_t l_ps;
            memset(&l_ps, 0, sizeof(l_ps));
            moq_subscription_t lh;
            R_CHECK(&w.rig, src_subscribe(&w, late, &lh) == MOQ_OK);
            for (int i = 0; i < 4; i++) {
                src_settle(&w);
                relay_bind_test_peer_drain(&w.rig, late, &l_ps, false, false, 0, 0);
            }
            R_CHECK(&w.rig, l_ps.subscribe_ok &&
                            l_ps.ok_props_len == props_b.len &&
                            memcmp(l_ps.ok_props, props_b.data, props_b.len) == 0);
        }
        break;
    case SRC_FETCH: {
        src_accept(&w, w.pb, w.pb_ps.up_sub, none);
        src_accept(&w, w.pa, w.pa_ps.up_sub, none);
        relay_bind_test_dp_send_subgroup(&w.rig, w.pb, w.pb_ps.up_sub, 0, 0);
        src_settle(&w);
        R_CHECK(&w.rig, src_group_objects(&w.s_ps, 0, &twice) == (int)DP_O);
        moq_bytes_t nsp[3] = { B("live"), B("cam"), B("hd") };
        moq_fetch_cfg_t fc;
        moq_fetch_cfg_init(&fc);
        fc.track_namespace = (moq_namespace_t){ .parts = nsp, .count = 3 };
        fc.track_name = B("v");
        fc.start_group = 0;
        fc.start_object = 0;
        fc.end_group = 0;
        fc.end_object = DP_O;   /* exclusive */
        moq_fetch_t fh;
        R_CHECK(&w.rig, moq_session_fetch(w.sub->peer, &fc, w.rig.now, &fh) ==
                            MOQ_OK);
        src_settle(&w);
        R_CHECK(&w.rig, w.s_ps.fetch_ok && w.s_ps.fetch_error == 0);
        R_CHECK(&w.rig, w.s_ps.fdlv_n == (int)DP_O);
        break;
    }
    case SRC_DIFFERS_PAYLOAD:
    case SRC_DIFFERS_PRIORITY:
    case SRC_DIFFERS_SUBGROUP:
        /* B's copy is retained; A's differs in its payload, its priority,
         * or the subgroup it is on. */
        src_accept(&w, w.pb, w.pb_ps.up_sub, none);
        src_accept(&w, w.pa, w.pa_ps.up_sub, none);
        src_send(&w, w.pb, w.pb_ps.up_sub, 0, 0, 0, 0, 'b');
        src_settle(&w);
        R_CHECK(&w.rig, src_group_objects(&w.s_ps, 0, &twice) == (int)DP_O);
        src_send(&w, w.pa, w.pa_ps.up_sub, 0, row == SRC_DIFFERS_SUBGROUP ? 1 : 0,
                 0, row == SRC_DIFFERS_PRIORITY ? 7 : 0,
                 row == SRC_DIFFERS_PAYLOAD ? 'a' : 'b');
        src_settle(&w);
        src_check_malformed(&w);
        R_CHECK(&w.rig, src_group_objects(&w.s_ps, 0, &twice) == (int)DP_O &&
                        !twice);
        break;
    case SRC_STREAMED_COPIES:
    case SRC_STREAMED_DIFFERS: {
        /* The relay receives both sources' Objects in chunks. */
        src_accept(&w, w.pb, w.pb_ps.up_sub, none);
        src_accept(&w, w.pa, w.pa_ps.up_sub, none);
        src_send(&w, w.pb, w.pb_ps.up_sub, 0, 0, 0, 0, 'b');
        src_settle(&w);
        if (row == SRC_STREAMED_DIFFERS) {
            /* A's copy of Object {0, 0} differs at its first byte and never
             * ends: the Track is malformed at that byte, A is cancelled part
             * way through the copy, and its comparison owner is not kept. */
            moq_subgroup_cfg_t sgc;
            moq_subgroup_cfg_init(&sgc);
            moq_subgroup_handle_t h;
            DP_RETRY(&w.rig, moq_session_open_subgroup(w.pa->peer, w.pa_ps.up_sub,
                                                       &sgc, w.rig.now, &h));
            uint8_t lead = 'a';
            moq_rcbuf_t *part = NULL;
            R_CHECK(&w.rig, moq_rcbuf_create(&w.rig.alloc->vt, &lead, 1, &part) ==
                                MOQ_OK);
            DP_RETRY(&w.rig, moq_session_begin_object(w.pa->peer, h, 0, 3,
                                                      w.rig.now));
            DP_RETRY(&w.rig, moq_session_write_object_data(w.pa->peer, h, part,
                                                           w.rig.now));
            moq_rcbuf_decref(part);
            src_settle(&w);
            src_check_malformed(&w);
            R_CHECK(&w.rig, moqr_bind_debug_dup_owners_used(w.rig.bind) == 0);
            break;
        }
        src_send(&w, w.pa, w.pa_ps.up_sub, 0, 0, 0, 0, 'b');
        src_settle(&w);
        R_CHECK(&w.rig, src_group_objects(&w.s_ps, 0, &twice) == (int)DP_O &&
                        !twice);
        R_CHECK(&w.rig, w.s_ps.done_count == 0);
        moqr_bind_stats_t bs;
        moqr_bind_get_stats(w.rig.bind, &bs);
        R_CHECK(&w.rig, bs.ingest_duplicates == DP_O && bs.ingest_uncompared == 0);
        R_CHECK(&w.rig, moqr_bind_debug_dup_owners_used(w.rig.bind) == 0);
        break;
    }
    case SRC_DATAGRAM: {
        /* The same datagram from both is delivered once; a differing one
         * makes the Track malformed. */
        src_accept(&w, w.pb, w.pb_ps.up_sub, none);
        src_accept(&w, w.pa, w.pa_ps.up_sub, none);
        static const uint8_t same[3] = { 'd', 0, 0 }, other[3] = { 'e', 0, 1 };
        static const uint8_t first[3] = { 'd', 0, 1 };
        moq_rcbuf_t *pl = NULL;
        R_CHECK(&w.rig, moq_rcbuf_create(&w.rig.alloc->vt, same, 3, &pl) == MOQ_OK);
        R_CHECK(&w.rig, moq_session_send_object_datagram(
                            w.pb->peer, w.pb_ps.up_sub, 0, 0, 0, false, pl, NULL,
                            0, w.rig.now) == MOQ_OK);
        src_settle(&w);
        R_CHECK(&w.rig, moq_session_send_object_datagram(
                            w.pa->peer, w.pa_ps.up_sub, 0, 0, 0, false, pl, NULL,
                            0, w.rig.now) == MOQ_OK);
        moq_rcbuf_decref(pl);
        src_settle(&w);
        R_CHECK(&w.rig, src_group_objects(&w.s_ps, 0, &twice) == 1 && !twice);
        R_CHECK(&w.rig, w.s_ps.done_count == 0);
        moqr_bind_stats_t bs;
        moqr_bind_get_stats(w.rig.bind, &bs);
        R_CHECK(&w.rig, bs.ingest_duplicates == 1);
        pl = NULL;
        R_CHECK(&w.rig, moq_rcbuf_create(&w.rig.alloc->vt, first, 3, &pl) == MOQ_OK);
        R_CHECK(&w.rig, moq_session_send_object_datagram(
                            w.pb->peer, w.pb_ps.up_sub, 0, 1, 0, false, pl, NULL,
                            0, w.rig.now) == MOQ_OK);
        moq_rcbuf_decref(pl);
        src_settle(&w);
        pl = NULL;
        R_CHECK(&w.rig, moq_rcbuf_create(&w.rig.alloc->vt, other, 3, &pl) == MOQ_OK);
        R_CHECK(&w.rig, moq_session_send_object_datagram(
                            w.pa->peer, w.pa_ps.up_sub, 0, 1, 0, false, pl, NULL,
                            0, w.rig.now) == MOQ_OK);
        moq_rcbuf_decref(pl);
        src_settle(&w);
        src_check_malformed(&w);
        break;
    }
    case SRC_RESET: {
        /* A completes subgroup {0, 0}; B's copy of it is reset after its
         * first byte. The reset ends only B's copy: the subscriber's
         * stream for the subgroup still ends with A's FIN, never a reset. */
        src_accept(&w, w.pb, w.pb_ps.up_sub, none);
        src_accept(&w, w.pa, w.pa_ps.up_sub, none);
        src_send(&w, w.pa, w.pa_ps.up_sub, 0, 0, 0, 0, 'a');
        src_settle(&w);
        moq_subgroup_cfg_t sgc;
        moq_subgroup_cfg_init(&sgc);
        sgc.group_id = 0;
        sgc.subgroup_id = 0;
        moq_subgroup_handle_t h;
        DP_RETRY(&w.rig, moq_session_open_subgroup(w.pb->peer, w.pb_ps.up_sub,
                                                   &sgc, w.rig.now, &h));
        uint8_t lead = 'a';
        moq_rcbuf_t *part = NULL;
        R_CHECK(&w.rig, moq_rcbuf_create(&w.rig.alloc->vt, &lead, 1, &part) == MOQ_OK);
        DP_RETRY(&w.rig, moq_session_begin_object(w.pb->peer, h, 0, 3, w.rig.now));
        DP_RETRY(&w.rig, moq_session_write_object_data(w.pb->peer, h, part, w.rig.now));
        moq_rcbuf_decref(part);
        src_settle(&w);
        DP_RETRY(&w.rig, moq_session_reset_subgroup(w.pb->peer, h, 0x1, w.rig.now));
        src_settle(&w);
        R_CHECK(&w.rig, src_group_objects(&w.s_ps, 0, &twice) == (int)DP_O && !twice);
        bool reset00 = false;
        for (int i = 0; i < w.s_ps.subgroup_resets && i < 16; i++) {
            reset00 = reset00 || (w.s_ps.reset_gsg[i][0] == 0 &&
                                  w.s_ps.reset_gsg[i][1] == 0);
        }
        bool fin00 = false;
        for (int i = 0; i < w.s_ps.finished_count; i++) {
            fin00 = fin00 || (w.s_ps.finished_gsg[i][0] == 0 &&
                              w.s_ps.finished_gsg[i][1] == 0);
        }
        R_CHECK(&w.rig, fin00 && !reset00);
        R_CHECK(&w.rig, w.s_ps.done_count == 0 && !w.s_ps.session_closed);
        break;
    }
    case SRC_END_OF_TRACK: {
        /* A sends group 0; B, which sent none of it, ends the Track with an
         * END_OF_TRACK status Object at {1, 0}: the subscriber receives it. */
        src_accept(&w, w.pb, w.pb_ps.up_sub, none);
        src_accept(&w, w.pa, w.pa_ps.up_sub, none);
        src_send(&w, w.pa, w.pa_ps.up_sub, 0, 0, 0, 0, 'a');
        src_settle(&w);
        moq_subgroup_cfg_t sgc;
        moq_subgroup_cfg_init(&sgc);
        sgc.group_id = 1;
        sgc.subgroup_id = 0;
        moq_subgroup_handle_t h;
        DP_RETRY(&w.rig, moq_session_open_subgroup(w.pb->peer, w.pb_ps.up_sub,
                                                   &sgc, w.rig.now, &h));
        DP_RETRY(&w.rig, moq_session_write_status_object(
                             w.pb->peer, h, 0, MOQ_OBJECT_END_OF_TRACK, w.rig.now));
        DP_RETRY(&w.rig, moq_session_close_subgroup(w.pb->peer, h, w.rig.now));
        src_settle(&w);
        bool eot = false;
        for (int i = 0; i < w.s_ps.dlv_n; i++) {
            eot = eot || (w.s_ps.dlv[i].group == 1 && w.s_ps.dlv[i].object_id == 0 &&
                          w.s_ps.dlv[i].status == MOQ_OBJECT_END_OF_TRACK);
        }
        R_CHECK(&w.rig, eot);
        R_CHECK(&w.rig, src_group_objects(&w.s_ps, 0, &twice) == (int)DP_O && !twice);
        break;
    }
    case SRC_LEADER_ENDS:
        /* B leads with its properties; A keeps its own -- answered after B
         * (behind it), or first (leading until B answered). When B ends, A
         * leads and a later subscriber is answered with A's. */
        for (int order = 0; order < 2; order++) {
            if (order == 1) {
                failures += src_close(&w, "leader_ends_longer_first");
                if (!src_open(&w, v)) {
                    failures++;
                    break;
                }
                src_accept(&w, w.pa, w.pa_ps.up_sub, props_a);
                src_accept(&w, w.pb, w.pb_ps.up_sub, props_b);
            } else {
                src_accept(&w, w.pb, w.pb_ps.up_sub, props_b);
                src_accept(&w, w.pa, w.pa_ps.up_sub, props_a);
            }
            src_late_props(&w, props_b);
            src_done(&w, w.pb, w.pb_ps.up_sub);
            R_CHECK(&w.rig, w.s_ps.done_count == 0);
            src_late_props(&w, props_a);
        }
        break;
    case SRC_FETCH_OK_LEADS: {
        /* A answers first and leads; a Joining FETCH is forwarded to it. B
         * then answers and leads. A's FETCH_OK, from a source no longer
         * leading, leaves B's properties the track's. */
        w.pa_fetches = true;
        src_accept_largest(&w, w.pa, w.pa_ps.up_sub, props_a, 5, 2);
        R_CHECK(&w.rig, w.s_ps.subscribe_ok);
        moq_fetch_cfg_t fc;
        memset(&fc, 0, sizeof(fc));
        moq_fetch_cfg_init(&fc);
        fc.is_joining = true;
        fc.joining_relative = true;
        fc.joining_sub = w.sh;
        fc.joining_start = 0;
        moq_fetch_t fh;
        R_CHECK(&w.rig, moq_session_fetch(w.sub->peer, &fc, w.rig.now, &fh) == MOQ_OK);
        src_settle(&w);
        R_CHECK(&w.rig, w.pa_fetch_n == 1);
        src_accept_largest(&w, w.pb, w.pb_ps.up_sub, props_b, 5, 2);
        src_late_props(&w, props_b);
        if (w.pa_fetch_n == 1) {
            moq_accept_fetch_cfg_t ac;
            moq_accept_fetch_cfg_init(&ac);
            ac.end_group = w.pa_fetch_eg;
            ac.end_object = w.pa_fetch_eo;
            ac.track_properties = props_a;
            R_CHECK(&w.rig, moq_session_accept_fetch(w.pa->peer, w.pa_fetch, &ac,
                                                     w.rig.now) == MOQ_OK);
            src_settle(&w);
            R_CHECK(&w.rig, moq_session_end_fetch(w.pa->peer, w.pa_fetch,
                                                  w.rig.now) == MOQ_OK);
            src_settle(&w);
        }
        R_CHECK(&w.rig, w.s_ps.fetch_ok && w.s_ps.fetch_error == 0);
        src_late_props(&w, props_b);
        break;
    }
    case SRC_LATE_OK: {
        /* B's SUBSCRIBE_OK arrives after its source was released (by the
         * linger, once the subscriber left) while the relay's cancellation
         * toward B waits behind a full queue: it changes nothing, and is no
         * session error. */
        src_accept(&w, w.pa, w.pa_ps.up_sub, none);
        R_CHECK(&w.rig, w.s_ps.subscribe_ok);
        src_send(&w, w.pa, w.pa_ps.up_sub, 0, 0, 0, 0, 'a');   /* kept WARM */
        src_settle(&w);
        w.pb->frozen = true;
        moq_subscription_t sh2;
        R_CHECK(&w.rig, src_subscribe_name(&w, w.sub, "w", false, &sh2) == MOQ_OK);
        src_settle(&w);
        R_CHECK(&w.rig, moq_session_unsubscribe(w.sub->peer, w.sh, w.rig.now) ==
                            MOQ_OK);
        src_settle(&w);
        /* The premise: the linger released v's sources (the track is WARM)
         * before B answers. */
        char dump[4096];
        size_t dlen = 0;
        R_CHECK(&w.rig, moqr_core_route_dump_json(w.rig.core, dump, sizeof(dump),
                                                  &dlen) == MOQR_OK);
        R_CHECK(&w.rig, strstr(dump, "\"state\":\"warm\"") != NULL);
        moqr_bind_stats_t before;
        moqr_bind_get_stats(w.rig.bind, &before);
        moq_accept_subscribe_cfg_t ac;
        moq_accept_subscribe_cfg_init(&ac);
        R_CHECK(&w.rig, moq_session_accept_subscribe(w.pb->peer, w.pb_ps.up_sub, &ac,
                                                     w.rig.now) == MOQ_OK);
        w.pb->frozen = false;
        src_settle(&w);
        src_settle(&w);
        moqr_bind_stats_t after;
        moqr_bind_get_stats(w.rig.bind, &after);
        R_CHECK(&w.rig, after.session_errors == before.session_errors);
        R_CHECK(&w.rig, w.pb_ps.unsubscribed >= 1);
        R_CHECK(&w.rig, !w.pb_ps.session_closed);
        break;
    }
    case SRC_LATE_OBJECT: {
        src_accept(&w, w.pb, w.pb_ps.up_sub, none);
        src_accept(&w, w.pa, w.pa_ps.up_sub, none);
        moq_subgroup_cfg_t sgc;
        moq_subgroup_cfg_init(&sgc);
        sgc.group_id = 2;
        sgc.subgroup_id = 0;
        moq_subgroup_handle_t h;
        DP_RETRY(&w.rig, moq_session_open_subgroup(w.pa->peer, w.pa_ps.up_sub,
                                                   &sgc, w.rig.now, &h));
        DP_RETRY(&w.rig, moq_session_write_status_object(
                             w.pa->peer, h, 0, MOQ_OBJECT_END_OF_GROUP, w.rig.now));
        DP_RETRY(&w.rig, moq_session_close_subgroup(w.pa->peer, h, w.rig.now));
        src_settle(&w);
        moqr_bind_stats_t before;
        moqr_bind_get_stats(w.rig.bind, &before);
        DP_RETRY(&w.rig, moq_session_open_subgroup(w.pb->peer, w.pb_ps.up_sub,
                                                   &sgc, w.rig.now, &h));
        static const uint8_t body[3] = { 'b', 2, 0 };
        moq_rcbuf_t *pl = NULL;
        R_CHECK(&w.rig, moq_rcbuf_create(&w.rig.alloc->vt, body, 3, &pl) == MOQ_OK);
        DP_RETRY(&w.rig, moq_session_write_object(w.pb->peer, h, 0, pl, w.rig.now));
        moq_rcbuf_decref(pl);
        DP_RETRY(&w.rig, moq_session_close_subgroup(w.pb->peer, h, w.rig.now));
        src_settle(&w);
        bool normal20 = false;
        for (int i = 0; i < w.s_ps.dlv_n; i++) {
            normal20 = normal20 || (w.s_ps.dlv[i].group == 2 &&
                                    w.s_ps.dlv[i].object_id == 0 &&
                                    w.s_ps.dlv[i].status == MOQ_OBJECT_NORMAL);
        }
        R_CHECK(&w.rig, !normal20);
        R_CHECK(&w.rig, w.s_ps.done_count == 0 && !w.s_ps.session_closed);
        R_CHECK(&w.rig, w.pa_ps.unsubscribed == 0 && w.pb_ps.unsubscribed == 0);
        moqr_bind_stats_t after;
        moqr_bind_get_stats(w.rig.bind, &after);
        R_CHECK(&w.rig, after.ingest_duplicates == before.ingest_duplicates + 1);
        break;
    }
    case SRC_LATE_ANNOUNCE: {
        /* Only B announced when the subscriber subscribed; A's later
         * announce of (live) gets a SUBSCRIBE for the track, and once A
         * answers, A's Objects reach the subscriber too. */
        src_accept(&w, w.pb, w.pb_ps.up_sub, none);
        R_CHECK(&w.rig, w.s_ps.subscribe_ok && w.pa_ps.up_subs == 0);
        moq_bytes_t nsp[1] = { B("live") };
        src_announce(&w, w.pa, nsp, 1);
        src_settle(&w);
        R_CHECK(&w.rig, w.pa_ps.up_subs == 1);
        src_accept(&w, w.pa, w.pa_ps.up_sub, none);
        src_send(&w, w.pa, w.pa_ps.up_sub, 0, 0, 0, 0, 'a');
        src_settle(&w);
        R_CHECK(&w.rig, src_group_objects(&w.s_ps, 0, &twice) == (int)DP_O && !twice);
        src_send(&w, w.pb, w.pb_ps.up_sub, 1, 0, 0, 0, 'b');
        src_settle(&w);
        R_CHECK(&w.rig, src_group_objects(&w.s_ps, 1, &twice) == (int)DP_O && !twice);
        R_CHECK(&w.rig, w.s_ps.done_count == 0 && w.s_ps.subscribe_errors == 0);
        break;
    }
    case SRC_ABORT_CANCELS_PULL: {
        /* A PUBLISH sources (live, cam, hd)/p, which has a subscriber; A's
         * later announce adds a pull source to it. The immediate end of a
         * malformed track on the
         * PUBLISH ends A's source too, and the binding cancels A's upstream
         * subscription. */
        moq_bytes_t nsp[3] = { B("live"), B("cam"), B("hd") };
        R_CHECK(&w.rig, relay_bind_test_rig_publish(
                            &w.rig, v, (moqr_ns_t){ .parts = nsp, .count = 3 },
                            B("p")));
        moq_subscription_t shp;
        R_CHECK(&w.rig, src_subscribe_name(&w, w.sub, "p", false, &shp) == MOQ_OK);
        src_settle(&w);
        src_announce(&w, w.pa, nsp, 1);
        src_settle(&w);
        R_CHECK(&w.rig, w.pa_ps.up_subs == 1);
        src_accept(&w, w.pa, w.pa_ps.up_sub, none);
        moqr_binding_t obs;
        R_CHECK(&w.rig, moqr_core_binding_open(w.rig.core, 901, &obs) == MOQR_OK);
        moqr_subscribe_req_t rq;
        moqr_subscribe_req_init(&rq);
        rq.ns = (moqr_ns_t){ .parts = nsp, .count = 3 };
        rq.name = B("p");
        rq.forward = false;
        moqr_sub_t osub = MOQR_SUB_INVALID;
        moqr_track_t track = MOQR_TRACK_INVALID;
        uint64_t push_gen = 0;
        R_CHECK(&w.rig, moqr_core_subscribe(w.rig.core, obs, &rq, &osub) == MOQR_OK);
        R_CHECK(&w.rig, moqr_core_sub_track(w.rig.core, osub, &track, &push_gen) ==
                            MOQR_OK);   /* the PUBLISH leads */
        moqr_pd_desc_t pd;
        R_CHECK(&w.rig, moqr_pd_desc_local(MOQR_PD_MALFORMED_TRACK, &pd) == MOQR_OK);
        R_CHECK(&w.rig, moqr_core_internal_source_abort(w.rig.core, track, push_gen,
                                                        pd) == MOQR_OK);
        R_CHECK(&w.rig, w.pa_ps.unsubscribed == 0);
        bind_cancel_track_sources(w.rig.bind, track, w.rig.now);
        src_settle(&w);
        R_CHECK(&w.rig, w.pa_ps.unsubscribed == 1);
        R_CHECK(&w.rig, !w.pa_ps.session_closed);
        moqr_bind_stats_t bs;
        moqr_bind_get_stats(w.rig.bind, &bs);
        R_CHECK(&w.rig, bs.session_errors == 0);
        break;
    }
    case SRC_SUBGROUP_RESET_COPY:
    case SRC_SUBGROUP_RESET_WHOLE: {
        /* A delivers subgroup {0, 0} Object by Object and has not finished
         * it; B, sending only copies of it, resets its stream. The
         * subgroup goes on: A's next Object arrives on the same downstream
         * stream, and A's FIN ends it -- never a reset. */
        src_accept(&w, w.pb, w.pb_ps.up_sub, none);
        src_accept(&w, w.pa, w.pa_ps.up_sub, none);
        moq_subgroup_cfg_t sgc;
        moq_subgroup_cfg_init(&sgc);
        moq_subgroup_handle_t ha, hb;
        DP_RETRY(&w.rig, moq_session_open_subgroup(w.pa->peer, w.pa_ps.up_sub,
                                                   &sgc, w.rig.now, &ha));
        static const uint8_t o0[3] = { 'a', 0, 0 }, o1[3] = { 'a', 0, 1 };
        moq_rcbuf_t *pl = NULL;
        R_CHECK(&w.rig, moq_rcbuf_create(&w.rig.alloc->vt, o0, 3, &pl) == MOQ_OK);
        DP_RETRY(&w.rig, moq_session_write_object(w.pa->peer, ha, 0, pl, w.rig.now));
        src_settle(&w);
        DP_RETRY(&w.rig, moq_session_open_subgroup(w.pb->peer, w.pb_ps.up_sub,
                                                   &sgc, w.rig.now, &hb));
        DP_RETRY(&w.rig, moq_session_write_object(w.pb->peer, hb, 0, pl, w.rig.now));
        moq_rcbuf_decref(pl);
        src_settle(&w);
        DP_RETRY(&w.rig, moq_session_reset_subgroup(w.pb->peer, hb, 0x1, w.rig.now));
        src_settle(&w);
        pl = NULL;
        R_CHECK(&w.rig, moq_rcbuf_create(&w.rig.alloc->vt, o1, 3, &pl) == MOQ_OK);
        DP_RETRY(&w.rig, moq_session_write_object(w.pa->peer, ha, 1, pl, w.rig.now));
        moq_rcbuf_decref(pl);
        DP_RETRY(&w.rig, moq_session_close_subgroup(w.pa->peer, ha, w.rig.now));
        src_settle(&w);
        R_CHECK(&w.rig, src_group_objects(&w.s_ps, 0, &twice) == 2 && !twice);
        bool reset00 = false;
        for (int i = 0; i < w.s_ps.subgroup_resets && i < 16; i++) {
            reset00 = reset00 || (w.s_ps.reset_gsg[i][0] == 0 &&
                                  w.s_ps.reset_gsg[i][1] == 0);
        }
        int fin00 = 0;
        for (int i = 0; i < w.s_ps.finished_count; i++) {
            fin00 += w.s_ps.finished_gsg[i][0] == 0 && w.s_ps.finished_gsg[i][1] == 0;
        }
        R_CHECK(&w.rig, !reset00 && fin00 == 1);
        R_CHECK(&w.rig, w.s_ps.done_count == 0 && !w.s_ps.session_closed);
        break;
    }
    case SRC_LATE_LONGER_LEADS: {
        /* Only A announced at the subscription and answered with its
         * properties; B's later announce of (live, cam, hd) -- longer --
         * gets a SUBSCRIBE, and once B answers it leads: a later subscriber
         * is answered with B's properties, and B's Objects arrive. */
        src_accept(&w, w.pa, w.pa_ps.up_sub, props_a);
        R_CHECK(&w.rig, w.s_ps.subscribe_ok);
        moq_bytes_t nsp[3] = { B("live"), B("cam"), B("hd") };
        src_announce(&w, w.pb, nsp, 3);
        src_settle(&w);
        R_CHECK(&w.rig, w.pb_ps.up_subs == 1);
        src_late_props(&w, props_a);
        src_accept(&w, w.pb, w.pb_ps.up_sub, props_b);
        src_late_props(&w, props_b);
        src_send(&w, w.pb, w.pb_ps.up_sub, 0, 0, 0, 0, 'b');
        src_settle(&w);
        R_CHECK(&w.rig, src_group_objects(&w.s_ps, 0, &twice) == (int)DP_O && !twice);
        break;
    }
    case SRC_ACK_CLOSE_ALONE:
    case SRC_ACK_CLOSE_KEPT:
    case SRC_ACK_GOAWAY_ALONE:
    case SRC_ACK_GOAWAY_KEPT:
    case SRC_ACK_MALFORMED: {
        bool alone = row == SRC_ACK_CLOSE_ALONE || row == SRC_ACK_GOAWAY_ALONE;
        bool refused = alone || row == SRC_ACK_MALFORMED;
        R_CHECK(&w.rig, src_subscribe(&w, w.sub, &w.sh) == MOQ_OK);
        src_settle(&w);
        R_CHECK(&w.rig, w.pa_ps.up_subs == 1 &&
                        w.pb_ps.up_subs == (alone ? 0 : 1));
        src_hold_sub(&w);
        src_accept(&w, w.pa, w.pa_ps.up_sub, none);   /* the ACK is made */
        if (!alone) {
            src_accept(&w, w.pb, w.pb_ps.up_sub, none);
        }
        if (row == SRC_ACK_MALFORMED) {
            src_send(&w, w.pa, w.pa_ps.up_sub, 0, 0, 0, 0, 'a');
            src_settle(&w);
        }
        R_CHECK(&w.rig, src_ack_held(&w));
        R_CHECK(&w.rig, !w.s_ps.subscribe_ok && w.s_ps.subscribe_errors == 0);
        src_squeeze(&w);
        if (row == SRC_ACK_CLOSE_ALONE || row == SRC_ACK_CLOSE_KEPT) {
            (void)moqr_bind_conn_close(w.rig.bind, w.pa->rsess);
        } else if (row == SRC_ACK_MALFORMED) {
            /* B's copy of group 0 differs in its payload. */
            src_send(&w, w.pb, w.pb_ps.up_sub, 0, 0, 0, 0, 'b');
            relay_bind_test_rig_step_pair(&w.rig, w.pb);
            relay_bind_test_rig_bind_pump_once(&w.rig);
        } else {
            uint32_t slot = 0;
            uint64_t handle = 0;
            b_conn_t *cna = conn_by_session(w.rig.bind, w.pa->rsess);
            R_CHECK(&w.rig, cna != NULL &&
                            moqr_bind_debug_first_usub(w.rig.bind, &slot, &handle) &&
                            slot == (uint32_t)(cna - w.rig.bind->conns));
            moqr_bind_debug_upstream_terminated(w.rig.bind, slot,
                                                MOQ_REQUEST_FAMILY_SUBSCRIBE,
                                                handle, 0, w.rig.now);
        }
        if (refused) {
            /* The ordered output was drained before the core took the end,
             * and the held ACK did not survive it. */
            R_CHECK(&w.rig, w.rig.bind->pending_count == 0 ||
                            w.rig.bind->pending[w.rig.bind->pending_head].kind !=
                                MOQR_INTENT_ACCEPT_SUB);
        }
        w.sub->frozen = false;
        src_settle(&w);
        src_settle(&w);
        if (refused) {
            R_CHECK(&w.rig, !w.s_ps.subscribe_ok && w.s_ps.subscribe_errors == 1 &&
                            w.s_ps.sub_error_code == MOQ_REQUEST_ERROR_DOES_NOT_EXIST);
            R_CHECK(&w.rig, w.s_ps.done_count == 0 && w.s_ps.dlv_n == 0);
        } else {
            R_CHECK(&w.rig, w.s_ps.subscribe_ok && w.s_ps.subscribe_errors == 0 &&
                            w.s_ps.done_count == 0);
            relay_bind_test_dp_send_subgroup(&w.rig, w.pb, w.pb_ps.up_sub, 0, 0);
            src_settle(&w);
            R_CHECK(&w.rig, src_group_objects(&w.s_ps, 0, &twice) == (int)DP_O &&
                            !twice);
        }
        R_CHECK(&w.rig, !w.s_ps.session_closed);
        moqr_bind_stats_t bs;
        moqr_bind_get_stats(w.rig.bind, &bs);
        R_CHECK(&w.rig, bs.session_errors == 0 && bs.ordered_failed_closed == 0);
        moqr_core_stats_t cs;
        moqr_core_get_stats(w.rig.core, &cs);
        R_CHECK(&w.rig, cs.subs == (refused ? 0u : 1u));
        break;
    }
    case SRC_ACK_AFTER_FINISH: {
        R_CHECK(&w.rig, src_subscribe(&w, w.sub, &w.sh) == MOQ_OK);
        src_settle(&w);
        R_CHECK(&w.rig, w.pa_ps.up_subs == 1 && w.pb_ps.up_subs == 0);
        src_hold_sub(&w);
        src_accept(&w, w.pa, w.pa_ps.up_sub, none);   /* the ACK is made */
        R_CHECK(&w.rig, src_ack_held(&w));
        R_CHECK(&w.rig, src_upstreams(&w) == 1);
        src_send(&w, w.pa, w.pa_ps.up_sub, 0, 0, 0, 0, 'a');
        moq_done_subscribe_cfg_t dc;
        moq_done_subscribe_cfg_init(&dc);
        dc.status_code = 0x6;   /* EXPIRED */
        dc.stream_count = 1;
        DP_RETRY(&w.rig, moq_session_done_subscribe(w.pa->peer, w.pa_ps.up_sub,
                                                    &dc, w.rig.now));
        src_settle(&w);
        src_settle(&w);
        /* A has finished (its done taken, its upstream released); the ACK
         * still waits. */
        R_CHECK(&w.rig, src_upstreams(&w) == 0);
        R_CHECK(&w.rig, src_ack_held(&w));
        R_CHECK(&w.rig, !w.s_ps.subscribe_ok && w.s_ps.subscribe_errors == 0);
        w.sub->frozen = false;
        src_settle(&w);
        src_settle(&w);
        R_CHECK(&w.rig, w.s_ps.subscribe_ok && w.s_ps.subscribe_errors == 0);
        R_CHECK(&w.rig, src_group_objects(&w.s_ps, 0, &twice) == (int)DP_O && !twice);
        R_CHECK(&w.rig, w.s_ps.done_count == 1 && w.s_ps.done_code == 0x6);
        R_CHECK(&w.rig, !w.s_ps.session_closed);
        break;
    }
    case SRC_FINISH_ONE_PUMP: {
        R_CHECK(&w.rig, src_subscribe(&w, w.sub, &w.sh) == MOQ_OK);
        src_settle(&w);
        R_CHECK(&w.rig, w.pa_ps.up_subs == 1 && w.pb_ps.up_subs == 0);
        /* A's side alone moves: its transport carries each message to the
         * relay's session, and no bind pump runs. */
#define ONE_PUMP_STEP(expr)                                                           do {                                                                              moq_result_t rc_ = MOQ_ERR_WOULD_BLOCK;                                       for (int t_ = 0; t_ < 64 && rc_ == MOQ_ERR_WOULD_BLOCK; t_++) {                   rc_ = (expr);                                                                 relay_bind_test_rig_step_pair(&w.rig, w.pa);                              }                                                                             R_CHECK(&w.rig, rc_ == MOQ_OK);                                           } while (0)
        moq_accept_subscribe_cfg_t ac;
        moq_accept_subscribe_cfg_init(&ac);
        ONE_PUMP_STEP(moq_session_accept_subscribe(w.pa->peer, w.pa_ps.up_sub,
                                                   &ac, w.rig.now));
        moq_subgroup_cfg_t sgc;
        moq_subgroup_cfg_init(&sgc);
        moq_subgroup_handle_t h;
        ONE_PUMP_STEP(moq_session_open_subgroup(w.pa->peer, w.pa_ps.up_sub,
                                                &sgc, w.rig.now, &h));
        for (uint64_t o = 0; o < DP_O; o++) {
            uint8_t body[3] = { 'a', 0, (uint8_t)o };
            moq_rcbuf_t *pl = NULL;
            R_CHECK(&w.rig, moq_rcbuf_create(&w.rig.alloc->vt, body,
                                             sizeof(body), &pl) == MOQ_OK);
            ONE_PUMP_STEP(moq_session_write_object(w.pa->peer, h, o, pl,
                                                   w.rig.now));
            moq_rcbuf_decref(pl);
        }
        ONE_PUMP_STEP(moq_session_close_subgroup(w.pa->peer, h, w.rig.now));
        moq_done_subscribe_cfg_t dc;
        moq_done_subscribe_cfg_init(&dc);
        dc.status_code = 0x6;   /* EXPIRED */
        dc.stream_count = 1;
        ONE_PUMP_STEP(moq_session_done_subscribe(w.pa->peer, w.pa_ps.up_sub,
                                                 &dc, w.rig.now));
#undef ONE_PUMP_STEP
        R_CHECK(&w.rig, !w.s_ps.subscribe_ok && w.s_ps.subscribe_errors == 0);
        R_CHECK(&w.rig, src_upstreams(&w) == 1);
        /* One bind pump reads it all, the done included, before the
         * SUBSCRIBE_OK it made is executed. */
        relay_bind_test_rig_bind_pump_once(&w.rig);
        R_CHECK(&w.rig, src_upstreams(&w) == 0);
        src_settle(&w);
        src_settle(&w);
        R_CHECK(&w.rig, w.s_ps.subscribe_ok && w.s_ps.subscribe_errors == 0);
        R_CHECK(&w.rig, src_group_objects(&w.s_ps, 0, &twice) == (int)DP_O && !twice);
        R_CHECK(&w.rig, w.s_ps.done_count == 1 && w.s_ps.done_code == 0x6);
        R_CHECK(&w.rig, !w.s_ps.session_closed);
        break;
    }
    case SRC_ROWS:
        break;
    }
    return failures + src_close(&w, src_row_names[row]);
}

int
main(int argc, char **argv)
{
    static const moq_version_t drafts[] = { MOQ_VERSION_DRAFT_16,
                                            MOQ_VERSION_DRAFT_18,
                                            MOQ_VERSION_DRAFT_22 };
    int failures = 0;
    for (int row = 0; row < SRC_ROWS; row++) {
        if (argc == 2 && strcmp(argv[1], src_row_names[row]) != 0) {
            continue;
        }
        for (size_t i = 0; i < sizeof(drafts) / sizeof(drafts[0]); i++) {
            if (row == SRC_FETCH_OK_LEADS && drafts[i] == MOQ_VERSION_DRAFT_22) {
                continue;   /* draft-22 has no Joining FETCH */
            }
            failures += src_case(drafts[i], (src_row_t)row);
        }
    }
    return failures == 0 ? 0 : 1;
}
