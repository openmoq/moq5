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
 *                which leads but is not the newest.
 */

#include "relay_session_binding_harness.h"

typedef enum src_row {
    SRC_FANOUT,
    SRC_REFUSED,
    SRC_BOTH,
    SRC_OLDER,
    SRC_COPIES,
    SRC_FINISH,
    SRC_PROPS,
    SRC_FETCH,
    SRC_ROWS
} src_row_t;

static const char *const src_row_names[SRC_ROWS] = {
    "fanout", "refused", "both", "older", "copies", "finish", "props", "fetch",
};

typedef struct src {
    ca_t a;
    rig_t rig;
    moq_version_t v;
    conn_t *pa, *pb, *sub;
    peer_state_t pa_ps, pb_ps, s_ps;
    moq_subscription_t sh;
} src_t;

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
        relay_bind_test_peer_drain(&w->rig, w->pa, &w->pa_ps, false, false, 0, 0);
        relay_bind_test_peer_drain(&w->rig, w->pb, &w->pb_ps, false, false, 0, 0);
        relay_bind_test_peer_drain(&w->rig, w->sub, &w->s_ps, false, false, 0, 0);
    }
}

static moq_result_t
src_subscribe(src_t *w, conn_t *cn, moq_subscription_t *out)
{
    moq_bytes_t nsp[3] = { B("live"), B("cam"), B("hd") };
    moq_subscribe_cfg_t sc;
    memset(&sc, 0, sizeof(sc));
    moq_subscribe_cfg_init(&sc);
    sc.track_namespace = (moq_namespace_t){ .parts = nsp, .count = 3 };
    sc.track_name = B("v");
    sc.filter = MOQ_SUBSCRIBE_FILTER_ABSOLUTE_START;
    return moq_session_subscribe(cn->peer, &sc, w->rig.now, out);
}

static bool
src_open(src_t *w, moq_version_t v)
{
    memset(w, 0, sizeof(*w));
    relay_bind_test_ca_init(&w->a);
    w->v = v;
    if (relay_bind_test_rig_create(&w->rig, &w->a) != MOQR_OK) {
        return false;
    }
    w->pa = relay_bind_test_rig_connect(&w->rig, v);
    w->pb = relay_bind_test_rig_connect(&w->rig, v);
    w->sub = relay_bind_test_rig_connect(&w->rig, v);
    if (w->pa == NULL || w->pb == NULL || w->sub == NULL) {
        return false;
    }
    relay_bind_test_rig_pump(&w->rig, 4);
    moq_bytes_t nsp[3] = { B("live"), B("cam"), B("hd") };
    src_announce(w, w->pa, nsp, 1);
    src_announce(w, w->pb, nsp, 2);
    src_announce(w, w->pb, nsp, 3);
    src_settle(w);
    R_CHECK(&w->rig, src_subscribe(w, w->sub, &w->sh) == MOQ_OK);
    src_settle(w);
    return w->rig.failures == 0;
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
    if (!src_open(&w, v)) {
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
            failures += src_case(drafts[i], (src_row_t)row);
        }
    }
    return failures == 0 ? 0 : 1;
}
