/*
 * Track source records. White-box (uses the private core layout): a track's
 * upstream sources are records linked longest matched namespace first, a
 * push ahead of every announced prefix and equal depths in opening order;
 * the leading source is the first established record, else the first
 * pending one; a release keeps every record as the track's provenance until
 * the next source set replaces it; trie compaction keeps each record's
 * announce index right; a freed track returns its records to the pool; and
 * through the public lifecycle a track holds one record, whose upstream
 * answer handle its unsubscribe carries; and a push whose namespace's longest
 * announce belongs to another binding has no announce identity, in cluster
 * mode as outside it. Per source, on a track with two: each source has its
 * own generation; a refusal, a loss or an end acts on that source alone
 * while another keeps the track, and the last one's reaches the
 * subscribers; a release, a force-withdraw and a malformed track end every
 * source. A source set keeps the generation of the source that opened it for
 * what was offered; a subscription, a FETCH and a retrieval name the track by
 * its leading source; the generation-guarded queries take any live source's;
 * and an upstream answered after its subscribers left lingers out. A new
 * track's SUBSCRIBE goes to every matching publisher, once per session,
 * longest first, in one ring reservation and within the source records,
 * every track keeping one for its first source; a held rendezvous resumes
 * the same way; a sharded core and a mirrored announce keep one source;
 * when no source is left to answer -- every one refused, or a binding
 * close took the last -- the subscribers get the longest refusing
 * publisher's code; a force-withdraw or a malformed track whose unit
 * outgrows the ring ends its subscribers first and keeps an ordinary
 * sourced track until the retry; the leading source is the one no
 * established source precedes; every source of a released set is idle
 * except one refused as the last; the immediate end of a malformed track
 * ends every source; and a newly accepted announce sends a SUBSCRIBE for
 * each matching track with a live source that its session does not source,
 * from the tick when the ring has no room; and a WARM rejoin and a
 * failover re-open the sources at every matching publisher. Every core
 * destroys leak-free.
 */

#include "relay_internal.h"
#include "tracks_internal.h"

#include <stdio.h>
#include <stdlib.h>
#include <string.h>

#include "../../tests/unit/test_support.h"

/* counting allocator (same shape as test_relay_log) */
typedef struct ca {
    moq_alloc_t vt;
    long live;
} ca_t;

static void *ca_a(size_t n, void *c)
{
    ca_t *a = c;
    void *p = malloc(n);
    if (p) {
        a->live += (long)n;
    }
    return p;
}
static void *ca_r(void *p, size_t o, size_t n, void *c)
{
    ca_t *a = c;
    void *q = realloc(p, n);
    if (q) {
        a->live += (long)n - (long)o;
    }
    return q;
}
static void ca_f(void *p, size_t n, void *c)
{
    ca_t *a = c;
    if (p) {
        a->live -= (long)n;
    }
    free(p);
}
static void ca_init(ca_t *a)
{
    memset(a, 0, sizeof(*a));
    a->vt.ctx = a;
    a->vt.alloc = ca_a;
    a->vt.realloc = ca_r;
    a->vt.free = ca_f;
}

static moq_bytes_t
B(const char *s)
{
    return (moq_bytes_t){ .data = (const uint8_t *)s, .len = strlen(s) };
}

/* A namespace of up to three parts over caller storage. */
static moqr_ns_t
NS(moq_bytes_t *storage, const char *a, const char *b, const char *c3)
{
    size_t n = 0;
    storage[n++] = B(a);
    if (b != NULL) storage[n++] = B(b);
    if (c3 != NULL) storage[n++] = B(c3);
    return (moqr_ns_t){ .parts = storage, .count = n };
}

static moqr_core_t *
mkcore_src(ca_t *a, uint32_t max_tracks, uint32_t max_ns_nodes,
           uint32_t max_sources)
{
    moqr_core_relay_cfg_t cfg;
    moqr_core_relay_cfg_init_sized(&cfg, sizeof(cfg), &a->vt);
    cfg.max_tracks = max_tracks;
    cfg.max_ns_nodes = max_ns_nodes;
    cfg.max_sources = max_sources;
    cfg.log_budget.max_groups = 4;
    cfg.log_budget.max_bytes = 1 << 20;
    cfg.linger_us = 1000;
    moqr_core_t *c = NULL;
    if (moqr_core_create(&cfg, &c) != MOQR_OK) {
        return NULL;
    }
    return c;
}

static moqr_core_t *
mkcore(ca_t *a, uint32_t max_tracks, uint32_t max_ns_nodes)
{
    return mkcore_src(a, max_tracks, max_ns_nodes, 0);
}

static uint32_t
free_records(const moqr_core_t *c)
{
    uint32_t n = 0;
    for (uint32_t i = c->src_free; i != R_SRC_NIL; i = c->srcs[i].next) {
        n++;
    }
    return n;
}

static uint32_t
used_records(const moqr_core_t *c)
{
    uint32_t n = 0;
    for (uint32_t i = 0; i < c->max_srcs; i++) {
        n += c->srcs[i].used ? 1u : 0u;
    }
    return n;
}

/* The track's records in list order, as their depths. */
static uint32_t
list_depths(const moqr_core_t *c, const r_track_t *t, uint32_t *out,
            uint32_t cap)
{
    uint32_t n = 0;
    for (uint32_t i = t->src_head; i != R_SRC_NIL && n < cap;
         i = c->srcs[i].next) {
        out[n++] = c->srcs[i].depth;
    }
    return n;
}

static moqr_pd_desc_t
pd_local(moqr_pd_status_t st)
{
    moqr_pd_desc_t d;
    if (moqr_pd_desc_local(st, &d) != MOQR_OK) {
        return moqr_pd_desc_none();
    }
    return d;
}

static moqr_result_t
ing(moqr_core_t *c, ca_t *a, moqr_track_t t, uint64_t g, uint64_t o)
{
    uint8_t buf[16];
    memset(buf, (uint8_t)(g * 16 + o), sizeof(buf));
    moq_rcbuf_t *pl = NULL;
    if (moq_rcbuf_create(&a->vt, buf, sizeof(buf), &pl) != 0) {
        return MOQR_ERR_NOMEM;
    }
    moqr_log_append_desc_t d;
    moqr_log_append_desc_init(&d);
    d.group_id = g;
    d.object_id = o;
    d.publisher_priority = 128;
    d.payload = pl;
    d.now_us = 1;
    moqr_result_t rc = moqr_core_ingest(c, t, &d);
    if (rc != MOQR_OK) {
        moq_rcbuf_decref(pl);
    }
    return rc;
}


/* -- Order and the leading source ------------------------------------------- */

static int
test_order_and_lead(void)
{
    int failures = 0;
    ca_t a;
    ca_init(&a);
    moqr_core_t *c = mkcore_src(&a, 4, 16, 4);   /* a pool of four records */
    MOQ_TEST_CHECK(c != NULL);
    moqr_binding_t p1, p2, p3, pp;
    MOQ_TEST_CHECK(moqr_core_binding_open(c, 1, &p1) == MOQR_OK);
    MOQ_TEST_CHECK(moqr_core_binding_open(c, 2, &p2) == MOQR_OK);
    MOQ_TEST_CHECK(moqr_core_binding_open(c, 3, &p3) == MOQR_OK);
    MOQ_TEST_CHECK(moqr_core_binding_open(c, 4, &pp) == MOQR_OK);
    moq_bytes_t nsb[3];
    MOQ_TEST_CHECK(moqr_core_announce(c, p1, NS(nsb, "a", NULL, NULL)) == MOQR_OK);
    MOQ_TEST_CHECK(moqr_core_announce(c, p2, NS(nsb, "a", "b", NULL)) == MOQR_OK);
    MOQ_TEST_CHECK(moqr_core_announce(c, p3, NS(nsb, "a", "b", "c")) == MOQR_OK);
    uint32_t n1 = trie_walk(c, NS(nsb, "a", NULL, NULL));
    uint32_t n2 = trie_walk(c, NS(nsb, "a", "b", NULL));
    uint32_t n3 = trie_walk(c, NS(nsb, "a", "b", "c"));
    MOQ_TEST_CHECK(n1 != UINT32_MAX && n2 != UINT32_MAX && n3 != UINT32_MAX);
    uint32_t s1 = moq_handle_slot(p1._opaque), s2 = moq_handle_slot(p2._opaque);
    uint32_t s3 = moq_handle_slot(p3._opaque), sp = moq_handle_slot(pp._opaque);

    moqr_ns_t ns = NS(nsb, "a", "b", "c");
    uint32_t tslot = UINT32_MAX;
    MOQ_TEST_CHECK(track_create(c, ns, B("x"), key_view_hash(ns, B("x")),
                                &tslot) == MOQR_OK);
    r_track_t *t = &c->tracks[tslot];
    MOQ_TEST_CHECK(t->src_head == R_SRC_NIL);
    MOQ_TEST_CHECK(track_src_lead(c, t) == NULL);
    MOQ_TEST_CHECK(track_src_provenance(c, t) == NULL);

    /* Opened shortest first; the list is longest first. */
    r_src_t *r1 = &c->srcs[track_src_add(c, t, R_TRACK_SOURCE_PULL,
                                         R_SRC_PENDING, s1,
                                         c->bindings[s1].gen, n1)];
    r_src_t *r3 = &c->srcs[track_src_add(c, t, R_TRACK_SOURCE_PULL,
                                         R_SRC_PENDING, s3,
                                         c->bindings[s3].gen, n3)];
    r_src_t *r2 = &c->srcs[track_src_add(c, t, R_TRACK_SOURCE_PULL,
                                         R_SRC_PENDING, s2,
                                         c->bindings[s2].gen, n2)];
    uint32_t d[8];
    MOQ_TEST_CHECK_EQ_U64(list_depths(c, t, d, 8), 3);
    MOQ_TEST_CHECK(d[0] == 3 && d[1] == 2 && d[2] == 1);
    MOQ_TEST_CHECK(c->nodes[n1].src_refs == 1 && c->nodes[n2].src_refs == 1 &&
                   c->nodes[n3].src_refs == 1);

    /* Nothing established: the longest pending one leads. */
    MOQ_TEST_CHECK(track_src_lead(c, t) == r3);
    /* An established source leads every pending one, however long. */
    r1->state = R_SRC_ESTABLISHED;
    MOQ_TEST_CHECK(track_src_lead(c, t) == r1);
    /* Among established sources, the longest leads. */
    r2->state = R_SRC_ESTABLISHED;
    MOQ_TEST_CHECK(track_src_lead(c, t) == r2);
    MOQ_TEST_CHECK(track_src_kind(c, t) == R_TRACK_SOURCE_PULL);

    /* A push names the exact track: it goes first and leads. */
    r_src_t *rp = &c->srcs[track_src_add(c, t, R_TRACK_SOURCE_PUSH,
                                         R_SRC_ESTABLISHED, sp,
                                         c->bindings[sp].gen, UINT32_MAX)];
    MOQ_TEST_CHECK_EQ_U64(list_depths(c, t, d, 8), 4);
    MOQ_TEST_CHECK(d[0] == UINT32_MAX && d[1] == 3 && d[2] == 2 && d[3] == 1);
    MOQ_TEST_CHECK(track_src_lead(c, t) == rp);
    MOQ_TEST_CHECK(track_src_kind(c, t) == R_TRACK_SOURCE_PUSH);

    /* A full pool refuses a record and leaves the list as it was. */
    MOQ_TEST_CHECK_EQ_U64(free_records(c), 0);
    MOQ_TEST_CHECK(track_src_add(c, t, R_TRACK_SOURCE_PULL, R_SRC_PENDING, s1,
                                 c->bindings[s1].gen, n1) == UINT32_MAX);
    MOQ_TEST_CHECK_EQ_U64(list_depths(c, t, d, 8), 4);
    MOQ_TEST_CHECK(c->nodes[n1].src_refs == 1);

    /* Released: no live source, every record kept as provenance. */
    track_src_release(c, t);
    MOQ_TEST_CHECK(track_src_lead(c, t) == NULL);
    MOQ_TEST_CHECK(track_src_kind(c, t) == R_TRACK_SOURCE_NONE);
    MOQ_TEST_CHECK(track_src_provenance(c, t) == rp);
    MOQ_TEST_CHECK(r1->state == R_SRC_RELEASED && r2->state == R_SRC_RELEASED &&
                   r3->state == R_SRC_RELEASED && rp->state == R_SRC_RELEASED);
    MOQ_TEST_CHECK_EQ_U64(list_depths(c, t, d, 8), 4);
    MOQ_TEST_CHECK(c->nodes[n1].src_refs == 1 && c->nodes[n3].src_refs == 1);

    /* The next source set replaces the provenance. */
    r_src_t *ro = track_src_open(c, t, R_TRACK_SOURCE_PULL, s2,
                                 c->bindings[s2].gen, n2);
    MOQ_TEST_CHECK_EQ_U64(list_depths(c, t, d, 8), 1);
    MOQ_TEST_CHECK(track_src_lead(c, t) == ro);
    MOQ_TEST_CHECK(ro->state == R_SRC_PENDING && ro->depth == 2 &&
                   ro->binding == s2 && ro->ann_node == n2 &&
                   ro->upstream_cookie == 0);
    MOQ_TEST_CHECK(c->nodes[n1].src_refs == 0 && c->nodes[n2].src_refs == 1 &&
                   c->nodes[n3].src_refs == 0);
    MOQ_TEST_CHECK_EQ_U64(free_records(c), 3);
    /* A push opens established. */
    ro = track_src_open(c, t, R_TRACK_SOURCE_PUSH, sp, c->bindings[sp].gen,
                        UINT32_MAX);
    MOQ_TEST_CHECK(ro->state == R_SRC_ESTABLISHED);
    MOQ_TEST_CHECK(c->nodes[n2].src_refs == 0);

    /* Equal depths keep their opening order; the first established leads. */
    track_src_free_all(c, t);
    r_src_t *e1 = &c->srcs[track_src_add(c, t, R_TRACK_SOURCE_PULL,
                                         R_SRC_PENDING, s1,
                                         c->bindings[s1].gen, n2)];
    r_src_t *e2 = &c->srcs[track_src_add(c, t, R_TRACK_SOURCE_PULL,
                                         R_SRC_PENDING, s2,
                                         c->bindings[s2].gen, n2)];
    MOQ_TEST_CHECK(t->src_head == (uint32_t)(e1 - c->srcs) &&
                   e1->next == (uint32_t)(e2 - c->srcs));
    MOQ_TEST_CHECK(track_src_lead(c, t) == e1);
    e2->state = R_SRC_ESTABLISHED;
    MOQ_TEST_CHECK(track_src_lead(c, t) == e2);
    e1->state = R_SRC_ESTABLISHED;
    MOQ_TEST_CHECK(track_src_lead(c, t) == e1);
    MOQ_TEST_CHECK(c->nodes[n2].src_refs == 2);

    /* A freed track returns every record. */
    track_free_slot(c, tslot);
    MOQ_TEST_CHECK_EQ_U64(free_records(c), c->max_srcs);
    MOQ_TEST_CHECK_EQ_U64(used_records(c), 0);
    MOQ_TEST_CHECK(c->nodes[n2].src_refs == 0);

    moqr_core_destroy(c);
    MOQ_TEST_CHECK_EQ_INT((int)a.live, 0);
    MOQ_TEST_PASS("order_and_lead");
    return failures;
}


/* -- Trie compaction ---------------------------------------------------------- */

/* A reclaim that moves a node a record names rewrites the record, and a
 * freed node clears the identity of a released record that named it. */
static int
test_compaction_rewrites_records(void)
{
    int failures = 0;
    ca_t a;
    ca_init(&a);
    moqr_core_t *c = mkcore(&a, 4, 5);   /* root + four nodes */
    MOQ_TEST_CHECK(c != NULL);
    moqr_binding_t pb, qb, sb;
    MOQ_TEST_CHECK(moqr_core_binding_open(c, 1, &pb) == MOQR_OK);
    MOQ_TEST_CHECK(moqr_core_binding_open(c, 2, &qb) == MOQR_OK);
    MOQ_TEST_CHECK(moqr_core_binding_open(c, 3, &sb) == MOQR_OK);
    moq_bytes_t nsb[3];
    moqr_intent_t its[16];

    /* d/1 sources a pull track that goes WARM with content (its record
     * released, naming d/1's node); e/2 sources a live push track. */
    MOQ_TEST_CHECK(moqr_core_announce(c, pb, NS(nsb, "d", "1", NULL)) == MOQR_OK);
    MOQ_TEST_CHECK(moqr_core_announce(c, qb, NS(nsb, "e", "2", NULL)) == MOQR_OK);
    moqr_subscribe_req_t rq;
    moqr_subscribe_req_init(&rq);
    rq.ns = NS(nsb, "d", "1", NULL);
    rq.name = B("w");
    rq.cookie = 5;
    moqr_sub_t sub;
    MOQ_TEST_CHECK(moqr_core_subscribe(c, sb, &rq, &sub) == MOQR_OK);
    MOQ_TEST_CHECK_EQ_SIZE(moqr_core_poll_intents(c, its, 16), 1);
    MOQ_TEST_CHECK(its[0].kind == MOQR_INTENT_UPSTREAM_SUBSCRIBE);
    moqr_track_t td = its[0].track;
    MOQ_TEST_CHECK(moqr_core_upstream_ok(c, td, its[0].track_gen, 77, false,
                                         0, 0) == MOQR_OK);
    MOQ_TEST_CHECK(ing(c, &a, td, 0, 0) == MOQR_OK);
    MOQ_TEST_CHECK(moqr_core_upstream_lost(c, td, its[0].track_gen) == MOQR_OK);
    MOQ_TEST_CHECK(moqr_core_unsubscribe(c, sub, 2) == MOQR_OK);
    moqr_track_t te;
    MOQ_TEST_CHECK(moqr_core_publish_open(c, qb, NS(nsb, "e", "2", NULL),
                                          B("v"), 8, &te) == MOQR_OK);
    (void)moqr_core_poll_intents(c, its, 16);

    uint32_t dslot = 0, eslot = 0;
    r_track_t *dt = track_resolve(c, td, &dslot);
    r_track_t *et = track_resolve(c, te, &eslot);
    MOQ_TEST_CHECK(dt != NULL && dt->state == R_TRACK_WARM && et != NULL);
    r_src_t *dr = track_src_provenance(c, dt);
    r_src_t *er = track_src_lead(c, et);
    MOQ_TEST_CHECK(dr != NULL && er != NULL);
    uint32_t d_node = trie_walk(c, NS(nsb, "d", "1", NULL));
    uint32_t e_node = trie_walk(c, NS(nsb, "e", "2", NULL));
    MOQ_TEST_CHECK(dr->ann_node == d_node && er->ann_node == e_node);

    /* Withdraw d/1 and announce f/3: the reclaim frees d/1's two nodes and
     * moves e/2's two into their slots. */
    MOQ_TEST_CHECK(moqr_core_unannounce(c, pb, NS(nsb, "d", "1", NULL)) ==
                   MOQR_OK);
    (void)moqr_core_poll_intents(c, its, 16);
    MOQ_TEST_CHECK(moqr_core_announce(c, pb, NS(nsb, "f", "3", NULL)) == MOQR_OK);
    moqr_core_stats_t st;
    moqr_core_get_stats(c, &st);
    MOQ_TEST_CHECK_EQ_U64(st.ns_nodes_reclaimed, 2);
    uint32_t e_moved = trie_walk(c, NS(nsb, "e", "2", NULL));
    MOQ_TEST_CHECK(e_moved != UINT32_MAX && e_moved != e_node);
    MOQ_TEST_CHECK_EQ_U64(er->ann_node, e_moved);
    MOQ_TEST_CHECK_EQ_U64(c->nodes[e_moved].src_refs, 1);
    MOQ_TEST_CHECK_EQ_U64(dr->ann_node, UINT32_MAX);
    MOQ_TEST_CHECK(dr->state == R_SRC_RELEASED);

    moqr_core_destroy(c);
    MOQ_TEST_CHECK_EQ_INT((int)a.live, 0);
    MOQ_TEST_PASS("compaction_rewrites_records");
    return failures;
}


/* -- The public lifecycle holds one record per track -------------------------- */

static int
test_lifecycle_one_record(void)
{
    int failures = 0;
    ca_t a;
    ca_init(&a);
    moqr_core_t *c = mkcore(&a, 4, 16);
    MOQ_TEST_CHECK(c != NULL);
    moqr_binding_t pb, sb;
    MOQ_TEST_CHECK(moqr_core_binding_open(c, 10, &pb) == MOQR_OK);
    MOQ_TEST_CHECK(moqr_core_binding_open(c, 20, &sb) == MOQR_OK);
    moq_bytes_t nsb[3];
    moqr_intent_t its[16];
    MOQ_TEST_CHECK(moqr_core_announce(c, pb, NS(nsb, "live", NULL, NULL)) ==
                   MOQR_OK);
    uint32_t node = trie_walk(c, NS(nsb, "live", NULL, NULL));

    moqr_subscribe_req_t rq;
    moqr_subscribe_req_init(&rq);
    rq.ns = NS(nsb, "live", NULL, NULL);
    rq.name = B("cam");
    rq.cookie = 1;
    moqr_sub_t sub;
    MOQ_TEST_CHECK(moqr_core_subscribe(c, sb, &rq, &sub) == MOQR_OK);
    MOQ_TEST_CHECK_EQ_SIZE(moqr_core_poll_intents(c, its, 16), 1);
    moqr_track_t th = its[0].track;
    uint64_t gen = its[0].track_gen;
    uint32_t tslot = 0;
    r_track_t *t = track_resolve(c, th, &tslot);
    MOQ_TEST_CHECK(t != NULL);
    MOQ_TEST_CHECK_EQ_U64(used_records(c), 1);
    r_src_t *r = track_src_lead(c, t);
    MOQ_TEST_CHECK(r != NULL && r->state == R_SRC_PENDING &&
                   r->kind == R_TRACK_SOURCE_PULL && r->ann_node == node &&
                   r->binding == moq_handle_slot(pb._opaque));

    /* The answer establishes the record and stores its handle... */
    MOQ_TEST_CHECK(moqr_core_upstream_ok(c, th, gen, 0x5eed, false, 0, 0) ==
                   MOQR_OK);
    MOQ_TEST_CHECK(r->state == R_SRC_ESTABLISHED);
    MOQ_TEST_CHECK_EQ_HEX(r->upstream_cookie, 0x5eed);
    (void)moqr_core_poll_intents(c, its, 16);
    MOQ_TEST_CHECK(ing(c, &a, th, 0, 0) == MOQR_OK);

    /* ...which the linger's unsubscribe carries; the record stays, released. */
    MOQ_TEST_CHECK(moqr_core_unsubscribe(c, sub, 100) == MOQR_OK);
    MOQ_TEST_CHECK(moqr_core_tick(c, 100 + 1000) == MOQR_OK);
    size_t n = moqr_core_poll_intents(c, its, 16);
    MOQ_TEST_CHECK_EQ_SIZE(n, 1);
    MOQ_TEST_CHECK(its[0].kind == MOQR_INTENT_UPSTREAM_UNSUBSCRIBE);
    MOQ_TEST_CHECK_EQ_HEX(its[0].cookie, 0x5eed);
    MOQ_TEST_CHECK_EQ_U64(its[0].binding_cookie, 10);
    MOQ_TEST_CHECK(t->state == R_TRACK_WARM);
    MOQ_TEST_CHECK(track_src_lead(c, t) == NULL);
    MOQ_TEST_CHECK(track_src_provenance(c, t) == r && r->state == R_SRC_RELEASED);
    MOQ_TEST_CHECK_EQ_U64(used_records(c), 1);

    /* A rejoin replaces it: still one record, pending, no answer handle. */
    rq.cookie = 2;
    MOQ_TEST_CHECK(moqr_core_subscribe(c, sb, &rq, &sub) == MOQR_OK);
    (void)moqr_core_poll_intents(c, its, 16);
    MOQ_TEST_CHECK(t->state == R_TRACK_PENDING);
    MOQ_TEST_CHECK_EQ_U64(used_records(c), 1);
    r = track_src_lead(c, t);
    MOQ_TEST_CHECK(r != NULL && r->state == R_SRC_PENDING &&
                   r->upstream_cookie == 0);

    moqr_core_destroy(c);
    MOQ_TEST_CHECK_EQ_INT((int)a.live, 0);
    MOQ_TEST_PASS("lifecycle_one_record");
    return failures;
}


/* -- A push without its own longest announce has no announce identity ------- */

/* In cluster mode as outside it: a PUBLISH that reacquires a WARM track while
 * another binding holds the longest announce for its namespace takes no
 * announce identity, so a force-withdraw of the publisher's shorter announce
 * does not purge it -- even though the track's previous source came from that
 * announce. */
static int
test_cluster_push_identity(void)
{
    int failures = 0;
    ca_t a;
    ca_init(&a);
    moqr_core_relay_cfg_t cfg;
    moqr_core_relay_cfg_init_sized(&cfg, sizeof(cfg), &a.vt);
    cfg.max_tracks = 4;
    cfg.max_ns_nodes = 8;
    cfg.log_budget.max_groups = 4;
    cfg.log_budget.max_bytes = 1 << 20;
    moqr_cluster_cfg_t cl;
    moqr_cluster_cfg_init(&cl);
    cl.enabled = true;
    cl.local_hop_id = 50;
    cl.max_routes = 4;
    cl.max_hops = 4;
    moqr_core_t *c = NULL;
    MOQ_TEST_CHECK(moqr_core_create_cluster(&cfg, &cl, &c) == MOQ_OK);
    MOQ_TEST_CHECK(c != NULL);
    moqr_binding_t pb, qb;
    MOQ_TEST_CHECK(moqr_core_binding_open(c, 1, &pb) == MOQR_OK);
    MOQ_TEST_CHECK(moqr_core_binding_open(c, 2, &qb) == MOQR_OK);
    moq_bytes_t nsb[3];
    moqr_intent_t its[16];

    /* P announces (demo) and pushes (demo, deep)/v: sourced by (demo). */
    MOQ_TEST_CHECK(moqr_core_announce(c, pb, NS(nsb, "demo", NULL, NULL)) ==
                   MOQR_OK);
    moqr_track_t t1;
    MOQ_TEST_CHECK(moqr_core_publish_open(c, pb, NS(nsb, "demo", "deep", NULL),
                                          B("v"), 7, &t1) == MOQR_OK);
    (void)moqr_core_poll_intents(c, its, 16);
    MOQ_TEST_CHECK(ing(c, &a, t1, 0, 0) == MOQR_OK);
    uint32_t slot = 0;
    r_track_t *t = track_resolve(c, t1, &slot);
    MOQ_TEST_CHECK(t != NULL && track_src_lead(c, t) != NULL &&
                   track_src_lead(c, t)->ann_node ==
                       trie_walk(c, NS(nsb, "demo", NULL, NULL)));

    /* Q takes the longest announce; P's push finishes (WARM, retained). */
    MOQ_TEST_CHECK(moqr_core_announce(c, qb, NS(nsb, "demo", "deep", NULL)) ==
                   MOQR_OK);
    uint64_t gen = 0;
    MOQ_TEST_CHECK(moqr_core_track_current_generation(c, t1, &gen) == MOQR_OK);
    moqr_pd_desc_t done;
    MOQ_TEST_CHECK(moqr_pd_desc_local(MOQR_PD_TRACK_ENDED, &done) == MOQR_OK);
    MOQ_TEST_CHECK(moqr_core_source_finish(c, t1, gen, done, 1) == MOQR_OK);
    (void)moqr_core_poll_intents(c, its, 16);

    /* P pushes the track again: no route of its own at the longest node. */
    moqr_track_t t2;
    MOQ_TEST_CHECK(moqr_core_publish_open(c, pb, NS(nsb, "demo", "deep", NULL),
                                          B("v"), 8, &t2) == MOQR_OK);
    (void)moqr_core_poll_intents(c, its, 16);
    t = track_resolve(c, t2, &slot);
    MOQ_TEST_CHECK(t != NULL && track_src_lead(c, t) != NULL &&
                   track_src_lead(c, t)->ann_node == UINT32_MAX);

    /* Withdrawing P's (demo) announce leaves the push alone. */
    MOQ_TEST_CHECK(moqr_core_force_withdraw(c, NS(nsb, "demo", NULL, NULL),
                                            0x10, 2) == MOQR_OK);
    (void)moqr_core_poll_intents(c, its, 16);
    MOQ_TEST_CHECK(ing(c, &a, t2, 1, 0) == MOQR_OK);

    moqr_core_destroy(c);
    MOQ_TEST_CHECK_EQ_INT((int)a.live, 0);
    MOQ_TEST_PASS("cluster_push_identity");
    return failures;
}


/* -- Per-source lifecycle -------------------------------------------------- */

/* A track with two pull sources -- the SUBSCRIBE goes to both matching
 * publishers, p2's (a, b) first (the longest), then p1's (a) -- each with
 * its own generation, and one parked subscriber. */
typedef struct two {
    ca_t a;
    moqr_core_t *c;
    moqr_binding_t p1, p2, sb;
    moqr_track_t th;
    r_track_t *t;
    moqr_sub_t sub;
    uint32_t sslot;
    uint64_t gl;   /* p2 (a, b), the longest */
    uint64_t gs;   /* p1 (a), the shorter    */
} two_t;

static int
two_open(two_t *w)
{
    int failures = 0;
    memset(w, 0, sizeof(*w));
    ca_init(&w->a);
    w->c = mkcore(&w->a, 4, 16);
    MOQ_TEST_CHECK(w->c != NULL);
    moqr_core_t *c = w->c;
    moq_bytes_t nsb[3];
    moqr_intent_t its[16];
    MOQ_TEST_CHECK(moqr_core_binding_open(c, 1, &w->p1) == MOQR_OK);
    MOQ_TEST_CHECK(moqr_core_binding_open(c, 2, &w->p2) == MOQR_OK);
    MOQ_TEST_CHECK(moqr_core_binding_open(c, 9, &w->sb) == MOQR_OK);
    MOQ_TEST_CHECK(moqr_core_announce(c, w->p1, NS(nsb, "a", NULL, NULL)) ==
                   MOQR_OK);
    MOQ_TEST_CHECK(moqr_core_announce(c, w->p2, NS(nsb, "a", "b", NULL)) ==
                   MOQR_OK);
    moqr_subscribe_req_t rq;
    moqr_subscribe_req_init(&rq);
    rq.ns = NS(nsb, "a", "b", NULL);
    rq.name = B("x");
    rq.cookie = 21;
    MOQ_TEST_CHECK(moqr_core_subscribe(c, w->sb, &rq, &w->sub) == MOQR_OK);
    memset(its, 0, sizeof(its));
    MOQ_TEST_CHECK_EQ_SIZE(moqr_core_poll_intents(c, its, 16), 2);
    MOQ_TEST_CHECK(its[0].kind == MOQR_INTENT_UPSTREAM_SUBSCRIBE &&
                   its[0].binding_cookie == 2);
    MOQ_TEST_CHECK(its[1].kind == MOQR_INTENT_UPSTREAM_SUBSCRIBE &&
                   its[1].binding_cookie == 1 &&
                   moqr_track_eq(its[1].track, its[0].track));
    w->th = its[0].track;
    w->gl = its[0].track_gen;
    w->gs = its[1].track_gen;
    uint32_t tslot = 0;
    w->t = track_resolve(c, w->th, &tslot);
    MOQ_TEST_CHECK(w->t != NULL);
    w->sslot = moq_handle_slot(w->sub._opaque);
    return failures;
}

static int
two_close(two_t *w)
{
    int failures = 0;
    moqr_core_destroy(w->c);
    MOQ_TEST_CHECK_EQ_INT((int)w->a.live, 0);
    return failures;
}

static void
drain_all(moqr_core_t *c)
{
    moqr_intent_t its[16];
    while (moqr_core_poll_intents(c, its, 16) != 0) {
    }
}

/* The count of `kind` in what the core queued, each one's cookie (binding
 * cookie for an unsubscribe) appended to `seen`. */
static size_t
drain_kind(moqr_core_t *c, uint32_t kind, uint64_t *seen, size_t cap,
           size_t *total)
{
    moqr_intent_t its[32];
    size_t n = moqr_core_poll_intents(c, its, 32), k = 0;
    for (size_t i = 0; i < n; i++) {
        if (its[i].kind != kind) continue;
        if (seen != NULL && k < cap) {
            seen[k] = kind == MOQR_INTENT_UPSTREAM_UNSUBSCRIBE
                ? its[i].binding_cookie * 1000u + its[i].track_gen
                : its[i].cookie;
        }
        k++;
    }
    if (total != NULL) *total = n;
    return k;
}

static int
test_generation_per_source(void)
{
    int failures = 0;
    two_t w;
    failures += two_open(&w);
    /* Each source takes the next generation; the newest is the track's. */
    MOQ_TEST_CHECK_EQ_U64(w.gs, w.gl + 1);
    uint64_t cur = 0;
    MOQ_TEST_CHECK(moqr_core_track_current_generation(w.c, w.th, &cur) == MOQR_OK);
    MOQ_TEST_CHECK_EQ_U64(cur, w.gs);
    MOQ_TEST_CHECK(moqr_core_internal_source_live(w.c, w.th, w.gl));
    MOQ_TEST_CHECK(moqr_core_internal_source_live(w.c, w.th, w.gs));
    MOQ_TEST_CHECK(!moqr_core_internal_source_live(w.c, w.th, w.gs + 1));
    /* A generation that names no live source is stale; an answered or an
     * unanswered source is in the wrong state for the other kind of call. */
    MOQ_TEST_CHECK(moqr_core_upstream_ok(w.c, w.th, w.gs + 1, 1, false, 0, 0) ==
                   MOQR_ERR_STALE_HANDLE);
    MOQ_TEST_CHECK(moqr_core_upstream_lost(w.c, w.th, w.gs) ==
                   MOQR_ERR_WRONG_STATE);
    MOQ_TEST_CHECK(moqr_core_internal_source_malformed(
        w.c, w.th, w.gs, pd_local(MOQR_PD_MALFORMED_TRACK), 1) ==
                   MOQR_ERR_WRONG_STATE);
    MOQ_TEST_CHECK(moqr_core_upstream_ok(w.c, w.th, w.gs, 1, false, 0, 0) ==
                   MOQR_OK);
    MOQ_TEST_CHECK(moqr_core_upstream_error(w.c, w.th, w.gs, 0x10, 1) ==
                   MOQR_ERR_WRONG_STATE);
    MOQ_TEST_CHECK(moqr_core_upstream_ok(w.c, w.th, w.gs, 1, false, 0, 0) ==
                   MOQR_ERR_WRONG_STATE);
    failures += two_close(&w);
    MOQ_TEST_PASS("generation_per_source");
    return failures;
}

/* A refusal ends only its own source while another may still answer; the
 * parked subscriber is refused only when the last one refuses. */
static int
test_refusal_per_source(void)
{
    int failures = 0;
    for (int order = 0; order < 2; order++) {
        two_t w;
        failures += two_open(&w);
        uint64_t first = order == 0 ? w.gs : w.gl;
        uint64_t second = order == 0 ? w.gl : w.gs;
        MOQ_TEST_CHECK(moqr_core_upstream_error(w.c, w.th, first, 0x10, 1) ==
                       MOQR_OK);
        size_t total = 0;
        MOQ_TEST_CHECK_EQ_SIZE(drain_kind(w.c, MOQR_INTENT_REJECT_SUB, NULL, 0,
                                          &total), 0);
        MOQ_TEST_CHECK_EQ_SIZE(total, 0);
        MOQ_TEST_CHECK(w.t->state == R_TRACK_PENDING);
        MOQ_TEST_CHECK(!moqr_core_internal_source_live(w.c, w.th, first));
        MOQ_TEST_CHECK(moqr_core_upstream_error(w.c, w.th, first, 0x10, 1) ==
                       MOQR_ERR_STALE_HANDLE);
        if (order == 0) {
            /* The other source's OK accepts the subscriber. */
            MOQ_TEST_CHECK(moqr_core_upstream_ok(w.c, w.th, second, 5, false,
                                                 0, 0) == MOQR_OK);
            uint64_t seen[4] = { 0 };
            MOQ_TEST_CHECK_EQ_SIZE(drain_kind(w.c, MOQR_INTENT_ACCEPT_SUB,
                                              seen, 4, NULL), 1);
            MOQ_TEST_CHECK_EQ_U64(seen[0], 21);
        } else {
            /* The last refusal rejects it -- with the code of the most
             * specific publisher, (a, b), which refused first. */
            MOQ_TEST_CHECK(moqr_core_upstream_error(w.c, w.th, second, 0x11,
                                                    1) == MOQR_OK);
            moqr_intent_t its[8];
            memset(its, 0, sizeof(its));
            MOQ_TEST_CHECK_EQ_SIZE(moqr_core_poll_intents(w.c, its, 8), 1);
            MOQ_TEST_CHECK(its[0].kind == MOQR_INTENT_REJECT_SUB &&
                           its[0].cookie == 21 && its[0].error_code == 0x10);
        }
        failures += two_close(&w);
    }
    MOQ_TEST_PASS("refusal_per_source");
    return failures;
}

/* The first OK answers the parked subscriber; a later OK answers nothing
 * again, and the longest established source leads. */
static int
test_first_ok_answers_once(void)
{
    int failures = 0;
    two_t w;
    failures += two_open(&w);
    MOQ_TEST_CHECK(moqr_core_upstream_ok(w.c, w.th, w.gs, 7, true, 3, 0) ==
                   MOQR_OK);
    MOQ_TEST_CHECK_EQ_SIZE(drain_kind(w.c, MOQR_INTENT_ACCEPT_SUB, NULL, 0,
                                      NULL), 1);
    MOQ_TEST_CHECK(w.t->state == R_TRACK_ACTIVE);
    MOQ_TEST_CHECK(track_src_lead(w.c, w.t)->source_gen == w.gs);
    MOQ_TEST_CHECK(moqr_core_upstream_ok(w.c, w.th, w.gl, 8, true, 4, 0) ==
                   MOQR_OK);
    size_t total = 0;
    MOQ_TEST_CHECK_EQ_SIZE(drain_kind(w.c, MOQR_INTENT_ACCEPT_SUB, NULL, 0,
                                      &total), 0);
    MOQ_TEST_CHECK_EQ_SIZE(total, 0);
    MOQ_TEST_CHECK(track_src_lead(w.c, w.t)->source_gen == w.gl);
    MOQ_TEST_CHECK(w.t->has_largest && w.t->largest_group == 4);
    failures += two_close(&w);
    MOQ_TEST_PASS("first_ok_answers_once");
    return failures;
}

/* An end of one established source leaves the subscriber to the other;
 * the last established source's end reaches it. */
static int
test_ends_per_source(void)
{
    int failures = 0;
    for (int how = 0; how < 3; how++) {   /* finish, done, lost */
        two_t w;
        failures += two_open(&w);
        MOQ_TEST_CHECK(moqr_core_upstream_ok(w.c, w.th, w.gl, 7, false, 0, 0) ==
                       MOQR_OK);
        MOQ_TEST_CHECK(moqr_core_upstream_ok(w.c, w.th, w.gs, 8, false, 0, 0) ==
                       MOQR_OK);
        drain_all(w.c);
        MOQ_TEST_CHECK(ing(w.c, &w.a, w.th, 0, 0) == MOQR_OK);
        moqr_pd_desc_t pd = pd_local(MOQR_PD_TRACK_ENDED);
        moqr_result_t rc = how == 0 ? moqr_core_source_finish(w.c, w.th, w.gl, pd, 2)
                         : how == 1 ? moqr_core_source_done(w.c, w.th, w.gl, pd, 2)
                                    : moqr_core_upstream_lost(w.c, w.th, w.gl);
        MOQ_TEST_CHECK(rc == MOQR_OK);
        size_t total = 0;
        (void)drain_kind(w.c, MOQR_INTENT_SUB_DONE, NULL, 0, &total);
        MOQ_TEST_CHECK_EQ_SIZE(total, 0);
        MOQ_TEST_CHECK(w.t->state == R_TRACK_ACTIVE);
        MOQ_TEST_CHECK((w.c->subs[w.sslot].gen & 1u) != 0 &&
                       !w.c->subs[w.sslot].src_done);
        MOQ_TEST_CHECK(!moqr_core_internal_source_live(w.c, w.th, w.gl));
        MOQ_TEST_CHECK(moqr_core_internal_source_live(w.c, w.th, w.gs));
        MOQ_TEST_CHECK(ing(w.c, &w.a, w.th, 0, 1) == MOQR_OK);
        /* The last one. */
        rc = how == 0 ? moqr_core_source_finish(w.c, w.th, w.gs, pd, 3)
           : how == 1 ? moqr_core_source_done(w.c, w.th, w.gs, pd, 3)
                      : moqr_core_upstream_lost(w.c, w.th, w.gs);
        MOQ_TEST_CHECK(rc == MOQR_OK);
        size_t done = drain_kind(w.c, MOQR_INTENT_SUB_DONE, NULL, 0, NULL);
        MOQ_TEST_CHECK(w.t->state == R_TRACK_WARM);
        MOQ_TEST_CHECK(track_src_lead(w.c, w.t) == NULL);
        /* A released source's generation answers nothing any more. */
        MOQ_TEST_CHECK(!moqr_core_internal_source_live(w.c, w.th, w.gs));
        MOQ_TEST_CHECK(moqr_core_upstream_lost(w.c, w.th, w.gs) ==
                       MOQR_ERR_STALE_HANDLE);
        if (how == 0) {
            MOQ_TEST_CHECK_EQ_SIZE(done, 0);   /* delivered first, then ended */
            MOQ_TEST_CHECK(w.c->subs[w.sslot].src_done);
        } else if (how == 1) {
            MOQ_TEST_CHECK_EQ_SIZE(done, 1);
        } else {
            MOQ_TEST_CHECK_EQ_SIZE(done, 0);   /* a loss ends no subscriber */
        }
        failures += two_close(&w);
    }
    MOQ_TEST_PASS("ends_per_source");
    return failures;
}

/* The last established source's terminal reaches the subscriber even while
 * another source is still unanswered; that source keeps the track PENDING,
 * and its OK makes it ACTIVE again. A loss instead keeps the subscriber. */
static int
test_last_established_with_pending(void)
{
    int failures = 0;
    for (int loss = 0; loss < 2; loss++) {
        two_t w;
        failures += two_open(&w);
        MOQ_TEST_CHECK(moqr_core_upstream_ok(w.c, w.th, w.gl, 7, false, 0, 0) ==
                       MOQR_OK);
        drain_all(w.c);
        moqr_result_t rc = loss
            ? moqr_core_upstream_lost(w.c, w.th, w.gl)
            : moqr_core_source_done(w.c, w.th, w.gl,
                                    pd_local(MOQR_PD_TRACK_ENDED), 2);
        MOQ_TEST_CHECK(rc == MOQR_OK);
        MOQ_TEST_CHECK_EQ_SIZE(drain_kind(w.c, MOQR_INTENT_SUB_DONE, NULL, 0,
                                          NULL), loss ? 0u : 1u);
        MOQ_TEST_CHECK(w.t->state == R_TRACK_PENDING);
        MOQ_TEST_CHECK(moqr_core_internal_source_live(w.c, w.th, w.gs));
        MOQ_TEST_CHECK(((w.c->subs[w.sslot].gen & 1u) != 0) == (loss != 0));
        MOQ_TEST_CHECK(moqr_core_upstream_ok(w.c, w.th, w.gs, 8, false, 0, 0) ==
                       MOQR_OK);
        MOQ_TEST_CHECK(w.t->state == R_TRACK_ACTIVE);
        size_t total = 0;
        MOQ_TEST_CHECK_EQ_SIZE(drain_kind(w.c, MOQR_INTENT_ACCEPT_SUB, NULL, 0,
                                          &total), 0);   /* nobody parked */
        failures += two_close(&w);
    }
    MOQ_TEST_PASS("last_established_with_pending");
    return failures;
}

/* Releasing a track releases every live source: one unsubscribe each, from
 * a cancel with nobody subscribed and from the linger. */
static int
test_release_unsubscribes_all(void)
{
    int failures = 0;
    for (int linger = 0; linger < 2; linger++) {
        two_t w;
        failures += two_open(&w);
        if (linger) {
            MOQ_TEST_CHECK(moqr_core_upstream_ok(w.c, w.th, w.gl, 70, false, 0,
                                                 0) == MOQR_OK);
            MOQ_TEST_CHECK(moqr_core_upstream_ok(w.c, w.th, w.gs, 80, false, 0,
                                                 0) == MOQR_OK);
            drain_all(w.c);
            MOQ_TEST_CHECK(ing(w.c, &w.a, w.th, 0, 0) == MOQR_OK);   /* kept WARM */
            MOQ_TEST_CHECK(moqr_core_unsubscribe(w.c, w.sub, 10) == MOQR_OK);
            MOQ_TEST_CHECK(moqr_core_tick(w.c, 10 + 1000) == MOQR_OK);
        } else {
            MOQ_TEST_CHECK(moqr_core_unsubscribe(w.c, w.sub, 10) == MOQR_OK);
            MOQ_TEST_CHECK(moqr_core_upstream_cancel(w.c, w.th, w.gs, 10) ==
                           MOQR_OK);
        }
        uint64_t seen[4] = { 0 };
        MOQ_TEST_CHECK_EQ_SIZE(drain_kind(w.c, MOQR_INTENT_UPSTREAM_UNSUBSCRIBE,
                                          seen, 4, NULL), 2);
        /* Binding cookie and generation of each: p2's (a, b), then p1's (a). */
        MOQ_TEST_CHECK_EQ_U64(seen[0], 2u * 1000u + w.gl);
        MOQ_TEST_CHECK_EQ_U64(seen[1], 1u * 1000u + w.gs);
        if (linger) {
            /* WARM with its retained object, both sources released. */
            MOQ_TEST_CHECK(w.t->state == R_TRACK_WARM);
            MOQ_TEST_CHECK(track_src_lead(w.c, w.t) == NULL);
            MOQ_TEST_CHECK(!moqr_core_internal_source_live(w.c, w.th, w.gl));
            MOQ_TEST_CHECK(!moqr_core_internal_source_live(w.c, w.th, w.gs));
        } else {
            /* Nothing retained, nobody subscribed: the track is freed. */
            MOQ_TEST_CHECK(ing(w.c, &w.a, w.th, 0, 0) == MOQR_ERR_STALE_HANDLE);
        }
        failures += two_close(&w);
    }
    MOQ_TEST_PASS("release_unsubscribes_all");
    return failures;
}

/* A force-withdraw of the shorter source's announce purges the track and
 * releases both sources. */
static int
test_force_withdraw_all_sources(void)
{
    int failures = 0;
    two_t w;
    failures += two_open(&w);
    MOQ_TEST_CHECK(moqr_core_upstream_ok(w.c, w.th, w.gl, 70, false, 0, 0) ==
                   MOQR_OK);
    MOQ_TEST_CHECK(moqr_core_upstream_ok(w.c, w.th, w.gs, 80, false, 0, 0) ==
                   MOQR_OK);
    drain_all(w.c);
    moq_bytes_t nsb[3];
    MOQ_TEST_CHECK(moqr_core_force_withdraw(w.c, NS(nsb, "a", NULL, NULL), 0x10,
                                            5) == MOQR_OK);
    uint64_t seen[4] = { 0 };
    MOQ_TEST_CHECK_EQ_SIZE(drain_kind(w.c, MOQR_INTENT_UPSTREAM_UNSUBSCRIBE,
                                      seen, 4, NULL), 2);
    MOQ_TEST_CHECK_EQ_U64(seen[0], 2u * 1000u + w.gl);
    MOQ_TEST_CHECK_EQ_U64(seen[1], 1u * 1000u + w.gs);
    MOQ_TEST_CHECK(ing(w.c, &w.a, w.th, 0, 0) == MOQR_ERR_STALE_HANDLE);
    failures += two_close(&w);
    /* A source of the withdrawn announce that never answered fed the track
     * nothing: beside an established one, it alone ends. */
    failures += two_open(&w);
    MOQ_TEST_CHECK(moqr_core_upstream_ok(w.c, w.th, w.gl, 70, false, 0, 0) ==
                   MOQR_OK);
    drain_all(w.c);
    MOQ_TEST_CHECK(moqr_core_force_withdraw(w.c, NS(nsb, "a", NULL, NULL), 0x10,
                                            5) == MOQR_OK);
    memset(seen, 0, sizeof(seen));
    size_t total = 0;
    MOQ_TEST_CHECK_EQ_SIZE(drain_kind(w.c, MOQR_INTENT_UPSTREAM_UNSUBSCRIBE,
                                      seen, 4, &total), 1);
    MOQ_TEST_CHECK_EQ_U64(seen[0], 1u * 1000u + w.gs);
    MOQ_TEST_CHECK_EQ_SIZE(total, 1);   /* no terminal for the subscriber */
    MOQ_TEST_CHECK(!moqr_core_internal_source_live(w.c, w.th, w.gs));
    MOQ_TEST_CHECK(moqr_core_internal_source_live(w.c, w.th, w.gl));
    MOQ_TEST_CHECK(ing(w.c, &w.a, w.th, 0, 0) == MOQR_OK);
    failures += two_close(&w);
    MOQ_TEST_PASS("force_withdraw_all_sources");
    return failures;
}

/* A malformed track ends every subscriber and every source: the other
 * source by an unsubscribe. */
static int
test_malformed_ends_all(void)
{
    int failures = 0;
    two_t w;
    failures += two_open(&w);
    MOQ_TEST_CHECK(moqr_core_upstream_ok(w.c, w.th, w.gl, 70, false, 0, 0) ==
                   MOQR_OK);
    MOQ_TEST_CHECK(moqr_core_upstream_ok(w.c, w.th, w.gs, 80, false, 0, 0) ==
                   MOQR_OK);
    drain_all(w.c);
    MOQ_TEST_CHECK(ing(w.c, &w.a, w.th, 0, 0) == MOQR_OK);   /* kept WARM */
    MOQ_TEST_CHECK(moqr_core_internal_source_malformed(
        w.c, w.th, w.gl, pd_local(MOQR_PD_MALFORMED_TRACK), 2) == MOQR_OK);
    moqr_intent_t its[8];
    memset(its, 0, sizeof(its));
    size_t n = moqr_core_poll_intents(w.c, its, 8);
    MOQ_TEST_CHECK_EQ_SIZE(n, 2);
    MOQ_TEST_CHECK(its[0].kind == MOQR_INTENT_SUB_DONE && its[0].cookie == 21 &&
                   its[0].pd.tag == MOQR_CODE_LOCAL &&
                   its[0].pd.value == MOQR_PD_MALFORMED_TRACK);
    MOQ_TEST_CHECK(its[1].kind == MOQR_INTENT_UPSTREAM_UNSUBSCRIBE &&
                   its[1].binding_cookie == 1 && its[1].track_gen == w.gs &&
                   its[1].cookie == 80);
    MOQ_TEST_CHECK(!moqr_core_internal_source_live(w.c, w.th, w.gs));
    MOQ_TEST_CHECK(w.t->state == R_TRACK_WARM);
    MOQ_TEST_CHECK(track_src_lead(w.c, w.t) == NULL);
    failures += two_close(&w);
    MOQ_TEST_PASS("malformed_ends_all");
    return failures;
}

/* A closing binding takes only its own source: the other keeps the track
 * and its subscriber, with no terminal and no replacement SUBSCRIBE. */
static int
test_binding_close_per_source(void)
{
    int failures = 0;
    two_t w;
    failures += two_open(&w);
    MOQ_TEST_CHECK(moqr_core_upstream_ok(w.c, w.th, w.gl, 70, false, 0, 0) ==
                   MOQR_OK);
    MOQ_TEST_CHECK(moqr_core_upstream_ok(w.c, w.th, w.gs, 80, false, 0, 0) ==
                   MOQR_OK);
    drain_all(w.c);
    MOQ_TEST_CHECK(moqr_core_binding_close(w.c, w.p2, 2) == MOQR_OK);
    size_t total = 0;
    MOQ_TEST_CHECK_EQ_SIZE(drain_kind(w.c, MOQR_INTENT_SUB_DONE, NULL, 0,
                                      &total), 0);
    MOQ_TEST_CHECK_EQ_SIZE(total, 0);   /* nor an UPSTREAM_SUBSCRIBE */
    MOQ_TEST_CHECK(w.t->state == R_TRACK_ACTIVE);
    MOQ_TEST_CHECK(moqr_core_internal_source_live(w.c, w.th, w.gs));
    MOQ_TEST_CHECK((w.c->subs[w.sslot].gen & 1u) != 0);
    MOQ_TEST_CHECK(ing(w.c, &w.a, w.th, 0, 0) == MOQR_OK);
    failures += two_close(&w);
    MOQ_TEST_PASS("binding_close_per_source");
    return failures;
}


/* A closing binding takes every source it gives the track: with another
 * binding's source left the track goes on; with none, its subscriber ends
 * (no alternate announce to fail over to). */
static int
test_binding_close_takes_all_its_sources(void)
{
    int failures = 0;
    for (int other = 0; other < 2; other++) {
        two_t w;
        failures += two_open(&w);
        /* A second source from p2 itself, on its own (a) announce... */
        moq_bytes_t nsb[3];
        uint32_t s2 = moq_handle_slot(w.p2._opaque);
        MOQ_TEST_CHECK(moqr_core_announce(w.c, w.p2, NS(nsb, "a", "b", "c")) ==
                       MOQR_OK);
        uint32_t i2 = track_src_add(w.c, w.t, R_TRACK_SOURCE_PULL,
                                    R_SRC_PENDING, s2, w.c->bindings[s2].gen,
                                    trie_walk(w.c, NS(nsb, "a", "b", "c")));
        MOQ_TEST_CHECK(i2 != UINT32_MAX);
        uint64_t g3 = w.t->track_gen;
        MOQ_TEST_CHECK(moqr_core_upstream_ok(w.c, w.th, w.gl, 70, false, 0, 0) ==
                       MOQR_OK);
        MOQ_TEST_CHECK(moqr_core_upstream_ok(w.c, w.th, g3, 71, false, 0, 0) ==
                       MOQR_OK);
        if (other) {
            MOQ_TEST_CHECK(moqr_core_upstream_ok(w.c, w.th, w.gs, 80, false, 0,
                                                 0) == MOQR_OK);
        } else {
            MOQ_TEST_CHECK(moqr_core_upstream_error(w.c, w.th, w.gs, 0x10, 1) ==
                           MOQR_OK);
            /* ...and no other announce for a failover to take. */
            MOQ_TEST_CHECK(moqr_core_unannounce(w.c, w.p1,
                                                NS(nsb, "a", NULL, NULL)) ==
                           MOQR_OK);
        }
        drain_all(w.c);
        MOQ_TEST_CHECK(moqr_core_binding_close(w.c, w.p2, 2) == MOQR_OK);
        size_t done = drain_kind(w.c, MOQR_INTENT_SUB_DONE, NULL, 0, NULL);
        MOQ_TEST_CHECK(!moqr_core_internal_source_live(w.c, w.th, w.gl));
        MOQ_TEST_CHECK(!moqr_core_internal_source_live(w.c, w.th, g3));
        if (other) {
            MOQ_TEST_CHECK_EQ_SIZE(done, 0);
            MOQ_TEST_CHECK(w.t->state == R_TRACK_ACTIVE);
            MOQ_TEST_CHECK(track_src_live_count(w.c, w.t) == 1);
            MOQ_TEST_CHECK(moqr_core_internal_source_live(w.c, w.th, w.gs));
        } else {
            MOQ_TEST_CHECK_EQ_SIZE(done, 1);
            MOQ_TEST_CHECK((w.c->subs[w.sslot].gen & 1u) == 0);
        }
        failures += two_close(&w);
    }
    MOQ_TEST_PASS("binding_close_takes_all_its_sources");
    return failures;
}

/* A subscriber kept through a source loss is ended, not stranded, when the
 * source left refuses. */
static int
test_loss_then_refusal_ends_subscriber(void)
{
    int failures = 0;
    two_t w;
    failures += two_open(&w);
    MOQ_TEST_CHECK(moqr_core_upstream_ok(w.c, w.th, w.gl, 70, false, 0, 0) ==
                   MOQR_OK);
    drain_all(w.c);
    MOQ_TEST_CHECK(moqr_core_binding_close(w.c, w.p2, 2) == MOQR_OK);
    MOQ_TEST_CHECK(w.t->state == R_TRACK_PENDING);
    MOQ_TEST_CHECK((w.c->subs[w.sslot].gen & 1u) != 0);
    drain_all(w.c);
    MOQ_TEST_CHECK(moqr_core_upstream_error(w.c, w.th, w.gs, 0x10, 3) == MOQR_OK);
    moqr_intent_t its[8];
    memset(its, 0, sizeof(its));
    MOQ_TEST_CHECK_EQ_SIZE(moqr_core_poll_intents(w.c, its, 8), 1);
    MOQ_TEST_CHECK(its[0].kind == MOQR_INTENT_SUB_DONE && its[0].cookie == 21 &&
                   its[0].pd.tag == MOQR_CODE_LOCAL &&
                   its[0].pd.value == MOQR_PD_TRACK_ENDED);
    MOQ_TEST_CHECK((w.c->subs[w.sslot].gen & 1u) == 0);
    failures += two_close(&w);
    MOQ_TEST_PASS("loss_then_refusal_ends_subscriber");
    return failures;
}

/* A WARM rejoin parks its subscriber: no ACCEPT_SUB before an upstream is
 * Established, whatever the track retains. When that upstream refuses, the
 * subscriber has its refusal; when its binding closes with no announce left
 * to fail over to, DOES_NOT_EXIST. When the other matching publisher already
 * refused, the close asks it again and the subscriber waits for that answer.
 * The refused source's generation is stale afterwards. */
static int
test_warm_rejoin_unanswered(void)
{
    int failures = 0;
    for (int how = 0; how < 3; how++) {   /* refusal, close, close + alternate */
        ca_t a;
        ca_init(&a);
        moqr_core_t *c = mkcore(&a, 4, 16);
        MOQ_TEST_CHECK(c != NULL);
        moqr_binding_t pb, qb, sb;
        MOQ_TEST_CHECK(moqr_core_binding_open(c, 1, &pb) == MOQR_OK);
        MOQ_TEST_CHECK(moqr_core_binding_open(c, 2, &qb) == MOQR_OK);
        MOQ_TEST_CHECK(moqr_core_binding_open(c, 9, &sb) == MOQR_OK);
        moq_bytes_t nsb[3];
        moqr_intent_t its[8];
        MOQ_TEST_CHECK(moqr_core_announce(c, pb, NS(nsb, "w", "v", NULL)) ==
                       MOQR_OK);
        if (how == 2) {
            MOQ_TEST_CHECK(moqr_core_announce(c, qb, NS(nsb, "w", NULL, NULL)) ==
                           MOQR_OK);
        }
        moqr_subscribe_req_t rq;
        moqr_subscribe_req_init(&rq);
        rq.ns = NS(nsb, "w", "v", NULL);
        rq.name = B("t");
        rq.cookie = 31;
        moqr_sub_t sub;
        MOQ_TEST_CHECK(moqr_core_subscribe(c, sb, &rq, &sub) == MOQR_OK);
        /* With the alternate, the first SUBSCRIBE goes to both (longest
         * first), and so does the rejoin below. */
        MOQ_TEST_CHECK_EQ_SIZE(moqr_core_poll_intents(c, its, 8),
                               how == 2 ? 2u : 1u);
        moqr_track_t th = its[0].track;
        MOQ_TEST_CHECK(moqr_core_upstream_ok(c, th, its[0].track_gen, 5, false,
                                             0, 0) == MOQR_OK);
        MOQ_TEST_CHECK(ing(c, &a, th, 0, 0) == MOQR_OK);
        MOQ_TEST_CHECK(moqr_core_unsubscribe(c, sub, 10) == MOQR_OK);
        MOQ_TEST_CHECK(moqr_core_tick(c, 10 + 1000) == MOQR_OK);
        drain_all(c);
        /* The rejoin: parked, upstream re-sent -- to every matching
         * publisher, the alternate too -- and nothing answers it yet. */
        rq.cookie = 32;
        MOQ_TEST_CHECK(moqr_core_subscribe(c, sb, &rq, &sub) == MOQR_OK);
        memset(its, 0, sizeof(its));
        MOQ_TEST_CHECK_EQ_SIZE(moqr_core_poll_intents(c, its, 8),
                               how == 2 ? 2u : 1u);
        MOQ_TEST_CHECK(its[0].kind == MOQR_INTENT_UPSTREAM_SUBSCRIBE &&
                       its[0].binding_cookie == 1);
        moqr_sub_state_t st = MOQR_SUB_ACTIVE;
        MOQ_TEST_CHECK(moqr_core_sub_state(c, sub, &st) == MOQR_OK &&
                       st == MOQR_SUB_PARKED);
        uint64_t g = its[0].track_gen;
        if (how == 2) {
            /* The alternate refuses while p's source can still answer. */
            MOQ_TEST_CHECK(its[1].kind == MOQR_INTENT_UPSTREAM_SUBSCRIBE &&
                           its[1].binding_cookie == 2);
            MOQ_TEST_CHECK(moqr_core_upstream_error(c, th, its[1].track_gen,
                                                    0x21, 15) == MOQR_OK);
            MOQ_TEST_CHECK_EQ_SIZE(moqr_core_poll_intents(c, its, 8), 0);
        }
        if (how == 0) {
            MOQ_TEST_CHECK(moqr_core_upstream_error(c, th, g, 0x22, 20) ==
                           MOQR_OK);
        } else {
            MOQ_TEST_CHECK(moqr_core_binding_close(c, pb, 20) == MOQR_OK);
        }
        memset(its, 0, sizeof(its));
        MOQ_TEST_CHECK_EQ_SIZE(moqr_core_poll_intents(c, its, 8), 1);
        if (how == 2) {
            /* Still waiting, now for the publisher asked again, whose new
             * refusal is the answer. */
            MOQ_TEST_CHECK(its[0].kind == MOQR_INTENT_UPSTREAM_SUBSCRIBE &&
                           its[0].binding_cookie == 2);
            MOQ_TEST_CHECK(moqr_core_sub_state(c, sub, &st) == MOQR_OK &&
                           st == MOQR_SUB_PARKED);
            MOQ_TEST_CHECK(moqr_core_upstream_error(c, th, its[0].track_gen,
                                                    0x21, 21) == MOQR_OK);
            memset(its, 0, sizeof(its));
            MOQ_TEST_CHECK_EQ_SIZE(moqr_core_poll_intents(c, its, 8), 1);
        }
        static const uint64_t code[3] = { 0x22, 0x10, 0x21 };
        MOQ_TEST_CHECK(its[0].kind == MOQR_INTENT_REJECT_SUB &&
                       its[0].cookie == 32 && its[0].error_code == code[how]);
        if (how == 0) {
            MOQ_TEST_CHECK(moqr_core_upstream_ok(c, th, g, 6, false, 0, 0) ==
                           MOQR_ERR_STALE_HANDLE);
        }
        moqr_core_destroy(c);
        MOQ_TEST_CHECK_EQ_INT((int)a.live, 0);
    }
    MOQ_TEST_PASS("warm_rejoin_unanswered");
    return failures;
}


/* -- Several sources: what consumers name the track by ------------------------ */

/* The source set keeps the generation of the source that opened it: what a
 * track subscription was offered stays offered when another source joins. */
static int
test_offer_survives_a_second_source(void)
{
    int failures = 0;
    two_t w;
    failures += two_open(&w);
    MOQ_TEST_CHECK_EQ_U64(w.t->src_epoch, w.gl);
    moqr_binding_t tb;
    MOQ_TEST_CHECK(moqr_core_binding_open(w.c, 7, &tb) == MOQR_OK);
    moq_bytes_t nsb[3];
    moqr_tracks_req_t tr;
    moqr_tracks_req_init_sized(&tr, sizeof(tr));
    tr.prefix = NS(nsb, "a", NULL, NULL);
    tr.cookie = 41;
    MOQ_TEST_CHECK(moqr_core_tracks_subscribe(w.c, tb, &tr) == MOQR_OK);
    MOQ_TEST_CHECK(moqr_core_upstream_ok(w.c, w.th, w.gl, 70, false, 0, 0) ==
                   MOQR_OK);
    drain_all(w.c);
    moqr_discovery_t d;
    memset(&d, 0, sizeof(d));
    MOQ_TEST_CHECK(moqr_core_next_discovery(w.c, tb, &d, sizeof(d)) == MOQR_OK);
    MOQ_TEST_CHECK(moqr_track_eq(d.track, w.th) && d.track_gen == w.gl);
    MOQ_TEST_CHECK(moqr_core_discovery_done(w.c, tb, 41, d.track, d.track_gen,
                                            d.input_gen,
                                            MOQR_DISCOVERY_OFFERED) == MOQR_OK);
    /* The second source's answer, and a third source joining after the
     * offer, neither move the set's generation nor make the track an
     * unoffered match again. */
    MOQ_TEST_CHECK(moqr_core_upstream_ok(w.c, w.th, w.gs, 80, false, 0, 0) ==
                   MOQR_OK);
    MOQ_TEST_CHECK(moqr_core_next_discovery(w.c, tb, &d, sizeof(d)) == MOQR_DONE);
    uint32_t s2 = moq_handle_slot(w.p2._opaque);
    MOQ_TEST_CHECK(track_src_add(w.c, w.t, R_TRACK_SOURCE_PULL, R_SRC_PENDING,
                                 s2, w.c->bindings[s2].gen,
                                 trie_walk(w.c, NS(nsb, "a", "b", NULL))) !=
                   UINT32_MAX);
    uint64_t g3 = w.t->track_gen;
    MOQ_TEST_CHECK(moqr_core_upstream_ok(w.c, w.th, g3, 90, false, 0, 0) ==
                   MOQR_OK);
    MOQ_TEST_CHECK_EQ_U64(w.t->src_epoch, w.gl);
    MOQ_TEST_CHECK(moqr_core_next_discovery(w.c, tb, &d, sizeof(d)) == MOQR_DONE);
    MOQ_TEST_CHECK(moqr_core_upstream_lost(w.c, w.th, g3) == MOQR_OK);
    /* Nor does the opener leaving while the other stays. */
    MOQ_TEST_CHECK(moqr_core_upstream_lost(w.c, w.th, w.gl) == MOQR_OK);
    MOQ_TEST_CHECK_EQ_U64(w.t->src_epoch, w.gl);
    MOQ_TEST_CHECK(moqr_core_discovery_done(w.c, tb, 41, w.th, w.gl, d.input_gen,
                                            MOQR_DISCOVERY_OFFERED) == MOQR_OK);
    /* With no live source left, the set is gone. */
    MOQ_TEST_CHECK(moqr_core_upstream_lost(w.c, w.th, w.gs) == MOQR_OK);
    MOQ_TEST_CHECK(moqr_core_discovery_done(w.c, tb, 41, w.th, w.gl, d.input_gen,
                                            MOQR_DISCOVERY_OFFERED) ==
                   MOQR_ERR_STALE_HANDLE);
    failures += two_close(&w);
    MOQ_TEST_PASS("offer_survives_a_second_source");
    return failures;
}

/* A subscription names its track by the leading source's generation, and
 * the generation-guarded queries accept any live source's. */
static int
test_track_named_by_leading_source(void)
{
    int failures = 0;
    two_t w;
    failures += two_open(&w);
    moqr_track_t tr;
    uint64_t g = 0;
    MOQ_TEST_CHECK(moqr_core_sub_track(w.c, w.sub, &tr, &g) == MOQR_OK);
    MOQ_TEST_CHECK_EQ_U64(g, w.gl);   /* nothing answered: the longest */
    MOQ_TEST_CHECK(moqr_core_upstream_ok(w.c, w.th, w.gs, 80, false, 0, 0) ==
                   MOQR_OK);
    MOQ_TEST_CHECK(moqr_core_sub_track(w.c, w.sub, &tr, &g) == MOQR_OK);
    MOQ_TEST_CHECK_EQ_U64(g, w.gs);   /* the one established */
    MOQ_TEST_CHECK(moqr_core_upstream_ok(w.c, w.th, w.gl, 70, false, 0, 0) ==
                   MOQR_OK);
    MOQ_TEST_CHECK(moqr_core_sub_track(w.c, w.sub, &tr, &g) == MOQR_OK);
    MOQ_TEST_CHECK_EQ_U64(g, w.gl);   /* the longest established */
    moq_bytes_t parts[4];
    moqr_ns_t ns = { NULL, 0 };
    moq_bytes_t name = { NULL, 0 };
    bool has = false;
    uint64_t lg = 0, lo = 0;
    for (int i = 0; i < 2; i++) {
        uint64_t gen = i == 0 ? w.gl : w.gs;
        MOQ_TEST_CHECK(moqr_core_track_key(w.c, w.th, gen, parts, 4, &ns,
                                           &name) == MOQR_OK);
        MOQ_TEST_CHECK(moqr_core_track_largest(w.c, w.th, gen, &has, &lg,
                                               &lo) == MOQR_OK);
    }
    MOQ_TEST_CHECK(ns.count == 2 && name.len == 1);
    MOQ_TEST_CHECK(moqr_core_track_key(w.c, w.th, w.gs + 1, parts, 4, &ns,
                                       &name) == MOQR_ERR_STALE_HANDLE);
    /* A dropped source's generation no longer guards the track, the
     * newest one (gs) included. */
    MOQ_TEST_CHECK(moqr_core_upstream_lost(w.c, w.th, w.gl) == MOQR_OK);
    MOQ_TEST_CHECK(moqr_core_track_largest(w.c, w.th, w.gl, &has, &lg, &lo) ==
                   MOQR_ERR_STALE_HANDLE);
    MOQ_TEST_CHECK(moqr_core_sub_track(w.c, w.sub, &tr, &g) == MOQR_OK);
    MOQ_TEST_CHECK_EQ_U64(g, w.gs);
    failures += two_close(&w);
    /* Again with the newest source dropped while the older one stays. */
    failures += two_open(&w);
    MOQ_TEST_CHECK(moqr_core_upstream_ok(w.c, w.th, w.gl, 70, false, 0, 0) ==
                   MOQR_OK);
    MOQ_TEST_CHECK(moqr_core_upstream_ok(w.c, w.th, w.gs, 80, false, 0, 0) ==
                   MOQR_OK);
    MOQ_TEST_CHECK(moqr_core_upstream_lost(w.c, w.th, w.gs) == MOQR_OK);
    MOQ_TEST_CHECK_EQ_U64(w.t->track_gen, w.gs);   /* still the newest issued */
    MOQ_TEST_CHECK(moqr_core_track_largest(w.c, w.th, w.gs, &has, &lg, &lo) ==
                   MOQR_ERR_STALE_HANDLE);
    MOQ_TEST_CHECK(moqr_core_track_key(w.c, w.th, w.gl, parts, 4, &ns,
                                       &name) == MOQR_OK);
    failures += two_close(&w);
    MOQ_TEST_PASS("track_named_by_leading_source");
    return failures;
}

/* A retrieval is admitted for the leading source, whose upstream answers
 * it, and stays valid exactly while that source is live. */
static int
test_retrieval_follows_its_source(void)
{
    int failures = 0;
    for (int leader_ends = 0; leader_ends < 2; leader_ends++) {
        two_t w;
        failures += two_open(&w);
        MOQ_TEST_CHECK(moqr_core_upstream_ok(w.c, w.th, w.gl, 70, false, 0,
                                             0) == MOQR_OK);
        MOQ_TEST_CHECK(moqr_core_upstream_ok(w.c, w.th, w.gs, 80, false, 0,
                                             0) == MOQR_OK);
        drain_all(w.c);
        MOQ_TEST_CHECK(ing(w.c, &w.a, w.th, 0, 0) == MOQR_OK);
        moq_bytes_t nsb[3];
        moqr_fetch_req_t rq;
        moqr_fetch_req_init(&rq);
        rq.ns = NS(nsb, "a", "b", NULL);
        rq.name = B("x");
        rq.start_group = 0;
        rq.end_group = 2;
        rq.cookie = 51;
        moqr_fetch_t owner;
        moqr_core_retrieve_plan_t plan;
        memset(&plan, 0, sizeof(plan));
        MOQ_TEST_CHECK(moqr_core_internal_retrieve_open(w.c, w.sb, &rq, 1,
                                                        &owner, &plan) == MOQR_OK);
        MOQ_TEST_CHECK(plan.wire.admit == MOQR_FETCH_ACCEPT);
        MOQ_TEST_CHECK_EQ_U64(plan.track_gen, w.gl);
        moqr_track_t ft;
        uint64_t fg = 0;
        MOQ_TEST_CHECK(moqr_core_internal_fetch_track(w.c, owner, &ft, &fg) ==
                       MOQR_OK);
        MOQ_TEST_CHECK_EQ_U64(fg, w.gl);
        moqr_result_t rc = leader_ends
            ? moqr_core_upstream_lost(w.c, w.th, w.gl)
            : moqr_core_upstream_lost(w.c, w.th, w.gs);
        MOQ_TEST_CHECK(rc == MOQR_OK);
        MOQ_TEST_CHECK(moqr_core_internal_retrieve_view(w.c, owner, 0, 0, 0, 0) ==
                       (leader_ends ? MOQR_ERR_STALE_HANDLE : MOQR_OK));
        (void)moqr_core_fetch_close(w.c, owner);
        failures += two_close(&w);
    }
    MOQ_TEST_PASS("retrieval_follows_its_source");
    return failures;
}

/* A retrieval admitted while the track's only source is still unanswered --
 * a FETCH beside a WARM rejoin -- keeps serving the retained objects when
 * that upstream refuses: it was admitted against the track's generation,
 * not a source. */
static int
test_retrieval_survives_refused_rejoin(void)
{
    int failures = 0;
    ca_t a;
    ca_init(&a);
    moqr_core_t *c = mkcore(&a, 4, 16);
    MOQ_TEST_CHECK(c != NULL);
    moqr_binding_t pb, sb;
    MOQ_TEST_CHECK(moqr_core_binding_open(c, 1, &pb) == MOQR_OK);
    MOQ_TEST_CHECK(moqr_core_binding_open(c, 9, &sb) == MOQR_OK);
    moq_bytes_t nsb[3];
    moqr_intent_t its[8];
    MOQ_TEST_CHECK(moqr_core_announce(c, pb, NS(nsb, "r", NULL, NULL)) ==
                   MOQR_OK);
    moqr_subscribe_req_t rq;
    moqr_subscribe_req_init(&rq);
    rq.ns = NS(nsb, "r", NULL, NULL);
    rq.name = B("t");
    rq.cookie = 71;
    moqr_sub_t sub;
    MOQ_TEST_CHECK(moqr_core_subscribe(c, sb, &rq, &sub) == MOQR_OK);
    memset(its, 0, sizeof(its));
    MOQ_TEST_CHECK_EQ_SIZE(moqr_core_poll_intents(c, its, 8), 1);
    moqr_track_t th = its[0].track;
    MOQ_TEST_CHECK(moqr_core_upstream_ok(c, th, its[0].track_gen, 5, false, 0,
                                         0) == MOQR_OK);
    MOQ_TEST_CHECK(ing(c, &a, th, 0, 0) == MOQR_OK);
    MOQ_TEST_CHECK(moqr_core_unsubscribe(c, sub, 10) == MOQR_OK);
    MOQ_TEST_CHECK(moqr_core_tick(c, 10 + 1000) == MOQR_OK);
    drain_all(c);
    rq.cookie = 72;
    MOQ_TEST_CHECK(moqr_core_subscribe(c, sb, &rq, &sub) == MOQR_OK);   /* rejoin */
    memset(its, 0, sizeof(its));
    MOQ_TEST_CHECK_EQ_SIZE(moqr_core_poll_intents(c, its, 8), 1);
    MOQ_TEST_CHECK(its[0].kind == MOQR_INTENT_UPSTREAM_SUBSCRIBE);
    uint64_t g = its[0].track_gen;
    moqr_fetch_req_t fq;
    moqr_fetch_req_init(&fq);
    fq.ns = NS(nsb, "r", NULL, NULL);
    fq.name = B("t");
    fq.end_group = 1;
    fq.cookie = 73;
    moqr_fetch_t owner;
    moqr_core_retrieve_plan_t plan;
    memset(&plan, 0, sizeof(plan));
    MOQ_TEST_CHECK(moqr_core_internal_retrieve_open(c, sb, &fq, 20, &owner,
                                                    &plan) == MOQR_OK);
    MOQ_TEST_CHECK_EQ_U64(plan.track_gen, g);
    MOQ_TEST_CHECK(moqr_core_upstream_error(c, th, g, 0x10, 21) == MOQR_OK);
    drain_all(c);
    MOQ_TEST_CHECK(moqr_core_internal_retrieve_view(c, owner, 0, 0, 0, 0) ==
                   MOQR_OK);
    (void)moqr_core_fetch_close(c, owner);
    moqr_core_destroy(c);
    MOQ_TEST_CHECK_EQ_INT((int)a.live, 0);
    MOQ_TEST_PASS("retrieval_survives_refused_rejoin");
    return failures;
}

/* An upstream that answers OK after its last subscriber left is released by
 * the linger once the track is ACTIVE, not held with nobody reading it. */
static int
test_late_ok_lingers(void)
{
    int failures = 0;
    ca_t a;
    ca_init(&a);
    moqr_core_t *c = mkcore(&a, 4, 16);
    MOQ_TEST_CHECK(c != NULL);
    moqr_binding_t pb, sb;
    MOQ_TEST_CHECK(moqr_core_binding_open(c, 1, &pb) == MOQR_OK);
    MOQ_TEST_CHECK(moqr_core_binding_open(c, 9, &sb) == MOQR_OK);
    moq_bytes_t nsb[3];
    moqr_intent_t its[8];
    MOQ_TEST_CHECK(moqr_core_announce(c, pb, NS(nsb, "l", NULL, NULL)) ==
                   MOQR_OK);
    moqr_subscribe_req_t rq;
    moqr_subscribe_req_init(&rq);
    rq.ns = NS(nsb, "l", NULL, NULL);
    rq.name = B("t");
    rq.cookie = 61;
    moqr_sub_t sub;
    MOQ_TEST_CHECK(moqr_core_subscribe(c, sb, &rq, &sub) == MOQR_OK);
    MOQ_TEST_CHECK_EQ_SIZE(moqr_core_poll_intents(c, its, 8), 1);
    moqr_track_t th = its[0].track;
    uint64_t g = its[0].track_gen;
    MOQ_TEST_CHECK(moqr_core_unsubscribe(c, sub, 10) == MOQR_OK);
    MOQ_TEST_CHECK(moqr_core_upstream_ok(c, th, g, 5, false, 0, 0) == MOQR_OK);
    MOQ_TEST_CHECK(moqr_core_tick(c, 10 + 999) == MOQR_OK);
    MOQ_TEST_CHECK_EQ_SIZE(moqr_core_poll_intents(c, its, 8), 0);
    MOQ_TEST_CHECK(moqr_core_tick(c, 10 + 1000) == MOQR_OK);
    memset(its, 0, sizeof(its));
    MOQ_TEST_CHECK_EQ_SIZE(moqr_core_poll_intents(c, its, 8), 1);
    MOQ_TEST_CHECK(its[0].kind == MOQR_INTENT_UPSTREAM_UNSUBSCRIBE &&
                   its[0].binding_cookie == 1 && its[0].track_gen == g &&
                   its[0].cookie == 5);
    moqr_core_destroy(c);
    MOQ_TEST_CHECK_EQ_INT((int)a.live, 0);
    MOQ_TEST_PASS("late_ok_lingers");
    return failures;
}


/* -- The fan-out ------------------------------------------------------------- */

/* Up to four parts over caller storage. */
static moqr_ns_t
NS4(moq_bytes_t *storage, size_t count)
{
    static const char *const names[4] = { "a", "b", "c", "d" };
    for (size_t i = 0; i < count; i++) {
        storage[i] = B(names[i]);
    }
    return (moqr_ns_t){ .parts = storage, .count = count };
}

/* A new track's SUBSCRIBE goes to every session whose announce is a prefix of
 * its namespace, longest first, and once to a session that announced two of
 * them -- at its longest. A non-matching announce gets none; a second
 * subscriber parks without another SUBSCRIBE. */
static int
test_fanout_every_matching(void)
{
    int failures = 0;
    ca_t a;
    ca_init(&a);
    moqr_core_t *c = mkcore(&a, 4, 16);
    MOQ_TEST_CHECK(c != NULL);
    moqr_binding_t p1, p2, p3, sb;
    MOQ_TEST_CHECK(moqr_core_binding_open(c, 1, &p1) == MOQR_OK);
    MOQ_TEST_CHECK(moqr_core_binding_open(c, 2, &p2) == MOQR_OK);
    MOQ_TEST_CHECK(moqr_core_binding_open(c, 3, &p3) == MOQR_OK);
    MOQ_TEST_CHECK(moqr_core_binding_open(c, 9, &sb) == MOQR_OK);
    moq_bytes_t nsb[3];
    MOQ_TEST_CHECK(moqr_core_announce(c, p1, NS(nsb, "a", NULL, NULL)) == MOQR_OK);
    MOQ_TEST_CHECK(moqr_core_announce(c, p2, NS(nsb, "a", "b", NULL)) == MOQR_OK);
    MOQ_TEST_CHECK(moqr_core_announce(c, p2, NS(nsb, "a", "b", "c")) == MOQR_OK);
    MOQ_TEST_CHECK(moqr_core_announce(c, p3, NS(nsb, "a", "c", NULL)) == MOQR_OK);
    moqr_subscribe_req_t rq;
    moqr_subscribe_req_init(&rq);
    rq.ns = NS(nsb, "a", "b", "c");
    rq.name = B("x");
    rq.cookie = 21;
    moqr_sub_t sub;
    MOQ_TEST_CHECK(moqr_core_subscribe(c, sb, &rq, &sub) == MOQR_OK);
    moqr_intent_t its[8];
    memset(its, 0, sizeof(its));
    MOQ_TEST_CHECK_EQ_SIZE(moqr_core_poll_intents(c, its, 8), 2);
    MOQ_TEST_CHECK(its[0].kind == MOQR_INTENT_UPSTREAM_SUBSCRIBE &&
                   its[0].binding_cookie == 2);
    MOQ_TEST_CHECK(its[1].kind == MOQR_INTENT_UPSTREAM_SUBSCRIBE &&
                   its[1].binding_cookie == 1 &&
                   moqr_track_eq(its[1].track, its[0].track));
    MOQ_TEST_CHECK(its[0].track_gen != its[1].track_gen);
    r_track_t *t = track_resolve(c, its[0].track, NULL);
    MOQ_TEST_CHECK(t != NULL && t->state == R_TRACK_PENDING);
    uint32_t d[8];
    MOQ_TEST_CHECK_EQ_SIZE(list_depths(c, t, d, 8), 2);
    MOQ_TEST_CHECK(d[0] == 3 && d[1] == 1);
    MOQ_TEST_CHECK(moqr_core_internal_source_live(c, its[0].track,
                                                  its[0].track_gen));
    MOQ_TEST_CHECK(moqr_core_internal_source_live(c, its[0].track,
                                                  its[1].track_gen));
    MOQ_TEST_CHECK_EQ_U64(c->refusals[MOQR_REFUSE_SOURCES], 0);
    rq.cookie = 22;
    moqr_sub_t sub2;
    MOQ_TEST_CHECK(moqr_core_subscribe(c, sb, &rq, &sub2) == MOQR_OK);
    MOQ_TEST_CHECK_EQ_SIZE(moqr_core_poll_intents(c, its, 8), 0);
    moqr_core_destroy(c);
    MOQ_TEST_CHECK_EQ_INT((int)a.live, 0);
    MOQ_TEST_PASS("fanout_every_matching");
    return failures;
}

/* When every source refuses, the parked subscriber gets the refusal of the
 * publisher with the longest namespace, in either answer order; a new source
 * set forgets it. */
static int
test_refusal_most_specific(void)
{
    int failures = 0;
    for (int order = 0; order < 2; order++) {
        two_t w;
        failures += two_open(&w);
        uint64_t first = order == 0 ? w.gs : w.gl;
        uint64_t second = order == 0 ? w.gl : w.gs;
        uint64_t c1 = order == 0 ? 0x11 : 0x22, c2 = order == 0 ? 0x22 : 0x11;
        MOQ_TEST_CHECK(moqr_core_upstream_error(w.c, w.th, first, c1, 1) ==
                       MOQR_OK);
        MOQ_TEST_CHECK_EQ_SIZE(drain_kind(w.c, MOQR_INTENT_REJECT_SUB, NULL, 0,
                                          NULL), 0);
        MOQ_TEST_CHECK(moqr_core_upstream_error(w.c, w.th, second, c2, 1) ==
                       MOQR_OK);
        moqr_intent_t its[8];
        memset(its, 0, sizeof(its));
        MOQ_TEST_CHECK_EQ_SIZE(moqr_core_poll_intents(w.c, its, 8), 1);
        MOQ_TEST_CHECK(its[0].kind == MOQR_INTENT_REJECT_SUB &&
                       its[0].cookie == 21 && its[0].error_code == 0x22);
        failures += two_close(&w);
    }
    /* The longest refuses, the other answers; once the set is released, the
     * rejoin's new set holds no refusal. */
    two_t w;
    failures += two_open(&w);
    MOQ_TEST_CHECK(moqr_core_upstream_error(w.c, w.th, w.gl, 0x22, 1) == MOQR_OK);
    MOQ_TEST_CHECK(w.t->has_refusal && w.t->refusal_code == 0x22 &&
                   w.t->refusal_depth == 2);
    MOQ_TEST_CHECK(moqr_core_upstream_ok(w.c, w.th, w.gs, 5, false, 0, 0) ==
                   MOQR_OK);
    MOQ_TEST_CHECK(ing(w.c, &w.a, w.th, 0, 0) == MOQR_OK);   /* kept WARM */
    MOQ_TEST_CHECK(moqr_core_unsubscribe(w.c, w.sub, 10) == MOQR_OK);
    MOQ_TEST_CHECK(moqr_core_tick(w.c, 10 + 1000) == MOQR_OK);
    MOQ_TEST_CHECK((w.t->gen & 1u) != 0 && w.t->state == R_TRACK_WARM);
    drain_all(w.c);
    moq_bytes_t nsb[3];
    moqr_subscribe_req_t rq;
    moqr_subscribe_req_init(&rq);
    rq.ns = NS(nsb, "a", "b", NULL);
    rq.name = B("x");
    rq.cookie = 23;
    moqr_sub_t sub;
    MOQ_TEST_CHECK(moqr_core_subscribe(w.c, w.sb, &rq, &sub) == MOQR_OK);
    MOQ_TEST_CHECK(moqr_track_eq(track_handle(w.c, (uint32_t)(w.t - w.c->tracks)),
                                 w.th));
    MOQ_TEST_CHECK(w.t->state == R_TRACK_PENDING && !w.t->has_refusal);
    failures += two_close(&w);
    MOQ_TEST_PASS("refusal_most_specific");
    return failures;
}

/* A cluster core keeps one source per track (its one cost-based route), so
 * an unset max_sources gives it one record per track, not four; a set value
 * stands. Its capacity description counts the records the core reserves.
 * With every track sourced, and again when every track rejoins from WARM,
 * each finds its record: nothing is declined. */
static int
test_cluster_pool_one_per_track(void)
{
    int failures = 0;
    ca_t a;
    ca_init(&a);
    moqr_core_relay_cfg_t cfg;
    moqr_core_relay_cfg_init_sized(&cfg, sizeof(cfg), &a.vt);
    cfg.max_tracks = 4;
    cfg.max_ns_nodes = 8;
    cfg.log_budget.max_groups = 4;
    cfg.log_budget.max_bytes = 1 << 20;
    moqr_cluster_cfg_t cl;
    moqr_cluster_cfg_init(&cl);
    cl.enabled = true;
    cl.local_hop_id = 50;
    cl.max_routes = 4;
    cl.max_hops = 4;
    for (int set = 0; set < 2; set++) {
        cfg.max_sources = set ? 12u : 0u;
        moqr_core_t *c = NULL;
        MOQ_TEST_CHECK(moqr_core_create_cluster(&cfg, &cl, &c) == MOQ_OK);
        moqr_core_limits_t lim;
        moqr_core_get_limits(c, &lim);
        MOQ_TEST_CHECK_EQ_U64(lim.max_sources, set ? 12u : 4u);
        moqr_core_destroy(c);
        /* The description matches what the core reserves. */
        moqr_core_relay_cfg_t exact = cfg;
        exact.max_sources = set ? 12u : 4u;
        moqr_core_capacity_t got, want;
        MOQ_TEST_CHECK(moqr_core_cluster_capacity_describe(&cfg, &cl, &got,
                                                           sizeof(got)) == MOQ_OK);
        MOQ_TEST_CHECK(moqr_core_cluster_capacity_describe(&exact, &cl, &want,
                                                           sizeof(want)) == MOQ_OK);
        MOQ_TEST_CHECK_EQ_U64(got.structure_bytes, want.structure_bytes);
        MOQ_TEST_CHECK_EQ_U64(got.total_bytes, want.total_bytes);
    }
    /* Full occupancy at the default: four tracks, each sourced along qb's
     * longer route, then each rejoined from WARM. */
    {
        cfg.max_sources = 0;
        cfg.linger_us = 1000;
        moqr_core_t *c = NULL;
        MOQ_TEST_CHECK(moqr_core_create_cluster(&cfg, &cl, &c) == MOQ_OK);
        moqr_binding_t pb, qb, sb;
        MOQ_TEST_CHECK(moqr_core_binding_open(c, 1, &pb) == MOQR_OK);
        MOQ_TEST_CHECK(moqr_core_binding_open(c, 2, &qb) == MOQR_OK);
        MOQ_TEST_CHECK(moqr_core_binding_open(c, 9, &sb) == MOQR_OK);
        moq_bytes_t nsb[3];
        MOQ_TEST_CHECK(moqr_core_announce(c, pb, NS(nsb, "demo", NULL, NULL)) ==
                       MOQR_OK);
        MOQ_TEST_CHECK(moqr_core_announce(c, qb, NS(nsb, "demo", "deep", NULL)) ==
                       MOQR_OK);
        drain_all(c);
        static const char *const names[4] = { "t0", "t1", "t2", "t3" };
        for (int round = 0; round < 2; round++) {
            moqr_sub_t subs[4];
            for (int i = 0; i < 4; i++) {
                moqr_subscribe_req_t rq;
                moqr_subscribe_req_init(&rq);
                rq.ns = NS(nsb, "demo", "deep", NULL);
                rq.name = B(names[i]);
                rq.cookie = 30u + (uint64_t)(round * 4 + i);
                MOQ_TEST_CHECK(moqr_core_subscribe(c, sb, &rq, &subs[i]) ==
                               MOQR_OK);
                moqr_intent_t its[4];
                MOQ_TEST_CHECK_EQ_SIZE(moqr_core_poll_intents(c, its, 4), 1);
                MOQ_TEST_CHECK(its[0].kind == MOQR_INTENT_UPSTREAM_SUBSCRIBE &&
                               its[0].binding_cookie == 2);
                MOQ_TEST_CHECK(moqr_core_upstream_ok(c, its[0].track,
                                                     its[0].track_gen, 5, false,
                                                     0, 0) == MOQR_OK);
                MOQ_TEST_CHECK(ing(c, &a, its[0].track, (uint64_t)round, 0) ==
                               MOQR_OK);
                drain_all(c);
            }
            for (int i = 0; i < 4; i++) {
                MOQ_TEST_CHECK(moqr_core_unsubscribe(c, subs[i], 10) == MOQR_OK);
            }
            MOQ_TEST_CHECK(moqr_core_tick(c, 10 + 1000) == MOQR_OK);
            drain_all(c);
        }
        MOQ_TEST_CHECK_EQ_U64(c->refusals[MOQR_REFUSE_SOURCES], 0);
        moqr_core_destroy(c);
    }
    /* Without cluster mode the default stays four per track. */
    cfg.max_sources = 0;
    moqr_core_t *c = NULL;
    MOQ_TEST_CHECK(moqr_core_create(&cfg, &c) == MOQR_OK);
    moqr_core_limits_t lim;
    moqr_core_get_limits(c, &lim);
    MOQ_TEST_CHECK_EQ_U64(lim.max_sources, 16);
    moqr_core_destroy(c);
    MOQ_TEST_CHECK_EQ_INT((int)a.live, 0);
    MOQ_TEST_PASS("cluster_pool_one_per_track");
    return failures;
}

/* The source records: every track keeps one for its first source, the rest
 * go to further sources while they last, longest first, and each publisher
 * left out is counted. max_sources defaults to 4 x max_tracks; a pool below
 * max_tracks is refused, and max_tracks itself is kept. */
static int
test_pool_spare_declines(void)
{
    int failures = 0;
    ca_t a;
    ca_init(&a);
    moqr_core_t *c = mkcore(&a, 2, 16);
    moqr_core_limits_t lim;
    moqr_core_get_limits(c, &lim);
    MOQ_TEST_CHECK_EQ_U64(lim.max_sources, 8);
    moqr_core_destroy(c);
    MOQ_TEST_CHECK(mkcore_src(&a, 4, 16, 3) == NULL);
    MOQ_TEST_CHECK_EQ_INT((int)a.live, 0);
    c = mkcore_src(&a, 4, 16, 4);
    MOQ_TEST_CHECK(c != NULL);
    moqr_core_get_limits(c, &lim);
    MOQ_TEST_CHECK_EQ_U64(lim.max_sources, 4);
    moqr_core_destroy(c);

    c = mkcore_src(&a, 2, 16, 3);   /* two reserved, one spare */
    MOQ_TEST_CHECK(c != NULL);
    moqr_binding_t p1, p2, p3, sb;
    MOQ_TEST_CHECK(moqr_core_binding_open(c, 1, &p1) == MOQR_OK);
    MOQ_TEST_CHECK(moqr_core_binding_open(c, 2, &p2) == MOQR_OK);
    MOQ_TEST_CHECK(moqr_core_binding_open(c, 3, &p3) == MOQR_OK);
    MOQ_TEST_CHECK(moqr_core_binding_open(c, 9, &sb) == MOQR_OK);
    moq_bytes_t nsb[3];
    MOQ_TEST_CHECK(moqr_core_announce(c, p1, NS(nsb, "a", NULL, NULL)) == MOQR_OK);
    MOQ_TEST_CHECK(moqr_core_announce(c, p2, NS(nsb, "a", "b", NULL)) == MOQR_OK);
    MOQ_TEST_CHECK(moqr_core_announce(c, p3, NS(nsb, "a", "b", "c")) == MOQR_OK);
    moqr_subscribe_req_t rq;
    moqr_subscribe_req_init(&rq);
    rq.ns = NS(nsb, "a", "b", "c");
    rq.name = B("x");
    rq.cookie = 21;
    moqr_sub_t sub;
    MOQ_TEST_CHECK(moqr_core_subscribe(c, sb, &rq, &sub) == MOQR_OK);
    moqr_intent_t its[8];
    memset(its, 0, sizeof(its));
    MOQ_TEST_CHECK_EQ_SIZE(moqr_core_poll_intents(c, its, 8), 2);
    MOQ_TEST_CHECK(its[0].binding_cookie == 3 && its[1].binding_cookie == 2);
    MOQ_TEST_CHECK_EQ_U64(c->refusals[MOQR_REFUSE_SOURCES], 1);
    MOQ_TEST_CHECK_EQ_U64(track_src_spare(c), 0);
    /* The second track still gets its first source, and only that. */
    rq.name = B("y");
    rq.cookie = 22;
    MOQ_TEST_CHECK(moqr_core_subscribe(c, sb, &rq, &sub) == MOQR_OK);
    memset(its, 0, sizeof(its));
    MOQ_TEST_CHECK_EQ_SIZE(moqr_core_poll_intents(c, its, 8), 1);
    MOQ_TEST_CHECK(its[0].kind == MOQR_INTENT_UPSTREAM_SUBSCRIBE &&
                   its[0].binding_cookie == 3);
    MOQ_TEST_CHECK_EQ_U64(c->refusals[MOQR_REFUSE_SOURCES], 3);
    MOQ_TEST_CHECK_EQ_SIZE(free_records(c), 0);
    moqr_core_stats_t st;
    moqr_core_get_stats(c, &st);
    MOQ_TEST_CHECK_EQ_U64(st.refusals[MOQR_REFUSE_SOURCES], 3);
    MOQ_TEST_CHECK(strcmp(moqr_refuse_reason_name(MOQR_REFUSE_SOURCES),
                          "sources") == 0);
    moqr_core_destroy(c);
    MOQ_TEST_CHECK_EQ_INT((int)a.live, 0);
    MOQ_TEST_PASS("pool_spare_declines");
    return failures;
}

/* A new track's SUBSCRIBEs are reserved together: while the ring cannot
 * take one for each matching publisher the subscribe is refused with no
 * change, and the ring always holds them once empty -- each publisher's
 * announce takes a namespace node of its own, and the ring holds
 * max_ns_nodes. */
static int
test_fanout_reserves_ring(void)
{
    int failures = 0;
    ca_t a;
    ca_init(&a);
    moqr_core_relay_cfg_t cfg;
    moqr_core_relay_cfg_init_sized(&cfg, sizeof(cfg), &a.vt);
    cfg.max_tracks = 2;
    cfg.max_subs = 2;
    cfg.max_ns_subs = 1;
    cfg.max_ns_nodes = 4;  /* the root and three announces */
    cfg.max_intents = 4;   /* the floor: max_ns_nodes == 4 */
    cfg.log_budget.max_groups = 4;
    cfg.log_budget.max_bytes = 1 << 20;
    moqr_core_t *c = NULL;
    MOQ_TEST_CHECK(moqr_core_create(&cfg, &c) == MOQR_OK);
    moqr_core_limits_t lim;
    moqr_core_get_limits(c, &lim);
    MOQ_TEST_CHECK_EQ_U64(lim.max_intents, 4);
    moqr_binding_t p[3], sb;
    moq_bytes_t nsb[4];
    for (uint32_t i = 0; i < 3; i++) {
        MOQ_TEST_CHECK(moqr_core_binding_open(c, i + 1, &p[i]) == MOQR_OK);
        MOQ_TEST_CHECK(moqr_core_announce(c, p[i], NS4(nsb, i + 1)) == MOQR_OK);
    }
    MOQ_TEST_CHECK(moqr_core_binding_open(c, 9, &sb) == MOQR_OK);
    moqr_subscribe_req_t rq;
    moqr_subscribe_req_init(&rq);
    moq_bytes_t q[1] = { B("q") };
    rq.ns = (moqr_ns_t){ .parts = q, .count = 1 };
    rq.name = B("nobody");
    rq.cookie = 20;
    moqr_sub_t sub;
    moqr_intent_t its[8];
    /* Two intents in the ring: subscribes refused at once. */
    MOQ_TEST_CHECK(moqr_core_subscribe(c, sb, &rq, &sub) == MOQR_OK);
    MOQ_TEST_CHECK(moqr_core_subscribe(c, sb, &rq, &sub) == MOQR_OK);
    moqr_core_stats_t st;
    moqr_core_get_stats(c, &st);
    MOQ_TEST_CHECK_EQ_U64(st.tracks, 0);
    rq.ns = NS4(nsb, 3);
    rq.name = B("x");
    rq.cookie = 21;
    MOQ_TEST_CHECK(moqr_core_subscribe(c, sb, &rq, &sub) ==
                   MOQR_ERR_WOULD_BLOCK);
    moqr_core_get_stats(c, &st);
    MOQ_TEST_CHECK_EQ_U64(st.tracks, 0);
    MOQ_TEST_CHECK_EQ_U64(st.subs, 0);
    drain_all(c);
    MOQ_TEST_CHECK(moqr_core_subscribe(c, sb, &rq, &sub) == MOQR_OK);
    memset(its, 0, sizeof(its));
    MOQ_TEST_CHECK_EQ_SIZE(moqr_core_poll_intents(c, its, 8), 3);
    MOQ_TEST_CHECK(its[0].binding_cookie == 3 && its[1].binding_cookie == 2 &&
                   its[2].binding_cookie == 1);
    MOQ_TEST_CHECK_EQ_U64(c->refusals[MOQR_REFUSE_SOURCES], 0);
    moqr_core_destroy(c);
    MOQ_TEST_CHECK_EQ_INT((int)a.live, 0);
    MOQ_TEST_PASS("fanout_reserves_ring");
    return failures;
}

/* One SUBSCRIBE, to the longest, in a core of several shards, and in a core
 * where an announce mirrored from another shard matches -- whether the
 * mirror's is the longest or not. */
static int
test_shard_and_mirror_single(void)
{
    int failures = 0;
    for (int row = 0; row < 3; row++) {
        ca_t a;
        ca_init(&a);
        moqr_core_relay_cfg_t cfg;
        moqr_core_relay_cfg_init_sized(&cfg, sizeof(cfg), &a.vt);
        cfg.max_tracks = 4;
        cfg.max_ns_nodes = 16;
        cfg.log_budget.max_groups = 4;
        cfg.log_budget.max_bytes = 1 << 20;
        if (row == 0) {
            cfg.shard_count = 2;
        }
        moqr_core_t *c = NULL;
        MOQ_TEST_CHECK(moqr_core_create(&cfg, &c) == MOQR_OK);
        uint64_t short_cookie = row == 1 ? MOQR_SHARD_COOKIE_BASE + 1 : 1;
        uint64_t long_cookie = row == 2 ? MOQR_SHARD_COOKIE_BASE + 1 : 2;
        moqr_binding_t ps, pl, sb;
        MOQ_TEST_CHECK(moqr_core_binding_open(c, short_cookie, &ps) == MOQR_OK);
        MOQ_TEST_CHECK(moqr_core_binding_open(c, long_cookie, &pl) == MOQR_OK);
        MOQ_TEST_CHECK(moqr_core_binding_open(c, 9, &sb) == MOQR_OK);
        moq_bytes_t nsb[3];
        MOQ_TEST_CHECK(moqr_core_announce(c, ps, NS(nsb, "a", NULL, NULL)) ==
                       MOQR_OK);
        MOQ_TEST_CHECK(moqr_core_announce(c, pl, NS(nsb, "a", "b", NULL)) ==
                       MOQR_OK);
        moqr_subscribe_req_t rq;
        moqr_subscribe_req_init(&rq);
        rq.ns = NS(nsb, "a", "b", NULL);
        rq.name = B("x");
        rq.cookie = 21;
        moqr_sub_t sub;
        MOQ_TEST_CHECK(moqr_core_subscribe(c, sb, &rq, &sub) == MOQR_OK);
        moqr_intent_t its[8];
        memset(its, 0, sizeof(its));
        MOQ_TEST_CHECK_EQ_SIZE(moqr_core_poll_intents(c, its, 8), 1);
        MOQ_TEST_CHECK(its[0].kind == MOQR_INTENT_UPSTREAM_SUBSCRIBE &&
                       its[0].binding_cookie == long_cookie);
        moqr_core_destroy(c);
        MOQ_TEST_CHECK_EQ_INT((int)a.live, 0);
    }
    MOQ_TEST_PASS("shard_and_mirror_single");
    return failures;
}

/* A held rendezvous subscription resumes with a SUBSCRIBE to every matching
 * publisher. */
static int
test_rendezvous_fans_out(void)
{
    int failures = 0;
    ca_t a;
    ca_init(&a);
    moqr_core_t *c = mkcore(&a, 4, 16);
    MOQ_TEST_CHECK(c != NULL);
    moqr_binding_t p1, p2, sb;
    MOQ_TEST_CHECK(moqr_core_binding_open(c, 1, &p1) == MOQR_OK);
    MOQ_TEST_CHECK(moqr_core_binding_open(c, 2, &p2) == MOQR_OK);
    MOQ_TEST_CHECK(moqr_core_binding_open(c, 9, &sb) == MOQR_OK);
    moq_bytes_t nsb[3];
    moqr_subscribe_req_t rq;
    moqr_subscribe_req_init(&rq);
    rq.ns = NS(nsb, "a", "b", NULL);
    rq.name = B("x");
    rq.cookie = 21;
    rq.rendezvous = true;
    rq.rendezvous_deadline_us = 1000000;
    moqr_sub_t sub;
    MOQ_TEST_CHECK(moqr_core_subscribe(c, sb, &rq, &sub) == MOQR_OK);
    moqr_intent_t its[8];
    MOQ_TEST_CHECK_EQ_SIZE(moqr_core_poll_intents(c, its, 8), 0);
    MOQ_TEST_CHECK(moqr_core_announce(c, p1, NS(nsb, "a", NULL, NULL)) == MOQR_OK);
    MOQ_TEST_CHECK(moqr_core_announce(c, p2, NS(nsb, "a", "b", NULL)) == MOQR_OK);
    drain_all(c);
    MOQ_TEST_CHECK(moqr_core_tick(c, 10) == MOQR_OK);
    memset(its, 0, sizeof(its));
    MOQ_TEST_CHECK_EQ_SIZE(moqr_core_poll_intents(c, its, 8), 2);
    MOQ_TEST_CHECK(its[0].kind == MOQR_INTENT_UPSTREAM_SUBSCRIBE &&
                   its[0].binding_cookie == 2);
    MOQ_TEST_CHECK(its[1].kind == MOQR_INTENT_UPSTREAM_SUBSCRIBE &&
                   its[1].binding_cookie == 1 &&
                   moqr_track_eq(its[0].track, its[1].track));
    /* The shorter answers first and accepts the held subscriber. */
    MOQ_TEST_CHECK(moqr_core_upstream_ok(c, its[1].track, its[1].track_gen, 5,
                                         false, 0, 0) == MOQR_OK);
    uint64_t seen[2] = { 0 };
    MOQ_TEST_CHECK_EQ_SIZE(drain_kind(c, MOQR_INTENT_ACCEPT_SUB, seen, 2, NULL),
                           1);
    MOQ_TEST_CHECK_EQ_U64(seen[0], 21);
    moqr_core_destroy(c);
    MOQ_TEST_CHECK_EQ_INT((int)a.live, 0);
    MOQ_TEST_PASS("rendezvous_fans_out");
    return failures;
}

/* A core whose ring takes four intents, three matching publishers -- (a),
 * (a, b), (a, b, c) -- and three subscribers on (a, b, c)/x. */
typedef struct tiny {
    ca_t a;
    moqr_core_t *c;
    moqr_binding_t p[3], sb;
    moqr_track_t th;
    uint64_t gen[3];   /* by announce depth - 1 */
} tiny_t;

static int
tiny_open(tiny_t *w)
{
    int failures = 0;
    memset(w, 0, sizeof(*w));
    ca_init(&w->a);
    moqr_core_relay_cfg_t cfg;
    moqr_core_relay_cfg_init_sized(&cfg, sizeof(cfg), &w->a.vt);
    cfg.max_tracks = 2;
    cfg.max_subs = 3;
    cfg.max_ns_subs = 1;
    cfg.max_ns_nodes = 4;  /* the root and three announces */
    cfg.max_intents = 4;   /* the floor: max_subs + 1 == 4 */
    cfg.linger_us = 1000;
    cfg.log_budget.max_groups = 4;
    cfg.log_budget.max_bytes = 1 << 20;
    MOQ_TEST_CHECK(moqr_core_create(&cfg, &w->c) == MOQR_OK);
    moq_bytes_t nsb[4];
    for (uint32_t i = 0; i < 3; i++) {
        MOQ_TEST_CHECK(moqr_core_binding_open(w->c, i + 1, &w->p[i]) == MOQR_OK);
        MOQ_TEST_CHECK(moqr_core_announce(w->c, w->p[i], NS4(nsb, i + 1)) ==
                       MOQR_OK);
    }
    MOQ_TEST_CHECK(moqr_core_binding_open(w->c, 9, &w->sb) == MOQR_OK);
    moqr_subscribe_req_t rq;
    moqr_subscribe_req_init(&rq);
    rq.ns = NS4(nsb, 3);
    rq.name = B("x");
    rq.cookie = 21;
    moqr_sub_t sub;
    MOQ_TEST_CHECK(moqr_core_subscribe(w->c, w->sb, &rq, &sub) == MOQR_OK);
    moqr_intent_t its[8];
    memset(its, 0, sizeof(its));
    MOQ_TEST_CHECK_EQ_SIZE(moqr_core_poll_intents(w->c, its, 8), 3);
    for (uint32_t i = 0; i < 3; i++) {
        MOQ_TEST_CHECK(its[i].kind == MOQR_INTENT_UPSTREAM_SUBSCRIBE &&
                       its[i].binding_cookie == 3 - i);
        w->gen[2 - i] = its[i].track_gen;
    }
    w->th = its[0].track;
    for (uint64_t k = 22; k <= 23; k++) {
        rq.cookie = k;
        MOQ_TEST_CHECK(moqr_core_subscribe(w->c, w->sb, &rq, &sub) == MOQR_OK);
    }
    MOQ_TEST_CHECK_EQ_SIZE(moqr_core_poll_intents(w->c, its, 8), 0);
    moqr_core_limits_t lim;
    moqr_core_get_limits(w->c, &lim);
    MOQ_TEST_CHECK_EQ_U64(lim.max_intents, 4);
    return failures;
}

/* Kinds and counts of what the core queued. */
static void
count_kinds(moqr_core_t *c, size_t *rejects, size_t *dones, size_t *unsubs)
{
    *rejects = *dones = *unsubs = 0;
    moqr_intent_t its[8];
    size_t n;
    while ((n = moqr_core_poll_intents(c, its, 8)) != 0) {
        for (size_t i = 0; i < n; i++) {
            *rejects += its[i].kind == MOQR_INTENT_REJECT_SUB;
            *dones += its[i].kind == MOQR_INTENT_SUB_DONE;
            *unsubs += its[i].kind == MOQR_INTENT_UPSTREAM_UNSUBSCRIBE;
        }
    }
}

/* Force-withdraw on a track of three answered sources whose unit -- three
 * terminals and three releases -- outgrows even an empty ring: the
 * terminals go first as a unit of their own and the track keeps its
 * sources, the retry releases them and purges the track, and nothing is
 * produced twice. While the ring cannot take the terminals, the call
 * changes nothing. With `close_between`, the withdrawn publisher's session
 * closes before the retry: its source ends with it, the retry finds no
 * announce, and the track goes on with the other two sources -- a new
 * subscriber is accepted from them. */
static int
fw_split_case(bool close_between)
{
    int failures = 0;
    tiny_t w;
    failures += tiny_open(&w);
    for (uint32_t i = 0; i < 3; i++) {   /* every source answered */
        MOQ_TEST_CHECK(moqr_core_upstream_ok(w.c, w.th, w.gen[i], 70 + i, false,
                                             0, 0) == MOQR_OK);
        drain_all(w.c);
    }
    moq_bytes_t nsb[4];
    moqr_subscribe_req_t rq;
    moqr_subscribe_req_init(&rq);
    rq.ns = NS(nsb, "q", NULL, NULL);   /* refused at once: one intent */
    rq.name = B("nobody");
    rq.cookie = 30;
    moqr_sub_t sub;
    MOQ_TEST_CHECK(moqr_core_subscribe(w.c, w.sb, &rq, &sub) == MOQR_OK);
    MOQ_TEST_CHECK(moqr_core_subscribe(w.c, w.sb, &rq, &sub) == MOQR_OK);
    MOQ_TEST_CHECK(moqr_core_force_withdraw(w.c, NS4(nsb, 3), 0x10, 5) ==
                   MOQR_ERR_WOULD_BLOCK);
    MOQ_TEST_CHECK(moqr_core_internal_source_live(w.c, w.th, w.gen[0]));
    size_t rejects, dones, unsubs;
    count_kinds(w.c, &rejects, &dones, &unsubs);
    MOQ_TEST_CHECK(rejects == 2 && unsubs == 0);   /* the queued ones only */
    uint32_t tslot = moq_handle_slot(w.th._opaque);
    MOQ_TEST_CHECK_EQ_SIZE(track_sub_count(w.c, tslot), 3);
    /* The terminals, as a unit of their own. */
    MOQ_TEST_CHECK(moqr_core_force_withdraw(w.c, NS4(nsb, 3), 0x10, 5) ==
                   MOQR_ERR_WOULD_BLOCK);
    count_kinds(w.c, &rejects, &dones, &unsubs);
    MOQ_TEST_CHECK(rejects == 0 && dones == 3 && unsubs == 0);
    MOQ_TEST_CHECK_EQ_SIZE(track_sub_count(w.c, tslot), 0);
    for (uint32_t i = 0; i < 3; i++) {
        MOQ_TEST_CHECK(moqr_core_internal_source_live(w.c, w.th, w.gen[i]));
    }
    if (close_between) {
        MOQ_TEST_CHECK(moqr_core_binding_close(w.c, w.p[2], 6) == MOQR_OK);
        drain_all(w.c);
        MOQ_TEST_CHECK(moqr_core_force_withdraw(w.c, NS4(nsb, 3), 0x10, 7) ==
                       MOQR_OK);
        MOQ_TEST_CHECK(!moqr_core_internal_source_live(w.c, w.th, w.gen[2]));
        MOQ_TEST_CHECK(moqr_core_internal_source_live(w.c, w.th, w.gen[1]));
        rq.ns = NS4(nsb, 3);
        rq.name = B("x");
        rq.cookie = 31;
        MOQ_TEST_CHECK(moqr_core_subscribe(w.c, w.sb, &rq, &sub) == MOQR_OK);
        moqr_sub_state_t state;
        MOQ_TEST_CHECK(moqr_core_sub_state(w.c, sub, &state) == MOQR_OK &&
                       state == MOQR_SUB_ACTIVE);
        moqr_intent_t its[8];
        memset(its, 0, sizeof(its));
        MOQ_TEST_CHECK_EQ_SIZE(moqr_core_poll_intents(w.c, its, 8), 1);
        MOQ_TEST_CHECK(its[0].kind == MOQR_INTENT_ACCEPT_SUB && its[0].cookie == 31);
        r_track_t *t = track_resolve(w.c, w.th, NULL);
        MOQ_TEST_CHECK(t != NULL && t->state == R_TRACK_ACTIVE);
    } else {
        MOQ_TEST_CHECK(moqr_core_force_withdraw(w.c, NS4(nsb, 3), 0x10, 7) ==
                       MOQR_OK);
        uint64_t seen[4] = { 0 };
        MOQ_TEST_CHECK_EQ_SIZE(drain_kind(w.c, MOQR_INTENT_UPSTREAM_UNSUBSCRIBE,
                                          seen, 4, NULL), 3);
        MOQ_TEST_CHECK_EQ_U64(seen[0], 3u * 1000u + w.gen[2]);
        MOQ_TEST_CHECK_EQ_U64(seen[2], 1u * 1000u + w.gen[0]);
        MOQ_TEST_CHECK(ing(w.c, &w.a, w.th, 0, 0) == MOQR_ERR_STALE_HANDLE);
        MOQ_TEST_CHECK(moqr_core_force_withdraw(w.c, NS4(nsb, 3), 0x10, 8) ==
                       MOQR_OK);
        count_kinds(w.c, &rejects, &dones, &unsubs);
        MOQ_TEST_CHECK(rejects == 0 && dones == 0 && unsubs == 0);
    }
    moqr_core_destroy(w.c);
    MOQ_TEST_CHECK_EQ_INT((int)w.a.live, 0);
    return failures;
}

static int
test_force_withdraw_split(void)
{
    int failures = fw_split_case(false);
    failures += fw_split_case(true);
    MOQ_TEST_PASS("force_withdraw_split");
    return failures;
}

/* A malformed track whose unit -- three terminals and two other sources --
 * outgrows even an empty ring: the subscribers' terminals go first, as a
 * unit of their own, and the track keeps every source; the retry cancels
 * the other sources and ends the named one. */
static int
test_malformed_split(void)
{
    int failures = 0;
    tiny_t w;
    failures += tiny_open(&w);
    for (uint32_t i = 0; i < 3; i++) {
        MOQ_TEST_CHECK(moqr_core_upstream_ok(w.c, w.th, w.gen[i], 70 + i, false,
                                             0, 0) == MOQR_OK);
        drain_all(w.c);
    }
    moqr_pd_desc_t st = pd_local(MOQR_PD_MALFORMED_TRACK);
    MOQ_TEST_CHECK(moqr_core_internal_source_malformed(w.c, w.th, w.gen[2], st,
                                                       2) ==
                   MOQR_ERR_WOULD_BLOCK);
    size_t rejects, dones, unsubs;
    count_kinds(w.c, &rejects, &dones, &unsubs);
    MOQ_TEST_CHECK(dones == 3 && unsubs == 0);
    r_track_t *t = track_resolve(w.c, w.th, NULL);
    MOQ_TEST_CHECK(t != NULL && t->state == R_TRACK_ACTIVE);
    MOQ_TEST_CHECK_EQ_SIZE(track_sub_count(w.c, moq_handle_slot(w.th._opaque)),
                           0);
    for (uint32_t i = 0; i < 3; i++) {
        MOQ_TEST_CHECK(moqr_core_internal_source_live(w.c, w.th, w.gen[i]));
    }
    MOQ_TEST_CHECK(moqr_core_internal_source_malformed(w.c, w.th, w.gen[2], st,
                                                       3) == MOQR_OK);
    uint64_t seen[4] = { 0 };
    MOQ_TEST_CHECK_EQ_SIZE(drain_kind(w.c, MOQR_INTENT_UPSTREAM_UNSUBSCRIBE,
                                      seen, 4, NULL), 2);
    MOQ_TEST_CHECK_EQ_U64(seen[0], 2u * 1000u + w.gen[1]);
    MOQ_TEST_CHECK_EQ_U64(seen[1], 1u * 1000u + w.gen[0]);
    for (uint32_t i = 0; i < 3; i++) {
        MOQ_TEST_CHECK(!moqr_core_internal_source_live(w.c, w.th, w.gen[i]));
    }
    moqr_core_destroy(w.c);
    MOQ_TEST_CHECK_EQ_INT((int)w.a.live, 0);
    MOQ_TEST_PASS("malformed_split");
    return failures;
}

/* A binding close that leaves no source to answer refuses the parked
 * subscriber with the refusal a longer source gave while this one was still
 * pending -- the most specific publisher's -- and, with none kept, with
 * DOES_NOT_EXIST. While the publisher that refused still announces, the
 * close fails over to it like any other: the parked subscriber waits for
 * that answer and is accepted by its OK. */
static int
test_close_after_refusal(void)
{
    int failures = 0;
    for (int kept = 0; kept < 3; kept++) {   /* none, kept, refuser asked again */
        two_t w;
        failures += two_open(&w);
        moq_bytes_t nsb[3];
        if (kept) {
            MOQ_TEST_CHECK(moqr_core_upstream_error(w.c, w.th, w.gl, 0x22, 1) ==
                           MOQR_OK);
            if (kept == 1) {
                MOQ_TEST_CHECK(moqr_core_unannounce(w.c, w.p2,
                                                    NS(nsb, "a", "b", NULL)) ==
                               MOQR_OK);
            }
            MOQ_TEST_CHECK(moqr_core_binding_close(w.c, w.p1, 2) == MOQR_OK);
        } else {
            MOQ_TEST_CHECK(moqr_core_binding_close(w.c, w.p2, 2) == MOQR_OK);
            MOQ_TEST_CHECK(moqr_core_binding_close(w.c, w.p1, 2) == MOQR_OK);
        }
        moqr_intent_t its[8];
        memset(its, 0, sizeof(its));
        MOQ_TEST_CHECK_EQ_SIZE(moqr_core_poll_intents(w.c, its, 8), 1);
        if (kept < 2) {
            MOQ_TEST_CHECK(its[0].kind == MOQR_INTENT_REJECT_SUB &&
                           its[0].cookie == 21 &&
                           its[0].error_code == (kept ? 0x22u : 0x10u));
        } else {
            MOQ_TEST_CHECK(its[0].kind == MOQR_INTENT_UPSTREAM_SUBSCRIBE &&
                           its[0].binding_cookie == 2);
            MOQ_TEST_CHECK(w.c->subs[w.sslot].state == R_SUB_PARKED);
            MOQ_TEST_CHECK(moqr_core_upstream_ok(w.c, w.th, its[0].track_gen,
                                                 8, false, 0, 0) == MOQR_OK);
            MOQ_TEST_CHECK_EQ_SIZE(moqr_core_poll_intents(w.c, its, 8), 1);
            MOQ_TEST_CHECK(its[0].kind == MOQR_INTENT_ACCEPT_SUB &&
                           its[0].cookie == 21);
        }
        failures += two_close(&w);
    }
    MOQ_TEST_PASS("close_after_refusal");
    return failures;
}

/* The leading source, for the track's properties: a live source no
 * established one precedes. */
static int
test_source_leads(void)
{
    int failures = 0;
    two_t w;
    failures += two_open(&w);
    MOQ_TEST_CHECK(moqr_core_internal_source_leads(w.c, w.th, w.gl));
    MOQ_TEST_CHECK(moqr_core_internal_source_leads(w.c, w.th, w.gs));
    MOQ_TEST_CHECK(moqr_core_upstream_ok(w.c, w.th, w.gs, 5, false, 0, 0) ==
                   MOQR_OK);
    MOQ_TEST_CHECK(moqr_core_internal_source_leads(w.c, w.th, w.gs));
    MOQ_TEST_CHECK(moqr_core_internal_source_leads(w.c, w.th, w.gl));
    MOQ_TEST_CHECK(moqr_core_upstream_ok(w.c, w.th, w.gl, 6, false, 0, 0) ==
                   MOQR_OK);
    MOQ_TEST_CHECK(moqr_core_internal_source_leads(w.c, w.th, w.gl));
    MOQ_TEST_CHECK(!moqr_core_internal_source_leads(w.c, w.th, w.gs));
    MOQ_TEST_CHECK(!moqr_core_internal_source_leads(w.c, w.th, w.gs + 1));
    MOQ_TEST_CHECK(!moqr_core_internal_source_leads(NULL, w.th, w.gl));
    failures += two_close(&w);
    MOQ_TEST_PASS("source_leads");
    return failures;
}

/* After an ordinary release, a queued cleanup of any source of the released
 * set is idle cleanup -- not only the newest's; a source refused before the
 * release is not, and neither is any once a new set opens. */
static int
test_source_idle_any_released(void)
{
    int failures = 0;
    ca_t a;
    ca_init(&a);
    moqr_core_t *c = mkcore(&a, 4, 16);
    MOQ_TEST_CHECK(c != NULL);
    moqr_binding_t p1, p2, p3, sb;
    MOQ_TEST_CHECK(moqr_core_binding_open(c, 1, &p1) == MOQR_OK);
    MOQ_TEST_CHECK(moqr_core_binding_open(c, 2, &p2) == MOQR_OK);
    MOQ_TEST_CHECK(moqr_core_binding_open(c, 3, &p3) == MOQR_OK);
    MOQ_TEST_CHECK(moqr_core_binding_open(c, 9, &sb) == MOQR_OK);
    moq_bytes_t nsb[3];
    MOQ_TEST_CHECK(moqr_core_announce(c, p1, NS(nsb, "a", NULL, NULL)) == MOQR_OK);
    MOQ_TEST_CHECK(moqr_core_announce(c, p2, NS(nsb, "a", "b", NULL)) == MOQR_OK);
    MOQ_TEST_CHECK(moqr_core_announce(c, p3, NS(nsb, "a", "b", "c")) == MOQR_OK);
    moqr_subscribe_req_t rq;
    moqr_subscribe_req_init(&rq);
    rq.ns = NS(nsb, "a", "b", "c");
    rq.name = B("x");
    rq.cookie = 21;
    moqr_sub_t sub;
    MOQ_TEST_CHECK(moqr_core_subscribe(c, sb, &rq, &sub) == MOQR_OK);
    moqr_intent_t its[8];
    memset(its, 0, sizeof(its));
    MOQ_TEST_CHECK_EQ_SIZE(moqr_core_poll_intents(c, its, 8), 3);
    moqr_track_t th = its[0].track;
    uint64_t g3 = its[0].track_gen, g2 = its[1].track_gen, g1 = its[2].track_gen;
    MOQ_TEST_CHECK(moqr_core_upstream_error(c, th, g3, 0x10, 1) == MOQR_OK);
    MOQ_TEST_CHECK(moqr_core_upstream_ok(c, th, g2, 5, false, 0, 0) == MOQR_OK);
    MOQ_TEST_CHECK(moqr_core_upstream_ok(c, th, g1, 6, false, 0, 0) == MOQR_OK);
    MOQ_TEST_CHECK(!moqr_core_internal_source_idle(c, th, g1));   /* live */
    MOQ_TEST_CHECK(ing(c, &a, th, 0, 0) == MOQR_OK);   /* kept WARM */
    MOQ_TEST_CHECK(moqr_core_unsubscribe(c, sub, 10) == MOQR_OK);
    MOQ_TEST_CHECK(moqr_core_tick(c, 10 + 1000) == MOQR_OK);
    drain_all(c);
    MOQ_TEST_CHECK(moqr_core_internal_source_idle(c, th, g1));
    MOQ_TEST_CHECK(moqr_core_internal_source_idle(c, th, g2));
    MOQ_TEST_CHECK(!moqr_core_internal_source_idle(c, th, g3));
    rq.cookie = 22;
    MOQ_TEST_CHECK(moqr_core_subscribe(c, sb, &rq, &sub) == MOQR_OK);
    MOQ_TEST_CHECK(!moqr_core_internal_source_idle(c, th, g1));
    MOQ_TEST_CHECK(!moqr_core_internal_source_idle(c, th, g2));
    moqr_core_destroy(c);
    MOQ_TEST_CHECK_EQ_INT((int)a.live, 0);
    MOQ_TEST_PASS("source_idle_any_released");
    return failures;
}


/* A source refused as the last one is not idle, even with a newer source
 * of its set dropped before it: its records stay as provenance, but it was
 * never answered. */
static int
test_refused_last_not_idle(void)
{
    int failures = 0;
    two_t w;
    failures += two_open(&w);
    MOQ_TEST_CHECK(moqr_core_upstream_ok(w.c, w.th, w.gs, 5, false, 0, 0) ==
                   MOQR_OK);
    MOQ_TEST_CHECK(ing(w.c, &w.a, w.th, 0, 0) == MOQR_OK);   /* kept WARM */
    MOQ_TEST_CHECK(moqr_core_upstream_lost(w.c, w.th, w.gs) == MOQR_OK);
    MOQ_TEST_CHECK(w.t->state == R_TRACK_PENDING);
    MOQ_TEST_CHECK(moqr_core_upstream_error(w.c, w.th, w.gl, 0x22, 2) ==
                   MOQR_OK);
    MOQ_TEST_CHECK((w.t->gen & 1u) != 0 && w.t->state == R_TRACK_WARM);
    MOQ_TEST_CHECK(w.t->track_gen > w.gl);
    MOQ_TEST_CHECK(!moqr_core_internal_source_idle(w.c, w.th, w.gl));
    MOQ_TEST_CHECK(!moqr_core_internal_source_idle(w.c, w.th, w.gs));
    failures += two_close(&w);
    MOQ_TEST_PASS("refused_last_not_idle");
    return failures;
}

/* The immediate end of a malformed track for a full ring ends every source:
 * the named one and the other live one alike, kept as the released set's
 * provenance, with no intent queued -- the caller cancels the others -- and
 * every subscriber marked for its terminal. */
static int
test_abort_ends_all_sources(void)
{
    int failures = 0;
    two_t w;
    failures += two_open(&w);
    MOQ_TEST_CHECK(moqr_core_upstream_ok(w.c, w.th, w.gl, 70, false, 0, 0) ==
                   MOQR_OK);
    MOQ_TEST_CHECK(moqr_core_upstream_ok(w.c, w.th, w.gs, 80, false, 0, 0) ==
                   MOQR_OK);
    MOQ_TEST_CHECK(ing(w.c, &w.a, w.th, 0, 0) == MOQR_OK);   /* kept WARM */
    drain_all(w.c);
    MOQ_TEST_CHECK(moqr_core_internal_source_abort(
        w.c, w.th, w.gs, pd_local(MOQR_PD_MALFORMED_TRACK)) == MOQR_OK);
    moqr_intent_t its[8];
    MOQ_TEST_CHECK_EQ_SIZE(moqr_core_poll_intents(w.c, its, 8), 0);
    MOQ_TEST_CHECK(!moqr_core_internal_source_live(w.c, w.th, w.gl));
    MOQ_TEST_CHECK(!moqr_core_internal_source_live(w.c, w.th, w.gs));
    MOQ_TEST_CHECK(w.t->state == R_TRACK_WARM);
    uint32_t d[4];
    MOQ_TEST_CHECK_EQ_SIZE(list_depths(w.c, w.t, d, 4), 2);   /* provenance */
    MOQ_TEST_CHECK(w.c->subs[w.sslot].src_done && w.c->subs[w.sslot].src_abort);
    failures += two_close(&w);
    MOQ_TEST_PASS("abort_ends_all_sources");
    return failures;
}

/* -- The late announce -------------------------------------------------------- */

/* A core with p2 announcing (a, b), p1 and p3 open, and sb subscribed to
 * (a, b)/x -- one source, p2's, answered when `ok`. */
typedef struct late {
    ca_t a;
    moqr_core_t *c;
    moqr_binding_t p1, p2, p3, sb;
    moqr_track_t th;
    uint64_t g2;
    r_track_t *t;
} late_t;

static int
late_open(late_t *w, bool ok)
{
    int failures = 0;
    memset(w, 0, sizeof(*w));
    ca_init(&w->a);
    w->c = mkcore(&w->a, 4, 16);
    MOQ_TEST_CHECK(w->c != NULL);
    MOQ_TEST_CHECK(moqr_core_binding_open(w->c, 1, &w->p1) == MOQR_OK);
    MOQ_TEST_CHECK(moqr_core_binding_open(w->c, 2, &w->p2) == MOQR_OK);
    MOQ_TEST_CHECK(moqr_core_binding_open(w->c, 3, &w->p3) == MOQR_OK);
    MOQ_TEST_CHECK(moqr_core_binding_open(w->c, 9, &w->sb) == MOQR_OK);
    moq_bytes_t nsb[3];
    MOQ_TEST_CHECK(moqr_core_announce(w->c, w->p2, NS(nsb, "a", "b", NULL)) ==
                   MOQR_OK);
    moqr_subscribe_req_t rq;
    moqr_subscribe_req_init(&rq);
    rq.ns = NS(nsb, "a", "b", NULL);
    rq.name = B("x");
    rq.cookie = 21;
    moqr_sub_t sub;
    MOQ_TEST_CHECK(moqr_core_subscribe(w->c, w->sb, &rq, &sub) == MOQR_OK);
    moqr_intent_t its[8];
    memset(its, 0, sizeof(its));
    MOQ_TEST_CHECK_EQ_SIZE(moqr_core_poll_intents(w->c, its, 8), 1);
    w->th = its[0].track;
    w->g2 = its[0].track_gen;
    w->t = track_resolve(w->c, w->th, NULL);
    if (ok) {
        MOQ_TEST_CHECK(moqr_core_upstream_ok(w->c, w->th, w->g2, 5, false, 0,
                                             0) == MOQR_OK);
        drain_all(w->c);
    }
    return failures;
}

static int
late_close(late_t *w)
{
    int failures = 0;
    moqr_core_destroy(w->c);
    MOQ_TEST_CHECK_EQ_INT((int)w->a.live, 0);
    return failures;
}

/* A newly accepted announce matching a track with a live source -- active
 * or pending -- sends its session a SUBSCRIBE for it, opening a pending
 * source behind the longer one; its OK adds an established source with no
 * second acceptance. An announce that does not match, or from a session
 * that already sources the track, sends none. */
static int
test_late_announce_subscribes(void)
{
    int failures = 0;
    for (int ok = 0; ok < 2; ok++) {
        late_t w;
        failures += late_open(&w, ok != 0);
        moq_bytes_t nsb[3];
        MOQ_TEST_CHECK(moqr_core_announce(w.c, w.p3, NS(nsb, "z", NULL, NULL)) ==
                       MOQR_OK);
        MOQ_TEST_CHECK(moqr_core_announce(w.c, w.p2, NS(nsb, "a", NULL, NULL)) ==
                       MOQR_OK);
        moqr_intent_t its[8];
        MOQ_TEST_CHECK_EQ_SIZE(moqr_core_poll_intents(w.c, its, 8), 0);
        MOQ_TEST_CHECK(moqr_core_unannounce(w.c, w.p2, NS(nsb, "a", NULL, NULL)) ==
                       MOQR_OK);
        MOQ_TEST_CHECK(moqr_core_announce(w.c, w.p1, NS(nsb, "a", NULL, NULL)) ==
                       MOQR_OK);
        memset(its, 0, sizeof(its));
        MOQ_TEST_CHECK_EQ_SIZE(moqr_core_poll_intents(w.c, its, 8), 1);
        MOQ_TEST_CHECK(its[0].kind == MOQR_INTENT_UPSTREAM_SUBSCRIBE &&
                       its[0].binding_cookie == 1 &&
                       moqr_track_eq(its[0].track, w.th) &&
                       its[0].track_gen > w.g2);
        uint64_t g1 = its[0].track_gen;
        uint32_t d[4];
        MOQ_TEST_CHECK_EQ_SIZE(list_depths(w.c, w.t, d, 4), 2);
        MOQ_TEST_CHECK(d[0] == 2 && d[1] == 1);
        MOQ_TEST_CHECK(moqr_core_internal_source_live(w.c, w.th, g1));
        MOQ_TEST_CHECK(w.t->state == (ok ? R_TRACK_ACTIVE : R_TRACK_PENDING));
        MOQ_TEST_CHECK(moqr_core_upstream_ok(w.c, w.th, g1, 6, false, 0, 0) ==
                       MOQR_OK);
        size_t total = 0;
        size_t accepts = drain_kind(w.c, MOQR_INTENT_ACCEPT_SUB, NULL, 0, &total);
        MOQ_TEST_CHECK_EQ_SIZE(accepts, ok ? 0u : 1u);   /* answered once */
        MOQ_TEST_CHECK(moqr_core_internal_source_leads(w.c, w.th, ok ? w.g2 : g1));
        failures += late_close(&w);
    }
    MOQ_TEST_PASS("late_announce_subscribes");
    return failures;
}

/* A push-sourced track with a subscription owes a late SUBSCRIBE too (one
 * with no subscription owes none): the pull source joins behind the
 * PUBLISH, which keeps leading. When the PUBLISH ends after the last
 * subscriber left, the pull source left leading lingers out. */
static int
test_late_announce_push(void)
{
    int failures = 0;
    ca_t a;
    ca_init(&a);
    moqr_core_t *c = mkcore(&a, 4, 16);
    moqr_binding_t pp, p1;
    MOQ_TEST_CHECK(moqr_core_binding_open(c, 4, &pp) == MOQR_OK);
    MOQ_TEST_CHECK(moqr_core_binding_open(c, 1, &p1) == MOQR_OK);
    moq_bytes_t nsb[3];
    moqr_track_t th;
    MOQ_TEST_CHECK(moqr_core_publish_open(c, pp, NS(nsb, "a", "b", NULL), B("x"),
                                          7, &th) == MOQR_OK);
    drain_all(c);
    uint64_t gp = 0;
    MOQ_TEST_CHECK(moqr_core_track_current_generation(c, th, &gp) == MOQR_OK);
    /* With no subscription the track is owed nothing. */
    MOQ_TEST_CHECK(moqr_core_announce(c, p1, NS(nsb, "a", NULL, NULL)) == MOQR_OK);
    moqr_intent_t its[8];
    MOQ_TEST_CHECK_EQ_SIZE(moqr_core_poll_intents(c, its, 8), 0);
    MOQ_TEST_CHECK(moqr_core_unannounce(c, p1, NS(nsb, "a", NULL, NULL)) == MOQR_OK);
    moqr_binding_t sb;
    MOQ_TEST_CHECK(moqr_core_binding_open(c, 9, &sb) == MOQR_OK);
    moqr_subscribe_req_t rq;
    moqr_subscribe_req_init(&rq);
    rq.ns = NS(nsb, "a", "b", NULL);
    rq.name = B("x");
    rq.cookie = 21;
    moqr_sub_t sub;
    MOQ_TEST_CHECK(moqr_core_subscribe(c, sb, &rq, &sub) == MOQR_OK);
    drain_all(c);
    MOQ_TEST_CHECK(moqr_core_announce(c, p1, NS(nsb, "a", NULL, NULL)) == MOQR_OK);
    memset(its, 0, sizeof(its));
    MOQ_TEST_CHECK_EQ_SIZE(moqr_core_poll_intents(c, its, 8), 1);
    MOQ_TEST_CHECK(its[0].kind == MOQR_INTENT_UPSTREAM_SUBSCRIBE &&
                   its[0].binding_cookie == 1 && moqr_track_eq(its[0].track, th));
    MOQ_TEST_CHECK(moqr_core_upstream_ok(c, th, its[0].track_gen, 6, false, 0, 0) ==
                   MOQR_OK);
    MOQ_TEST_CHECK(moqr_core_internal_source_leads(c, th, gp));
    uint64_t gl = its[0].track_gen;
    MOQ_TEST_CHECK(!moqr_core_internal_source_leads(c, th, gl));
    drain_all(c);
    MOQ_TEST_CHECK(ing(c, &a, th, 0, 0) == MOQR_OK);   /* kept WARM */
    MOQ_TEST_CHECK(moqr_core_unsubscribe(c, sub, 10) == MOQR_OK);
    MOQ_TEST_CHECK(moqr_core_source_finish(
        c, th, gp, pd_local(MOQR_PD_TRACK_ENDED), 11) == MOQR_OK);
    MOQ_TEST_CHECK(moqr_core_internal_source_leads(c, th, gl));
    MOQ_TEST_CHECK(moqr_core_next_deadline_us(c) == 0);   /* arm at once */
    MOQ_TEST_CHECK(moqr_core_tick(c, 20) == MOQR_OK);
    MOQ_TEST_CHECK_EQ_SIZE(moqr_core_poll_intents(c, its, 8), 0);
    MOQ_TEST_CHECK(moqr_core_tick(c, 20 + 1000) == MOQR_OK);
    memset(its, 0, sizeof(its));
    MOQ_TEST_CHECK_EQ_SIZE(moqr_core_poll_intents(c, its, 8), 1);
    MOQ_TEST_CHECK(its[0].kind == MOQR_INTENT_UPSTREAM_UNSUBSCRIBE &&
                   its[0].binding_cookie == 1 && its[0].track_gen == gl);
    moqr_core_destroy(c);
    MOQ_TEST_CHECK_EQ_INT((int)a.live, 0);
    MOQ_TEST_PASS("late_announce_push");
    return failures;
}

/* WARM and held rendezvous tracks have no live source: an announce sends
 * them nothing at once (the rejoin and the rendezvous resume do). A core of
 * several shards, and a mirrored shard's announce, send none either. */
static int
test_late_announce_untouched(void)
{
    int failures = 0;
    /* WARM */
    late_t w;
    failures += late_open(&w, true);
    MOQ_TEST_CHECK(ing(w.c, &w.a, w.th, 0, 0) == MOQR_OK);
    moqr_sub_t sub = MOQR_SUB_INVALID;
    MOQ_TEST_CHECK(moqr_core_sub_find(w.c, w.sb, 21, &sub) == MOQR_OK);
    MOQ_TEST_CHECK(moqr_core_unsubscribe(w.c, sub, 10) == MOQR_OK);
    MOQ_TEST_CHECK(moqr_core_tick(w.c, 10 + 1000) == MOQR_OK);
    MOQ_TEST_CHECK(w.t->state == R_TRACK_WARM);
    drain_all(w.c);
    moq_bytes_t nsb[3];
    MOQ_TEST_CHECK(moqr_core_announce(w.c, w.p1, NS(nsb, "a", NULL, NULL)) ==
                   MOQR_OK);
    moqr_intent_t its[8];
    MOQ_TEST_CHECK_EQ_SIZE(moqr_core_poll_intents(w.c, its, 8), 0);
    failures += late_close(&w);
    /* rendezvous */
    ca_t a;
    ca_init(&a);
    moqr_core_t *c = mkcore(&a, 4, 16);
    moqr_binding_t p1, sb;
    MOQ_TEST_CHECK(moqr_core_binding_open(c, 1, &p1) == MOQR_OK);
    MOQ_TEST_CHECK(moqr_core_binding_open(c, 9, &sb) == MOQR_OK);
    moqr_subscribe_req_t rq;
    moqr_subscribe_req_init(&rq);
    rq.ns = NS(nsb, "a", "b", NULL);
    rq.name = B("x");
    rq.cookie = 21;
    rq.rendezvous = true;
    rq.rendezvous_deadline_us = 1000000;
    MOQ_TEST_CHECK(moqr_core_subscribe(c, sb, &rq, &sub) == MOQR_OK);
    MOQ_TEST_CHECK(moqr_core_announce(c, p1, NS(nsb, "a", NULL, NULL)) == MOQR_OK);
    MOQ_TEST_CHECK_EQ_SIZE(moqr_core_poll_intents(c, its, 8), 0);
    moqr_core_destroy(c);
    MOQ_TEST_CHECK_EQ_INT((int)a.live, 0);
    /* several shards; a mirrored shard's announce */
    for (int row = 0; row < 2; row++) {
        ca_init(&a);
        moqr_core_relay_cfg_t cfg;
        moqr_core_relay_cfg_init_sized(&cfg, sizeof(cfg), &a.vt);
        cfg.max_tracks = 4;
        cfg.max_ns_nodes = 16;
        cfg.log_budget.max_groups = 4;
        cfg.log_budget.max_bytes = 1 << 20;
        if (row == 0) cfg.shard_count = 2;
        c = NULL;
        MOQ_TEST_CHECK(moqr_core_create(&cfg, &c) == MOQR_OK);
        moqr_binding_t p2, pm;
        MOQ_TEST_CHECK(moqr_core_binding_open(c, 2, &p2) == MOQR_OK);
        MOQ_TEST_CHECK(moqr_core_binding_open(
                           c, row == 1 ? MOQR_SHARD_COOKIE_BASE + 1 : 1, &pm) ==
                       MOQR_OK);
        MOQ_TEST_CHECK(moqr_core_binding_open(c, 9, &sb) == MOQR_OK);
        MOQ_TEST_CHECK(moqr_core_announce(c, p2, NS(nsb, "a", "b", NULL)) ==
                       MOQR_OK);
        moqr_subscribe_req_init(&rq);
        rq.ns = NS(nsb, "a", "b", NULL);
        rq.name = B("x");
        rq.cookie = 21;
        MOQ_TEST_CHECK(moqr_core_subscribe(c, sb, &rq, &sub) == MOQR_OK);
        drain_all(c);
        MOQ_TEST_CHECK(moqr_core_announce(c, pm, NS(nsb, "a", NULL, NULL)) ==
                       MOQR_OK);
        MOQ_TEST_CHECK_EQ_SIZE(moqr_core_poll_intents(c, its, 8), 0);
        moqr_core_destroy(c);
        MOQ_TEST_CHECK_EQ_INT((int)a.live, 0);
    }
    MOQ_TEST_PASS("late_announce_untouched");
    return failures;
}

/* Late SUBSCRIBEs the intent ring cannot take when the announce is
 * accepted are sent by the tick once it has room; a track left out for
 * want of a source record is counted. */
static int
test_late_announce_deferred(void)
{
    int failures = 0;
    ca_t a;
    ca_init(&a);
    moqr_core_relay_cfg_t cfg;
    moqr_core_relay_cfg_init_sized(&cfg, sizeof(cfg), &a.vt);
    cfg.max_tracks = 2;
    cfg.max_subs = 2;
    cfg.max_ns_subs = 1;
    cfg.max_ns_nodes = 4;
    cfg.max_intents = 4;   /* the floor: max_ns_nodes == 4 */
    cfg.max_sources = 2;   /* one record per track, none spare */
    cfg.log_budget.max_groups = 4;
    cfg.log_budget.max_bytes = 1 << 20;
    moqr_core_t *c = NULL;
    MOQ_TEST_CHECK(moqr_core_create(&cfg, &c) == MOQR_OK);
    moqr_binding_t p1, p2, sb;
    MOQ_TEST_CHECK(moqr_core_binding_open(c, 1, &p1) == MOQR_OK);
    MOQ_TEST_CHECK(moqr_core_binding_open(c, 2, &p2) == MOQR_OK);
    MOQ_TEST_CHECK(moqr_core_binding_open(c, 9, &sb) == MOQR_OK);
    moq_bytes_t nsb[3];
    MOQ_TEST_CHECK(moqr_core_announce(c, p2, NS(nsb, "a", "b", NULL)) == MOQR_OK);
    moqr_subscribe_req_t rq;
    moqr_subscribe_req_init(&rq);
    rq.ns = NS(nsb, "a", "b", NULL);
    rq.name = B("x");
    rq.cookie = 21;
    moqr_sub_t sub;
    MOQ_TEST_CHECK(moqr_core_subscribe(c, sb, &rq, &sub) == MOQR_OK);
    drain_all(c);
    /* No spare record: the late SUBSCRIBE is declined and counted. */
    MOQ_TEST_CHECK(moqr_core_announce(c, p1, NS(nsb, "a", NULL, NULL)) == MOQR_OK);
    moqr_intent_t its[8];
    MOQ_TEST_CHECK_EQ_SIZE(moqr_core_poll_intents(c, its, 8), 0);
    MOQ_TEST_CHECK_EQ_U64(c->refusals[MOQR_REFUSE_SOURCES], 1);
    moqr_core_destroy(c);
    MOQ_TEST_CHECK_EQ_INT((int)a.live, 0);

    /* Room in the pool, none in the ring: the tick sends it. */
    ca_init(&a);
    cfg.alloc = &a.vt;
    cfg.max_sources = 4;
    c = NULL;
    MOQ_TEST_CHECK(moqr_core_create(&cfg, &c) == MOQR_OK);
    MOQ_TEST_CHECK(moqr_core_binding_open(c, 1, &p1) == MOQR_OK);
    MOQ_TEST_CHECK(moqr_core_binding_open(c, 2, &p2) == MOQR_OK);
    MOQ_TEST_CHECK(moqr_core_binding_open(c, 9, &sb) == MOQR_OK);
    MOQ_TEST_CHECK(moqr_core_announce(c, p2, NS(nsb, "a", "b", NULL)) == MOQR_OK);
    rq.cookie = 21;
    MOQ_TEST_CHECK(moqr_core_subscribe(c, sb, &rq, &sub) == MOQR_OK);
    drain_all(c);
    moq_bytes_t q[1] = { B("q") };
    moqr_subscribe_req_t fill;
    moqr_subscribe_req_init(&fill);
    fill.ns = (moqr_ns_t){ .parts = q, .count = 1 };
    fill.name = B("none");
    for (uint64_t k = 0; k < 3; k++) {   /* three refusals ... */
        fill.cookie = 30 + k;
        MOQ_TEST_CHECK(moqr_core_subscribe(c, sb, &fill, &sub) == MOQR_OK);
    }
    /* ... and a watcher's NS_FOUND for (a, b) fill the ring; (a) is no
     * namespace it watches, so the announce itself needs no room. */
    MOQ_TEST_CHECK(moqr_core_ns_subscribe(c, sb, NS(nsb, "a", "b", NULL), 900) ==
                   MOQR_OK);
    MOQ_TEST_CHECK(moqr_core_announce(c, p1, NS(nsb, "a", NULL, NULL)) == MOQR_OK);
    MOQ_TEST_CHECK(c->late_owed_any);
    drain_all(c);
    MOQ_TEST_CHECK(moqr_core_tick(c, 5) == MOQR_OK);
    memset(its, 0, sizeof(its));
    MOQ_TEST_CHECK_EQ_SIZE(moqr_core_poll_intents(c, its, 8), 1);
    MOQ_TEST_CHECK(its[0].kind == MOQR_INTENT_UPSTREAM_SUBSCRIBE &&
                   its[0].binding_cookie == 1);
    MOQ_TEST_CHECK(!c->late_owed_any);
    MOQ_TEST_CHECK(moqr_core_tick(c, 6) == MOQR_OK);
    MOQ_TEST_CHECK_EQ_SIZE(moqr_core_poll_intents(c, its, 8), 0);   /* once */
    moqr_core_destroy(c);
    MOQ_TEST_CHECK_EQ_INT((int)a.live, 0);
    MOQ_TEST_PASS("late_announce_deferred");
    return failures;
}


/* A core of ring 4 with p2 announcing (a, b), sb subscribed to (a, b)/x and
 * (a, b)/y, and the ring then filled (three refusals and a watcher's
 * NS_FOUND), so p1's announce of (a) owes both its late SUBSCRIBEs. */
typedef struct owed {
    ca_t a;
    moqr_core_t *c;
    moqr_binding_t p1, p2, sb;
    moqr_track_t tx, ty;
    uint64_t gx2;
} owed_t;

static int
owed_open(owed_t *w)
{
    int failures = 0;
    memset(w, 0, sizeof(*w));
    ca_init(&w->a);
    moqr_core_relay_cfg_t cfg;
    moqr_core_relay_cfg_init_sized(&cfg, sizeof(cfg), &w->a.vt);
    cfg.max_tracks = 2;
    cfg.max_subs = 2;
    cfg.max_ns_subs = 1;
    cfg.max_ns_nodes = 4;
    cfg.max_intents = 4;   /* the floor: max_ns_nodes == 4 */
    cfg.log_budget.max_groups = 4;
    cfg.log_budget.max_bytes = 1 << 20;
    MOQ_TEST_CHECK(moqr_core_create(&cfg, &w->c) == MOQR_OK);
    MOQ_TEST_CHECK(moqr_core_binding_open(w->c, 1, &w->p1) == MOQR_OK);
    MOQ_TEST_CHECK(moqr_core_binding_open(w->c, 2, &w->p2) == MOQR_OK);
    MOQ_TEST_CHECK(moqr_core_binding_open(w->c, 9, &w->sb) == MOQR_OK);
    moq_bytes_t nsb[3];
    MOQ_TEST_CHECK(moqr_core_announce(w->c, w->p2, NS(nsb, "a", "b", NULL)) ==
                   MOQR_OK);
    moqr_subscribe_req_t rq;
    moqr_subscribe_req_init(&rq);
    rq.ns = NS(nsb, "a", "b", NULL);
    moqr_sub_t sub;
    moqr_intent_t its[8];
    for (int k = 0; k < 2; k++) {
        rq.name = B(k == 0 ? "x" : "y");
        rq.cookie = 21 + (uint64_t)k;
        MOQ_TEST_CHECK(moqr_core_subscribe(w->c, w->sb, &rq, &sub) == MOQR_OK);
        memset(its, 0, sizeof(its));
        MOQ_TEST_CHECK_EQ_SIZE(moqr_core_poll_intents(w->c, its, 8), 1);
        if (k == 0) {
            w->tx = its[0].track;
            w->gx2 = its[0].track_gen;
        } else {
            w->ty = its[0].track;
        }
    }
    moq_bytes_t q[1] = { B("q") };
    moqr_subscribe_req_t fill;
    moqr_subscribe_req_init(&fill);
    fill.ns = (moqr_ns_t){ .parts = q, .count = 1 };
    fill.name = B("none");
    for (uint64_t k = 0; k < 3; k++) {
        fill.cookie = 30 + k;
        MOQ_TEST_CHECK(moqr_core_subscribe(w->c, w->sb, &fill, &sub) == MOQR_OK);
    }
    MOQ_TEST_CHECK(moqr_core_ns_subscribe(w->c, w->sb, NS(nsb, "a", "b", NULL),
                                          900) == MOQR_OK);
    MOQ_TEST_CHECK(moqr_core_announce(w->c, w->p1, NS(nsb, "a", NULL, NULL)) ==
                   MOQR_OK);
    MOQ_TEST_CHECK(w->c->late_owed_any);
    MOQ_TEST_CHECK(moqr_core_next_deadline_us(w->c) == 0);
    return failures;
}

/* Late SUBSCRIBEs owed for room are not sent once the announce is
 * withdrawn, force-withdrawn, or its session closes. */
static int
test_late_owed_cleared(void)
{
    int failures = 0;
    for (int how = 0; how < 3; how++) {
        owed_t w;
        failures += owed_open(&w);
        moq_bytes_t nsb[3];
        if (how == 0) {
            MOQ_TEST_CHECK(moqr_core_unannounce(w.c, w.p1, NS(nsb, "a", NULL, NULL)) ==
                           MOQR_OK);
        } else if (how == 1) {
            MOQ_TEST_CHECK(moqr_core_binding_close(w.c, w.p1, 5) == MOQR_OK);
        } else {
            moqr_result_t rc = moqr_core_force_withdraw(
                w.c, NS(nsb, "a", NULL, NULL), 0x10, 5);
            MOQ_TEST_CHECK(rc == MOQR_OK || rc == MOQR_ERR_WOULD_BLOCK);
        }
        drain_all(w.c);
        MOQ_TEST_CHECK(moqr_core_tick(w.c, 6) == MOQR_OK);
        size_t total = 0;
        MOQ_TEST_CHECK_EQ_SIZE(drain_kind(w.c, MOQR_INTENT_UPSTREAM_SUBSCRIBE,
                                          NULL, 0, &total), 0);
        MOQ_TEST_CHECK(!w.c->late_owed_any);
        moqr_core_destroy(w.c);
        MOQ_TEST_CHECK_EQ_INT((int)w.a.live, 0);
    }
    MOQ_TEST_PASS("late_owed_cleared");
    return failures;
}

/* A resumed pass goes on from where the last one stopped: a track already
 * sent its late SUBSCRIBE is not sent it again, even when that source was
 * refused in between. */
static int
test_late_owed_resumes(void)
{
    int failures = 0;
    owed_t w;
    failures += owed_open(&w);
    /* One slot frees: x's late SUBSCRIBE goes, y's stays owed. */
    moqr_intent_t its[8];
    MOQ_TEST_CHECK_EQ_SIZE(moqr_core_poll_intents(w.c, its, 1), 1);
    MOQ_TEST_CHECK(moqr_core_tick(w.c, 5) == MOQR_OK);
    MOQ_TEST_CHECK(w.c->late_owed_any);
    memset(its, 0, sizeof(its));
    MOQ_TEST_CHECK_EQ_SIZE(moqr_core_poll_intents(w.c, its, 8), 4);
    MOQ_TEST_CHECK(its[3].kind == MOQR_INTENT_UPSTREAM_SUBSCRIBE &&
                   its[3].binding_cookie == 1 && moqr_track_eq(its[3].track, w.tx));
    MOQ_TEST_CHECK(moqr_core_upstream_error(w.c, w.tx, its[3].track_gen, 0x10, 5) ==
                   MOQR_OK);
    MOQ_TEST_CHECK(moqr_core_tick(w.c, 6) == MOQR_OK);
    memset(its, 0, sizeof(its));
    MOQ_TEST_CHECK_EQ_SIZE(moqr_core_poll_intents(w.c, its, 8), 1);
    MOQ_TEST_CHECK(its[0].kind == MOQR_INTENT_UPSTREAM_SUBSCRIBE &&
                   its[0].binding_cookie == 1 && moqr_track_eq(its[0].track, w.ty));
    MOQ_TEST_CHECK(!w.c->late_owed_any);
    MOQ_TEST_CHECK(moqr_core_tick(w.c, 7) == MOQR_OK);
    MOQ_TEST_CHECK_EQ_SIZE(moqr_core_poll_intents(w.c, its, 8), 0);
    moqr_core_destroy(w.c);
    MOQ_TEST_CHECK_EQ_INT((int)w.a.live, 0);
    MOQ_TEST_PASS("late_owed_resumes");
    return failures;
}

/* A track sourced by a mirrored shard's announce keeps its one source: a
 * later local announce sends it nothing. And a track already holding
 * max_ns_nodes live sources -- sessions announcing and withdrawing the same
 * prefix in turn -- declines the next, counted. */
static int
test_late_announce_limits(void)
{
    int failures = 0;
    ca_t a;
    ca_init(&a);
    moqr_core_t *c = mkcore(&a, 4, 16);
    moqr_binding_t pm, p1, sb;
    MOQ_TEST_CHECK(moqr_core_binding_open(c, MOQR_SHARD_COOKIE_BASE + 1, &pm) ==
                   MOQR_OK);
    MOQ_TEST_CHECK(moqr_core_binding_open(c, 1, &p1) == MOQR_OK);
    MOQ_TEST_CHECK(moqr_core_binding_open(c, 9, &sb) == MOQR_OK);
    moq_bytes_t nsb[3];
    MOQ_TEST_CHECK(moqr_core_announce(c, pm, NS(nsb, "a", "b", NULL)) == MOQR_OK);
    moqr_subscribe_req_t rq;
    moqr_subscribe_req_init(&rq);
    rq.ns = NS(nsb, "a", "b", NULL);
    rq.name = B("x");
    rq.cookie = 21;
    moqr_sub_t sub;
    MOQ_TEST_CHECK(moqr_core_subscribe(c, sb, &rq, &sub) == MOQR_OK);
    drain_all(c);
    MOQ_TEST_CHECK(moqr_core_announce(c, p1, NS(nsb, "a", NULL, NULL)) == MOQR_OK);
    moqr_intent_t its[8];
    MOQ_TEST_CHECK_EQ_SIZE(moqr_core_poll_intents(c, its, 8), 0);
    moqr_core_destroy(c);
    MOQ_TEST_CHECK_EQ_INT((int)a.live, 0);

    ca_init(&a);
    moqr_core_relay_cfg_t cfg;
    moqr_core_relay_cfg_init_sized(&cfg, sizeof(cfg), &a.vt);
    cfg.max_tracks = 4;
    cfg.max_ns_nodes = 4;   /* the cap: four live sources */
    cfg.log_budget.max_groups = 4;
    cfg.log_budget.max_bytes = 1 << 20;
    c = NULL;
    MOQ_TEST_CHECK(moqr_core_create(&cfg, &c) == MOQR_OK);
    moqr_binding_t p2, ps[4];
    MOQ_TEST_CHECK(moqr_core_binding_open(c, 2, &p2) == MOQR_OK);
    MOQ_TEST_CHECK(moqr_core_binding_open(c, 9, &sb) == MOQR_OK);
    MOQ_TEST_CHECK(moqr_core_announce(c, p2, NS(nsb, "a", "b", NULL)) == MOQR_OK);
    rq.cookie = 21;
    MOQ_TEST_CHECK(moqr_core_subscribe(c, sb, &rq, &sub) == MOQR_OK);
    drain_all(c);
    for (uint32_t k = 0; k < 4; k++) {
        MOQ_TEST_CHECK(moqr_core_binding_open(c, 10 + k, &ps[k]) == MOQR_OK);
        MOQ_TEST_CHECK(moqr_core_announce(c, ps[k], NS(nsb, "a", NULL, NULL)) ==
                       MOQR_OK);
        size_t total = 0;
        MOQ_TEST_CHECK_EQ_SIZE(drain_kind(c, MOQR_INTENT_UPSTREAM_SUBSCRIBE,
                                          NULL, 0, &total), k < 3 ? 1u : 0u);
        MOQ_TEST_CHECK(moqr_core_unannounce(c, ps[k], NS(nsb, "a", NULL, NULL)) ==
                       MOQR_OK);
    }
    MOQ_TEST_CHECK_EQ_U64(c->refusals[MOQR_REFUSE_SOURCES], 1);
    moqr_core_destroy(c);
    MOQ_TEST_CHECK_EQ_INT((int)a.live, 0);
    MOQ_TEST_PASS("late_announce_limits");
    return failures;
}


/* -- Re-opening a source set ---------------------------------------------- */

/* A WARM rejoin re-opens the track's sources at every matching publisher,
 * longest first; the subscriber waits for one to be Established, and the
 * first upstream OK, from whichever publisher, accepts it. */
static int
test_warm_rejoin_fans_out(void)
{
    int failures = 0;
    late_t w;
    failures += late_open(&w, true);
    moq_bytes_t nsb[3];
    MOQ_TEST_CHECK(moqr_core_announce(w.c, w.p1, NS(nsb, "a", NULL, NULL)) ==
                   MOQR_OK);
    moqr_intent_t its[8];
    memset(its, 0, sizeof(its));
    MOQ_TEST_CHECK_EQ_SIZE(moqr_core_poll_intents(w.c, its, 8), 1);   /* late */
    MOQ_TEST_CHECK(moqr_core_upstream_ok(w.c, w.th, its[0].track_gen, 6, false,
                                         0, 0) == MOQR_OK);
    MOQ_TEST_CHECK(ing(w.c, &w.a, w.th, 0, 0) == MOQR_OK);   /* kept WARM */
    moqr_sub_t sub = MOQR_SUB_INVALID;
    MOQ_TEST_CHECK(moqr_core_sub_find(w.c, w.sb, 21, &sub) == MOQR_OK);
    MOQ_TEST_CHECK(moqr_core_unsubscribe(w.c, sub, 10) == MOQR_OK);
    MOQ_TEST_CHECK(moqr_core_tick(w.c, 10 + 1000) == MOQR_OK);
    MOQ_TEST_CHECK(w.t->state == R_TRACK_WARM);
    drain_all(w.c);
    moqr_subscribe_req_t rq;
    moqr_subscribe_req_init(&rq);
    rq.ns = NS(nsb, "a", "b", NULL);
    rq.name = B("x");
    rq.cookie = 22;
    MOQ_TEST_CHECK(moqr_core_subscribe(w.c, w.sb, &rq, &sub) == MOQR_OK);
    memset(its, 0, sizeof(its));
    MOQ_TEST_CHECK_EQ_SIZE(moqr_core_poll_intents(w.c, its, 8), 2);
    MOQ_TEST_CHECK(its[0].kind == MOQR_INTENT_UPSTREAM_SUBSCRIBE &&
                   its[0].binding_cookie == 2);
    MOQ_TEST_CHECK(its[1].kind == MOQR_INTENT_UPSTREAM_SUBSCRIBE &&
                   its[1].binding_cookie == 1);
    uint32_t d[4];
    MOQ_TEST_CHECK_EQ_SIZE(list_depths(w.c, w.t, d, 4), 2);
    MOQ_TEST_CHECK(d[0] == 2 && d[1] == 1);
    MOQ_TEST_CHECK(w.t->state == R_TRACK_PENDING);
    moqr_sub_state_t st = MOQR_SUB_ACTIVE;
    MOQ_TEST_CHECK(moqr_core_sub_state(w.c, sub, &st) == MOQR_OK &&
                   st == MOQR_SUB_PARKED);
    /* The shorter publisher answers first: its OK is the Established
     * upstream the ACCEPT_SUB needs. */
    MOQ_TEST_CHECK(moqr_core_upstream_ok(w.c, w.th, its[1].track_gen, 7, true,
                                         0, 0) == MOQR_OK);
    memset(its, 0, sizeof(its));
    MOQ_TEST_CHECK_EQ_SIZE(moqr_core_poll_intents(w.c, its, 8), 1);
    MOQ_TEST_CHECK(its[0].kind == MOQR_INTENT_ACCEPT_SUB &&
                   its[0].cookie == 22 && its[0].has_largest);
    MOQ_TEST_CHECK(w.t->state == R_TRACK_ACTIVE);
    failures += late_close(&w);
    MOQ_TEST_PASS("warm_rejoin_fans_out");
    return failures;
}

/* When a binding close takes a track's last live source, the track fails
 * over to every other matching publisher, longest first -- the closing
 * session left out -- and its accepted subscriber stays. */
static int
test_failover_fans_out(void)
{
    int failures = 0;
    ca_t a;
    ca_init(&a);
    moqr_core_t *c = mkcore(&a, 4, 16);
    moqr_binding_t p1, p2, p3, sb;
    MOQ_TEST_CHECK(moqr_core_binding_open(c, 1, &p1) == MOQR_OK);
    MOQ_TEST_CHECK(moqr_core_binding_open(c, 2, &p2) == MOQR_OK);
    MOQ_TEST_CHECK(moqr_core_binding_open(c, 3, &p3) == MOQR_OK);
    MOQ_TEST_CHECK(moqr_core_binding_open(c, 9, &sb) == MOQR_OK);
    moq_bytes_t nsb[3];
    MOQ_TEST_CHECK(moqr_core_announce(c, p3, NS(nsb, "a", "b", "c")) == MOQR_OK);
    moqr_subscribe_req_t rq;
    moqr_subscribe_req_init(&rq);
    rq.ns = NS(nsb, "a", "b", "c");
    rq.name = B("x");
    rq.cookie = 21;
    moqr_sub_t sub;
    MOQ_TEST_CHECK(moqr_core_subscribe(c, sb, &rq, &sub) == MOQR_OK);
    moqr_intent_t its[8];
    memset(its, 0, sizeof(its));
    MOQ_TEST_CHECK_EQ_SIZE(moqr_core_poll_intents(c, its, 8), 1);
    moqr_track_t th = its[0].track;
    MOQ_TEST_CHECK(moqr_core_upstream_ok(c, th, its[0].track_gen, 5, false, 0, 0) ==
                   MOQR_OK);
    drain_all(c);
    /* p1 and p2 announce later; their late SUBSCRIBEs are refused, so p3
     * stays the only source. */
    MOQ_TEST_CHECK(moqr_core_announce(c, p1, NS(nsb, "a", NULL, NULL)) == MOQR_OK);
    MOQ_TEST_CHECK(moqr_core_announce(c, p2, NS(nsb, "a", "b", NULL)) == MOQR_OK);
    memset(its, 0, sizeof(its));
    MOQ_TEST_CHECK_EQ_SIZE(moqr_core_poll_intents(c, its, 8), 2);
    for (int k = 0; k < 2; k++) {
        MOQ_TEST_CHECK(moqr_core_upstream_error(c, th, its[k].track_gen, 0x10, 5) ==
                       MOQR_OK);
    }
    drain_all(c);
    MOQ_TEST_CHECK(moqr_core_binding_close(c, p3, 6) == MOQR_OK);
    memset(its, 0, sizeof(its));
    MOQ_TEST_CHECK_EQ_SIZE(moqr_core_poll_intents(c, its, 8), 2);
    MOQ_TEST_CHECK(its[0].kind == MOQR_INTENT_UPSTREAM_SUBSCRIBE &&
                   its[0].binding_cookie == 2);
    MOQ_TEST_CHECK(its[1].kind == MOQR_INTENT_UPSTREAM_SUBSCRIBE &&
                   its[1].binding_cookie == 1);
    moqr_sub_state_t st;
    MOQ_TEST_CHECK(moqr_core_sub_state(c, sub, &st) == MOQR_OK &&
                   st == MOQR_SUB_ACTIVE);
    moqr_core_destroy(c);
    MOQ_TEST_CHECK_EQ_INT((int)a.live, 0);
    MOQ_TEST_PASS("failover_fans_out");
    return failures;
}

/* Force-withdraw of the only publisher a PENDING track waits on, before it
 * answers: a WARM rejoin's parked subscriber is refused with the withdrawal's
 * code, and a subscriber kept through a failover ends with TRACK_ENDED --
 * neither is left with no source and no terminal. */
static int
test_force_withdraw_after_rejoin(void)
{
    int failures = 0;
    late_t w;
    failures += late_open(&w, true);
    MOQ_TEST_CHECK(ing(w.c, &w.a, w.th, 0, 0) == MOQR_OK);   /* kept WARM */
    moqr_sub_t sub = MOQR_SUB_INVALID;
    MOQ_TEST_CHECK(moqr_core_sub_find(w.c, w.sb, 21, &sub) == MOQR_OK);
    MOQ_TEST_CHECK(moqr_core_unsubscribe(w.c, sub, 10) == MOQR_OK);
    MOQ_TEST_CHECK(moqr_core_tick(w.c, 10 + 1000) == MOQR_OK);
    drain_all(w.c);
    moq_bytes_t nsb[3];
    moqr_subscribe_req_t rq;
    moqr_subscribe_req_init(&rq);
    rq.ns = NS(nsb, "a", "b", NULL);
    rq.name = B("x");
    rq.cookie = 22;
    MOQ_TEST_CHECK(moqr_core_subscribe(w.c, w.sb, &rq, &sub) == MOQR_OK);
    drain_all(w.c);   /* the rejoin's SUBSCRIBE to p2 */
    MOQ_TEST_CHECK(w.t->state == R_TRACK_PENDING);
    MOQ_TEST_CHECK(moqr_core_force_withdraw(w.c, NS(nsb, "a", "b", NULL), 0x12,
                                            20) == MOQR_OK);
    moqr_intent_t its[8];
    memset(its, 0, sizeof(its));
    size_t n = moqr_core_poll_intents(w.c, its, 8);
    bool done = false;
    for (size_t i = 0; i < n; i++) {
        done = done || (its[i].kind == MOQR_INTENT_REJECT_SUB &&
                        its[i].cookie == 22 && its[i].error_code == 0x12);
    }
    MOQ_TEST_CHECK(done);
    MOQ_TEST_CHECK(moqr_core_sub_state(w.c, sub, &(moqr_sub_state_t){0}) ==
                   MOQR_ERR_STALE_HANDLE);
    failures += late_close(&w);

    /* Accepted, then kept through a failover to p1 while it answers. */
    failures += late_open(&w, true);
    MOQ_TEST_CHECK(moqr_core_announce(w.c, w.p1, NS(nsb, "a", NULL, NULL)) ==
                   MOQR_OK);
    memset(its, 0, sizeof(its));
    MOQ_TEST_CHECK_EQ_SIZE(moqr_core_poll_intents(w.c, its, 8), 1);   /* late */
    MOQ_TEST_CHECK(moqr_core_upstream_error(w.c, w.th, its[0].track_gen, 0x10,
                                            21) == MOQR_OK);
    MOQ_TEST_CHECK(moqr_core_binding_close(w.c, w.p2, 22) == MOQR_OK);
    memset(its, 0, sizeof(its));
    MOQ_TEST_CHECK_EQ_SIZE(moqr_core_poll_intents(w.c, its, 8), 1);
    MOQ_TEST_CHECK(its[0].kind == MOQR_INTENT_UPSTREAM_SUBSCRIBE &&
                   its[0].binding_cookie == 1);
    MOQ_TEST_CHECK(w.t->state == R_TRACK_PENDING);
    MOQ_TEST_CHECK(moqr_core_sub_find(w.c, w.sb, 21, &sub) == MOQR_OK);
    /* No parked subscriber, but an accepted one: not cancellable. */
    MOQ_TEST_CHECK(moqr_core_upstream_cancel(w.c, w.th, its[0].track_gen, 22) ==
                   MOQR_ERR_WRONG_STATE);
    MOQ_TEST_CHECK(moqr_core_force_withdraw(w.c, NS(nsb, "a", NULL, NULL), 0x12,
                                            23) == MOQR_OK);
    memset(its, 0, sizeof(its));
    n = moqr_core_poll_intents(w.c, its, 8);
    done = false;
    for (size_t i = 0; i < n; i++) {
        done = done || (its[i].kind == MOQR_INTENT_SUB_DONE && its[i].cookie == 21 &&
                        its[i].pd.value == MOQR_PD_TRACK_ENDED);
    }
    MOQ_TEST_CHECK(done);
    MOQ_TEST_CHECK(moqr_core_sub_state(w.c, sub, &(moqr_sub_state_t){0}) ==
                   MOQR_ERR_STALE_HANDLE);
    failures += late_close(&w);
    MOQ_TEST_PASS("force_withdraw_after_rejoin");
    return failures;
}

/* A binding close that takes a track's last live source while one
 * subscriber still drains an earlier, finished source and another is parked
 * on the WARM rejoin: the parked one waits for the failover's answer -- the
 * publisher that refused is asked again -- or, with no publisher left, has
 * the refusal the track kept. The draining one keeps its owed terminal
 * either way, after the retained object. */
static int
test_close_parked_beside_draining(void)
{
    int failures = 0;
    for (int gone = 0; gone < 2; gone++) {   /* p1 still announced, withdrawn */
        late_t w;
        failures += late_open(&w, true);
        moq_bytes_t nsb[3];
        moqr_intent_t its[8];
        MOQ_TEST_CHECK(ing(w.c, &w.a, w.th, 0, 0) == MOQR_OK);
        MOQ_TEST_CHECK(moqr_core_source_finish(w.c, w.th, w.g2,
                                               pd_local(MOQR_PD_SUBSCRIPTION_ENDED),
                                               2) == MOQR_OK);
        drain_all(w.c);
        MOQ_TEST_CHECK(w.t->state == R_TRACK_WARM);
        moqr_sub_t drainer = MOQR_SUB_INVALID;
        MOQ_TEST_CHECK(moqr_core_sub_find(w.c, w.sb, 21, &drainer) == MOQR_OK);
        MOQ_TEST_CHECK(moqr_core_announce(w.c, w.p1, NS(nsb, "a", NULL, NULL)) ==
                       MOQR_OK);
        MOQ_TEST_CHECK_EQ_SIZE(moqr_core_poll_intents(w.c, its, 8), 0);
        moqr_subscribe_req_t rq;
        moqr_subscribe_req_init(&rq);
        rq.ns = NS(nsb, "a", "b", NULL);
        rq.name = B("x");
        rq.cookie = 22;
        moqr_sub_t parked = MOQR_SUB_INVALID;
        MOQ_TEST_CHECK(moqr_core_subscribe(w.c, w.p3, &rq, &parked) == MOQR_OK);
        memset(its, 0, sizeof(its));
        MOQ_TEST_CHECK_EQ_SIZE(moqr_core_poll_intents(w.c, its, 8), 2);
        MOQ_TEST_CHECK(its[1].kind == MOQR_INTENT_UPSTREAM_SUBSCRIBE &&
                       its[1].binding_cookie == 1);
        MOQ_TEST_CHECK(moqr_core_upstream_error(w.c, w.th, its[1].track_gen, 0x21,
                                                3) == MOQR_OK);
        MOQ_TEST_CHECK_EQ_SIZE(moqr_core_poll_intents(w.c, its, 8), 0);
        if (gone) {
            MOQ_TEST_CHECK(moqr_core_unannounce(w.c, w.p1, NS(nsb, "a", NULL, NULL)) ==
                           MOQR_OK);
        }
        MOQ_TEST_CHECK(moqr_core_binding_close(w.c, w.p2, 4) == MOQR_OK);
        memset(its, 0, sizeof(its));
        MOQ_TEST_CHECK_EQ_SIZE(moqr_core_poll_intents(w.c, its, 8), 1);
        moqr_sub_state_t st = MOQR_SUB_ACTIVE;
        if (!gone) {
            MOQ_TEST_CHECK(its[0].kind == MOQR_INTENT_UPSTREAM_SUBSCRIBE &&
                           its[0].binding_cookie == 1);
            MOQ_TEST_CHECK(moqr_core_sub_state(w.c, parked, &st) == MOQR_OK &&
                           st == MOQR_SUB_PARKED);
            MOQ_TEST_CHECK(moqr_core_upstream_ok(w.c, w.th, its[0].track_gen, 6,
                                                 false, 0, 0) == MOQR_OK);
            memset(its, 0, sizeof(its));
            MOQ_TEST_CHECK_EQ_SIZE(moqr_core_poll_intents(w.c, its, 8), 1);
            MOQ_TEST_CHECK(its[0].kind == MOQR_INTENT_ACCEPT_SUB &&
                           its[0].cookie == 22);
        } else {
            MOQ_TEST_CHECK(its[0].kind == MOQR_INTENT_REJECT_SUB &&
                           its[0].cookie == 22 && its[0].error_code == 0x21);
            MOQ_TEST_CHECK(w.t->state == R_TRACK_WARM);
        }
        /* The draining subscriber: its object, then its owed terminal. */
        MOQ_TEST_CHECK(moqr_core_sub_state(w.c, drainer, &st) == MOQR_OK &&
                       st == MOQR_SUB_ACTIVE);
        moqr_delivery_t d;
        MOQ_TEST_CHECK(moqr_core_next_delivery(w.c, w.sb, 5, &d) == MOQR_OK);
        MOQ_TEST_CHECK_EQ_U64(d.rec.group_id, 0);
        MOQ_TEST_CHECK(moqr_core_delivery_done(w.c, w.sb, MOQR_DELIVERY_DELIVERED,
                                               5) == MOQR_OK);
        (void)moqr_core_next_delivery(w.c, w.sb, 6, &d);
        memset(its, 0, sizeof(its));
        MOQ_TEST_CHECK_EQ_SIZE(moqr_core_poll_intents(w.c, its, 8), 1);
        MOQ_TEST_CHECK(its[0].kind == MOQR_INTENT_SUB_DONE && its[0].cookie == 21 &&
                       its[0].pd.value == MOQR_PD_SUBSCRIPTION_ENDED);
        failures += late_close(&w);
    }
    MOQ_TEST_PASS("close_parked_beside_draining");
    return failures;
}

/* Force-withdraw of the announce that sourced a WARM track purges it with
 * every subscriber answered: a request held there for a publisher is refused
 * with the withdrawal's code, and a subscriber still draining the finished
 * source ends with TRACK_ENDED. */
static int
test_force_withdraw_warm_track(void)
{
    int failures = 0;
    late_t w;
    failures += late_open(&w, true);
    moq_bytes_t nsb[3];
    moqr_intent_t its[8];
    MOQ_TEST_CHECK(ing(w.c, &w.a, w.th, 0, 0) == MOQR_OK);
    MOQ_TEST_CHECK(moqr_core_source_finish(w.c, w.th, w.g2,
                                           pd_local(MOQR_PD_SUBSCRIPTION_ENDED),
                                           2) == MOQR_OK);
    drain_all(w.c);
    MOQ_TEST_CHECK(w.t->state == R_TRACK_WARM);
    MOQ_TEST_CHECK(moqr_core_unannounce(w.c, w.p2, NS(nsb, "a", "b", NULL)) ==
                   MOQR_OK);
    drain_all(w.c);
    moqr_subscribe_req_t rq;
    moqr_subscribe_req_init(&rq);
    rq.ns = NS(nsb, "a", "b", NULL);
    rq.name = B("x");
    rq.cookie = 22;
    rq.rendezvous = true;
    rq.rendezvous_deadline_us = UINT64_MAX;
    moqr_sub_t held = MOQR_SUB_INVALID;
    MOQ_TEST_CHECK(moqr_core_subscribe(w.c, w.p3, &rq, &held) == MOQR_OK);
    MOQ_TEST_CHECK_EQ_SIZE(moqr_core_poll_intents(w.c, its, 8), 0);
    /* The publisher announces again; the withdrawal comes before a tick. */
    MOQ_TEST_CHECK(moqr_core_announce(w.c, w.p2, NS(nsb, "a", "b", NULL)) ==
                   MOQR_OK);
    drain_all(w.c);
    MOQ_TEST_CHECK(moqr_core_force_withdraw(w.c, NS(nsb, "a", "b", NULL), 0x12,
                                            3) == MOQR_OK);
    memset(its, 0, sizeof(its));
    size_t n = moqr_core_poll_intents(w.c, its, 8);
    bool refused = false, ended = false;
    for (size_t i = 0; i < n; i++) {
        refused = refused || (its[i].kind == MOQR_INTENT_REJECT_SUB &&
                              its[i].cookie == 22 && its[i].error_code == 0x12);
        ended = ended || (its[i].kind == MOQR_INTENT_SUB_DONE &&
                          its[i].cookie == 21 &&
                          its[i].pd.value == MOQR_PD_TRACK_ENDED);
    }
    MOQ_TEST_CHECK(refused && ended);
    MOQ_TEST_CHECK(track_resolve(w.c, w.th, NULL) == NULL);
    moqr_sub_state_t st;
    MOQ_TEST_CHECK(moqr_core_sub_state(w.c, held, &st) == MOQR_ERR_STALE_HANDLE);
    failures += late_close(&w);
    MOQ_TEST_PASS("force_withdraw_warm_track");
    return failures;
}

/* A failover leaves out every announce of the closing session, its shorter
 * one too; and a WARM rejoin whose SUBSCRIBEs the ring cannot take now is
 * refused with no change. */
static int
test_reopen_edges(void)
{
    int failures = 0;
    ca_t a;
    ca_init(&a);
    moqr_core_t *c = mkcore(&a, 4, 16);
    moqr_binding_t p2, p3, sb;
    MOQ_TEST_CHECK(moqr_core_binding_open(c, 2, &p2) == MOQR_OK);
    MOQ_TEST_CHECK(moqr_core_binding_open(c, 3, &p3) == MOQR_OK);
    MOQ_TEST_CHECK(moqr_core_binding_open(c, 9, &sb) == MOQR_OK);
    moq_bytes_t nsb[3];
    MOQ_TEST_CHECK(moqr_core_announce(c, p3, NS(nsb, "a", "b", "c")) == MOQR_OK);
    MOQ_TEST_CHECK(moqr_core_announce(c, p3, NS(nsb, "a", NULL, NULL)) == MOQR_OK);
    moqr_subscribe_req_t rq;
    moqr_subscribe_req_init(&rq);
    rq.ns = NS(nsb, "a", "b", "c");
    rq.name = B("x");
    rq.cookie = 21;
    moqr_sub_t sub;
    MOQ_TEST_CHECK(moqr_core_subscribe(c, sb, &rq, &sub) == MOQR_OK);
    moqr_intent_t its[8];
    memset(its, 0, sizeof(its));
    MOQ_TEST_CHECK_EQ_SIZE(moqr_core_poll_intents(c, its, 8), 1);
    moqr_track_t th = its[0].track;
    MOQ_TEST_CHECK(moqr_core_upstream_ok(c, th, its[0].track_gen, 5, false, 0, 0) ==
                   MOQR_OK);
    drain_all(c);
    MOQ_TEST_CHECK(moqr_core_announce(c, p2, NS(nsb, "a", "b", NULL)) == MOQR_OK);
    memset(its, 0, sizeof(its));
    MOQ_TEST_CHECK_EQ_SIZE(moqr_core_poll_intents(c, its, 8), 1);
    MOQ_TEST_CHECK(moqr_core_upstream_error(c, th, its[0].track_gen, 0x10, 5) ==
                   MOQR_OK);
    drain_all(c);
    MOQ_TEST_CHECK(moqr_core_binding_close(c, p3, 6) == MOQR_OK);
    memset(its, 0, sizeof(its));
    MOQ_TEST_CHECK_EQ_SIZE(moqr_core_poll_intents(c, its, 8), 1);
    MOQ_TEST_CHECK(its[0].kind == MOQR_INTENT_UPSTREAM_SUBSCRIBE &&
                   its[0].binding_cookie == 2);
    moqr_core_destroy(c);
    MOQ_TEST_CHECK_EQ_INT((int)a.live, 0);

    /* The rejoin's reservation: ring 4, three matching publishers. */
    ca_init(&a);
    moqr_core_relay_cfg_t cfg;
    moqr_core_relay_cfg_init_sized(&cfg, sizeof(cfg), &a.vt);
    cfg.max_tracks = 2;
    cfg.max_subs = 2;
    cfg.max_ns_subs = 1;
    cfg.max_ns_nodes = 4;
    cfg.max_intents = 4;   /* the floor: max_ns_nodes == 4 */
    cfg.linger_us = 1000;
    cfg.log_budget.max_groups = 4;
    cfg.log_budget.max_bytes = 1 << 20;
    c = NULL;
    MOQ_TEST_CHECK(moqr_core_create(&cfg, &c) == MOQR_OK);
    moqr_binding_t p1;
    MOQ_TEST_CHECK(moqr_core_binding_open(c, 1, &p1) == MOQR_OK);
    MOQ_TEST_CHECK(moqr_core_binding_open(c, 2, &p2) == MOQR_OK);
    MOQ_TEST_CHECK(moqr_core_binding_open(c, 3, &p3) == MOQR_OK);
    MOQ_TEST_CHECK(moqr_core_binding_open(c, 9, &sb) == MOQR_OK);
    MOQ_TEST_CHECK(moqr_core_announce(c, p1, NS(nsb, "a", NULL, NULL)) == MOQR_OK);
    MOQ_TEST_CHECK(moqr_core_announce(c, p2, NS(nsb, "a", "b", NULL)) == MOQR_OK);
    MOQ_TEST_CHECK(moqr_core_announce(c, p3, NS(nsb, "a", "b", "c")) == MOQR_OK);
    rq.ns = NS(nsb, "a", "b", "c");
    rq.cookie = 21;
    MOQ_TEST_CHECK(moqr_core_subscribe(c, sb, &rq, &sub) == MOQR_OK);
    memset(its, 0, sizeof(its));
    MOQ_TEST_CHECK_EQ_SIZE(moqr_core_poll_intents(c, its, 8), 3);
    th = its[0].track;
    MOQ_TEST_CHECK(moqr_core_upstream_ok(c, th, its[0].track_gen, 5, false, 0, 0) ==
                   MOQR_OK);
    MOQ_TEST_CHECK(ing(c, &a, th, 0, 0) == MOQR_OK);   /* kept WARM */
    MOQ_TEST_CHECK(moqr_core_unsubscribe(c, sub, 10) == MOQR_OK);
    MOQ_TEST_CHECK(moqr_core_tick(c, 10 + 1000) == MOQR_OK);
    drain_all(c);
    r_track_t *t = track_resolve(c, th, NULL);
    MOQ_TEST_CHECK(t != NULL && t->state == R_TRACK_WARM);
    moq_bytes_t q[1] = { B("q") };
    moqr_subscribe_req_t fill;
    moqr_subscribe_req_init(&fill);
    fill.ns = (moqr_ns_t){ .parts = q, .count = 1 };
    fill.name = B("none");
    fill.cookie = 30;
    MOQ_TEST_CHECK(moqr_core_subscribe(c, sb, &fill, &sub) == MOQR_OK);
    fill.cookie = 31;
    MOQ_TEST_CHECK(moqr_core_subscribe(c, sb, &fill, &sub) == MOQR_OK);
    moqr_core_stats_t st;
    moqr_core_get_stats(c, &st);
    uint32_t subs = st.subs;
    rq.cookie = 22;
    MOQ_TEST_CHECK(moqr_core_subscribe(c, sb, &rq, &sub) == MOQR_ERR_WOULD_BLOCK);
    moqr_core_get_stats(c, &st);
    MOQ_TEST_CHECK_EQ_U64(st.subs, subs);
    MOQ_TEST_CHECK(t->state == R_TRACK_WARM);
    MOQ_TEST_CHECK(track_src_provenance(c, t) != NULL);
    drain_all(c);
    MOQ_TEST_CHECK(moqr_core_subscribe(c, sb, &rq, &sub) == MOQR_OK);
    MOQ_TEST_CHECK_EQ_SIZE(moqr_core_poll_intents(c, its, 8), 3);
    moqr_core_destroy(c);
    MOQ_TEST_CHECK_EQ_INT((int)a.live, 0);
    MOQ_TEST_PASS("reopen_edges");
    return failures;
}

/* -- Who may still send a queued SUBSCRIBE_OK ---------------------------------- */

/* moqr_core_internal_ack_current: an accepted subscription may be answered
 * OK while its track has an Established source whose terminal has not begun
 * and whose session is not closing -- any such source, not only the one
 * whose OK accepted it. A parked subscription, a stale or failed one, or one
 * on a track left with no such source may not -- but one draining a source
 * that finished may: it is still owed what that source admitted. One that
 * failed stays failed when the last source then finishes: no acceptance,
 * none of the admitted objects, and its own terminal. A source not answered
 * yet does not latch (the core refuses its terminal), and neither latch
 * outlives its source record or its session's slot. */
static int
test_ack_authority(void)
{
    int failures = 0;
    two_t w;
    failures += two_open(&w);
    moqr_sub_t sub = w.sub;
    MOQ_TEST_CHECK(!moqr_core_internal_ack_current(w.c, sub));   /* parked */
    MOQ_TEST_CHECK(moqr_core_upstream_ok(w.c, w.th, w.gs, 5, false, 0, 0) ==
                   MOQR_OK);
    drain_all(w.c);
    MOQ_TEST_CHECK(moqr_core_internal_ack_current(w.c, sub));
    /* p1's terminal begins: nothing else is Established. */
    moqr_core_internal_source_ending(w.c, w.th, w.gs, false);
    MOQ_TEST_CHECK(!moqr_core_internal_ack_current(w.c, sub));
    /* p2 answers: its source authorizes the OK. */
    MOQ_TEST_CHECK(moqr_core_upstream_ok(w.c, w.th, w.gl, 6, false, 0, 0) ==
                   MOQR_OK);
    MOQ_TEST_CHECK(moqr_core_internal_ack_current(w.c, sub));
    moqr_core_internal_source_ending(w.c, w.th, w.gl, false);
    MOQ_TEST_CHECK(!moqr_core_internal_ack_current(w.c, sub));
    MOQ_TEST_CHECK(moqr_core_source_done(w.c, w.th, w.gs,
                                         pd_local(MOQR_PD_TRACK_ENDED), 7) ==
                   MOQR_OK);
    moqr_core_internal_source_ending(w.c, w.th, w.gs, false);   /* stale: no-op */
    MOQ_TEST_CHECK(moqr_core_source_done(w.c, w.th, w.gl,
                                         pd_local(MOQR_PD_TRACK_ENDED), 8) ==
                   MOQR_OK);
    drain_all(w.c);
    MOQ_TEST_CHECK(!moqr_core_internal_ack_current(w.c, sub));   /* retired */
    failures += two_close(&w);

    /* A whole-track end; a finished source; a closing session; a failure
     * before the finish. */
    for (int how = 0; how < 4; how++) {
        failures += two_open(&w);
        sub = w.sub;
        MOQ_TEST_CHECK(moqr_core_upstream_ok(w.c, w.th, w.gl, 5, false, 0, 0) ==
                       MOQR_OK);
        MOQ_TEST_CHECK(moqr_core_upstream_ok(w.c, w.th, w.gs, 6, false, 0, 0) ==
                       MOQR_OK);
        drain_all(w.c);
        MOQ_TEST_CHECK(moqr_core_internal_ack_current(w.c, sub));
        if (how == 0) {
            moqr_core_internal_source_ending(w.c, w.th, w.gs, true);
            MOQ_TEST_CHECK(!moqr_core_internal_ack_current(w.c, sub));
            /* The set ends; a rejoin's new records do not keep the latch. */
            MOQ_TEST_CHECK(moqr_core_source_done(w.c, w.th, w.gs,
                                                 pd_local(MOQR_PD_TRACK_ENDED),
                                                 7) == MOQR_OK);
            MOQ_TEST_CHECK(moqr_core_source_done(w.c, w.th, w.gl,
                                                 pd_local(MOQR_PD_TRACK_ENDED),
                                                 7) == MOQR_OK);
            drain_all(w.c);
            moq_bytes_t nsb[3];
            moqr_subscribe_req_t rq;
            moqr_subscribe_req_init(&rq);
            rq.ns = NS(nsb, "a", "b", NULL);
            rq.name = B("x");
            rq.cookie = 23;
            moqr_sub_t again;
            MOQ_TEST_CHECK(moqr_core_subscribe(w.c, w.sb, &rq, &again) == MOQR_OK);
            moqr_intent_t its[8];
            memset(its, 0, sizeof(its));
            MOQ_TEST_CHECK_EQ_SIZE(moqr_core_poll_intents(w.c, its, 8), 2);
            MOQ_TEST_CHECK(moqr_core_upstream_ok(w.c, its[0].track,
                                                 its[0].track_gen, 8, false, 0,
                                                 0) == MOQR_OK);
            drain_all(w.c);
            MOQ_TEST_CHECK(moqr_core_internal_ack_current(w.c, again));
            /* A malformed signal for a source not answered yet latches
             * nothing: the other source still authorizes. */
            moqr_core_internal_source_ending(w.c, its[0].track, its[1].track_gen,
                                             true);
            MOQ_TEST_CHECK(moqr_core_internal_ack_current(w.c, again));
        } else if (how == 1) {
            MOQ_TEST_CHECK(ing(w.c, &w.a, w.th, 0, 0) == MOQR_OK);
            MOQ_TEST_CHECK(moqr_core_source_finish(w.c, w.th, w.gl,
                                                   pd_local(MOQR_PD_TRACK_ENDED),
                                                   7) == MOQR_OK);
            MOQ_TEST_CHECK(moqr_core_internal_ack_current(w.c, sub));  /* p1 */
            MOQ_TEST_CHECK(moqr_core_source_finish(w.c, w.th, w.gs,
                                                   pd_local(MOQR_PD_TRACK_ENDED),
                                                   8) == MOQR_OK);
            /* Every source finished: the subscription still drains what
             * they admitted, then its owed terminal, so its acceptance
             * stands -- until it fails instead. */
            MOQ_TEST_CHECK(w.c->subs[w.sslot].src_done);
            MOQ_TEST_CHECK(moqr_core_internal_ack_current(w.c, sub));
            MOQ_TEST_CHECK(moqr_core_internal_sub_fail(
                               w.c, sub, pd_local(MOQR_PD_TRACK_ENDED)) ==
                           MOQR_OK);
            MOQ_TEST_CHECK(!moqr_core_internal_ack_current(w.c, sub));
        } else if (how == 3) {
            MOQ_TEST_CHECK(ing(w.c, &w.a, w.th, 0, 0) == MOQR_OK);
            MOQ_TEST_CHECK(moqr_core_source_finish(w.c, w.th, w.gl,
                                                   pd_local(MOQR_PD_TRACK_ENDED),
                                                   7) == MOQR_OK);
            MOQ_TEST_CHECK(moqr_core_internal_sub_fail(
                               w.c, sub, pd_local(MOQR_PD_INTERNAL_ERROR)) ==
                           MOQR_OK);
            MOQ_TEST_CHECK(!moqr_core_internal_ack_current(w.c, sub));
            /* p2, the last source, finishes before the failed subscription's
             * scan: the finish leaves it failed. */
            MOQ_TEST_CHECK(moqr_core_source_finish(w.c, w.th, w.gs,
                                                   pd_local(MOQR_PD_TRACK_ENDED),
                                                   8) == MOQR_OK);
            MOQ_TEST_CHECK(!moqr_core_internal_ack_current(w.c, sub));
            moqr_delivery_t d;
            MOQ_TEST_CHECK(moqr_core_next_delivery(w.c, w.sb, 9, &d) == MOQR_DONE);
            moqr_intent_t its[4];
            memset(its, 0, sizeof(its));
            MOQ_TEST_CHECK_EQ_SIZE(moqr_core_poll_intents(w.c, its, 4), 1);
            MOQ_TEST_CHECK(its[0].kind == MOQR_INTENT_SUB_DONE &&
                           moqr_sub_eq(its[0].sub, sub) &&
                           its[0].pd.value == MOQR_PD_INTERNAL_ERROR);
        } else {
            /* p1 closes, p2's session closes with the ring full: the
             * resumable close stops authorizing before its first WOULD_BLOCK
             * returns. */
            MOQ_TEST_CHECK(moqr_core_binding_close(w.c, w.p1, 7) == MOQR_OK);
            drain_all(w.c);
            MOQ_TEST_CHECK(moqr_core_internal_ack_current(w.c, sub));
            moqr_binding_t observer;
            MOQ_TEST_CHECK(moqr_core_binding_open(w.c, 900, &observer) ==
                           MOQR_OK);
            moq_bytes_t q[1] = { B("q") };
            moqr_ns_t qns = { .parts = q, .count = 1 };
            uint64_t k = 0;
            while (moqr_core_track_status(w.c, observer, qns, B("none"), k) ==
                   MOQR_OK && k < 1000) {
                k++;
            }
            MOQ_TEST_CHECK(moqr_core_binding_close(w.c, w.p2, 8) ==
                           MOQR_ERR_WOULD_BLOCK);
            MOQ_TEST_CHECK(moqr_core_internal_ack_current(w.c, sub) == false);
            MOQ_TEST_CHECK(w.c->subs[w.sslot].state == R_SUB_ACTIVE);
            drain_all(w.c);
            MOQ_TEST_CHECK(moqr_core_binding_close(w.c, w.p2, 9) == MOQR_OK);
            drain_all(w.c);
            /* p2's slot, reused by a new session, starts open: its source
             * authorizes again. */
            {
                moqr_revoked_grant_t rg[8];
                size_t g = moqr_core_peek_revoked_grants(w.c, rg, 8);
                for (size_t i = 0; i < g; i++) {
                    moqr_core_ack_revoked_grant(w.c, rg[i].binding_cookie,
                                                rg[i].session_cookie);
                }
            }
            moqr_binding_t p4 = MOQR_BINDING_INVALID;
            for (uint64_t k = 0; k < 4 && !moqr_binding_is_valid(p4); k++) {
                moqr_binding_t nb;
                MOQ_TEST_CHECK(moqr_core_binding_open(w.c, 4 + k, &nb) == MOQR_OK);
                if (moq_handle_slot(nb._opaque) == moq_handle_slot(w.p2._opaque)) {
                    p4 = nb;
                }
            }
            MOQ_TEST_CHECK(moqr_binding_is_valid(p4) &&
                           !moqr_binding_eq(p4, w.p2));
            moq_bytes_t nsb[3];
            MOQ_TEST_CHECK(moqr_core_announce(w.c, p4, NS(nsb, "a", "b", NULL)) ==
                           MOQR_OK);
            moqr_subscribe_req_t rq;
            moqr_subscribe_req_init(&rq);
            rq.ns = NS(nsb, "a", "b", NULL);
            rq.name = B("x");
            rq.cookie = 24;
            moqr_sub_t again;
            MOQ_TEST_CHECK(moqr_core_subscribe(w.c, w.sb, &rq, &again) == MOQR_OK);
            moqr_intent_t its[8];
            memset(its, 0, sizeof(its));
            MOQ_TEST_CHECK_EQ_SIZE(moqr_core_poll_intents(w.c, its, 8), 1);
            MOQ_TEST_CHECK(its[0].binding_cookie >= 4);
            MOQ_TEST_CHECK(moqr_core_upstream_ok(w.c, its[0].track,
                                                 its[0].track_gen, 9, false, 0,
                                                 0) == MOQR_OK);
            drain_all(w.c);
            MOQ_TEST_CHECK(moqr_core_internal_ack_current(w.c, again));
        }
        moqr_core_destroy(w.c);
        MOQ_TEST_CHECK_EQ_INT((int)w.a.live, 0);
    }
    MOQ_TEST_CHECK(!moqr_core_internal_ack_current(NULL, sub));
    MOQ_TEST_PASS("ack_authority");
    return failures;
}

/* A binding close that takes a track's last live source while its only
 * subscriber still drains an earlier, finished source fails over to no one:
 * that subscriber needs no new source, so the publisher left out of the
 * full source pool is not subscribed for it. The track goes WARM, and the
 * subscriber gets its object, then its owed terminal. */
static int
test_close_drain_only(void)
{
    int failures = 0;
    ca_t a;
    ca_init(&a);
    moqr_core_t *c = mkcore_src(&a, 1, 16, 1);
    MOQ_TEST_CHECK(c != NULL);
    moqr_binding_t p1, p2, sb;
    MOQ_TEST_CHECK(moqr_core_binding_open(c, 1, &p1) == MOQR_OK);
    MOQ_TEST_CHECK(moqr_core_binding_open(c, 2, &p2) == MOQR_OK);
    MOQ_TEST_CHECK(moqr_core_binding_open(c, 9, &sb) == MOQR_OK);
    moq_bytes_t nsb[3];
    MOQ_TEST_CHECK(moqr_core_announce(c, p2, NS(nsb, "a", "b", NULL)) == MOQR_OK);
    moqr_subscribe_req_t rq;
    moqr_subscribe_req_init(&rq);
    rq.ns = NS(nsb, "a", "b", NULL);
    rq.name = B("x");
    rq.filter.type = MOQR_FILTER_ABSOLUTE_START;
    rq.cookie = 21;
    moqr_sub_t drainer, rejoin;
    MOQ_TEST_CHECK(moqr_core_subscribe(c, sb, &rq, &drainer) == MOQR_OK);
    moqr_intent_t its[8];
    memset(its, 0, sizeof(its));
    MOQ_TEST_CHECK_EQ_SIZE(moqr_core_poll_intents(c, its, 8), 1);
    moqr_track_t th = its[0].track;
    MOQ_TEST_CHECK(moqr_core_upstream_ok(c, th, its[0].track_gen, 5, false, 0,
                                         0) == MOQR_OK);
    MOQ_TEST_CHECK(ing(c, &a, th, 0, 0) == MOQR_OK);
    MOQ_TEST_CHECK(moqr_core_source_finish(c, th, its[0].track_gen,
                                           pd_local(MOQR_PD_SUBSCRIPTION_ENDED),
                                           2) == MOQR_OK);
    drain_all(c);
    /* p1 announces; a rejoin re-opens p2 alone (no record spare for p1),
     * and leaves again. */
    MOQ_TEST_CHECK(moqr_core_announce(c, p1, NS(nsb, "a", NULL, NULL)) == MOQR_OK);
    rq.cookie = 22;
    MOQ_TEST_CHECK(moqr_core_subscribe(c, sb, &rq, &rejoin) == MOQR_OK);
    memset(its, 0, sizeof(its));
    MOQ_TEST_CHECK_EQ_SIZE(moqr_core_poll_intents(c, its, 8), 1);
    MOQ_TEST_CHECK(its[0].binding_cookie == 2);
    MOQ_TEST_CHECK(moqr_core_unsubscribe(c, rejoin, 3) == MOQR_OK);
    drain_all(c);
    r_track_t *t = track_resolve(c, th, NULL);
    MOQ_TEST_CHECK(t != NULL && t->state == R_TRACK_PENDING);
    MOQ_TEST_CHECK(moqr_core_binding_close(c, p2, 4) == MOQR_OK);
    MOQ_TEST_CHECK_EQ_SIZE(moqr_core_poll_intents(c, its, 8), 0);
    MOQ_TEST_CHECK(t->state == R_TRACK_WARM);
    moqr_delivery_t d;
    MOQ_TEST_CHECK(moqr_core_next_delivery(c, sb, 5, &d) == MOQR_OK);
    MOQ_TEST_CHECK_EQ_U64(d.rec.group_id, 0);
    MOQ_TEST_CHECK(moqr_core_delivery_done(c, sb, MOQR_DELIVERY_DELIVERED, 5) ==
                   MOQR_OK);
    (void)moqr_core_next_delivery(c, sb, 6, &d);
    memset(its, 0, sizeof(its));
    MOQ_TEST_CHECK_EQ_SIZE(moqr_core_poll_intents(c, its, 8), 1);
    MOQ_TEST_CHECK(its[0].kind == MOQR_INTENT_SUB_DONE && its[0].cookie == 21 &&
                   its[0].pd.value == MOQR_PD_SUBSCRIPTION_ENDED);
    (void)drainer;
    moqr_core_destroy(c);
    MOQ_TEST_CHECK_EQ_INT((int)a.live, 0);
    MOQ_TEST_PASS("close_drain_only");
    return failures;
}

/* -- A WARM track with no source to answer ------------------------------------ */

/* A core with a WARM track (w, x)/t that keeps one object from a finished
 * push (pb's, with no announce), and sb to subscribe from. */
typedef struct warm {
    ca_t a;
    moqr_core_t *c;
    moqr_binding_t pb, p1, p2, sb;
    moqr_track_t th;
    r_track_t *t;
} warm_t;

static int
warm_open(warm_t *w, moqr_core_t *c)
{
    int failures = 0;
    w->c = c;
    MOQ_TEST_CHECK(w->c != NULL);
    MOQ_TEST_CHECK(moqr_core_binding_open(w->c, 5, &w->pb) == MOQR_OK);
    MOQ_TEST_CHECK(moqr_core_binding_open(w->c, 1, &w->p1) == MOQR_OK);
    MOQ_TEST_CHECK(moqr_core_binding_open(w->c, 2, &w->p2) == MOQR_OK);
    MOQ_TEST_CHECK(moqr_core_binding_open(w->c, 9, &w->sb) == MOQR_OK);
    moq_bytes_t nsb[3];
    MOQ_TEST_CHECK(moqr_core_publish_open(w->c, w->pb, NS(nsb, "w", "x", NULL),
                                          B("t"), 4, &w->th) == MOQR_OK);
    moqr_intent_t its[8];
    MOQ_TEST_CHECK_EQ_SIZE(moqr_core_poll_intents(w->c, its, 8), 1);
    uint64_t g = its[0].track_gen;
    MOQ_TEST_CHECK(ing(w->c, &w->a, w->th, 0, 0) == MOQR_OK);
    MOQ_TEST_CHECK(moqr_core_source_done(w->c, w->th, g,
                                         pd_local(MOQR_PD_TRACK_ENDED), 1) ==
                   MOQR_OK);
    drain_all(w->c);
    w->t = track_resolve(w->c, w->th, NULL);
    MOQ_TEST_CHECK(w->t != NULL && w->t->state == R_TRACK_WARM);
    return failures;
}

static moqr_result_t
warm_subscribe(warm_t *w, uint64_t cookie, bool wait, uint64_t deadline,
               moqr_sub_t *out)
{
    moq_bytes_t nsb[3];
    moqr_subscribe_req_t rq;
    moqr_subscribe_req_init(&rq);
    rq.ns = NS(nsb, "w", "x", NULL);
    rq.name = B("t");
    rq.filter.type = MOQR_FILTER_ABSOLUTE_START;
    rq.cookie = cookie;
    rq.rendezvous = wait;
    rq.rendezvous_deadline_us = deadline;
    return moqr_core_subscribe(w->c, w->sb, &rq, out);
}

static uint64_t
records(const r_track_t *t)
{
    moqr_log_stats_t ls;
    moqr_log_get_stats(t->log, &ls);
    return ls.record_count;
}

/* The retained objects of a WARM track answer no SUBSCRIBE: with no
 * publisher a request is refused (DOES_NOT_EXIST), or held for one under
 * rendezvous. A held request then ends in one of four ways -- its deadline
 * (TIMEOUT), its own cancel, an announce (a SUBSCRIBE to every matching
 * publisher, and the first OK accepts it), or a new PUBLISH of the track
 * (accepted by the new generation) -- and the track keeps its objects
 * through all but the last. */
static int
test_warm_no_source_paths(void)
{
    int failures = 0;
    for (int how = 0; how < 5; how++) {
        warm_t w;
        memset(&w, 0, sizeof(w));
        ca_init(&w.a);
        failures += warm_open(&w, mkcore(&w.a, 4, 16));
        moqr_intent_t its[8];
        moqr_sub_t sub = MOQR_SUB_INVALID;
        moqr_sub_state_t st = MOQR_SUB_ACTIVE;
        MOQ_TEST_CHECK(warm_subscribe(&w, 31, how != 0, 100, &sub) == MOQR_OK);
        memset(its, 0, sizeof(its));
        if (how == 0) {
            /* Refused: no ACCEPT_SUB from the retained objects. */
            MOQ_TEST_CHECK_EQ_SIZE(moqr_core_poll_intents(w.c, its, 8), 1);
            MOQ_TEST_CHECK(its[0].kind == MOQR_INTENT_REJECT_SUB &&
                           its[0].cookie == 31 && its[0].error_code == 0x10);
            MOQ_TEST_CHECK(!moqr_sub_is_valid(sub));
            MOQ_TEST_CHECK(w.t->state == R_TRACK_WARM && records(w.t) == 1);
            moqr_core_destroy(w.c);
            MOQ_TEST_CHECK_EQ_INT((int)w.a.live, 0);
            continue;
        }
        /* Held: no answer yet, the track still WARM. */
        MOQ_TEST_CHECK_EQ_SIZE(moqr_core_poll_intents(w.c, its, 8), 0);
        MOQ_TEST_CHECK(moqr_core_sub_state(w.c, sub, &st) == MOQR_OK &&
                       st == MOQR_SUB_PARKED);
        MOQ_TEST_CHECK(moqr_core_tick(w.c, 50) == MOQR_OK);
        MOQ_TEST_CHECK_EQ_SIZE(moqr_core_poll_intents(w.c, its, 8), 0);
        MOQ_TEST_CHECK(w.t->state == R_TRACK_WARM);
        moq_bytes_t nsb[3];
        if (how == 1) {
            MOQ_TEST_CHECK(moqr_core_tick(w.c, 100) == MOQR_OK);
            MOQ_TEST_CHECK_EQ_SIZE(moqr_core_poll_intents(w.c, its, 8), 1);
            MOQ_TEST_CHECK(its[0].kind == MOQR_INTENT_REJECT_SUB &&
                           its[0].cookie == 31 &&
                           its[0].error_code == 0x2u /* TIMEOUT */);
            MOQ_TEST_CHECK(moqr_core_sub_state(w.c, sub, &st) ==
                           MOQR_ERR_STALE_HANDLE);
        } else if (how == 2) {
            MOQ_TEST_CHECK(moqr_core_unsubscribe(w.c, sub, 60) == MOQR_OK);
            MOQ_TEST_CHECK(moqr_core_tick(w.c, 200) == MOQR_OK);
            MOQ_TEST_CHECK_EQ_SIZE(moqr_core_poll_intents(w.c, its, 8), 0);
        } else if (how == 3) {
            MOQ_TEST_CHECK(moqr_core_announce(w.c, w.p1, NS(nsb, "w", NULL, NULL)) ==
                           MOQR_OK);
            MOQ_TEST_CHECK(moqr_core_announce(w.c, w.p2, NS(nsb, "w", "x", NULL)) ==
                           MOQR_OK);
            MOQ_TEST_CHECK(moqr_core_tick(w.c, 60) == MOQR_OK);
            MOQ_TEST_CHECK_EQ_SIZE(moqr_core_poll_intents(w.c, its, 8), 2);
            MOQ_TEST_CHECK(its[0].kind == MOQR_INTENT_UPSTREAM_SUBSCRIBE &&
                           its[0].binding_cookie == 2);
            MOQ_TEST_CHECK(its[1].kind == MOQR_INTENT_UPSTREAM_SUBSCRIBE &&
                           its[1].binding_cookie == 1);
            MOQ_TEST_CHECK(w.t->state == R_TRACK_PENDING);
            /* Waiting for the upstreams now, not the deadline. */
            uint64_t g1 = its[1].track_gen;
            MOQ_TEST_CHECK(moqr_core_tick(w.c, 150) == MOQR_OK);
            MOQ_TEST_CHECK_EQ_SIZE(moqr_core_poll_intents(w.c, its, 8), 0);
            MOQ_TEST_CHECK(moqr_core_sub_state(w.c, sub, &st) == MOQR_OK &&
                           st == MOQR_SUB_PARKED);
            MOQ_TEST_CHECK(moqr_core_upstream_ok(w.c, w.th, g1, 7, false, 0, 0) ==
                           MOQR_OK);
            MOQ_TEST_CHECK_EQ_SIZE(moqr_core_poll_intents(w.c, its, 8), 1);
            MOQ_TEST_CHECK(its[0].kind == MOQR_INTENT_ACCEPT_SUB &&
                           its[0].cookie == 31 && its[0].has_largest &&
                           its[0].largest_group == 0);
            moqr_delivery_t d;
            MOQ_TEST_CHECK(moqr_core_next_delivery(w.c, w.sb, 151, &d) == MOQR_OK);
            MOQ_TEST_CHECK_EQ_U64(d.rec.group_id, 0);
            MOQ_TEST_CHECK(moqr_core_delivery_done(w.c, w.sb,
                                                   MOQR_DELIVERY_DELIVERED,
                                                   151) == MOQR_OK);
        } else {
            moqr_track_t nt = MOQR_TRACK_INVALID;
            MOQ_TEST_CHECK(moqr_core_publish_open(w.c, w.pb, NS(nsb, "w", "x", NULL),
                                                  B("t"), 6, &nt) == MOQR_OK);
            MOQ_TEST_CHECK_EQ_SIZE(moqr_core_poll_intents(w.c, its, 8), 2);
            MOQ_TEST_CHECK(its[0].kind == MOQR_INTENT_ACCEPT_PUBLISH &&
                           its[0].cookie == 6);
            MOQ_TEST_CHECK(its[1].kind == MOQR_INTENT_ACCEPT_SUB &&
                           its[1].cookie == 31 && !its[1].has_largest);
            MOQ_TEST_CHECK(!moqr_track_eq(nt, w.th));
            MOQ_TEST_CHECK(moqr_core_sub_state(w.c, sub, &st) == MOQR_OK &&
                           st == MOQR_SUB_ACTIVE);
            moqr_track_t sub_track = MOQR_TRACK_INVALID;
            MOQ_TEST_CHECK(moqr_core_sub_track(w.c, sub, &sub_track, NULL) ==
                           MOQR_OK && moqr_track_eq(sub_track, nt));
            MOQ_TEST_CHECK(ing(w.c, &w.a, nt, 0, 1) == MOQR_OK);
            moqr_delivery_t d;
            MOQ_TEST_CHECK(moqr_core_next_delivery(w.c, w.sb, 60, &d) == MOQR_OK);
            MOQ_TEST_CHECK(d.rec.group_id == 0 && d.rec.object_id == 1);
            MOQ_TEST_CHECK(moqr_core_delivery_done(w.c, w.sb,
                                                   MOQR_DELIVERY_DELIVERED,
                                                   60) == MOQR_OK);
        }
        if (how < 4) {
            MOQ_TEST_CHECK(records(w.t) == 1);
        }
        moqr_core_destroy(w.c);
        MOQ_TEST_CHECK_EQ_INT((int)w.a.live, 0);
    }
    MOQ_TEST_PASS("warm_no_source_paths");
    return failures;
}

/* A rejoin that opens a WARM track's sources resumes the requests held on
 * it: they wait for the upstream's answer instead of their deadline, and its
 * OK accepts them with the rejoin. */
static int
test_warm_held_resumes_with_rejoin(void)
{
    int failures = 0;
    warm_t w;
    memset(&w, 0, sizeof(w));
    ca_init(&w.a);
    failures += warm_open(&w, mkcore(&w.a, 4, 16));
    moqr_sub_t held = MOQR_SUB_INVALID, sub = MOQR_SUB_INVALID;
    MOQ_TEST_CHECK(warm_subscribe(&w, 31, true, 100, &held) == MOQR_OK);
    moq_bytes_t nsb[3];
    MOQ_TEST_CHECK(moqr_core_announce(w.c, w.p2, NS(nsb, "w", "x", NULL)) ==
                   MOQR_OK);
    MOQ_TEST_CHECK(warm_subscribe(&w, 32, false, 0, &sub) == MOQR_OK);
    moqr_intent_t its[8];
    memset(its, 0, sizeof(its));
    MOQ_TEST_CHECK_EQ_SIZE(moqr_core_poll_intents(w.c, its, 8), 1);
    MOQ_TEST_CHECK(its[0].kind == MOQR_INTENT_UPSTREAM_SUBSCRIBE &&
                   its[0].binding_cookie == 2);
    uint64_t g = its[0].track_gen;
    MOQ_TEST_CHECK(moqr_core_tick(w.c, 150) == MOQR_OK);   /* past 100 */
    MOQ_TEST_CHECK_EQ_SIZE(moqr_core_poll_intents(w.c, its, 8), 0);
    moqr_sub_state_t st = MOQR_SUB_ACTIVE;
    MOQ_TEST_CHECK(moqr_core_sub_state(w.c, held, &st) == MOQR_OK &&
                   st == MOQR_SUB_PARKED);
    MOQ_TEST_CHECK(moqr_core_upstream_ok(w.c, w.th, g, 7, false, 0, 0) ==
                   MOQR_OK);
    memset(its, 0, sizeof(its));
    MOQ_TEST_CHECK_EQ_SIZE(moqr_core_poll_intents(w.c, its, 8), 2);
    MOQ_TEST_CHECK(its[0].kind == MOQR_INTENT_ACCEPT_SUB &&
                   its[1].kind == MOQR_INTENT_ACCEPT_SUB &&
                   its[0].cookie + its[1].cookie == 31 + 32);
    moqr_core_destroy(w.c);
    MOQ_TEST_CHECK_EQ_INT((int)w.a.live, 0);
    MOQ_TEST_PASS("warm_held_resumes_with_rejoin");
    return failures;
}

/* A held request whose deadline passed while the ring was full is answered
 * with its TIMEOUT before a source can resume it: a rejoin that would open
 * the sources, or a new PUBLISH, waits (MOQR_ERR_WOULD_BLOCK, no change)
 * until the tick has queued it. */
static int
test_warm_timeout_owed_first(void)
{
    int failures = 0;
    for (int how = 0; how < 2; how++) {   /* rejoin, PUBLISH */
        warm_t w;
        memset(&w, 0, sizeof(w));
        ca_init(&w.a);
        moqr_core_relay_cfg_t cfg;
        moqr_core_relay_cfg_init_sized(&cfg, sizeof(cfg), &w.a.vt);
        cfg.max_tracks = 2;
        cfg.max_subs = 2;
        cfg.max_ns_subs = 1;
        cfg.max_ns_nodes = 4;
        cfg.max_intents = 4;   /* the floor: max_ns_nodes == 4 */
        cfg.log_budget.max_groups = 4;
        cfg.log_budget.max_bytes = 1 << 20;
        moqr_core_t *c = NULL;
        MOQ_TEST_CHECK(moqr_core_create(&cfg, &c) == MOQR_OK);
        failures += warm_open(&w, c);
        moqr_sub_t held = MOQR_SUB_INVALID, sub = MOQR_SUB_INVALID;
        MOQ_TEST_CHECK(warm_subscribe(&w, 31, true, 100, &held) == MOQR_OK);
        /* Three refusals and a TRACK_STATUS answer fill the ring as the
         * deadline passes. */
        moq_bytes_t q[1] = { B("q") };
        moqr_subscribe_req_t fill;
        moqr_subscribe_req_init(&fill);
        fill.ns = (moqr_ns_t){ .parts = q, .count = 1 };
        fill.name = B("none");
        for (uint64_t k = 0; k < 3; k++) {
            fill.cookie = 40 + k;
            MOQ_TEST_CHECK(moqr_core_subscribe(w.c, w.sb, &fill, &sub) == MOQR_OK);
        }
        MOQ_TEST_CHECK(moqr_core_track_status(w.c, w.sb, fill.ns, fill.name, 43) ==
                       MOQR_OK);
        MOQ_TEST_CHECK(moqr_core_tick(w.c, 100) == MOQR_OK);
        drain_all(w.c);
        moq_bytes_t nsb[3];
        MOQ_TEST_CHECK(moqr_core_announce(w.c, w.p2, NS(nsb, "w", "x", NULL)) ==
                       MOQR_OK);
        moqr_track_t nt = MOQR_TRACK_INVALID;
        if (how == 0) {
            MOQ_TEST_CHECK(warm_subscribe(&w, 32, false, 0, &sub) ==
                           MOQR_ERR_WOULD_BLOCK);
        } else {
            MOQ_TEST_CHECK(moqr_core_publish_open(w.c, w.pb,
                                                  NS(nsb, "w", "x", NULL),
                                                  B("t"), 6, &nt) ==
                           MOQR_ERR_WOULD_BLOCK);
        }
        moqr_intent_t its[8];
        MOQ_TEST_CHECK_EQ_SIZE(moqr_core_poll_intents(w.c, its, 8), 0);
        MOQ_TEST_CHECK(w.t->state == R_TRACK_WARM);
        MOQ_TEST_CHECK(moqr_core_tick(w.c, 101) == MOQR_OK);
        memset(its, 0, sizeof(its));
        MOQ_TEST_CHECK_EQ_SIZE(moqr_core_poll_intents(w.c, its, 8), 1);
        MOQ_TEST_CHECK(its[0].kind == MOQR_INTENT_REJECT_SUB &&
                       its[0].cookie == 31 &&
                       its[0].error_code == 0x2u /* TIMEOUT */);
        if (how == 0) {
            MOQ_TEST_CHECK(warm_subscribe(&w, 32, false, 0, &sub) == MOQR_OK);
            MOQ_TEST_CHECK_EQ_SIZE(moqr_core_poll_intents(w.c, its, 8), 1);
            MOQ_TEST_CHECK(its[0].kind == MOQR_INTENT_UPSTREAM_SUBSCRIBE &&
                           its[0].binding_cookie == 2);
        } else {
            MOQ_TEST_CHECK(moqr_core_publish_open(w.c, w.pb,
                                                  NS(nsb, "w", "x", NULL),
                                                  B("t"), 6, &nt) == MOQR_OK);
            MOQ_TEST_CHECK_EQ_SIZE(moqr_core_poll_intents(w.c, its, 8), 1);
            MOQ_TEST_CHECK(its[0].kind == MOQR_INTENT_ACCEPT_PUBLISH);
        }
        moqr_core_destroy(w.c);
        MOQ_TEST_CHECK_EQ_INT((int)w.a.live, 0);
    }
    MOQ_TEST_PASS("warm_timeout_owed_first");
    return failures;
}

/* A source pool with no spare record: a WARM rejoin subscribes to the
 * longest matching publisher only, and so does the failover when that
 * publisher's session closes -- to the longest one left, never asked before
 * -- each declined publisher counted as MOQR_REFUSE_SOURCES. The rejoined
 * subscriber waits through the failover and is accepted by its OK. */
static int
test_warm_rejoin_pool_full(void)
{
    int failures = 0;
    ca_t a;
    ca_init(&a);
    moqr_core_t *c = mkcore_src(&a, 1, 16, 1);
    MOQ_TEST_CHECK(c != NULL);
    moqr_binding_t p1, p2, p3, sb;
    MOQ_TEST_CHECK(moqr_core_binding_open(c, 1, &p1) == MOQR_OK);
    MOQ_TEST_CHECK(moqr_core_binding_open(c, 2, &p2) == MOQR_OK);
    MOQ_TEST_CHECK(moqr_core_binding_open(c, 3, &p3) == MOQR_OK);
    MOQ_TEST_CHECK(moqr_core_binding_open(c, 9, &sb) == MOQR_OK);
    moq_bytes_t nsb[3];
    MOQ_TEST_CHECK(moqr_core_announce(c, p1, NS(nsb, "a", NULL, NULL)) == MOQR_OK);
    MOQ_TEST_CHECK(moqr_core_announce(c, p2, NS(nsb, "a", "b", NULL)) == MOQR_OK);
    MOQ_TEST_CHECK(moqr_core_announce(c, p3, NS(nsb, "a", "b", "c")) == MOQR_OK);
    moqr_subscribe_req_t rq;
    moqr_subscribe_req_init(&rq);
    rq.ns = NS(nsb, "a", "b", "c");
    rq.name = B("x");
    rq.filter.type = MOQR_FILTER_ABSOLUTE_START;
    rq.cookie = 21;
    moqr_sub_t sub;
    MOQ_TEST_CHECK(moqr_core_subscribe(c, sb, &rq, &sub) == MOQR_OK);
    moqr_intent_t its[8];
    memset(its, 0, sizeof(its));
    MOQ_TEST_CHECK_EQ_SIZE(moqr_core_poll_intents(c, its, 8), 1);
    MOQ_TEST_CHECK(its[0].binding_cookie == 3);
    MOQ_TEST_CHECK_EQ_U64(c->refusals[MOQR_REFUSE_SOURCES], 2);
    moqr_track_t th = its[0].track;
    MOQ_TEST_CHECK(moqr_core_upstream_ok(c, th, its[0].track_gen, 5, false, 0,
                                         0) == MOQR_OK);
    MOQ_TEST_CHECK(ing(c, &a, th, 0, 0) == MOQR_OK);
    MOQ_TEST_CHECK(moqr_core_unsubscribe(c, sub, 10) == MOQR_OK);
    MOQ_TEST_CHECK(moqr_core_tick(c, 10 + 1000) == MOQR_OK);
    drain_all(c);
    r_track_t *t = track_resolve(c, th, NULL);
    MOQ_TEST_CHECK(t != NULL && t->state == R_TRACK_WARM);

    rq.cookie = 22;
    MOQ_TEST_CHECK(moqr_core_subscribe(c, sb, &rq, &sub) == MOQR_OK);
    memset(its, 0, sizeof(its));
    MOQ_TEST_CHECK_EQ_SIZE(moqr_core_poll_intents(c, its, 8), 1);
    MOQ_TEST_CHECK(its[0].kind == MOQR_INTENT_UPSTREAM_SUBSCRIBE &&
                   its[0].binding_cookie == 3);
    MOQ_TEST_CHECK_EQ_U64(c->refusals[MOQR_REFUSE_SOURCES], 4);

    MOQ_TEST_CHECK(moqr_core_binding_close(c, p3, 20) == MOQR_OK);
    memset(its, 0, sizeof(its));
    MOQ_TEST_CHECK_EQ_SIZE(moqr_core_poll_intents(c, its, 8), 1);
    MOQ_TEST_CHECK(its[0].kind == MOQR_INTENT_UPSTREAM_SUBSCRIBE &&
                   its[0].binding_cookie == 2);
    MOQ_TEST_CHECK_EQ_U64(c->refusals[MOQR_REFUSE_SOURCES], 5);
    moqr_sub_state_t st = MOQR_SUB_ACTIVE;
    MOQ_TEST_CHECK(moqr_core_sub_state(c, sub, &st) == MOQR_OK &&
                   st == MOQR_SUB_PARKED);
    MOQ_TEST_CHECK(moqr_core_upstream_ok(c, th, its[0].track_gen, 6, false, 0,
                                         0) == MOQR_OK);
    memset(its, 0, sizeof(its));
    MOQ_TEST_CHECK_EQ_SIZE(moqr_core_poll_intents(c, its, 8), 1);
    MOQ_TEST_CHECK(its[0].kind == MOQR_INTENT_ACCEPT_SUB && its[0].cookie == 22 &&
                   its[0].has_largest && its[0].largest_group == 0);
    moqr_core_destroy(c);
    MOQ_TEST_CHECK_EQ_INT((int)a.live, 0);
    MOQ_TEST_PASS("warm_rejoin_pool_full");
    return failures;
}

/* In cluster mode a WARM rejoin keeps the cluster's one cost-based route --
 * one SUBSCRIBE, to the longest announce here -- and its subscriber waits for
 * that route's OK too. */
static int
test_cluster_warm_rejoin(void)
{
    int failures = 0;
    ca_t a;
    ca_init(&a);
    moqr_core_relay_cfg_t cfg;
    moqr_core_relay_cfg_init_sized(&cfg, sizeof(cfg), &a.vt);
    cfg.max_tracks = 4;
    cfg.max_ns_nodes = 8;
    cfg.linger_us = 1000;
    cfg.log_budget.max_groups = 4;
    cfg.log_budget.max_bytes = 1 << 20;
    moqr_cluster_cfg_t cl;
    moqr_cluster_cfg_init(&cl);
    cl.enabled = true;
    cl.local_hop_id = 50;
    cl.max_routes = 4;
    cl.max_hops = 4;
    moqr_core_t *c = NULL;
    MOQ_TEST_CHECK(moqr_core_create_cluster(&cfg, &cl, &c) == MOQ_OK);
    MOQ_TEST_CHECK(c != NULL);
    moqr_binding_t pb, qb, sb;
    MOQ_TEST_CHECK(moqr_core_binding_open(c, 1, &pb) == MOQR_OK);
    MOQ_TEST_CHECK(moqr_core_binding_open(c, 2, &qb) == MOQR_OK);
    MOQ_TEST_CHECK(moqr_core_binding_open(c, 9, &sb) == MOQR_OK);
    moq_bytes_t nsb[3];
    MOQ_TEST_CHECK(moqr_core_announce(c, pb, NS(nsb, "demo", NULL, NULL)) ==
                   MOQR_OK);
    MOQ_TEST_CHECK(moqr_core_announce(c, qb, NS(nsb, "demo", "deep", NULL)) ==
                   MOQR_OK);
    drain_all(c);
    moqr_subscribe_req_t rq;
    moqr_subscribe_req_init(&rq);
    rq.ns = NS(nsb, "demo", "deep", NULL);
    rq.name = B("v");
    rq.filter.type = MOQR_FILTER_ABSOLUTE_START;
    rq.cookie = 21;
    moqr_sub_t sub;
    MOQ_TEST_CHECK(moqr_core_subscribe(c, sb, &rq, &sub) == MOQR_OK);
    moqr_intent_t its[8];
    memset(its, 0, sizeof(its));
    MOQ_TEST_CHECK_EQ_SIZE(moqr_core_poll_intents(c, its, 8), 1);
    MOQ_TEST_CHECK(its[0].binding_cookie == 2);
    moqr_track_t th = its[0].track;
    MOQ_TEST_CHECK(moqr_core_upstream_ok(c, th, its[0].track_gen, 5, false, 0,
                                         0) == MOQR_OK);
    MOQ_TEST_CHECK(ing(c, &a, th, 0, 0) == MOQR_OK);
    MOQ_TEST_CHECK(moqr_core_unsubscribe(c, sub, 10) == MOQR_OK);
    MOQ_TEST_CHECK(moqr_core_tick(c, 10 + 1000) == MOQR_OK);
    drain_all(c);
    r_track_t *t = track_resolve(c, th, NULL);
    MOQ_TEST_CHECK(t != NULL && t->state == R_TRACK_WARM);

    rq.cookie = 22;
    MOQ_TEST_CHECK(moqr_core_subscribe(c, sb, &rq, &sub) == MOQR_OK);
    memset(its, 0, sizeof(its));
    MOQ_TEST_CHECK_EQ_SIZE(moqr_core_poll_intents(c, its, 8), 1);
    MOQ_TEST_CHECK(its[0].kind == MOQR_INTENT_UPSTREAM_SUBSCRIBE &&
                   its[0].binding_cookie == 2);
    moqr_sub_state_t st = MOQR_SUB_ACTIVE;
    MOQ_TEST_CHECK(moqr_core_sub_state(c, sub, &st) == MOQR_OK &&
                   st == MOQR_SUB_PARKED);
    MOQ_TEST_CHECK(moqr_core_upstream_ok(c, th, its[0].track_gen, 6, false, 0,
                                         0) == MOQR_OK);
    memset(its, 0, sizeof(its));
    MOQ_TEST_CHECK_EQ_SIZE(moqr_core_poll_intents(c, its, 8), 1);
    MOQ_TEST_CHECK(its[0].kind == MOQR_INTENT_ACCEPT_SUB && its[0].cookie == 22 &&
                   its[0].has_largest);
    moqr_core_destroy(c);
    MOQ_TEST_CHECK_EQ_INT((int)a.live, 0);
    MOQ_TEST_PASS("cluster_warm_rejoin");
    return failures;
}

int
main(void)
{
    int failures = 0;
    failures += test_order_and_lead();
    failures += test_compaction_rewrites_records();
    failures += test_lifecycle_one_record();
    failures += test_cluster_push_identity();
    failures += test_generation_per_source();
    failures += test_refusal_per_source();
    failures += test_first_ok_answers_once();
    failures += test_ends_per_source();
    failures += test_last_established_with_pending();
    failures += test_release_unsubscribes_all();
    failures += test_force_withdraw_all_sources();
    failures += test_malformed_ends_all();
    failures += test_binding_close_per_source();
    failures += test_binding_close_takes_all_its_sources();
    failures += test_loss_then_refusal_ends_subscriber();
    failures += test_warm_rejoin_unanswered();
    failures += test_offer_survives_a_second_source();
    failures += test_track_named_by_leading_source();
    failures += test_retrieval_follows_its_source();
    failures += test_retrieval_survives_refused_rejoin();
    failures += test_late_ok_lingers();
    failures += test_fanout_every_matching();
    failures += test_refusal_most_specific();
    failures += test_pool_spare_declines();
    failures += test_cluster_pool_one_per_track();
    failures += test_fanout_reserves_ring();
    failures += test_shard_and_mirror_single();
    failures += test_rendezvous_fans_out();
    failures += test_force_withdraw_split();
    failures += test_malformed_split();
    failures += test_source_leads();
    failures += test_source_idle_any_released();
    failures += test_close_after_refusal();
    failures += test_refused_last_not_idle();
    failures += test_abort_ends_all_sources();
    failures += test_late_announce_subscribes();
    failures += test_late_announce_push();
    failures += test_late_announce_untouched();
    failures += test_late_announce_deferred();
    failures += test_late_owed_cleared();
    failures += test_late_owed_resumes();
    failures += test_late_announce_limits();
    failures += test_warm_rejoin_fans_out();
    failures += test_failover_fans_out();
    failures += test_force_withdraw_after_rejoin();
    failures += test_close_parked_beside_draining();
    failures += test_force_withdraw_warm_track();
    failures += test_reopen_edges();
    failures += test_ack_authority();
    failures += test_close_drain_only();
    failures += test_warm_no_source_paths();
    failures += test_warm_held_resumes_with_rejoin();
    failures += test_warm_timeout_owed_first();
    failures += test_warm_rejoin_pool_full();
    failures += test_cluster_warm_rejoin();
    if (failures != 0) {
        fprintf(stderr, "%d failure(s)\n", failures);
        return 1;
    }
    printf("ALL PASS\n");
    return 0;
}
