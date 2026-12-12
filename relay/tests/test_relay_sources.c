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
 * mode as outside it. Every core destroys leak-free.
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
mkcore(ca_t *a, uint32_t max_tracks, uint32_t max_ns_nodes)
{
    moqr_core_relay_cfg_t cfg;
    moqr_core_relay_cfg_init_sized(&cfg, sizeof(cfg), &a->vt);
    cfg.max_tracks = max_tracks;
    cfg.max_ns_nodes = max_ns_nodes;
    cfg.log_budget.max_groups = 4;
    cfg.log_budget.max_bytes = 1 << 20;
    cfg.linger_us = 1000;
    moqr_core_t *c = NULL;
    if (moqr_core_create(&cfg, &c) != MOQR_OK) {
        return NULL;
    }
    return c;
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
    moqr_core_t *c = mkcore(&a, 4, 16);   /* a pool of four records */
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


int
main(void)
{
    int failures = 0;
    failures += test_order_and_lead();
    failures += test_compaction_rewrites_records();
    failures += test_lifecycle_one_record();
    failures += test_cluster_push_identity();
    if (failures != 0) {
        fprintf(stderr, "%d failure(s)\n", failures);
        return 1;
    }
    printf("ALL PASS\n");
    return 0;
}
