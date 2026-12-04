/*
 * A FETCH response its fetcher stopped reading, over the REAL picoquic
 * transport in the deterministic simulator: the publisher's live data must
 * still reach the subscriber.
 *
 * The fetcher withholds flow-control credit on the response stream: its
 * picoquic callback keeps the stream from the adapter and holds its window
 * (picoquic_set_app_flow_control), so the publisher's stream stops at the
 * fetcher's per-stream window while the publisher's writer keeps writing
 * the response, every round, until the session refuses it. The publisher's
 * send queue (one budget for the connection, the default) must then hold no
 * more of the response than one stream's share and the write that crossed
 * it, with its budget not spent, and a group published on a live
 * subscription after that must arrive whole. Drafts 16, 18 and 22.
 */

#include <moq/moq.h>
#include <moq/picoquic.h>

#include "picoquic_endpoint.h"
#include "moq_pq_send_queue.h"
#include "pq_test_seam.h"
#include "../../../tests/unit/test_binding_support.h"

#include <picoquictest_internal.h>
#include <picoquic_utils.h>

#include <stdio.h>
#include <stdlib.h>
#include <string.h>

static int failures = 0;
static const char *scenario = "parked fetch";
#define CHECK(cond) do { \
    if (!(cond)) { \
        fprintf(stderr, "FAIL[%s]: %s:%d: %s\n", scenario, __FILE__, \
                __LINE__, #cond); \
        failures++; \
    } } while (0)

#define STREAM_WINDOW   16384u          /* the fetcher's initial_max_stream_data_uni */
#define CONN_WINDOW     (64u << 20)     /* so the per-stream window binds */
#define FETCH_OBJECT    16384u
#define LIVE_OBJECTS    4u
#define LIVE_OBJECT     1000u
#define HEADER_SLACK    64u
#define SHARE           (MOQ_PQ_SEND_QUEUE_CAP_DEFAULT / 4u)

/* -- sim pair (as in test_pq_sim_shared_admission.c) --------------------- */

typedef struct {
    picoquic_test_tls_api_ctx_t *test_ctx;
    uint64_t now;
    uint64_t loss;
    moq_version_t version;
    moq_session_t *client_session;
    moq_session_t *server_session;
    moq_pq_conn_t *client_conn;
    moq_pq_conn_t *server_conn;
    int            server_create_failed;
} pq_sim_t;

/* The fetcher's picoquic callback: the response stream is recognised by
 * its first byte (the FETCH_HEADER type, 0x05 on every draft here) once a
 * FETCH is accepted, then kept from the adapter with its window held. */
static struct {
    moq_pq_conn_t *conn;
    bool watch;
    uint64_t parked;          /* UINT64_MAX until recognised */
    uint64_t parked_bytes;
} g_fetcher;

static int fetcher_cb(picoquic_cnx_t *cnx, uint64_t stream_id, uint8_t *bytes,
                      size_t length, picoquic_call_back_event_t event,
                      void *callback_ctx, void *stream_ctx)
{
    (void)callback_ctx;
    const bool data = event == picoquic_callback_stream_data ||
                      event == picoquic_callback_stream_fin;
    if (g_fetcher.parked == UINT64_MAX && g_fetcher.watch && data &&
        (stream_id & 3u) == 3u && length > 0 && bytes[0] == 0x05 &&
        picoquic_set_app_flow_control(cnx, stream_id, 1) == 0)
        g_fetcher.parked = stream_id;
    if (stream_id == g_fetcher.parked && event != picoquic_callback_close &&
        event != picoquic_callback_application_close &&
        event != picoquic_callback_stateless_reset) {
        if (data) g_fetcher.parked_bytes += length;
        return 0;
    }
    return moq_pq_callback(cnx, stream_id, bytes, length, event, g_fetcher.conn,
                           stream_ctx);
}

static int sim_create_session(moq_version_t version, moq_perspective_t persp,
                              moq_session_t **out)
{
    moq_session_cfg_t cfg;
    moq_session_cfg_init_sized(&cfg, sizeof(cfg), moq_alloc_default(), persp);
    cfg.send_request_capacity = true;
    cfg.initial_request_capacity = 16;
    cfg.version = version;
    cfg.max_events = 256;
    if (moq_session_create(&cfg, 0, out) != MOQ_OK) return -1;
    return test_bind_if_required(*out) == MOQ_OK ? 0 : -1;
}

static int sim_attach_conn(moq_session_t *session, picoquic_cnx_t *cnx,
                           moq_pq_conn_t **out)
{
    moq_pq_conn_cfg_t cfg;
    moq_pq_conn_cfg_init_sized(&cfg, sizeof(cfg));
    cfg.session = session;
    cfg.cnx = cnx;
    cfg.alloc = moq_alloc_default();
    return moq_pq_conn_create(&cfg, out);
}

static int sim_server_cb(picoquic_cnx_t *cnx, uint64_t stream_id,
                         uint8_t *bytes, size_t length,
                         picoquic_call_back_event_t event, void *callback_ctx,
                         void *stream_ctx)
{
    pq_sim_t *s = (pq_sim_t *)callback_ctx;
    (void)stream_id; (void)bytes; (void)length; (void)stream_ctx;
    if (event != picoquic_callback_almost_ready &&
        event != picoquic_callback_ready)
        return 0;
    if (s->server_conn) return 0;
    if (sim_create_session(s->version, MOQ_PERSPECTIVE_SERVER,
                           &s->server_session) != 0 ||
        sim_attach_conn(s->server_session, cnx, &s->server_conn) != 0) {
        s->server_create_failed = 1;
        return -1;
    }
    return 0;
}

static int sim_round(pq_sim_t *s, uint64_t time_limit, int *was_active)
{
    if (s->client_conn) moq_pq_service(s->client_conn, s->now);
    if (s->server_conn) moq_pq_service(s->server_conn, s->now);
    int wa = 0;
    int rc = tls_api_one_sim_round(s->test_ctx, &s->now, time_limit, &wa);
    if (s->client_conn) moq_pq_service(s->client_conn, s->now);
    if (s->server_conn) moq_pq_service(s->server_conn, s->now);
    if (was_active) *was_active = wa;
    return rc;
}

static void sim_pump(pq_sim_t *s, uint64_t ms)
{
    uint64_t limit = s->now + ms * 1000;
    int inactive = 0;
    for (int i = 0; i < 200000; i++) {
        if (s->now > limit) return;
        int wa = 0;
        if (sim_round(s, limit, &wa) != 0) return;
        if (!wa) { if (++inactive > 10) return; }
        else inactive = 0;
    }
}

static int sim_setup(pq_sim_t *s, uint8_t cid_byte, moq_version_t version)
{
    memset(s, 0, sizeof(*s));
    s->version = version;
    picoquic_solution_dir = PICOQUIC_SOURCE_DIR;
    picoquic_connection_id_t cid = {
        {0x6d, 0x71, 0x50, cid_byte, 0, 0, 0, 0}, 8};
    if (tls_api_init_ctx_ex(&s->test_ctx, PICOQUIC_INTERNAL_TEST_VERSION_1,
                            PICOQUIC_TEST_SNI, PICOQUIC_TEST_ALPN, &s->now,
                            NULL, NULL, 0, 1, 0, &cid) != 0)
        return -1;
    picoquic_set_default_idle_timeout(s->test_ctx->qclient, 30000);
    picoquic_set_default_idle_timeout(s->test_ctx->qserver, 30000);
    picoquic_tp_t tp =
        *picoquic_get_transport_parameters(s->test_ctx->cnx_client, 1);
    tp.initial_max_stream_data_uni = STREAM_WINDOW;
    tp.initial_max_data = CONN_WINDOW;
    picoquic_set_transport_parameters(s->test_ctx->cnx_client, &tp);

    if (sim_create_session(version, MOQ_PERSPECTIVE_CLIENT,
                           &s->client_session) != 0)
        return -1;
    if (sim_attach_conn(s->client_session, s->test_ctx->cnx_client,
                        &s->client_conn) != 0)
        return -1;
    memset(&g_fetcher, 0, sizeof(g_fetcher));
    g_fetcher.conn = s->client_conn;
    g_fetcher.parked = UINT64_MAX;
    picoquic_set_callback(s->test_ctx->cnx_client, fetcher_cb, NULL);
    picoquic_set_default_callback(s->test_ctx->qserver, sim_server_cb, s);
    if (picoquic_start_client_cnx(s->test_ctx->cnx_client) != 0) return -1;
    if (tls_api_connection_loop(s->test_ctx, &s->loss, 0, &s->now) != 0)
        return -1;
    if (s->server_create_failed || !s->server_conn) return -1;

    if (moq_session_start(s->client_session, s->now) < 0) return -1;
    if (version != MOQ_VERSION_DRAFT_16 &&
        moq_session_start(s->server_session, s->now) < 0)
        return -1;
    sim_pump(s, 500);
    moq_event_t ev;
    while (moq_session_poll_events(s->client_session, &ev, 1) > 0)
        moq_event_cleanup(&ev);
    while (moq_session_poll_events(s->server_session, &ev, 1) > 0)
        moq_event_cleanup(&ev);
    return moq_session_state(s->client_session) == MOQ_SESS_ESTABLISHED &&
           moq_session_state(s->server_session) == MOQ_SESS_ESTABLISHED
        ? 0 : -1;
}

static void sim_cleanup(pq_sim_t *s)
{
    if (s->client_conn) moq_pq_conn_destroy(s->client_conn);
    if (s->server_conn) moq_pq_conn_destroy(s->server_conn);
    if (s->client_session) moq_session_destroy(s->client_session);
    if (s->server_session) moq_session_destroy(s->server_session);
    if (s->test_ctx) tls_api_delete_ctx(s->test_ctx);
    memset(s, 0, sizeof(*s));
}

/* -- the scenario --------------------------------------------------------- */

static moq_bytes_t k_ns = { (const uint8_t *)"live", 4 };

/* The subscriber's live subscription, accepted by the publisher. */
static int subscribe(pq_sim_t *s, moq_subscription_t *pub)
{
    moq_subscribe_cfg_t sc;
    moq_subscribe_cfg_init(&sc);
    sc.track_namespace = (moq_namespace_t){ &k_ns, 1 };
    sc.track_name = MOQ_BYTES_LITERAL("video");
    moq_subscription_t sub;
    if (moq_session_subscribe(s->client_session, &sc, s->now, &sub) < 0) return -1;
    sim_pump(s, 200);
    bool got = false;
    moq_event_t ev;
    while (moq_session_poll_events(s->server_session, &ev, 1) > 0) {
        if (ev.kind == MOQ_EVENT_SUBSCRIBE_REQUEST) {
            *pub = ev.u.subscribe_request.sub;
            got = true;
        }
        moq_event_cleanup(&ev);
    }
    if (!got) return -1;
    moq_accept_subscribe_cfg_t ac;
    moq_accept_subscribe_cfg_init(&ac);
    if (moq_session_accept_subscribe(s->server_session, *pub, &ac, s->now) < 0)
        return -1;
    sim_pump(s, 200);
    bool ok = false;
    while (moq_session_poll_events(s->client_session, &ev, 1) > 0) {
        if (ev.kind == MOQ_EVENT_SUBSCRIBE_OK) ok = true;
        moq_event_cleanup(&ev);
    }
    return ok ? 0 : -1;
}

/* A FETCH from the subscriber, accepted by the publisher. */
static int fetch(pq_sim_t *s, moq_fetch_t *pub_fetch)
{
    moq_fetch_cfg_t fc;
    moq_fetch_cfg_init(&fc);
    fc.track_namespace = (moq_namespace_t){ &k_ns, 1 };
    fc.track_name = MOQ_BYTES_LITERAL("past");
    fc.end_group = 1000;
    moq_fetch_t cf;
    if (moq_session_fetch(s->client_session, &fc, s->now, &cf) < 0) return -1;
    sim_pump(s, 200);
    bool got = false;
    moq_event_t ev;
    while (moq_session_poll_events(s->server_session, &ev, 1) > 0) {
        if (ev.kind == MOQ_EVENT_FETCH_REQUEST) {
            *pub_fetch = ev.u.fetch_request.fetch;
            got = true;
        }
        moq_event_cleanup(&ev);
    }
    if (!got) return -1;
    g_fetcher.watch = true;
    moq_accept_fetch_cfg_t ac;
    moq_accept_fetch_cfg_init(&ac);
    ac.end_group = 1000;
    return moq_session_accept_fetch(s->server_session, *pub_fetch, &ac, s->now) < 0
        ? -1 : 0;
}

/* The publisher's writer: as many Objects of the response as the session
 * takes now. Returns how many it took. */
static uint32_t write_response(pq_sim_t *s, moq_fetch_t f, uint64_t *next)
{
    static uint8_t payload[FETCH_OBJECT];
    uint32_t n = 0;
    for (;;) {
        moq_rcbuf_t *buf = NULL;
        if (moq_rcbuf_create(moq_alloc_default(), payload, sizeof(payload), &buf) < 0)
            return n;
        moq_fetch_object_cfg_t oc;
        moq_fetch_object_cfg_init(&oc);
        oc.group_id = 0;
        oc.object_id = *next;
        oc.payload = buf;
        moq_result_t rc = moq_session_write_fetch_object(s->server_session, f, &oc,
                                                         s->now);
        moq_rcbuf_decref(buf);
        if (rc != MOQ_OK) {
            CHECK(rc == MOQ_ERR_WOULD_BLOCK);
            return n;
        }
        (*next)++;
        n++;
    }
}

/* Live Objects the subscriber has received; every other event is dropped. */
static uint32_t live_received(pq_sim_t *s)
{
    uint32_t n = 0;
    moq_event_t ev;
    while (moq_session_poll_events(s->client_session, &ev, 1) > 0) {
        if (ev.kind == MOQ_EVENT_OBJECT_RECEIVED &&
            ev.u.object_received.group_id == 7)
            n++;
        moq_event_cleanup(&ev);
    }
    return n;
}

static void run(moq_version_t version, uint8_t cid)
{
    const int before = failures;
    pq_sim_t s;
    moq_subscription_t pub = MOQ_SUBSCRIPTION_INVALID;
    moq_fetch_t pf = MOQ_FETCH_INVALID;
    if (sim_setup(&s, cid, version) != 0 || subscribe(&s, &pub) != 0 ||
        fetch(&s, &pf) != 0) {
        CHECK(!"session, subscription and fetch set up");
        sim_cleanup(&s);
        printf("FAIL: parked fetch d%u (setup)\n", (unsigned)version & 0xff);
        return;
    }

    /* The writer runs every round while the fetcher withholds credit. */
    uint64_t next = 0;
    uint32_t written = 0;
    for (int round = 0; round < 400; round++) {
        written += write_response(&s, pf, &next);
        int wa = 0;
        if (sim_round(&s, s.now + 5000, &wa) != 0) break;
        (void)live_received(&s);
    }
    CHECK(g_fetcher.parked != UINT64_MAX);
    CHECK(g_fetcher.parked_bytes > 0 && g_fetcher.parked_bytes <= STREAM_WINDOW);
    CHECK(written > 0 && (uint64_t)written * FETCH_OBJECT < (2u << 20));
    const moq_transport_endpoint_ops_t *ops = NULL;
    void *ctx = NULL;
    moq_pq_test_endpoint(s.server_conn, &ops, &ctx);
    moq_pq_send_queue_t *q = ctx ? ((pq_endpoint_ctx_t *)ctx)->queue : NULL;
    CHECK(q != NULL);
    const uint64_t held = q ? moq_pq_send_queue_queued_bytes(q) : 0;
    CHECK(held <= SHARE + FETCH_OBJECT + HEADER_SLACK);
    CHECK(q && !moq_pq_send_queue_budget_full(q));

    /* A group on the live subscription. */
    moq_subgroup_cfg_t sgc;
    moq_subgroup_cfg_init(&sgc);
    sgc.group_id = 7;
    moq_subgroup_handle_t sg;
    CHECK(moq_session_open_subgroup(s.server_session, pub, &sgc, s.now, &sg) == MOQ_OK);
    static uint8_t live[LIVE_OBJECT];
    for (uint64_t o = 0; o < LIVE_OBJECTS; o++) {
        moq_rcbuf_t *buf = NULL;
        CHECK(moq_rcbuf_create(moq_alloc_default(), live, sizeof(live), &buf) == MOQ_OK);
        CHECK(moq_session_write_object(s.server_session, sg, o, buf, s.now) == MOQ_OK);
        if (buf) moq_rcbuf_decref(buf);
    }
    CHECK(moq_session_close_subgroup(s.server_session, sg, s.now) == MOQ_OK);
    uint32_t got = 0;
    for (int round = 0; round < 400 && got < LIVE_OBJECTS; round++) {
        written += write_response(&s, pf, &next);
        int wa = 0;
        if (sim_round(&s, s.now + 5000, &wa) != 0) break;
        got += live_received(&s);
    }
    CHECK(got == LIVE_OBJECTS);
    printf("%s: parked fetch d%u: %u response Objects taken, %llu queued for "
           "them, %llu bytes at the fetcher, %u of %u live Objects received\n",
           failures == before ? "PASS" : "FAIL", (unsigned)version & 0xff,
           written, (unsigned long long)held,
           (unsigned long long)g_fetcher.parked_bytes, got, LIVE_OBJECTS);
    sim_cleanup(&s);
}

int main(void)
{
    run(MOQ_VERSION_DRAFT_16, 1);
    run(MOQ_VERSION_DRAFT_18, 2);
    run(MOQ_VERSION_DRAFT_22, 3);
    return failures ? 1 : 0;
}
