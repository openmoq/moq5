/*
 * A FETCH response its fetcher stopped reading, over the REAL picoquic
 * WebTransport adapter in the deterministic simulator: the publisher's live
 * data must still reach the subscriber.
 *
 * The fetcher withholds flow-control credit on the response's WebTransport
 * stream: its connection callback keeps that stream from h3zero and the
 * adapter and holds its window (picoquic_set_app_flow_control), so the
 * publisher's stream stops at the fetcher's per-stream window while the
 * publisher's writer keeps writing the response, every round, until the
 * session refuses it. The publisher's send queue (one budget for the
 * connection, the default) must then hold no more of the response than one
 * stream's share and the write that crossed it, with its budget not spent,
 * and a group published on a live subscription after that must arrive whole.
 * Drafts 16, 18 and 22.
 */
#include "pico_wt_harness.h"
#include "../pico_wt_adapter.h"

#include <moq/pico_wt.h>
#include <moq/rcbuf.h>
#include <moq/session.h>

#include <stdio.h>
#include <string.h>

static int g_failures;
#define CHECK(cond) do { \
    if (!(cond)) { \
        fprintf(stderr, "FAIL: %s:%d: %s\n", __FILE__, __LINE__, #cond); \
        g_failures++; \
    } } while (0)

#define FETCH_OBJECT    16384u
#define LIVE_OBJECTS    4u
#define LIVE_OBJECT     1000u
#define HEADER_SLACK    64u
#define SHARE           (MOQ_PQ_SEND_QUEUE_CAP_DEFAULT / 4u)

static const moq_bytes_t k_ns[] = { { (const uint8_t *)"pico", 4 },
                                    { (const uint8_t *)"wt", 2 } };

/* -- the fetcher's connection callback ------------------------------------ */

#define HEADS 16

/* The first bytes of a server-initiated stream, until its MoQ stream type is
 * known: picowt sends the WebTransport prefix ahead of the stream's data, so
 * the type can arrive in a later chunk than the prefix. */
typedef struct {
    uint64_t sid;
    uint8_t  bytes[16];
    size_t   n;
    bool     decided;
} head_t;

static struct {
    picoquic_stream_data_cb_fn next;
    void *next_ctx;
    bool watch;
    uint64_t parked;          /* UINT64_MAX until recognised */
    uint64_t parked_bytes;
    head_t heads[HEADS];
    size_t nheads;
} g_fetcher;

/* A QUIC variable-length integer at p[*at]; false when it does not fit. */
static bool varint(const uint8_t *p, size_t len, size_t *at, uint64_t *out)
{
    if (*at >= len) return false;
    const size_t n = (size_t)1 << (p[*at] >> 6);
    if (len - *at < n) return false;
    uint64_t v = p[*at] & 0x3fu;
    for (size_t i = 1; i < n; i++) v = (v << 8) | p[*at + i];
    *at += n;
    *out = v;
    return true;
}

/* Whether this chunk, with what came before it on a server-initiated
 * stream, shows a MoQ stream that begins with the FETCH_HEADER type (0x05 on
 * every draft here): the stream signal 0x54, the session ID, then the MoQ
 * stream. */
static bool fetch_stream(uint64_t sid, const uint8_t *bytes, size_t length)
{
    if ((sid & 3u) != 3u) return false;
    head_t *h = NULL;
    for (size_t i = 0; i < g_fetcher.nheads; i++)
        if (g_fetcher.heads[i].sid == sid) h = &g_fetcher.heads[i];
    if (!h) {
        if (g_fetcher.nheads == HEADS) return false;
        h = &g_fetcher.heads[g_fetcher.nheads++];
        memset(h, 0, sizeof(*h));
        h->sid = sid;
    }
    if (h->decided) return false;
    for (size_t i = 0; i < length && h->n < sizeof(h->bytes); i++)
        h->bytes[h->n++] = bytes[i];
    size_t at = 0;
    uint64_t signal = 0, session = 0;
    if (!varint(h->bytes, h->n, &at, &signal) || !varint(h->bytes, h->n, &at, &session) ||
        at >= h->n)
        return false;
    h->decided = true;
    return signal == 0x54 && h->bytes[at] == 0x05;
}

static int fetcher_cb(picoquic_cnx_t *cnx, uint64_t stream_id, uint8_t *bytes,
                      size_t length, picoquic_call_back_event_t event,
                      void *callback_ctx, void *stream_ctx)
{
    (void)callback_ctx;
    const bool data = event == picoquic_callback_stream_data ||
                      event == picoquic_callback_stream_fin;
    if (g_fetcher.parked == UINT64_MAX && g_fetcher.watch && data && bytes &&
        fetch_stream(stream_id, bytes, length) &&
        picoquic_set_app_flow_control(cnx, stream_id, 1) == 0)
        g_fetcher.parked = stream_id;
    if (stream_id == g_fetcher.parked && event != picoquic_callback_close &&
        event != picoquic_callback_application_close &&
        event != picoquic_callback_stateless_reset) {
        if (data) g_fetcher.parked_bytes += length;
        return 0;
    }
    return g_fetcher.next(cnx, stream_id, bytes, length, event, g_fetcher.next_ctx,
                          stream_ctx);
}

/* -- the scenario --------------------------------------------------------- */

static int subscribe(pico_wt_harness_t *h, moq_subscription_t *pub)
{
    moq_subscribe_cfg_t sc;
    moq_subscribe_cfg_init(&sc);
    sc.track_namespace = (moq_namespace_t){ k_ns, 2 };
    sc.track_name = MOQ_BYTES_LITERAL("video");
    moq_subscription_t sub;
    if (moq_session_subscribe(h->client_session, &sc, h->now, &sub) < 0) return -1;
    moq_pico_wt_service(h->client_conn, h->now);
    if (pico_wt_harness_pump(h, 500) != 0) return -1;
    bool got = false;
    moq_event_t ev;
    while (moq_session_poll_events(h->server_session, &ev, 1) > 0) {
        if (ev.kind == MOQ_EVENT_SUBSCRIBE_REQUEST) {
            *pub = ev.u.subscribe_request.sub;
            got = true;
        }
        moq_event_cleanup(&ev);
    }
    if (!got) return -1;
    moq_accept_subscribe_cfg_t ac;
    moq_accept_subscribe_cfg_init(&ac);
    if (moq_session_accept_subscribe(h->server_session, *pub, &ac, h->now) < 0)
        return -1;
    moq_pico_wt_service(h->server_conn, h->now);
    if (pico_wt_harness_pump(h, 500) != 0) return -1;
    bool ok = false;
    while (moq_session_poll_events(h->client_session, &ev, 1) > 0) {
        if (ev.kind == MOQ_EVENT_SUBSCRIBE_OK) ok = true;
        moq_event_cleanup(&ev);
    }
    return ok ? 0 : -1;
}

static int fetch(pico_wt_harness_t *h, moq_fetch_t *pub_fetch)
{
    moq_fetch_cfg_t fc;
    moq_fetch_cfg_init(&fc);
    fc.track_namespace = (moq_namespace_t){ k_ns, 2 };
    fc.track_name = MOQ_BYTES_LITERAL("past");
    fc.end_group = 1000;
    moq_fetch_t cf;
    if (moq_session_fetch(h->client_session, &fc, h->now, &cf) < 0) return -1;
    moq_pico_wt_service(h->client_conn, h->now);
    if (pico_wt_harness_pump(h, 500) != 0) return -1;
    bool got = false;
    moq_event_t ev;
    while (moq_session_poll_events(h->server_session, &ev, 1) > 0) {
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
    return moq_session_accept_fetch(h->server_session, *pub_fetch, &ac, h->now) < 0
        ? -1 : 0;
}

static uint32_t write_response(pico_wt_harness_t *h, moq_fetch_t f, uint64_t *next)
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
        moq_result_t rc = moq_session_write_fetch_object(h->server_session, f, &oc,
                                                         h->now);
        moq_rcbuf_decref(buf);
        if (rc != MOQ_OK) {
            CHECK(rc == MOQ_ERR_WOULD_BLOCK);
            return n;
        }
        (*next)++;
        n++;
    }
}

static uint32_t live_received(pico_wt_harness_t *h)
{
    uint32_t n = 0;
    moq_event_t ev;
    while (moq_session_poll_events(h->client_session, &ev, 1) > 0) {
        if (ev.kind == MOQ_EVENT_OBJECT_RECEIVED &&
            ev.u.object_received.group_id == 7)
            n++;
        moq_event_cleanup(&ev);
    }
    return n;
}

static void run(moq_version_t version, uint8_t cid)
{
    const int before = g_failures;
    pico_wt_harness_t h;
    pico_wt_harness_cfg_t cfg = { .cid_byte = cid, .request_capacity = 16,
                                  .max_events = 256, .version = version };
    memset(&g_fetcher, 0, sizeof(g_fetcher));
    g_fetcher.parked = UINT64_MAX;
    moq_subscription_t pub = MOQ_SUBSCRIPTION_INVALID;
    moq_fetch_t pf = MOQ_FETCH_INVALID;
    bool ok = pico_wt_harness_setup(&h, &cfg) == 0 &&
              pico_wt_harness_handshake(&h) == 0;
    if (ok) {
        picoquic_cnx_t *cnx = h.test_ctx->cnx_client;
        g_fetcher.next = picoquic_get_callback_function(cnx);
        g_fetcher.next_ctx = picoquic_get_callback_context(cnx);
        ok = g_fetcher.next != NULL;
        if (ok) picoquic_set_callback(cnx, fetcher_cb, NULL);
    }
    ok = ok && subscribe(&h, &pub) == 0 && fetch(&h, &pf) == 0;
    CHECK(ok);
    uint64_t next = 0;
    uint32_t written = 0, got = 0;
    uint64_t held = 0;
    const uint64_t window =
        ok ? picoquic_get_transport_parameters(h.test_ctx->cnx_client, 1)
                 ->initial_max_stream_data_uni : 0;
    if (ok) {
        /* The writer runs every round while the fetcher withholds credit. */
        for (int round = 0; round < 400; round++) {
            written += write_response(&h, pf, &next);
            int wa = 0;
            if (pico_wt_harness_sim_round(&h, h.now + 5000, &wa) != 0) break;
            (void)live_received(&h);
        }
        CHECK(g_fetcher.parked != UINT64_MAX);
        CHECK(g_fetcher.parked_bytes > 0 && g_fetcher.parked_bytes <= window);
        CHECK(written > 0 && (uint64_t)written * FETCH_OBJECT < window + (2u << 20));
        moq_pq_send_queue_t *q = h.server_conn->endpoint_ctx.queue;
        held = moq_pq_send_queue_queued_bytes(q);
        CHECK(held <= SHARE + FETCH_OBJECT + HEADER_SLACK);
        CHECK(!moq_pq_send_queue_budget_full(q));

        /* A group on the live subscription. */
        moq_subgroup_cfg_t sgc;
        moq_subgroup_cfg_init(&sgc);
        sgc.group_id = 7;
        moq_subgroup_handle_t sg;
        CHECK(moq_session_open_subgroup(h.server_session, pub, &sgc, h.now, &sg) ==
              MOQ_OK);
        static uint8_t live[LIVE_OBJECT];
        for (uint64_t o = 0; o < LIVE_OBJECTS; o++) {
            moq_rcbuf_t *buf = NULL;
            CHECK(moq_rcbuf_create(moq_alloc_default(), live, sizeof(live), &buf) ==
                  MOQ_OK);
            CHECK(moq_session_write_object(h.server_session, sg, o, buf, h.now) ==
                  MOQ_OK);
            if (buf) moq_rcbuf_decref(buf);
        }
        CHECK(moq_session_close_subgroup(h.server_session, sg, h.now) == MOQ_OK);
        for (int round = 0; round < 400 && got < LIVE_OBJECTS; round++) {
            written += write_response(&h, pf, &next);
            int wa = 0;
            if (pico_wt_harness_sim_round(&h, h.now + 5000, &wa) != 0) break;
            got += live_received(&h);
        }
        CHECK(got == LIVE_OBJECTS);
    }
    printf("%s: pico_wt parked fetch d%u: %u response Objects taken, %llu queued "
           "for them, %llu bytes at the fetcher, %u of %u live Objects received\n",
           g_failures == before ? "PASS" : "FAIL", (unsigned)version & 0xff,
           written, (unsigned long long)held,
           (unsigned long long)g_fetcher.parked_bytes, got, LIVE_OBJECTS);
    if (h.test_ctx && h.test_ctx->cnx_client && g_fetcher.next)
        picoquic_set_callback(h.test_ctx->cnx_client, g_fetcher.next,
                              g_fetcher.next_ctx);
    pico_wt_harness_cleanup(&h);
}

int main(void)
{
    run(MOQ_VERSION_DRAFT_16, 0x51);
    run(MOQ_VERSION_DRAFT_18, 0x52);
    run(MOQ_VERSION_DRAFT_22, 0x53);
    return g_failures ? 1 : 0;
}
