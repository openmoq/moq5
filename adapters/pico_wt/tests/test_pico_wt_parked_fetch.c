/*
 * FETCH responses and fills their receivers stopped reading, over the REAL
 * picoquic WebTransport adapter in the deterministic simulator: the
 * publisher's live data must still reach the subscriber.
 *
 * The subscriber withholds flow-control credit on the WebTransport streams
 * of the responses it parks: its connection callback keeps each such stream
 * from h3zero and the adapter and holds its window
 * (picoquic_set_app_flow_control), so the publisher's streams stop at the
 * subscriber's per-stream window while the publisher's writer keeps writing
 * every response, every round, until the session refuses it. The
 * publisher's send queue (one budget for the connection, the default) must
 * then hold, for one response, no more than one stream's share and the write
 * that crossed it, and for more, no more than half its budget and the write
 * that crossed it, with its budget not spent; a group published on a live
 * subscription after that must arrive whole. Rows, on drafts 16, 18 and 22:
 * one and six parked FETCH responses; six whose writers start in the round
 * their FETCHes are accepted, so each stream's FETCH_HEADER and first
 * Objects, at the header's publisher priority, go out together; three parked
 * beside a fourth the subscriber reads as it arrives, with credit to spare,
 * which keeps going. And six parked fills on draft 22.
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
#define PACED           (MOQ_PQ_SEND_QUEUE_CAP_DEFAULT / 2u)
#define MAX_PARKED      8
#define READ_WINDOW     (64u << 20)     /* a stream read as it arrives */

static const moq_bytes_t k_ns[] = { { (const uint8_t *)"pico", 4 },
                                    { (const uint8_t *)"wt", 2 } };

/* -- the subscriber's connection callback --------------------------------- */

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
    size_t park_max;
    uint64_t parked[MAX_PARKED];
    uint64_t parked_bytes[MAX_PARKED];
    size_t nparked;
    uint64_t read[MAX_PARKED];   /* past park_max: read as they arrive */
    size_t nread;
    uint64_t read_bytes;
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
 * every draft here, for FETCH responses and fills alike): the stream signal
 * 0x54, the session ID, then the MoQ stream. */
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

static bool is_read(uint64_t sid)
{
    for (size_t i = 0; i < g_fetcher.nread; i++)
        if (g_fetcher.read[i] == sid) return true;
    return false;
}

static int parked_index(uint64_t sid)
{
    for (size_t i = 0; i < g_fetcher.nparked; i++)
        if (g_fetcher.parked[i] == sid) return (int)i;
    return -1;
}

static int fetcher_cb(picoquic_cnx_t *cnx, uint64_t stream_id, uint8_t *bytes,
                      size_t length, picoquic_call_back_event_t event,
                      void *callback_ctx, void *stream_ctx)
{
    (void)callback_ctx;
    const bool data = event == picoquic_callback_stream_data ||
                      event == picoquic_callback_stream_fin;
    if (data && bytes && fetch_stream(stream_id, bytes, length) && g_fetcher.watch) {
        if (g_fetcher.nparked < g_fetcher.park_max &&
            picoquic_set_app_flow_control(cnx, stream_id, 1) == 0)
            g_fetcher.parked[g_fetcher.nparked++] = stream_id;
        else if (g_fetcher.nread < MAX_PARKED &&
                 picoquic_open_flow_control(cnx, stream_id, READ_WINDOW) == 0)
            g_fetcher.read[g_fetcher.nread++] = stream_id;
    }
    if (data && is_read(stream_id)) {
        g_fetcher.read_bytes += length;
        return 0;
    }
    const int at = parked_index(stream_id);
    if (at >= 0 && event != picoquic_callback_close &&
        event != picoquic_callback_application_close &&
        event != picoquic_callback_stateless_reset) {
        if (data) g_fetcher.parked_bytes[at] += length;
        return 0;
    }
    return g_fetcher.next(cnx, stream_id, bytes, length, event, g_fetcher.next_ctx,
                          stream_ctx);
}

/* -- the scenario --------------------------------------------------------- */

/* The subscriber's subscription to `track`, accepted by the publisher; with
 * `fill`, a fill of the past too, whose FILL_REQUEST the publisher holds. */
static int subscribe(pico_wt_harness_t *h, const char *track, bool fill,
                     moq_subscription_t *pub)
{
    moq_location_filter_cfg_t loc;
    moq_location_filter_cfg_init(&loc);
    loc.kind = MOQ_LOCATION_FILTER_ABSOLUTE_START;
    moq_fill_cfg_t fc;
    moq_fill_cfg_init(&fc);
    fc.location = &loc;
    moq_subscribe_cfg_t sc;
    moq_subscribe_cfg_init(&sc);
    sc.track_namespace = (moq_namespace_t){ k_ns, 2 };
    sc.track_name = (moq_bytes_t){ (const uint8_t *)track, strlen(track) };
    if (fill) {
        sc.filter = MOQ_SUBSCRIBE_FILTER_LARGEST_OBJECT;
        sc.fill = &fc;
    }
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
    if (fill) {
        ac.has_largest = true;
        ac.largest_group = 2;
        ac.largest_object = 0;
    }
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

/* One response the publisher writes: a FETCH or a fill. */
typedef struct {
    bool fill;
    moq_fetch_t fetch;
    moq_fill_t child;
    uint64_t next;
} resp_t;

static int fetch(pico_wt_harness_t *h, resp_t *r)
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
            r->fetch = ev.u.fetch_request.fetch;
            got = true;
        }
        moq_event_cleanup(&ev);
    }
    if (!got) return -1;
    g_fetcher.watch = true;
    moq_accept_fetch_cfg_t ac;
    moq_accept_fetch_cfg_init(&ac);
    ac.end_group = 1000;
    if (moq_session_accept_fetch(h->server_session, r->fetch, &ac, h->now) < 0)
        return -1;
    moq_pico_wt_service(h->server_conn, h->now);
    return pico_wt_harness_pump(h, 500);
}

/* `n` FETCHes from the subscriber, all accepted by the publisher with
 * nothing sent in between. */
static int fetch_at_once(pico_wt_harness_t *h, resp_t *r, int n)
{
    moq_fetch_cfg_t fc;
    moq_fetch_cfg_init(&fc);
    fc.track_namespace = (moq_namespace_t){ k_ns, 2 };
    fc.track_name = MOQ_BYTES_LITERAL("past");
    fc.end_group = 1000;
    for (int i = 0; i < n; i++) {
        moq_fetch_t cf;
        if (moq_session_fetch(h->client_session, &fc, h->now, &cf) < 0) return -1;
    }
    moq_pico_wt_service(h->client_conn, h->now);
    if (pico_wt_harness_pump(h, 500) != 0) return -1;
    int got = 0;
    moq_event_t ev;
    while (moq_session_poll_events(h->server_session, &ev, 1) > 0) {
        if (ev.kind == MOQ_EVENT_FETCH_REQUEST && got < n)
            r[got++].fetch = ev.u.fetch_request.fetch;
        moq_event_cleanup(&ev);
    }
    if (got != n) return -1;
    g_fetcher.watch = true;
    moq_accept_fetch_cfg_t ac;
    moq_accept_fetch_cfg_init(&ac);
    ac.end_group = 1000;
    for (int i = 0; i < n; i++)
        if (moq_session_accept_fetch(h->server_session, r[i].fetch, &ac, h->now) < 0)
            return -1;
    return 0;
}

/* A fill of a new subscription to `track`, opened by the publisher. */
static int open_fill_response(pico_wt_harness_t *h, const char *track, resp_t *r)
{
    moq_subscription_t pub;
    if (subscribe(h, track, true, &pub) != 0) return -1;
    bool got = false;
    moq_event_t ev;
    while (moq_session_poll_events(h->server_session, &ev, 1) > 0) {
        if (ev.kind == MOQ_EVENT_FILL_REQUEST) {
            r->child = ev.u.fill_request.fill;
            got = true;
        }
        moq_event_cleanup(&ev);
    }
    if (!got) return -1;
    r->fill = true;
    g_fetcher.watch = true;
    if (moq_session_open_fill(h->server_session, r->child, h->now) < 0) return -1;
    moq_pico_wt_service(h->server_conn, h->now);
    return pico_wt_harness_pump(h, 500);
}

static uint32_t write_response(pico_wt_harness_t *h, resp_t *r)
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
        oc.object_id = r->next;
        oc.publisher_priority = 128;     /* the FETCH_HEADER's placeholder */
        oc.payload = buf;
        moq_result_t rc = r->fill
            ? moq_session_write_fill_object(h->server_session, r->child, &oc, h->now)
            : moq_session_write_fetch_object(h->server_session, r->fetch, &oc, h->now);
        moq_rcbuf_decref(buf);
        if (rc != MOQ_OK) {
            CHECK(rc == MOQ_ERR_WOULD_BLOCK);
            return n;
        }
        r->next++;
        n++;
    }
}

static uint32_t write_all(pico_wt_harness_t *h, resp_t *r, int n)
{
    uint32_t taken = 0;
    for (int i = 0; i < n; i++) taken += write_response(h, &r[i]);
    return taken;
}

/* Live Objects the subscriber has received; every other event is dropped. */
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

/* One row: its responses, how many of them are parked, and whether their
 * writers start in the round the FETCHes are accepted. */
typedef struct {
    moq_version_t version;
    uint8_t cid;
    int responses;
    int parked;
    bool fills;
    bool at_once;
} row_t;

static void run(row_t row)
{
    const int before = g_failures;
    const moq_version_t version = row.version;
    const int nresp = row.responses;
    const bool fills = row.fills;
    pico_wt_harness_t h;
    pico_wt_harness_cfg_t cfg = { .cid_byte = row.cid, .request_capacity = 16,
                                  .max_events = 256, .version = version };
    memset(&g_fetcher, 0, sizeof(g_fetcher));
    g_fetcher.park_max = (size_t)row.parked;
    moq_subscription_t pub = MOQ_SUBSCRIPTION_INVALID;
    resp_t r[MAX_PARKED];
    memset(r, 0, sizeof(r));
    bool ok = pico_wt_harness_setup(&h, &cfg) == 0 &&
              pico_wt_harness_handshake(&h) == 0;
    if (ok) {
        picoquic_cnx_t *cnx = h.test_ctx->cnx_client;
        g_fetcher.next = picoquic_get_callback_function(cnx);
        g_fetcher.next_ctx = picoquic_get_callback_context(cnx);
        ok = g_fetcher.next != NULL;
        if (ok) picoquic_set_callback(cnx, fetcher_cb, NULL);
    }
    ok = ok && subscribe(&h, "video", false, &pub) == 0;
    if (ok && row.at_once) ok = fetch_at_once(&h, r, nresp) == 0;
    for (int i = 0; ok && !row.at_once && i < nresp; i++) {
        char track[16];
        snprintf(track, sizeof(track), "f%d", i);
        ok = (fills ? open_fill_response(&h, track, &r[i]) : fetch(&h, &r[i])) == 0;
    }
    CHECK(ok);
    uint32_t written = 0, got = 0;
    uint64_t held = 0, parked_bytes = 0;
    const uint64_t window =
        ok ? picoquic_get_transport_parameters(h.test_ctx->cnx_client, 1)
                 ->initial_max_stream_data_uni : 0;
    if (ok) {
        /* The writer runs every round while the subscriber withholds credit. */
        for (int round = 0; round < 400; round++) {
            written += write_all(&h, r, nresp);
            int wa = 0;
            if (pico_wt_harness_sim_round(&h, h.now + 5000, &wa) != 0) break;
            (void)live_received(&h);
        }
        /* A response the writer could not start before the limit has sent
         * nothing yet; every one that started is parked or read. */
        CHECK(g_fetcher.nparked == (size_t)row.parked ||
              (row.at_once && g_fetcher.nparked >= 4 &&
               g_fetcher.nparked <= (size_t)row.parked));
        for (size_t i = 0; i < g_fetcher.nparked; i++) {
            CHECK(g_fetcher.parked_bytes[i] > 0 && g_fetcher.parked_bytes[i] <= window);
            parked_bytes += g_fetcher.parked_bytes[i];
        }
        CHECK(written > 0);
        if (row.parked == nresp)
            CHECK((uint64_t)written * FETCH_OBJECT < (uint64_t)nresp * window + (2u << 20));
        moq_pq_send_queue_t *q = h.server_conn->endpoint_ctx.queue;
        held = moq_pq_send_queue_queued_bytes(q);
        CHECK(held <= (nresp == 1 ? SHARE : PACED) + FETCH_OBJECT + HEADER_SLACK);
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
            written += write_all(&h, r, nresp);
            int wa = 0;
            if (pico_wt_harness_sim_round(&h, h.now + 5000, &wa) != 0) break;
            got += live_received(&h);
        }
        CHECK(got == LIVE_OBJECTS);
        /* A response its subscriber reads keeps going beside the parked ones. */
        if (row.parked < nresp) {
            const uint64_t read_before = g_fetcher.read_bytes;
            for (int round = 0; round < 800; round++) {
                written += write_all(&h, r, nresp);
                int wa = 0;
                if (pico_wt_harness_sim_round(&h, h.now + 5000, &wa) != 0) break;
                (void)live_received(&h);
            }
            CHECK(g_fetcher.read_bytes - read_before >= 8u * FETCH_OBJECT);
        }
    }
    printf("%s: pico_wt parked %s d%u%s: %zu of %d parked, %u Objects taken, %llu "
           "queued, %llu bytes at the subscriber, %llu read, %u of %u live Objects "
           "received\n",
           g_failures == before ? "PASS" : "FAIL", fills ? "fills" : "fetch",
           (unsigned)version & 0xff, row.at_once ? " at once" : "", g_fetcher.nparked,
           nresp, written, (unsigned long long)held, (unsigned long long)parked_bytes,
           (unsigned long long)g_fetcher.read_bytes, got, LIVE_OBJECTS);
    if (h.test_ctx && h.test_ctx->cnx_client && g_fetcher.next)
        picoquic_set_callback(h.test_ctx->cnx_client, g_fetcher.next,
                              g_fetcher.next_ctx);
    pico_wt_harness_cleanup(&h);
}

int main(void)
{
    static const row_t rows[] = {
        { MOQ_VERSION_DRAFT_16, 0x51, 1, 1, false, false },
        { MOQ_VERSION_DRAFT_18, 0x52, 1, 1, false, false },
        { MOQ_VERSION_DRAFT_22, 0x53, 1, 1, false, false },
        { MOQ_VERSION_DRAFT_16, 0x54, 6, 6, false, false },
        { MOQ_VERSION_DRAFT_18, 0x55, 6, 6, false, false },
        { MOQ_VERSION_DRAFT_22, 0x56, 6, 6, false, false },
        { MOQ_VERSION_DRAFT_22, 0x57, 6, 6, true, false },
        { MOQ_VERSION_DRAFT_16, 0x58, 6, 6, false, true },
        { MOQ_VERSION_DRAFT_18, 0x59, 6, 6, false, true },
        { MOQ_VERSION_DRAFT_22, 0x5a, 6, 6, false, true },
        { MOQ_VERSION_DRAFT_16, 0x5b, 4, 3, false, false },
        { MOQ_VERSION_DRAFT_18, 0x5c, 4, 3, false, false },
        { MOQ_VERSION_DRAFT_22, 0x5d, 4, 3, false, false },
    };
    for (size_t i = 0; i < sizeof(rows) / sizeof(rows[0]); i++) run(rows[i]);
    return g_failures ? 1 : 0;
}
