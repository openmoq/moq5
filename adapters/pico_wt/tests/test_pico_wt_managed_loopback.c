/*
 * Managed pico WT loopback. A managed server and one or two managed
 * clients, each owning its own picoquic network thread, talk over real
 * loopback UDP.
 *
 *   --mode loopback (default): server + one client; the client
 *       subscribes, the server publishes one object, the client
 *       receives it; both are stopped and destroyed.
 *   --mode refuse: server + client1 (served) + client2; the second
 *       WT CONNECT is refused (one active connection). The server's path
 *       callback returns -1, h3zero answers HTTP 501, and the client maps
 *       the non-2xx status to connect_refused → fatal. So client2 reaches
 *       a terminal FATAL state in bounded time (wait()==MOQ_ERR_CLOSED),
 *       never reaches setup, gets no object, and exposes no session.
 *   --mode bigobj: server + one client; the server publishes a small
 *       control object and a 256 KiB object on one subgroup; the client
 *       verifies both arrive intact (exact length + byte pattern). The
 *       large transfer spans many packets/RTTs.
 *   --mode close: server + one client; after the object the client
 *       sends GOAWAY and (after the drain timer) reaches a clean
 *       terminal close — wait()/wake() return MOQ_ERR_CLOSED and the
 *       client is closed (not fatal) with MOQ_CLOSE_GOAWAY_TIMEOUT. The
 *       loop attempts a bounded best-effort flush of the CLOSE_SESSION
 *       capsule before stopping; the test also checks the server never
 *       goes fatal. (Prompt server-facade is_closed from the inbound
 *       capsule is timing-dependent over real threads; the capsule parse
 *       + close-code propagation are proven deterministically in
 *       test_pico_wt_loopback.)
 *   --mode stop_close: server + one client; after the object the app thread
 *       calls moq_pico_wt_managed_stop(cli). The client must send a bounded
 *       local QUIC CONNECTION_CLOSE before its packet loop exits, so the
 *       server reaches a clean terminal close promptly instead of retaining
 *       the WT session until QUIC idle timeout.
 *   --mode pump_exit_close: same peer-visible close obligation as stop_close,
 *       but the client leaves by returning nonzero from on_pump after object
 *       delivery. This prevents a stop-only fix from leaving callback-requested
 *       loop termination as an abrupt ghost-session path.
 *   --mode done_wait: server + one client that asks a 5 s delivery timeout
 *       and whose cfg sets done_wait_timeout_us to 300 ms with
 *       done_wait_exact. After its object the server ends the subscription
 *       with TRACK_ENDED announcing 3 streams (1 sent): the client's
 *       SUBSCRIBE_DONE comes after about 300 ms, not at the 5 s floor, so the
 *       wait and the flag reached the client's session.
 *   --mode done_wait_floor: the same without done_wait_exact: the 5 s
 *       delivery timeout floors the wait.
 *   --mode done_wait_old_layout: done_wait_exact set, but the client's
 *       struct_size ends before it: create() does not read it, so the floor
 *       holds.
 *   --mode announce: server + one client; the client REGISTERS a
 *       namespace after setup (moq_session_publish_namespace), the
 *       server must observe NAMESPACE_PUBLISHED with the exact parts
 *       and accept it, the client must observe NAMESPACE_ACCEPTED, and
 *       only then subscribe and receive the object. Models a relay flow
 *       (publisher announces, relay registers the namespace, subscriber
 *       resolves it) — proves WT carries the registration control
 *       messages end-to-end, not just subscribe/publish.
 *
 * Each side's MoQ work runs on its own network thread inside on_pump;
 * the main thread only creates/waits/stops/destroys and reads atomic
 * flags published through the facades' wait() barriers.
 *
 * Args: --cert <file> --key <file>
 *       [--mode loopback|bigobj|refuse|close|stop_close|pump_exit_close]
 */

#include <moq/moq.h>
#include <moq/pico_wt_managed.h>
#include <picoquic.h>

#include <stdatomic.h>
#include <stddef.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <time.h>     /* clock_gettime for the large-object transfer wait */
#include <unistd.h>   /* getpid for per-process port spreading */

static int failures = 0;
#define CHECK(expr) do { \
    if (!(expr)) { \
        fprintf(stderr, "FAIL: %s:%d: %s\n", __FILE__, __LINE__, #expr); \
        failures++; \
    } \
} while (0)

/* Per-attempt outcome, so a busy port (retryable) is not conflated
 * with a real handshake/protocol failure (fatal). */
typedef enum { RUN_OK = 1, RUN_RETRY = 0, RUN_HARD = -1 } run_status_t;

/* -- bigobj regression sizing --------------------------------------- */

/* Guards delivery of a large object over a WT subgroup stream: a small
 * control object followed by a 256 KiB object on the same subgroup, both
 * verified intact. A large object spans many packets and several RTTs. The
 * control object also proves the small path and ordering ahead of the big
 * one. */
#define BIGOBJ_SMALL          "ctrl"
#define BIGOBJ_SMALL_LEN      4u
#define BIGOBJ_BIG_SIZE       (256u * 1024u)
/* Deterministic, position-dependent pattern so a reorder or truncation
 * is caught, not just a wrong length. */
static uint8_t bigobj_byte(size_t i) { return (uint8_t)((i * 131u + 7u) & 0xffu); }

/* -- server side ---------------------------------------------------- */

typedef struct {
    atomic_int published; /* set on the network thread, read by the app thread
                           * (bigobj_drain), so it must be atomic. */
    size_t big_size;   /* >0: publish [control, big] on one subgroup */
    /* announce mode: the server must observe the client's namespace
     * registration and accept it before anything else proceeds. */
    int        expect_announce;
    atomic_int saw_announce;     /* NAMESPACE_PUBLISHED surfaced */
    atomic_int announce_ns_ok;   /* ...with the exact expected parts */
    atomic_int saw_done;         /* NAMESPACE_DONE surfaced (withdrawal) */
    /* datagram mode: the server subscribes to the client's track and waits
     * for one of its objects to arrive as an intact datagram. */
    int        subscribe_client;
    int        subscribe_sent;
    atomic_int got_datagram;
    /* done_wait mode: after the object, end the subscription with
     * TRACK_ENDED and a stream count that is never met. */
    int        done_mode;
    int        done_armed;
    moq_subscription_t done_sub;
    atomic_int done_sent;
} server_app_t;

#define DGRAM_PAYLOAD     "managed-client-datagram"
#define DGRAM_PAYLOAD_LEN (sizeof(DGRAM_PAYLOAD) - 1)

static void serve_subscribe(moq_session_t *s, moq_subscription_t sub,
                            uint64_t now, server_app_t *a)
{
    moq_accept_subscribe_cfg_t acfg;
    moq_accept_subscribe_cfg_init(&acfg);
    if (moq_session_accept_subscribe(s, sub, &acfg, now) < 0) return;

    moq_subgroup_cfg_t sgcfg;
    moq_subgroup_cfg_init(&sgcfg);
    sgcfg.group_id = 0;
    sgcfg.publisher_priority = 200;
    moq_subgroup_handle_t sg;
    if (moq_session_open_subgroup(s, sub, &sgcfg, now, &sg) < 0) return;

    if (a->big_size == 0) {
        moq_rcbuf_t *buf = NULL;
        if (moq_rcbuf_create(moq_alloc_default(),
                (const uint8_t *)"hello-pico-wt", 13, &buf) < 0) return;
        int wrc = moq_session_write_object(s, sg, 0, buf, now);
        moq_rcbuf_decref(buf);
        if (wrc < 0) { moq_session_close_subgroup(s, sg, now); return; }
        if (moq_session_close_subgroup(s, sg, now) < 0) return;
        if (a->done_mode) {
            a->done_sub = sub;
            a->done_armed = 1;
        }
        atomic_store(&a->published, 1);
        return;
    }

    /* Object 0: small control. Object 1: large. Same subgroup stream, so
     * this exercises header/payload/header/payload ordering and proves
     * the large body delivers in full. */
    moq_rcbuf_t *small = NULL;
    if (moq_rcbuf_create(moq_alloc_default(),
            (const uint8_t *)BIGOBJ_SMALL, BIGOBJ_SMALL_LEN, &small) < 0)
        return;
    int wrc = moq_session_write_object(s, sg, 0, small, now);
    moq_rcbuf_decref(small);
    if (wrc < 0) { moq_session_close_subgroup(s, sg, now); return; }

    uint8_t *big = (uint8_t *)malloc(a->big_size);
    if (!big) { moq_session_close_subgroup(s, sg, now); return; }
    for (size_t i = 0; i < a->big_size; i++) big[i] = bigobj_byte(i);
    moq_rcbuf_t *bbuf = NULL;
    if (moq_rcbuf_create(moq_alloc_default(), big, a->big_size, &bbuf) < 0) {
        free(big);
        moq_session_close_subgroup(s, sg, now);
        return;
    }
    free(big);   /* rcbuf_create copies */
    wrc = moq_session_write_object(s, sg, 1, bbuf, now);
    moq_rcbuf_decref(bbuf);
    if (wrc < 0) { moq_session_close_subgroup(s, sg, now); return; }

    if (moq_session_close_subgroup(s, sg, now) < 0) return;
    atomic_store(&a->published, 1);
}

static int server_pump(moq_pico_wt_managed_t *m, uint64_t now, void *ctx)
{
    server_app_t *a = (server_app_t *)ctx;
    moq_session_t *s = moq_pico_wt_managed_session(m);
    if (!s) return 0;
    moq_event_t ev;
    while (moq_session_poll_events(s, &ev, 1) > 0) {
        if (ev.kind == MOQ_EVENT_SETUP_COMPLETE && a->subscribe_client &&
            !a->subscribe_sent) {
            moq_subscribe_cfg_t sc;
            moq_subscribe_cfg_init(&sc);
            static const moq_bytes_t ns[] = { {(const uint8_t *)"dg", 2} };
            sc.track_namespace.parts = ns;
            sc.track_namespace.count = 1;
            sc.track_name = (moq_bytes_t){(const uint8_t *)"t", 1};
            sc.filter = MOQ_SUBSCRIBE_FILTER_NEXT_GROUP;
            moq_subscription_t sub;
            if (moq_session_subscribe(s, &sc, now, &sub) >= 0)
                a->subscribe_sent = 1;
        } else if (ev.kind == MOQ_EVENT_OBJECT_RECEIVED && a->subscribe_client) {
            const moq_object_received_event_t *o = &ev.u.object_received;
            if (o->datagram && o->payload &&
                moq_rcbuf_len(o->payload) == DGRAM_PAYLOAD_LEN &&
                memcmp(moq_rcbuf_data(o->payload), DGRAM_PAYLOAD,
                       DGRAM_PAYLOAD_LEN) == 0)
                atomic_store(&a->got_datagram, 1);
        } else if (ev.kind == MOQ_EVENT_SUBSCRIBE_REQUEST && !atomic_load(&a->published)) {
            serve_subscribe(s, ev.u.subscribe_request.sub, now, a);
        } else if (ev.kind == MOQ_EVENT_NAMESPACE_PUBLISHED &&
                   a->expect_announce) {
            /* The client's registration reached us over WT. Verify the exact
             * namespace parts (borrowed; valid until the next advancing
             * call), then accept so the client sees NAMESPACE_ACCEPTED. */
            const moq_namespace_published_event_t *np =
                &ev.u.namespace_published;
            int ok = np->track_namespace.count == 2 &&
                     np->track_namespace.parts[0].len == 4 &&
                     memcmp(np->track_namespace.parts[0].data, "pico", 4) == 0 &&
                     np->track_namespace.parts[1].len == 2 &&
                     memcmp(np->track_namespace.parts[1].data, "wt", 2) == 0;
            if (ok) atomic_store(&a->announce_ns_ok, 1);
            moq_accept_namespace_cfg_t acc;
            moq_accept_namespace_cfg_init(&acc);
            if (moq_session_accept_namespace(s, np->ann, &acc, now) == MOQ_OK)
                atomic_store(&a->saw_announce, 1);
        } else if (ev.kind == MOQ_EVENT_NAMESPACE_DONE && a->expect_announce) {
            /* The announcer withdrew (draft-18: aborted the request bidi).
             * Seeing DONE proves the abort's RESET/STOP arrived intact rather
             * than tearing the WT session down. */
            atomic_store(&a->saw_done, 1);
        }
        moq_event_cleanup(&ev);
    }
    /* Retried on later pumps while the subgroup's FIN is still owed. */
    if (a->done_armed && !atomic_load(&a->done_sent)) {
        moq_done_subscribe_cfg_t dc;
        moq_done_subscribe_cfg_init(&dc);
        dc.status_code = 0x2;     /* TRACK_ENDED: the receiver waits */
        dc.stream_count = 3;      /* only 1 is ever sent */
        if (moq_session_done_subscribe(s, a->done_sub, &dc, now) >= 0)
            atomic_store(&a->done_sent, 1);
    }
    return 0;
}

/* -- client side ---------------------------------------------------- */

typedef struct {
    int        subscribed;
    atomic_int got_object;
    /* bigobj mode: verify a small control object and a large object both
     * arrive intact (exact length + position-dependent pattern). */
    size_t     expect_big;       /* >0 enables bigobj verification */
    atomic_int small_ok;
    atomic_int big_ok;
    atomic_int big_bad;          /* length/content mismatch seen */
    /* close mode: after the object, the client initiates GOAWAY and
     * keeps pumping so the drain timer fires and the facade reaches its
     * terminal clean-closed state (rather than pump-exiting). */
    int        initiate_goaway;
    int        goaway_sent;
    int        goaway_rc;   /* moq_session_goaway() result (close mode) */
    /* announce mode: register the namespace after setup, subscribe only
     * once the server accepted the registration. */
    int        do_announce;
    int        announce_sent;
    int        announce_rc;      /* moq_session_publish_namespace() result */
    moq_announcement_t ann;      /* handle from publish_namespace (for withdraw) */
    atomic_int ns_accepted;      /* NAMESPACE_ACCEPTED observed */
    atomic_int ns_rejected;      /* NAMESPACE_REJECTED observed (failure) */
    /* done mode: after acceptance, withdraw the registration
     * (moq_session_publish_namespace_done) — draft-18 aborts the request
     * bidi, which over WebTransport must NOT tear the session down. */
    int        do_done;
    int        done_sent;
    int        done_rc;          /* moq_session_publish_namespace_done() result */
    /* datagram mode: accept the server's subscription and publish objects as
     * datagrams (lossy, so one per pump) until the server has one. */
    int        publish_datagram;
    moq_subscription_t dg_sub;
    int        dg_accepted;
    uint64_t   dg_next_object;
    int        dg_send_errors;
    atomic_int *dg_delivered;    /* the server's got_datagram */
    /* bigobj drain mode: keep pumping after the objects -- until the test
     * stops the client -- so the subgroup's FIN arrives and its data is
     * acknowledged, and record that FIN: SUBGROUP_FINISHED for this
     * subscription's group 0 / subgroup 0, last Object 1. */
    int        keep_until_stopped;
    moq_subscription_t sub;
    atomic_int fin_ok;
    /* done_wait mode: keep pumping until SUBSCRIBE_DONE, timing it from the
     * object (CLOCK_MONOTONIC ns). */
    int        wait_for_done;
    atomic_int sub_done;
    _Atomic uint64_t object_ns;
    _Atomic uint64_t done_ns;
} client_app_t;

static uint64_t mono_ns(void)
{
    struct timespec t;
    clock_gettime(CLOCK_MONOTONIC, &t);
    return (uint64_t)t.tv_sec * 1000000000ull + (uint64_t)t.tv_nsec;
}

static uint32_t g_client_delivery_timeout_ms;   /* the next SUBSCRIBE's; 0 = none */

static void client_subscribe(moq_session_t *s, client_app_t *a)
{
    moq_subscribe_cfg_t sc;
    moq_subscribe_cfg_init(&sc);
    static const moq_bytes_t ns[] = {
        {(const uint8_t *)"pico", 4}, {(const uint8_t *)"wt", 2}
    };
    sc.track_namespace.parts = ns;
    sc.track_namespace.count = 2;
    sc.track_name = (moq_bytes_t){(const uint8_t *)"video", 5};
    sc.filter = MOQ_SUBSCRIBE_FILTER_NEXT_GROUP;
    if (g_client_delivery_timeout_ms) {   /* floors the done wait */
        sc.delivery_timeout_flags |= MOQ_SUBSCRIBE_OBJECT_DELIVERY_TIMEOUT;
        sc.object_delivery_timeout_ms = g_client_delivery_timeout_ms;
    }
    moq_subscription_t sub;
    if (moq_session_subscribe(s, &sc, 0, &sub) >= 0) {
        a->subscribed = 1;
        a->sub = sub;
    }
}

static int client_pump(moq_pico_wt_managed_t *m, uint64_t now, void *ctx)
{
    client_app_t *a = (client_app_t *)ctx;
    moq_session_t *s = moq_pico_wt_managed_session(m);
    if (!s) return 0;
    moq_event_t ev;
    while (moq_session_poll_events(s, &ev, 1) > 0) {
        if (a->publish_datagram) {
            if (ev.kind == MOQ_EVENT_SUBSCRIBE_REQUEST && !a->dg_accepted) {
                moq_accept_subscribe_cfg_t ac;
                moq_accept_subscribe_cfg_init(&ac);
                if (moq_session_accept_subscribe(s, ev.u.subscribe_request.sub,
                                                 &ac, now) == MOQ_OK) {
                    a->dg_sub = ev.u.subscribe_request.sub;
                    a->dg_accepted = 1;
                }
            }
            moq_event_cleanup(&ev);
            continue;
        }
        if (ev.kind == MOQ_EVENT_SETUP_COMPLETE && !a->subscribed) {
            if (a->do_announce) {
                /* Relay-flow ordering: register the namespace first; the
                 * subscribe is issued only on NAMESPACE_ACCEPTED below. */
                if (!a->announce_sent) {
                    moq_publish_namespace_cfg_t nc;
                    moq_publish_namespace_cfg_init(&nc);
                    static const moq_bytes_t ns[] = {
                        {(const uint8_t *)"pico", 4},
                        {(const uint8_t *)"wt", 2}
                    };
                    nc.track_namespace.parts = ns;
                    nc.track_namespace.count = 2;
                    a->announce_rc =
                        (int)moq_session_publish_namespace(s, &nc, now,
                                                           &a->ann);
                    a->announce_sent = 1;
                }
            } else {
                client_subscribe(s, a);
            }
        } else if (ev.kind == MOQ_EVENT_NAMESPACE_ACCEPTED && a->do_announce) {
            atomic_store(&a->ns_accepted, 1);
            if (!a->subscribed) client_subscribe(s, a);
            /* Withdraw after acceptance: draft-18 aborts the announce request
             * bidi (RESET/STOP). The subscription and its object delivery must
             * survive it, proving the WT session stays usable. */
            if (a->do_done && !a->done_sent) {
                a->done_rc = (int)moq_session_publish_namespace_done(
                    s, a->ann, now);
                a->done_sent = 1;
            }
        } else if (ev.kind == MOQ_EVENT_NAMESPACE_REJECTED && a->do_announce) {
            atomic_store(&a->ns_rejected, 1);
        } else if (ev.kind == MOQ_EVENT_SUBSCRIBE_DONE && a->wait_for_done) {
            if (!atomic_load(&a->done_ns)) atomic_store(&a->done_ns, mono_ns());
            atomic_store(&a->sub_done, 1);
        } else if (ev.kind == MOQ_EVENT_SUBGROUP_FINISHED && a->keep_until_stopped) {
            const moq_subgroup_finished_event_t *f = &ev.u.subgroup_finished;
            if (moq_subscription_eq(f->sub, a->sub) && f->group_id == 0 && f->subgroup_id == 0 &&
                f->has_last_object && f->last_object_id == 1)
                atomic_store(&a->fin_ok, 1);
        } else if (ev.kind == MOQ_EVENT_OBJECT_RECEIVED) {
            if (a->expect_big > 0) {
                /* Verify each object's length and pattern; only signal
                 * done once BOTH the control and the large object land. */
                const moq_object_received_event_t *o =
                    &ev.u.object_received;
                const uint8_t *p = o->payload ? moq_rcbuf_data(o->payload)
                                              : NULL;
                size_t plen = o->payload ? moq_rcbuf_len(o->payload) : 0;
                if (o->object_id == 0) {
                    if (plen == BIGOBJ_SMALL_LEN && p &&
                        memcmp(p, BIGOBJ_SMALL, BIGOBJ_SMALL_LEN) == 0)
                        atomic_store(&a->small_ok, 1);
                    else
                        atomic_store(&a->big_bad, 1);
                } else if (o->object_id == 1) {
                    int ok = (plen == a->expect_big) && p;
                    for (size_t i = 0; ok && i < plen; i++)
                        if (p[i] != bigobj_byte(i)) ok = 0;
                    if (ok) atomic_store(&a->big_ok, 1);
                    else    atomic_store(&a->big_bad, 1);
                }
                if (atomic_load(&a->small_ok) && atomic_load(&a->big_ok))
                    atomic_store(&a->got_object, 1);
                moq_event_cleanup(&ev);
                continue;
            }
            if (a->wait_for_done && !atomic_load(&a->object_ns))
                atomic_store(&a->object_ns, mono_ns());
            atomic_store(&a->got_object, 1);
            if (a->initiate_goaway && !a->goaway_sent) {
                /* Client GOAWAY (uri_len 0) → DRAINING → drain timer →
                 * CLOSE_SESSION → clean local close. */
                a->goaway_rc = (int)moq_session_goaway(s, NULL, 0, now);
                a->goaway_sent = 1;
            }
        }
        moq_event_cleanup(&ev);
    }
    if (a->publish_datagram) {
        if (a->dg_accepted && !atomic_load(a->dg_delivered)) {
            moq_rcbuf_t *buf = NULL;
            if (moq_rcbuf_create(moq_alloc_default(),
                    (const uint8_t *)DGRAM_PAYLOAD, DGRAM_PAYLOAD_LEN, &buf) == MOQ_OK) {
                if (moq_session_send_object_datagram(s, a->dg_sub, 0,
                        a->dg_next_object++, 128, false, buf, NULL, 0,
                        now) != MOQ_OK)
                    a->dg_send_errors++;
                moq_rcbuf_decref(buf);
            }
        }
        return 0;
    }
    if (a->wait_for_done)
        return atomic_load(&a->sub_done) ? 1 : 0;   /* run until done */
    if (a->initiate_goaway || a->keep_until_stopped)
        return 0;  /* keep running: the closed state, or the drain's FIN/ACKs */
    return atomic_load(&a->got_object) ? 1 : 0;  /* else pump-exit */
}

/* -- helpers -------------------------------------------------------- */

static moq_pico_wt_managed_t *make_server_ex(const char *cert, const char *key,
                                             int port, server_app_t *app,
                                             const char *wt_protocols)
{
    moq_pico_wt_managed_cfg_t cfg;
    moq_pico_wt_managed_cfg_init(&cfg);
    cfg.alloc = moq_alloc_default();
    cfg.perspective = MOQ_PERSPECTIVE_SERVER;
    cfg.cert_path = cert;
    cfg.key_path = key;
    cfg.port = port;
    cfg.send_request_capacity = true;   /* grant clients credit */
    cfg.initial_request_capacity = 16;
    cfg.on_pump = server_pump;
    cfg.on_pump_ctx = app;
    cfg.wt_protocols = wt_protocols;
    moq_pico_wt_managed_t *srv = NULL;
    if (moq_pico_wt_managed_create(&cfg, &srv) != MOQ_OK)
        return NULL;
    return srv;
}

static moq_pico_wt_managed_t *make_server(const char *cert, const char *key,
                                          int port, server_app_t *app)
{
    return make_server_ex(cert, key, port, app, NULL);
}

/* configure_quic hook: model a relay (e.g. moqx) that negotiates
 * WebTransport but does NOT advertise the reset_stream_at transport parameter.
 * picowt_set_default_transport_parameters has already enabled it on the default
 * TP; clear it so this server omits it on the wire. */
static int server_drop_reset_stream_at(picoquic_quic_t *quic, void *ctx)
{
    (void)ctx;
    picoquic_tp_t const *tp = picoquic_get_default_tp(quic);
    if (tp) ((picoquic_tp_t *)tp)->is_reset_stream_at_enabled = 0;
    return 0;
}

/* A configure_quic hook captures the advertised inbound per-uni-stream
 * flow-control window the adapter set on the default TPs (the hook runs after
 * the adapter applies its receive credit), so a test can assert the receiver
 * advertises enough inbound credit for large objects. Optional, installed
 * per-create via the pointer below. */
static uint64_t g_observed_uni_window;
static int (*g_client_configure_quic)(picoquic_quic_t *, void *);
/* Request credit the client grants the server (0 = none, the default). */
static uint32_t g_client_request_capacity;

static int capture_recv_window(picoquic_quic_t *quic, void *ctx)
{
    (void)ctx;
    picoquic_tp_t const *tp = picoquic_get_default_tp(quic);
    if (tp) g_observed_uni_window = tp->initial_max_stream_data_uni;
    return 0;
}

/* configure_quic hook: force the receiver's advertised inbound per-uni-stream
 * window back down to picoquic's ~64 KiB default, overriding the adapter's large
 * receive credit. A 256 KiB object then cannot be sent in one window: the
 * publisher must resume sending each time the peer extends credit with
 * MAX_STREAM_DATA. Used by the bigobj_smallwin mode to prove send resumption
 * works across many flow-control windows (independent of teardown timing). */
static int force_small_recv_window(picoquic_quic_t *quic, void *ctx)
{
    (void)ctx;
    picoquic_tp_t const *tp = picoquic_get_default_tp(quic);
    if (tp) {
        ((picoquic_tp_t *)tp)->initial_max_stream_data_uni = 65535;
        g_observed_uni_window = 65535;
    }
    return 0;
}

static moq_pico_wt_managed_t *make_server_no_rsa(const char *cert,
                                                 const char *key,
                                                 int port, server_app_t *app)
{
    moq_pico_wt_managed_cfg_t cfg;
    moq_pico_wt_managed_cfg_init(&cfg);
    cfg.alloc = moq_alloc_default();
    cfg.perspective = MOQ_PERSPECTIVE_SERVER;
    cfg.cert_path = cert;
    cfg.key_path = key;
    cfg.port = port;
    cfg.send_request_capacity = true;
    cfg.initial_request_capacity = 16;
    cfg.on_pump = server_pump;
    cfg.on_pump_ctx = app;
    cfg.configure_quic = server_drop_reset_stream_at;
    moq_pico_wt_managed_t *srv = NULL;
    if (moq_pico_wt_managed_create(&cfg, &srv) != MOQ_OK)
        return NULL;
    return srv;
}

static moq_pico_wt_managed_t *make_client_ex2(int port, client_app_t *app,
                                              uint64_t goaway_timeout_us,
                                              const char *wt_protocols)
{
    moq_pico_wt_managed_cfg_t cfg;
    moq_pico_wt_managed_cfg_init(&cfg);
    cfg.alloc = moq_alloc_default();
    cfg.perspective = MOQ_PERSPECTIVE_CLIENT;
    cfg.host = "127.0.0.1";
    cfg.port = port;
    cfg.insecure_skip_verify = true;
    cfg.goaway_timeout_us = goaway_timeout_us;
    cfg.on_pump = client_pump;
    cfg.on_pump_ctx = app;
    cfg.wt_protocols = wt_protocols;
    if (g_client_configure_quic)
        cfg.configure_quic = g_client_configure_quic;
    if (g_client_request_capacity) {
        cfg.send_request_capacity = true;
        cfg.initial_request_capacity = g_client_request_capacity;
    }
    moq_pico_wt_managed_t *cli = NULL;
    if (moq_pico_wt_managed_create(&cfg, &cli) != MOQ_OK)
        return NULL;
    return cli;
}

static moq_pico_wt_managed_t *make_client_ex(int port, client_app_t *app,
                                             uint64_t goaway_timeout_us)
{
    return make_client_ex2(port, app, goaway_timeout_us, NULL);
}

static moq_pico_wt_managed_t *make_client(int port, client_app_t *app)
{
    return make_client_ex(port, app, 0);
}

/* -- monotonic deadlines ------------------------------------------- *
 * moq_pico_wt_managed_wait() returns early whenever the facade has activity,
 * so a loop that counts calls as if each took its full timeout runs out of
 * budget long before the time it stands for. Every wait in this file is
 * bounded by a monotonic deadline instead: each call waits at most the time
 * left, and the deadline compares whole timespecs. */
typedef struct { struct timespec end; } mono_deadline_t;

static mono_deadline_t deadline_after_ms(uint64_t ms)
{
    mono_deadline_t d;
    clock_gettime(CLOCK_MONOTONIC, &d.end);
    d.end.tv_sec += (time_t)(ms / 1000);
    d.end.tv_nsec += (long)((ms % 1000) * 1000000);
    if (d.end.tv_nsec >= 1000000000L) { d.end.tv_sec++; d.end.tv_nsec -= 1000000000L; }
    return d;
}

/* Microseconds left before the deadline; 0 once it has passed. */
static uint64_t deadline_left_us(const mono_deadline_t *d)
{
    struct timespec now;
    clock_gettime(CLOCK_MONOTONIC, &now);
    if (now.tv_sec > d->end.tv_sec ||
        (now.tv_sec == d->end.tv_sec && now.tv_nsec >= d->end.tv_nsec))
        return 0;
    int64_t us = (int64_t)(d->end.tv_sec - now.tv_sec) * 1000000 +
                 (d->end.tv_nsec - now.tv_nsec) / 1000;
    return us > 0 ? (uint64_t)us : 1;
}

/* The wait primitive the helpers call (a control swaps it in). */
static moq_result_t (*g_wait_fn)(moq_pico_wt_managed_t *, uint64_t) =
    moq_pico_wt_managed_wait;

/* One wait on `m` of at most `step_us`, cut to the time left. Returns
 * MOQ_DONE without waiting once the deadline has passed. */
static moq_result_t wait_step(moq_pico_wt_managed_t *m, const mono_deadline_t *d,
                              uint64_t step_us)
{
    uint64_t left = deadline_left_us(d);
    if (left == 0) return MOQ_DONE;
    return g_wait_fn(m, left < step_us ? left : step_us);
}

/* Wait on `m` until `done(ctx)` holds, the facade is terminal, or the
 * deadline passes. Returns the last wait result (MOQ_DONE at the deadline). */
static moq_result_t wait_until(moq_pico_wt_managed_t *m, const mono_deadline_t *d,
                               uint64_t step_us, bool (*done)(void *), void *ctx)
{
    moq_result_t r = MOQ_DONE;
    while (!(done && done(ctx))) {
        if (deadline_left_us(d) == 0) return MOQ_DONE;
        r = wait_step(m, d, step_us);
        if (r == MOQ_ERR_CLOSED) break;
    }
    return r;
}

/* Let `m` run for `ms` of wall time. */
static void settle(moq_pico_wt_managed_t *m, uint64_t ms)
{
    mono_deadline_t d = deadline_after_ms(ms);
    (void)wait_until(m, &d, 100000, NULL, NULL);
}

static bool got_object_pred(void *ctx)
{ return atomic_load(&((client_app_t *)ctx)->got_object) != 0; }

static bool srv_closed_pred(void *ctx)
{ return moq_pico_wt_managed_is_closed((moq_pico_wt_managed_t *)ctx); }

static bool fatal_pred(void *ctx)
{ return moq_pico_wt_managed_is_fatal((moq_pico_wt_managed_t *)ctx); }

/* Wait up to timeout_sec of wall time for the client's object. */
static void wait_for_object(moq_pico_wt_managed_t *cli, client_app_t *app,
                            int timeout_sec)
{
    mono_deadline_t d = deadline_after_ms((uint64_t)timeout_sec * 1000);
    (void)wait_until(cli, &d, 200000, got_object_pred, app);
}

/* Control: the deadline holds against a wait that always returns at once (a
 * facade with constant activity). The loop must still run for the full budget,
 * not stop after a count of calls. */
static moq_result_t wait_returns_at_once(moq_pico_wt_managed_t *m, uint64_t us)
{ (void)m; (void)us; return MOQ_OK; }

static void deadline_fast_wake_control(void)
{
    g_wait_fn = wait_returns_at_once;
    struct timespec t0, t1;
    clock_gettime(CLOCK_MONOTONIC, &t0);
    mono_deadline_t d = deadline_after_ms(150);
    moq_result_t r = wait_until(NULL, &d, 200000, NULL, NULL);
    clock_gettime(CLOCK_MONOTONIC, &t1);
    g_wait_fn = moq_pico_wt_managed_wait;
    int64_t el_us = (int64_t)(t1.tv_sec - t0.tv_sec) * 1000000 +
                    (t1.tv_nsec - t0.tv_nsec) / 1000;
    CHECK(r == MOQ_DONE);
    CHECK(el_us >= 150000);
}

/* -- scenarios ------------------------------------------------------ */

static run_status_t run_loopback_proto(const char *cert, const char *key,
                                       int port, int timeout_sec,
                                       const char *wt_protocols,
                                       int expect_peer_close)
{
    server_app_t sapp; memset(&sapp, 0, sizeof(sapp));
    moq_pico_wt_managed_t *srv =
        make_server_ex(cert, key, port, &sapp, wt_protocols);
    if (!srv) return RUN_RETRY;            /* bind/create — retry */
    settle(srv, 300);

    client_app_t capp; memset(&capp, 0, sizeof(capp));
    atomic_init(&capp.got_object, 0);
    moq_pico_wt_managed_t *cli = make_client_ex2(
        moq_pico_wt_managed_local_port(srv), &capp, 0, wt_protocols);
    if (!cli) {
        moq_pico_wt_managed_stop(srv);
        moq_pico_wt_managed_destroy(srv);
        return RUN_RETRY;
    }

    wait_for_object(cli, &capp, timeout_sec);

    int got = atomic_load(&capp.got_object);
    int fatal = moq_pico_wt_managed_is_fatal(cli) ||
                moq_pico_wt_managed_is_fatal(srv);
    int closed = moq_pico_wt_managed_is_closed(cli);

    if (got) {
        /* Pump-exit terminal contract: client on_pump returned nonzero
         * after the object, so wait() is CLOSED and the state is neither
         * fatal nor a clean session close (distinct from run_close). */
        CHECK(moq_pico_wt_managed_wait(cli, 1000000) == MOQ_ERR_CLOSED);
        CHECK(!moq_pico_wt_managed_is_fatal(cli));
        CHECK(!moq_pico_wt_managed_is_closed(cli));
        if (expect_peer_close) {
            mono_deadline_t d = deadline_after_ms(5000);
            (void)wait_until(srv, &d, 100000, srv_closed_pred, srv);
            CHECK(moq_pico_wt_managed_is_closed(srv));
            CHECK(!moq_pico_wt_managed_is_fatal(srv));
            CHECK(moq_pico_wt_managed_close_code(srv) == 0);
        }
    }

    moq_pico_wt_managed_stop(cli);     /* join → capp.subscribed safe */
    int reached_setup = capp.subscribed;
    moq_pico_wt_managed_destroy(cli);
    moq_pico_wt_managed_stop(srv);
    moq_pico_wt_managed_destroy(srv);

    if (got) return RUN_OK;
    if (reached_setup || fatal) {
        fprintf(stderr, "[loopback] port %d HARD FAIL: "
                "setup_reached=%d fatal=%d closed=%d got=0\n",
                port, reached_setup, fatal, closed);
        return RUN_HARD;                  /* real handshake/object failure */
    }
    fprintf(stderr, "[loopback] port %d: no setup reached "
            "(retryable; port may be busy)\n", port);
    return RUN_RETRY;
}

/* The client's done_wait_timeout_us and done_wait_exact reach its session: a
 * PUBLISH_DONE whose count is never met ends after about 300 ms with the flag,
 * and at the 5 s delivery-timeout floor without it (or past struct_size). */
static bool sub_done_pred(void *ctx)
{ return atomic_load(&((client_app_t *)ctx)->sub_done) != 0; }

static run_status_t run_done_wait(const char *cert, const char *key, int port,
                                  int timeout_sec, int mode)
{
    /* mode 0: done_wait_exact; 1: no flag (the floor); 2: the flag past the
     * client's struct_size (the floor). */
    server_app_t sapp; memset(&sapp, 0, sizeof(sapp));
    sapp.done_mode = 1;
    moq_pico_wt_managed_t *srv = make_server_ex(cert, key, port, &sapp, NULL);
    if (!srv) return RUN_RETRY;
    settle(srv, 300);

    client_app_t capp; memset(&capp, 0, sizeof(capp));
    capp.wait_for_done = 1;
    moq_pico_wt_managed_cfg_t cfg;
    moq_pico_wt_managed_cfg_init_sized(&cfg, sizeof(cfg));  /* tail fields */
    cfg.alloc = moq_alloc_default();
    cfg.perspective = MOQ_PERSPECTIVE_CLIENT;
    cfg.host = "127.0.0.1";
    cfg.port = moq_pico_wt_managed_local_port(srv);
    cfg.insecure_skip_verify = true;
    cfg.on_pump = client_pump;
    cfg.on_pump_ctx = &capp;
    cfg.done_wait_timeout_us = 300000;
    cfg.done_wait_exact = mode != 1;
    if (mode == 2)   /* an older caller's layout: the flag is past it */
        cfg.struct_size = (uint32_t)offsetof(moq_pico_wt_managed_cfg_t,
                                             done_wait_exact);
    g_client_delivery_timeout_ms = 5000;
    moq_pico_wt_managed_t *cli = NULL;
    if (moq_pico_wt_managed_create(&cfg, &cli) != MOQ_OK) {
        moq_pico_wt_managed_stop(srv);
        moq_pico_wt_managed_destroy(srv);
        return RUN_RETRY;
    }
    mono_deadline_t d = deadline_after_ms((uint64_t)timeout_sec * 1000);
    (void)wait_until(cli, &d, 200000, sub_done_pred, &capp);
    g_client_delivery_timeout_ms = 0;

    moq_pico_wt_managed_stop(cli);
    int reached_setup = capp.subscribed;
    int got = atomic_load(&capp.got_object);
    int done = atomic_load(&capp.sub_done);
    uint64_t on = atomic_load(&capp.object_ns), dn = atomic_load(&capp.done_ns);
    uint64_t ms = (on && dn > on) ? (dn - on) / 1000000ull : 0;
    moq_pico_wt_managed_destroy(cli);
    int sent = atomic_load(&sapp.done_sent);
    moq_pico_wt_managed_stop(srv);
    moq_pico_wt_managed_destroy(srv);

    printf("[done_wait] object=%d done_sent=%d sub_done=%d "
           "object->done %llu ms\n", got, sent, done, (unsigned long long)ms);
    if (!reached_setup && !got) return RUN_RETRY;
    CHECK(got);
    CHECK(sent);
    CHECK(done);
    int timing_ok;
    if (mode == 0) {
        CHECK(ms >= 250);       /* TRACK_ENDED still waits: not ended early */
        CHECK(ms < 3000);       /* the 300 ms as given, well before the floor */
        timing_ok = ms >= 250 && ms < 3000;
    } else {
        CHECK(ms >= 4500);      /* the 5 s delivery-timeout floor */
        timing_ok = ms >= 4500;
    }
    if (!(got && sent && done && timing_ok)) return RUN_HARD;
    return RUN_OK;
}

/* A managed client publishes object datagrams. The managed client owns the
 * connection's callback context (it wraps h3zero's callback), so the datagram
 * send path must reach h3zero through the endpoint's own h3zero context; the
 * server subscribes to the client and must receive an intact datagram, with
 * neither side fatal, then both tear down cleanly. */
static run_status_t run_datagram(const char *cert, const char *key, int port,
                                 int timeout_sec, const char *wt_protocols)
{
    server_app_t sapp; memset(&sapp, 0, sizeof(sapp));
    sapp.subscribe_client = 1;
    atomic_init(&sapp.got_datagram, 0);
    moq_pico_wt_managed_t *srv =
        make_server_ex(cert, key, port, &sapp, wt_protocols);
    if (!srv) return RUN_RETRY;
    settle(srv, 300);

    client_app_t capp; memset(&capp, 0, sizeof(capp));
    capp.publish_datagram = 1;
    capp.dg_delivered = &sapp.got_datagram;
    g_client_request_capacity = 4;   /* the server's SUBSCRIBE needs credit */
    moq_pico_wt_managed_t *cli = make_client_ex2(
        moq_pico_wt_managed_local_port(srv), &capp, 0, wt_protocols);
    g_client_request_capacity = 0;
    if (!cli) {
        moq_pico_wt_managed_stop(srv);
        moq_pico_wt_managed_destroy(srv);
        return RUN_RETRY;
    }

    mono_deadline_t d = deadline_after_ms((uint64_t)timeout_sec * 1000);
    while (!atomic_load(&sapp.got_datagram) &&
           wait_step(cli, &d, 100000) != MOQ_ERR_CLOSED &&
           deadline_left_us(&d) > 0) {
    }
    int got = atomic_load(&sapp.got_datagram);
    int fatal = moq_pico_wt_managed_is_fatal(cli) ||
                moq_pico_wt_managed_is_fatal(srv);
    moq_pico_wt_managed_stop(cli);
    int accepted = capp.dg_accepted;
    int send_errors = capp.dg_send_errors;
    moq_pico_wt_managed_destroy(cli);
    moq_pico_wt_managed_stop(srv);
    moq_pico_wt_managed_destroy(srv);

    if (got) {
        CHECK(!fatal);
        CHECK(send_errors == 0);
        return RUN_OK;
    }
    if (accepted || fatal) {
        fprintf(stderr, "[datagram] port %d HARD FAIL: accepted=%d fatal=%d "
                "send_errors=%d got=0\n", port, accepted, fatal, send_errors);
        return RUN_HARD;
    }
    return RUN_RETRY;
}

/* Namespace registration over WT: the client registers ("pico","wt") after
 * setup; the server must surface NAMESPACE_PUBLISHED with those exact parts
 * and accept; the client must surface NAMESPACE_ACCEPTED, then subscribe and
 * receive the object. Guards the relay-shaped control flow (announce →
 * register → subscribe) end-to-end over real WT — the subscribe/publish-only
 * modes cannot catch a registration path that never reaches the peer. */
static run_status_t run_announce(const char *cert, const char *key,
                                 int port, int timeout_sec,
                                 const char *wt_protocols)
{
    server_app_t sapp; memset(&sapp, 0, sizeof(sapp));
    sapp.expect_announce = 1;
    atomic_init(&sapp.saw_announce, 0);
    atomic_init(&sapp.announce_ns_ok, 0);
    moq_pico_wt_managed_t *srv =
        make_server_ex(cert, key, port, &sapp, wt_protocols);
    if (!srv) return RUN_RETRY;
    settle(srv, 300);

    client_app_t capp; memset(&capp, 0, sizeof(capp));
    atomic_init(&capp.got_object, 0);
    atomic_init(&capp.ns_accepted, 0);
    atomic_init(&capp.ns_rejected, 0);
    capp.do_announce = 1;
    moq_pico_wt_managed_t *cli = make_client_ex2(
        moq_pico_wt_managed_local_port(srv), &capp, 0, wt_protocols);
    if (!cli) {
        moq_pico_wt_managed_stop(srv);
        moq_pico_wt_managed_destroy(srv);
        return RUN_RETRY;
    }

    wait_for_object(cli, &capp, timeout_sec);

    int got = atomic_load(&capp.got_object);
    int cli_fatal = moq_pico_wt_managed_is_fatal(cli);
    int srv_fatal = moq_pico_wt_managed_is_fatal(srv);
    int fatal = cli_fatal || srv_fatal;
    uint64_t cli_code = moq_pico_wt_managed_fatal_code(cli);
    uint64_t srv_code = moq_pico_wt_managed_fatal_code(srv);

    moq_pico_wt_managed_stop(cli);
    int announce_attempted = capp.announce_sent;
    int announce_rc = capp.announce_rc;
    moq_pico_wt_managed_destroy(cli);
    moq_pico_wt_managed_stop(srv);
    moq_pico_wt_managed_destroy(srv);

    if (got) {
        CHECK(announce_rc == 0);                     /* registration queued */
        CHECK(atomic_load(&sapp.saw_announce));      /* reached the server  */
        CHECK(atomic_load(&sapp.announce_ns_ok));    /* exact parts intact  */
        CHECK(atomic_load(&capp.ns_accepted));       /* acceptance returned */
        CHECK(!atomic_load(&capp.ns_rejected));
        return RUN_OK;
    }
    if (announce_attempted || fatal) {
        fprintf(stderr, "[announce] port %d HARD FAIL: announce_sent=%d "
                "announce_rc=%d srv_saw=%d ns_ok=%d accepted=%d rejected=%d "
                "cli_fatal=%d/0x%llx srv_fatal=%d/0x%llx got=0\n",
                port, announce_attempted, announce_rc,
                atomic_load(&sapp.saw_announce),
                atomic_load(&sapp.announce_ns_ok),
                atomic_load(&capp.ns_accepted),
                atomic_load(&capp.ns_rejected),
                cli_fatal, (unsigned long long)cli_code,
                srv_fatal, (unsigned long long)srv_code);
        return RUN_HARD;
    }
    fprintf(stderr, "[announce] port %d: no setup reached (retryable)\n", port);
    return RUN_RETRY;
}

/* Draft-18 announce -> accept -> WITHDRAW over WebTransport. draft-18 has no
 * PUBLISH_NAMESPACE_DONE message: withdrawal aborts the announce request bidi
 * (RESET_STREAM + STOP_SENDING). Over WT the abort MUST be a plain RESET_STREAM
 * whenever reliable-reset was not negotiated: picowt_reset_stream requests a
 * reliable_size preamble, which picoquic refuses locally in that case, and the
 * error turns into a fatal bridge failure that closes the whole H3/WT session.
 *
 * drop_rsa=1 models exactly that peer: a relay that negotiates WebTransport but
 * omits the reset_stream_at transport parameter (imquic, moqx). The managed
 * client synthesizes the missing TP to unblock CONNECT, but that does not make
 * reliable-reset usable (picoquic latched the negotiated bit before the fake).
 * A naive abort (picowt_reset_stream with a reliable_size preamble) is then
 * rejected LOCALLY by picoquic_reset_stream_at (ILLEGAL_TRANSPORT_EXTENSION),
 * which becomes a fatal bridge error and closes the connection -- the
 * deterministic in-process analogue of the interop teardown. The capability-
 * aware reset must downgrade to a plain RESET_STREAM (reliable_size 0): the
 * server then observes NAMESPACE_DONE, no side goes fatal, and the
 * subscription's object still arrives (session usable). Seeing NAMESPACE_DONE
 * here therefore PROVES the plain-reset downgrade -- a reliable_size preamble
 * would have gone fatal locally before any withdrawal reached the peer.
 *
 * drop_rsa=0 is the genuinely-negotiated control: both sides advertise
 * reset_stream_at, the abort stays a RESET_STREAM_AT with the reliable WT
 * preamble, and the withdrawal is delivered just the same. */
static run_status_t run_announce_done(const char *cert, const char *key,
                                      int port, int timeout_sec,
                                      const char *wt_protocols, int drop_rsa)
{
    server_app_t sapp; memset(&sapp, 0, sizeof(sapp));
    sapp.expect_announce = 1;
    atomic_init(&sapp.saw_announce, 0);
    atomic_init(&sapp.announce_ns_ok, 0);
    atomic_init(&sapp.saw_done, 0);

    moq_pico_wt_managed_cfg_t scfg;
    moq_pico_wt_managed_cfg_init(&scfg);
    scfg.alloc = moq_alloc_default();
    scfg.perspective = MOQ_PERSPECTIVE_SERVER;
    scfg.cert_path = cert;
    scfg.key_path = key;
    scfg.port = port;
    scfg.send_request_capacity = true;
    scfg.initial_request_capacity = 16;
    scfg.on_pump = server_pump;
    scfg.on_pump_ctx = &sapp;
    scfg.wt_protocols = wt_protocols;
    if (drop_rsa) scfg.configure_quic = server_drop_reset_stream_at;
    moq_pico_wt_managed_t *srv = NULL;
    if (moq_pico_wt_managed_create(&scfg, &srv) != MOQ_OK) return RUN_RETRY;
    settle(srv, 300);

    client_app_t capp; memset(&capp, 0, sizeof(capp));
    atomic_init(&capp.got_object, 0);
    atomic_init(&capp.ns_accepted, 0);
    atomic_init(&capp.ns_rejected, 0);
    capp.do_announce = 1;
    capp.do_done = 1;
    moq_pico_wt_managed_t *cli = make_client_ex2(
        moq_pico_wt_managed_local_port(srv), &capp, 0, wt_protocols);
    if (!cli) {
        moq_pico_wt_managed_stop(srv);
        moq_pico_wt_managed_destroy(srv);
        return RUN_RETRY;
    }

    /* Wait for BOTH the object (subscription usable) and the server observing
     * the withdrawal (DONE round-tripped): the object can beat the DONE, so
     * waiting on it alone would race the withdrawal. */
    mono_deadline_t d = deadline_after_ms((uint64_t)timeout_sec * 1000);
    while ((!atomic_load(&capp.got_object) || !atomic_load(&sapp.saw_done)) &&
           deadline_left_us(&d) > 0) {
        if (wait_step(cli, &d, 200000) == MOQ_ERR_CLOSED)
            break;
    }

    int got = atomic_load(&capp.got_object);
    int saw_done = atomic_load(&sapp.saw_done);
    int fatal = moq_pico_wt_managed_is_fatal(cli) ||
                moq_pico_wt_managed_is_fatal(srv);
    uint64_t cli_code = moq_pico_wt_managed_fatal_code(cli);
    uint64_t srv_code = moq_pico_wt_managed_fatal_code(srv);

    moq_pico_wt_managed_stop(cli);
    int announce_attempted = capp.announce_sent;
    int done_attempted = capp.done_sent;
    int done_rc = capp.done_rc;
    moq_pico_wt_managed_destroy(cli);
    moq_pico_wt_managed_stop(srv);
    moq_pico_wt_managed_destroy(srv);

    if (got && saw_done && !fatal) {
        CHECK(done_rc == 0);                         /* withdrawal queued */
        CHECK(atomic_load(&capp.ns_accepted));       /* acceptance returned */
        CHECK(!atomic_load(&capp.ns_rejected));
        return RUN_OK;
    }
    if (announce_attempted || done_attempted || fatal) {
        fprintf(stderr, "[announce_done%s] port %d HARD FAIL: got=%d "
                "done_sent=%d done_rc=%d saw_done=%d accepted=%d "
                "fatal=%d cli=0x%llx srv=0x%llx\n",
                drop_rsa ? "/no_rsa" : "", port, got, done_attempted, done_rc,
                saw_done, atomic_load(&capp.ns_accepted), fatal,
                (unsigned long long)cli_code, (unsigned long long)srv_code);
        return RUN_HARD;
    }
    fprintf(stderr, "[announce_done] port %d: no setup reached (retryable)\n",
            port);
    return RUN_RETRY;
}

/* Large-object regression: the server publishes a small control object and
 * a 256 KiB object on one subgroup stream; the client must receive BOTH in
 * full (exact length + pattern). The transfer spans many packets/RTTs. */
static run_status_t run_bigobj(const char *cert, const char *key,
                               int port, int timeout_sec, int small_window)
{
    server_app_t sapp; memset(&sapp, 0, sizeof(sapp));
    sapp.big_size = BIGOBJ_BIG_SIZE;
    moq_pico_wt_managed_t *srv = make_server(cert, key, port, &sapp);
    if (!srv) return RUN_RETRY;
    settle(srv, 300);

    client_app_t capp; memset(&capp, 0, sizeof(capp));
    atomic_init(&capp.got_object, 0);
    atomic_init(&capp.small_ok, 0);
    atomic_init(&capp.big_ok, 0);
    atomic_init(&capp.big_bad, 0);
    capp.expect_big = BIGOBJ_BIG_SIZE;
    /* Default mode: the receiver must advertise enough inbound per-uni-stream
     * credit to admit a large object in full, well above picoquic's ~64 KiB
     * default; the advertised credit is asserted directly via the configure_quic
     * hook. small_window mode instead forces the window back to ~64 KiB, so the
     * 256 KiB object spans many flow-control windows and only completes if the
     * publisher resumes sending after each peer MAX_STREAM_DATA. */
    g_observed_uni_window = 0;
    g_client_configure_quic =
        small_window ? force_small_recv_window : capture_recv_window;
    moq_pico_wt_managed_t *cli =
        make_client(moq_pico_wt_managed_local_port(srv), &capp);
    g_client_configure_quic = NULL;
    if (!cli) {
        moq_pico_wt_managed_stop(srv);
        moq_pico_wt_managed_destroy(srv);
        return RUN_RETRY;
    }
    if (small_window)
        CHECK(g_observed_uni_window == 65535);   /* window was actually shrunk */
    else
        CHECK(g_observed_uni_window >= (1u << 20));   /* large-object credit */

    wait_for_object(cli, &capp, timeout_sec);

    int got = atomic_load(&capp.got_object);
    int small_ok = atomic_load(&capp.small_ok);
    int big_ok = atomic_load(&capp.big_ok);
    int big_bad = atomic_load(&capp.big_bad);
    int fatal = moq_pico_wt_managed_is_fatal(cli) ||
                moq_pico_wt_managed_is_fatal(srv);

    moq_pico_wt_managed_stop(cli);
    int reached_setup = capp.subscribed;
    moq_pico_wt_managed_destroy(cli);
    moq_pico_wt_managed_stop(srv);
    moq_pico_wt_managed_destroy(srv);

    if (got) {
        CHECK(small_ok);    /* small control object intact */
        CHECK(big_ok);      /* full 256 KiB object intact, in order */
        CHECK(!big_bad);    /* no length/content mismatch */
        return RUN_OK;
    }
    if (reached_setup || fatal) {
        fprintf(stderr, "[bigobj] port %d HARD FAIL: setup=%d fatal=%d "
                "small_ok=%d big_ok=%d big_bad=%d got=0\n",
                port, reached_setup, fatal, small_ok, big_ok, big_bad);
        return RUN_HARD;
    }
    fprintf(stderr, "[bigobj] port %d: no setup reached (retryable)\n", port);
    return RUN_RETRY;
}

/* Graceful-drain (backs moq_pico_wt_managed_drain_state / moq_endpoint_drain):
 * publish a 256 KiB object under a forced ~64 KiB receive window so it spans
 * many flow-control windows, then -- from the app thread, mimicking a publisher
 * that has finished writing -- poll the drain predicate until the transport
 * reports its outbound flushed, and prove the object delivered in full at that
 * point. Without drain, a publisher that stopped right after queueing would
 * truncate this (see the hold ladder); here drain_state going 1 is the signal
 * that stopping is safe. */
static run_status_t run_bigobj_drain(const char *cert, const char *key,
                                     int port, int timeout_sec)
{
    server_app_t sapp; memset(&sapp, 0, sizeof(sapp));
    sapp.big_size = BIGOBJ_BIG_SIZE;
    moq_pico_wt_managed_t *srv = make_server(cert, key, port, &sapp);
    if (!srv) return RUN_RETRY;
    settle(srv, 300);

    /* The original fixture's client stopped pumping once it had the objects
     * (pump-exit, a local close); MOQ_LOOPBACK_DRAIN_PUMP_EXIT restores that
     * as a control. MOQ_LOOPBACK_DRAIN_WAKE_EACH_READ restores the original
     * observation pattern: a wake before every probe. */
    const char *pe = getenv("MOQ_LOOPBACK_DRAIN_PUMP_EXIT");
    const char *we = getenv("MOQ_LOOPBACK_DRAIN_WAKE_EACH_READ");
    bool pump_exit = pe && *pe == '1';
    bool wake_each_read = we && *we == '1';

    client_app_t capp; memset(&capp, 0, sizeof(capp));
    atomic_init(&capp.got_object, 0);
    atomic_init(&capp.small_ok, 0);
    atomic_init(&capp.big_ok, 0);
    atomic_init(&capp.big_bad, 0);
    atomic_init(&capp.fin_ok, 0);
    capp.expect_big = BIGOBJ_BIG_SIZE;
    capp.keep_until_stopped = !pump_exit;
    g_observed_uni_window = 0;
    g_client_configure_quic = force_small_recv_window;
    moq_pico_wt_managed_t *cli =
        make_client(moq_pico_wt_managed_local_port(srv), &capp);
    g_client_configure_quic = NULL;
    if (!cli) {
        moq_pico_wt_managed_stop(srv);
        moq_pico_wt_managed_destroy(srv);
        return RUN_RETRY;
    }
    CHECK(g_observed_uni_window == 65535);   /* window actually constrained */

    /* Once the batch (both objects, then the subgroup close) is admitted,
     * start a fresh observation with one wake, then poll it: a probe never
     * destroys the observation it reads. drain_state 1 means the publisher's
     * stream output is flushed and acknowledged by the peer. */
    mono_deadline_t dd = deadline_after_ms((uint64_t)timeout_sec * 1000);
    int drained = 0, published = 0;
    while (deadline_left_us(&dd) > 0) {
        (void)wait_step(cli, &dd, 20000);
        if (!published) {
            published = atomic_load(&sapp.published);
            if (published) moq_pico_wt_managed_wake(srv);
            continue;
        }
        if (wake_each_read) moq_pico_wt_managed_wake(srv);
        int ds = moq_pico_wt_managed_drain_state(srv);
        CHECK(ds != -2);                    /* not on the network thread */
        if (ds == 1) { drained = 1; break; }
    }

    /* Acknowledged at the publisher means delivered to the client's
     * transport: its FIN event follows on the client's own pump. */
    if (drained) {
        mono_deadline_t fd = deadline_after_ms(2000);
        while (!atomic_load(&capp.fin_ok) && deadline_left_us(&fd) > 0)
            (void)wait_step(cli, &fd, 20000);
    }

    int got = atomic_load(&capp.got_object);
    int small_ok = atomic_load(&capp.small_ok);
    int big_ok = atomic_load(&capp.big_ok);
    int big_bad = atomic_load(&capp.big_bad);
    int fin_ok = atomic_load(&capp.fin_ok);
    int reached_setup = capp.subscribed;
    int fatal = moq_pico_wt_managed_is_fatal(cli) ||
                moq_pico_wt_managed_is_fatal(srv);

    moq_pico_wt_managed_stop(cli);
    moq_pico_wt_managed_destroy(cli);
    moq_pico_wt_managed_stop(srv);
    moq_pico_wt_managed_destroy(srv);

    fprintf(stderr, "[bigobj_drain] pump_exit=%d wake_each_read=%d: drained=%d "
            "got=%d big_ok=%d fin_ok=%d\n", pump_exit, wake_each_read, drained,
            got, big_ok, fin_ok);
    if (drained && got && fin_ok) {
        CHECK(small_ok);
        CHECK(big_ok);     /* full 256 KiB delivered and its subgroup FINed */
        CHECK(!big_bad);
        return RUN_OK;
    }
    if (reached_setup || fatal) {
        fprintf(stderr, "[bigobj_drain] port %d HARD FAIL: setup=%d fatal=%d "
                "drained=%d got=%d small_ok=%d big_ok=%d big_bad=%d fin_ok=%d\n",
                port, reached_setup, fatal, drained, got, small_ok, big_ok,
                big_bad, fin_ok);
        return RUN_HARD;
    }
    fprintf(stderr, "[bigobj_drain] port %d: no setup reached (retryable)\n", port);
    return RUN_RETRY;
}

/* Regression: the server negotiates WebTransport but OMITS the
 * reset_stream_at transport parameter (modelling moqx). picowt gates sending the
 * WT CONNECT on the peer advertising reset_stream_at; the DEFAULT client (no
 * allow-missing knob) must tolerate the missing TP, so the WT session still
 * establishes and an object is delivered -- exactly as the plain loopback, with
 * NO opt-in flag. (Otherwise CONNECT is never sent and the connection
 * idle-closes with no MoQ traffic.) */
static run_status_t run_no_reset_stream_at(const char *cert, const char *key,
                                           int port, int timeout_sec)
{
    server_app_t sapp; memset(&sapp, 0, sizeof(sapp));
    moq_pico_wt_managed_t *srv = make_server_no_rsa(cert, key, port, &sapp);
    if (!srv) {
        /* server create / network-thread bind death — environment, retryable. */
        fprintf(stderr, "[no_rsa] port %d: server create/bind FAILED (retryable)\n", port);
        return RUN_RETRY;
    }
    settle(srv, 300);

    client_app_t capp; memset(&capp, 0, sizeof(capp));
    atomic_init(&capp.got_object, 0);
    /* DEFAULT client — the reset_stream_at tolerance is always on (self-gating),
     * so no configuration is needed to interop with a peer that omits it. */
    moq_pico_wt_managed_t *cli =
        make_client(moq_pico_wt_managed_local_port(srv), &capp);
    if (!cli) {
        fprintf(stderr, "[no_rsa] port %d: client create FAILED (retryable)\n", port);
        moq_pico_wt_managed_stop(srv);
        moq_pico_wt_managed_destroy(srv);
        return RUN_RETRY;
    }

    wait_for_object(cli, &capp, timeout_sec);
    int got = atomic_load(&capp.got_object);
    int fatal = moq_pico_wt_managed_is_fatal(cli) ||
                moq_pico_wt_managed_is_fatal(srv);
    int closed = moq_pico_wt_managed_is_closed(cli);

    moq_pico_wt_managed_stop(cli);
    int reached_setup = capp.subscribed;
    moq_pico_wt_managed_destroy(cli);
    moq_pico_wt_managed_stop(srv);
    moq_pico_wt_managed_destroy(srv);

    /* Diagnostics distinguish the failure sub-state: a logic regression (the
     * default client failing to establish against a peer omitting
     * reset_stream_at) reaches setup or goes fatal -> HARD; an environment-only
     * failure (network-thread bind, busy port) never reaches setup -> RETRY. */
    if (got) return RUN_OK;            /* WT established despite missing TP */
    if (reached_setup || fatal) {
        fprintf(stderr, "[no_rsa] port %d HARD FAIL: setup_reached=%d fatal=%d "
                "closed=%d got=0\n", port, reached_setup, fatal, closed);
        return RUN_HARD;
    }
    fprintf(stderr, "[no_rsa] port %d: no setup reached "
            "(retryable; port may be busy / bind failed)\n", port);
    return RUN_RETRY;
}

/* Negotiated loopback: client offers {18, 16}; the d16-only server selects
 * moqt-16; the draft-16 session establishes and media flows as in the plain
 * loopback; both facades report negotiated version 16. */
static run_status_t run_nego(const char *cert, const char *key,
                             int port, int timeout_sec)
{
    server_app_t sapp; memset(&sapp, 0, sizeof(sapp));
    moq_pico_wt_managed_t *srv =
        make_server_ex(cert, key, port, &sapp, "moqt-16");
    if (!srv) return RUN_RETRY;
    settle(srv, 300);

    client_app_t capp; memset(&capp, 0, sizeof(capp));
    atomic_init(&capp.got_object, 0);
    moq_pico_wt_managed_t *cli = make_client_ex2(
        moq_pico_wt_managed_local_port(srv), &capp, 0, "moqt-18, moqt-16");
    if (!cli) {
        moq_pico_wt_managed_stop(srv);
        moq_pico_wt_managed_destroy(srv);
        return RUN_RETRY;
    }

    wait_for_object(cli, &capp, timeout_sec);
    int got = atomic_load(&capp.got_object);
    CHECK(got);
    CHECK(!moq_pico_wt_managed_is_fatal(cli));
    CHECK(!moq_pico_wt_managed_is_fatal(srv));
    CHECK(moq_pico_wt_managed_negotiated_version(cli) == MOQ_VERSION_DRAFT_16);
    CHECK(moq_pico_wt_managed_negotiated_version(srv) == MOQ_VERSION_DRAFT_16);

    moq_pico_wt_managed_stop(cli);
    moq_pico_wt_managed_destroy(cli);
    moq_pico_wt_managed_stop(srv);
    moq_pico_wt_managed_destroy(srv);
    return got ? RUN_OK : RUN_HARD;
}

/* Draft 22 needs this picoquic's exact stream terminal outcomes
 * (PICOQUIC_STREAM_TERMINAL_CONTRACT_VERSION >= 1). Without them the draft-22
 * rows check the refusal instead: a facade whose WT-Protocol offer names
 * moqt-22 is refused at create with MOQ_ERR_UNSUPPORTED and nothing starts,
 * while a server supporting only {18, 16} is created as usual. */
#if defined(PICOQUIC_STREAM_TERMINAL_CONTRACT_VERSION) && \
    PICOQUIC_STREAM_TERMINAL_CONTRACT_VERSION >= 1
/* Negotiated loopback with explicit offers: the client offers `client_offer`,
 * the server supports `server_list`; the session establishes at `want` and
 * media flows (used for draft-22 and its fallback to 18 and 16). */
static run_status_t run_nego_ex(const char *cert, const char *key,
                                int port, int timeout_sec,
                                const char *client_offer,
                                const char *server_list,
                                moq_version_t want)
{
    server_app_t sapp; memset(&sapp, 0, sizeof(sapp));
    moq_pico_wt_managed_t *srv =
        make_server_ex(cert, key, port, &sapp, server_list);
    if (!srv) return RUN_RETRY;
    for (int i = 0; i < 3; i++) moq_pico_wt_managed_wait(srv, 100000);

    client_app_t capp; memset(&capp, 0, sizeof(capp));
    atomic_init(&capp.got_object, 0);
    moq_pico_wt_managed_t *cli = make_client_ex2(
        moq_pico_wt_managed_local_port(srv), &capp, 0, client_offer);
    if (!cli) {
        moq_pico_wt_managed_stop(srv);
        moq_pico_wt_managed_destroy(srv);
        return RUN_RETRY;
    }

    wait_for_object(cli, &capp, timeout_sec);
    int got = atomic_load(&capp.got_object);
    int fatal = moq_pico_wt_managed_is_fatal(cli) ||
                moq_pico_wt_managed_is_fatal(srv);
    moq_pico_wt_managed_stop(cli);
    int reached_setup = capp.subscribed;
    if (!got && !reached_setup && !fatal) {
        moq_pico_wt_managed_destroy(cli);
        moq_pico_wt_managed_stop(srv);
        moq_pico_wt_managed_destroy(srv);
        fprintf(stderr, "[nego_ex] port %d: no setup reached (retryable)\n", port);
        return RUN_RETRY;
    }
    CHECK(got);
    CHECK(!fatal);
    CHECK(moq_pico_wt_managed_negotiated_version(cli) == want);
    CHECK(moq_pico_wt_managed_negotiated_version(srv) == want);
    moq_pico_wt_managed_destroy(cli);
    moq_pico_wt_managed_stop(srv);
    moq_pico_wt_managed_destroy(srv);
    return got ? RUN_OK : RUN_HARD;
}

#else
static run_status_t run_nego_ex_refused(const char *cert, const char *key,
                                        int port, const char *client_offer,
                                        const char *server_list)
{
    int before = failures;
    moq_pico_wt_managed_cfg_t cfg;
    moq_pico_wt_managed_cfg_init(&cfg);
    cfg.alloc = moq_alloc_default();
    cfg.perspective = MOQ_PERSPECTIVE_SERVER;
    cfg.cert_path = cert;
    cfg.key_path = key;
    cfg.port = port;
    cfg.on_pump = server_pump;
    cfg.wt_protocols = server_list;
    moq_pico_wt_managed_t *srv = (moq_pico_wt_managed_t *)(uintptr_t)1;
    moq_result_t rc = moq_pico_wt_managed_create(&cfg, &srv);
    if (strstr(server_list, "moqt-22")) {
        CHECK(rc == MOQ_ERR_UNSUPPORTED && srv == NULL);
    } else {
        if (rc != MOQ_OK) return RUN_RETRY;   /* port in use */
        CHECK(srv != NULL);
        moq_pico_wt_managed_stop(srv);
        moq_pico_wt_managed_destroy(srv);
    }
    moq_pico_wt_managed_cfg_init(&cfg);
    cfg.alloc = moq_alloc_default();
    cfg.perspective = MOQ_PERSPECTIVE_CLIENT;
    cfg.host = "127.0.0.1";
    cfg.port = port;
    cfg.insecure_skip_verify = true;
    cfg.on_pump = client_pump;
    cfg.wt_protocols = client_offer;
    moq_pico_wt_managed_t *cli = (moq_pico_wt_managed_t *)(uintptr_t)1;
    CHECK(moq_pico_wt_managed_create(&cfg, &cli) == MOQ_ERR_UNSUPPORTED);
    CHECK(cli == NULL);
    return failures == before ? RUN_OK : RUN_HARD;
}
#endif

/* No-overlap negotiation: the client offers only moqt-18 against a
 * moqt-16-only server; the server refuses the CONNECT (explicit non-2xx) and
 * the client observes a deterministic terminal fatal -- never a silent
 * draft-16 session. */
static run_status_t run_nego_refuse(const char *cert, const char *key,
                                    int port, int timeout_sec)
{
    server_app_t sapp; memset(&sapp, 0, sizeof(sapp));
    moq_pico_wt_managed_t *srv =
        make_server_ex(cert, key, port, &sapp, "moqt-16");
    if (!srv) return RUN_RETRY;
    settle(srv, 300);

    client_app_t capp; memset(&capp, 0, sizeof(capp));
    atomic_init(&capp.got_object, 0);
    moq_pico_wt_managed_t *cli = make_client_ex2(
        moq_pico_wt_managed_local_port(srv), &capp, 0, "moqt-18");
    if (!cli) {
        moq_pico_wt_managed_stop(srv);
        moq_pico_wt_managed_destroy(srv);
        return RUN_RETRY;
    }

    mono_deadline_t d = deadline_after_ms((uint64_t)timeout_sec * 1000);
    (void)wait_until(cli, &d, 200000, fatal_pred, cli);
    int fatal = moq_pico_wt_managed_is_fatal(cli);
    CHECK(fatal);
    CHECK(!atomic_load(&capp.got_object));
    CHECK(moq_pico_wt_managed_negotiated_version(cli) == 0);

    moq_pico_wt_managed_stop(cli);
    moq_pico_wt_managed_destroy(cli);
    moq_pico_wt_managed_stop(srv);
    moq_pico_wt_managed_destroy(srv);
    return fatal ? RUN_OK : RUN_HARD;
}

/* Legacy no-subprotocol fallback: the server advertises no WT subprotocols,
 * so it accepts the WebTransport CONNECT but echoes NO WT-Protocol (the way
 * moxygen-based relays behave). The client offered {18, 16}; with no
 * transport-selected token it falls back to draft-16 (which it offered),
 * the session establishes, media flows, and both report version 16. */
static run_status_t run_nego_legacy(const char *cert, const char *key,
                                    int port, int timeout_sec)
{
    server_app_t sapp; memset(&sapp, 0, sizeof(sapp));
    moq_pico_wt_managed_t *srv =
        make_server_ex(cert, key, port, &sapp, NULL);   /* no WT subprotocols */
    if (!srv) return RUN_RETRY;
    settle(srv, 300);

    client_app_t capp; memset(&capp, 0, sizeof(capp));
    atomic_init(&capp.got_object, 0);
    moq_pico_wt_managed_t *cli = make_client_ex2(
        moq_pico_wt_managed_local_port(srv), &capp, 0, "moqt-18, moqt-16");
    if (!cli) {
        moq_pico_wt_managed_stop(srv);
        moq_pico_wt_managed_destroy(srv);
        return RUN_RETRY;
    }

    wait_for_object(cli, &capp, timeout_sec);
    int got = atomic_load(&capp.got_object);
    CHECK(got);
    CHECK(!moq_pico_wt_managed_is_fatal(cli));
    CHECK(!moq_pico_wt_managed_is_fatal(srv));
    CHECK(moq_pico_wt_managed_negotiated_version(cli) == MOQ_VERSION_DRAFT_16);
    CHECK(moq_pico_wt_managed_negotiated_version(srv) == MOQ_VERSION_DRAFT_16);

    moq_pico_wt_managed_stop(cli);
    moq_pico_wt_managed_destroy(cli);
    moq_pico_wt_managed_stop(srv);
    moq_pico_wt_managed_destroy(srv);
    return got ? RUN_OK : RUN_HARD;
}

/* A client that sends no offer (its wt_protocols is NULL), against a server
 * whose supported list names moqt-16: the server accepts at draft-16, media
 * flows, and both report version 16. */
static run_status_t run_no_offer(const char *cert, const char *key,
                                 int port, int timeout_sec)
{
    server_app_t sapp; memset(&sapp, 0, sizeof(sapp));
    moq_pico_wt_managed_t *srv =
        make_server_ex(cert, key, port, &sapp, "moqt-18, moqt-16");
    if (!srv) return RUN_RETRY;
    settle(srv, 300);

    client_app_t capp; memset(&capp, 0, sizeof(capp));
    atomic_init(&capp.got_object, 0);
    moq_pico_wt_managed_t *cli = make_client_ex2(
        moq_pico_wt_managed_local_port(srv), &capp, 0, NULL);
    if (!cli) {
        moq_pico_wt_managed_stop(srv);
        moq_pico_wt_managed_destroy(srv);
        return RUN_RETRY;
    }

    wait_for_object(cli, &capp, timeout_sec);
    int got = atomic_load(&capp.got_object);
    CHECK(got);
    CHECK(!moq_pico_wt_managed_is_fatal(cli));
    CHECK(!moq_pico_wt_managed_is_fatal(srv));
    CHECK(moq_pico_wt_managed_negotiated_version(cli) == MOQ_VERSION_DRAFT_16);
    CHECK(moq_pico_wt_managed_negotiated_version(srv) == MOQ_VERSION_DRAFT_16);

    moq_pico_wt_managed_stop(cli);
    moq_pico_wt_managed_destroy(cli);
    moq_pico_wt_managed_stop(srv);
    moq_pico_wt_managed_destroy(srv);
    return got ? RUN_OK : RUN_HARD;
}

/* A client that sends no offer, against a server whose supported list does
 * not name moqt-16: the server refuses the CONNECT (explicit non-2xx) and
 * creates no session; the client reaches a terminal fatal with no session and
 * no version. The server is not failed by the refusal. */
static run_status_t run_no_offer_refused(const char *cert, const char *key,
                                         int port, int timeout_sec)
{
    server_app_t sapp; memset(&sapp, 0, sizeof(sapp));
    moq_pico_wt_managed_t *srv =
        make_server_ex(cert, key, port, &sapp, "moqt-18");
    if (!srv) return RUN_RETRY;
    settle(srv, 300);

    client_app_t capp; memset(&capp, 0, sizeof(capp));
    atomic_init(&capp.got_object, 0);
    moq_pico_wt_managed_t *cli = make_client_ex2(
        moq_pico_wt_managed_local_port(srv), &capp, 0, NULL);
    if (!cli) {
        moq_pico_wt_managed_stop(srv);
        moq_pico_wt_managed_destroy(srv);
        return RUN_RETRY;
    }

    mono_deadline_t d = deadline_after_ms((uint64_t)timeout_sec * 1000);
    (void)wait_until(cli, &d, 200000, fatal_pred, cli);
    int fatal = moq_pico_wt_managed_is_fatal(cli);
    CHECK(fatal);
    CHECK(!atomic_load(&capp.got_object));
    CHECK(moq_pico_wt_managed_session(cli) == NULL);
    CHECK(moq_pico_wt_managed_negotiated_version(cli) == 0);
    CHECK(moq_pico_wt_managed_session(srv) == NULL);
    CHECK(moq_pico_wt_managed_negotiated_version(srv) == 0);
    CHECK(!moq_pico_wt_managed_is_fatal(srv));

    moq_pico_wt_managed_stop(cli);
    moq_pico_wt_managed_destroy(cli);
    moq_pico_wt_managed_stop(srv);
    moq_pico_wt_managed_destroy(srv);
    return fatal ? RUN_OK : RUN_HARD;
}

/* Legacy fallback guard: the server echoes no WT-Protocol, but the client
 * offered ONLY draft-18 (EXACT 18). With no transport-selected token AND no
 * draft-16 in the offer, the client must NOT silently downgrade to draft-16
 * -- it stays terminal fatal (the explicit-version contract is preserved). */
static run_status_t run_nego_legacy_18(const char *cert, const char *key,
                                       int port, int timeout_sec)
{
    server_app_t sapp; memset(&sapp, 0, sizeof(sapp));
    moq_pico_wt_managed_t *srv =
        make_server_ex(cert, key, port, &sapp, NULL);
    if (!srv) return RUN_RETRY;
    settle(srv, 300);

    client_app_t capp; memset(&capp, 0, sizeof(capp));
    atomic_init(&capp.got_object, 0);
    moq_pico_wt_managed_t *cli = make_client_ex2(
        moq_pico_wt_managed_local_port(srv), &capp, 0, "moqt-18");
    if (!cli) {
        moq_pico_wt_managed_stop(srv);
        moq_pico_wt_managed_destroy(srv);
        return RUN_RETRY;
    }

    mono_deadline_t d = deadline_after_ms((uint64_t)timeout_sec * 1000);
    (void)wait_until(cli, &d, 200000, fatal_pred, cli);
    int fatal = moq_pico_wt_managed_is_fatal(cli);
    CHECK(fatal);
    CHECK(!atomic_load(&capp.got_object));
    CHECK(moq_pico_wt_managed_negotiated_version(cli) == 0);

    moq_pico_wt_managed_stop(cli);
    moq_pico_wt_managed_destroy(cli);
    moq_pico_wt_managed_stop(srv);
    moq_pico_wt_managed_destroy(srv);
    return fatal ? RUN_OK : RUN_HARD;
}

/* WT_ALPN_ERROR, draft-ietf-webtrans-http3-15 section 3.3 + its IANA registry
 * entry: 0x0817b3dd (135771101). A client that REQUIRES application-protocol
 * negotiation MUST close the WebTransport session with this code when a
 * successful (2xx) response omits WT-Protocol. */
#define WT_ALPN_ERROR_CODE 0x0817b3ddULL

/* Same geometry as run_nego_legacy_18 (server echoes no WT-Protocol; client
 * offers ONLY moqt-18), but the subject is the WIRE obligation rather than the
 * local decision: after refusing to bind a profile, does the client actually
 * send the mandated close capsule? The oracle is the SERVER's observation of a
 * peer WebTransport close and its exact code, which the managed facade already
 * surfaces -- handle_control_capsule() propagates the capsule's error_code via
 * moq_transport_bridge_on_transport_close(), and the managed loop caches it as
 * is_closed()/close_code(). */
static run_status_t run_alpn_close_18(const char *cert, const char *key,
                                      int port, int timeout_sec)
{
    server_app_t sapp; memset(&sapp, 0, sizeof(sapp));
    moq_pico_wt_managed_t *srv = make_server_ex(cert, key, port, &sapp, NULL);
    if (!srv) return RUN_RETRY;
    settle(srv, 300);

    client_app_t capp; memset(&capp, 0, sizeof(capp));
    atomic_init(&capp.got_object, 0);
    moq_pico_wt_managed_t *cli = make_client_ex2(
        moq_pico_wt_managed_local_port(srv), &capp, 0, "moqt-18");
    if (!cli) {
        moq_pico_wt_managed_stop(srv);
        moq_pico_wt_managed_destroy(srv);
        return RUN_RETRY;
    }

    /* Bounded observation window. Both facades own autonomous network threads,
     * so moq_pico_wt_managed_wait() does NOT pump either side -- it observes
     * activity and yields bounded wall-clock opportunity for the network
     * threads to run, for timeout_sec of wall time. */
    mono_deadline_t d = deadline_after_ms((uint64_t)timeout_sec * 1000);
    int srv_session_seen = 0;
    while (deadline_left_us(&d) > 0) {
        if (moq_pico_wt_managed_session(srv) != NULL) srv_session_seen = 1;
        if (moq_pico_wt_managed_is_fatal(cli) && moq_pico_wt_managed_is_closed(srv))
            break;
        (void)wait_step(cli, &d, 100000);
        (void)wait_step(srv, &d, 100000);
    }
    /* Extra bounded observation on the server: a capsule may land after the
     * client's local latch, so a missing capsule must not be mistaken for a
     * race. Again, this waits -- it does not pump. */
    mono_deadline_t d2 = deadline_after_ms(1500);
    while (deadline_left_us(&d2) > 0) {
        if (moq_pico_wt_managed_session(srv) != NULL) srv_session_seen = 1;
        if (moq_pico_wt_managed_is_closed(srv)) break;
        (void)wait_step(srv, &d2, 100000);
    }

    const int      cli_fatal   = moq_pico_wt_managed_is_fatal(cli);
    const uint64_t cli_fcode   = moq_pico_wt_managed_fatal_code(cli);
    const unsigned cli_version = (unsigned)moq_pico_wt_managed_negotiated_version(cli);
    const unsigned srv_version = (unsigned)moq_pico_wt_managed_negotiated_version(srv);
    const int      srv_closed  = moq_pico_wt_managed_is_closed(srv);
    const uint64_t srv_code    = moq_pico_wt_managed_close_code(srv);
    const int      srv_fatal   = moq_pico_wt_managed_is_fatal(srv);

    /* The ARM is established only when the server created its session. A
     * pre-accept transport failure (cert, connect, bind contention) also
     * latches cli_fatal, and would otherwise sail past this point and emit the
     * SAME missing-close diagnostics as the product defect. So retry on an
     * unestablished arm REGARDLESS of the client's local latch; once the arm
     * IS established, a missing client fatal is a real failure, not a retry. */
    if (!srv_session_seen) {
        moq_pico_wt_managed_stop(cli); moq_pico_wt_managed_destroy(cli);
        moq_pico_wt_managed_stop(srv); moq_pico_wt_managed_destroy(srv);
        return RUN_RETRY;
    }

    fprintf(stderr,
            "[alpn_close_18] srv_session=%d srv_closed=%d srv_close_code=0x%llx "
            "srv_fatal=%d srv_version=%u | cli_fatal=%d cli_fatal_code=%llu "
            "cli_version=%u got_object=%d\n",
            srv_session_seen, srv_closed, (unsigned long long)srv_code,
            srv_fatal, srv_version, cli_fatal,
            (unsigned long long)cli_fcode, cli_version,
            atomic_load(&capp.got_object));

    /* -- arm ---------------------------------------------------------------
     * No token is selected BY CONSTRUCTION: the fixture passes
     * wt_protocols == NULL, and the server-side selection path is the only
     * writer of a response token. srv_version == 16 is the corroborating exact
     * state that follows (the default profile), not a wire-header parse. No
     * expectation here is derived from a value the call under test produced. */
    CHECK(srv_session_seen);                       /* server created its session */
    CHECK(srv_version == MOQ_VERSION_DRAFT_16);    /* exact, not merely "not 18" */

    /* -- client local contract (already-known behaviour, kept as control) -- */
    CHECK(cli_fatal);                              /* fail-closed, not a guess */
    CHECK(!moq_pico_wt_managed_is_closed(cli));    /* a local failure is NOT a clean close */
    CHECK(moq_pico_wt_managed_session(cli) == NULL); /* no MoQ session object at all */
    CHECK(cli_version == 0);                       /* and no negotiated version */
    CHECK(cli_version != MOQ_VERSION_DRAFT_16);    /* no silent d16 fallback */
    CHECK(cli_fcode == 0);                         /* transport-class per the header contract */
    CHECK(!atomic_load(&capp.got_object));

    /* -- the WIRE obligation: the load-bearing assertion -------------------
     * MULTIPLICITY LIMIT, stated: is_closed()/close_code() prove the server
     * received A close carrying the latched code. The bridge stops counting
     * once terminal, so this oracle can neither prove "exactly one" nor detect
     * a later duplicate. Exact multiplicity is measured by the lab JS oracle
     * (accepted==1, closes==1, matching==1), which must be re-run against any
     * product change to this path. */
    CHECK(srv_closed);                             /* a peer WT close was observed at all */
    CHECK(srv_code == WT_ALPN_ERROR_CODE);         /* and it carried WT_ALPN_ERROR */
    CHECK(!srv_fatal);                             /* not a MoQ protocol fatal */

    moq_pico_wt_managed_stop(cli);
    moq_pico_wt_managed_destroy(cli);
    moq_pico_wt_managed_stop(srv);
    moq_pico_wt_managed_destroy(srv);
    return RUN_OK;   /* outcome is carried by `failures`, not by the status */
}

static run_status_t run_refuse(const char *cert, const char *key,
                               int port, int timeout_sec)
{
    server_app_t sapp; memset(&sapp, 0, sizeof(sapp));
    moq_pico_wt_managed_t *srv = make_server(cert, key, port, &sapp);
    if (!srv) return RUN_RETRY;
    settle(srv, 300);
    int p = moq_pico_wt_managed_local_port(srv);

    /* First client: should be served. */
    client_app_t c1; memset(&c1, 0, sizeof(c1));
    atomic_init(&c1.got_object, 0);
    moq_pico_wt_managed_t *cli1 = make_client(p, &c1);
    if (!cli1) {
        moq_pico_wt_managed_stop(srv); moq_pico_wt_managed_destroy(srv);
        return RUN_RETRY;
    }
    wait_for_object(cli1, &c1, timeout_sec);
    int g1 = atomic_load(&c1.got_object);

    /* First client must be served before the contract is even
     * exercisable. If it never reached setup, the port was likely busy
     * (retryable); if it reached setup or went fatal without an object,
     * that is a real failure. */
    if (!g1) {
        int c1_fatal = moq_pico_wt_managed_is_fatal(cli1);
        moq_pico_wt_managed_stop(cli1);
        int c1_setup = c1.subscribed;
        moq_pico_wt_managed_destroy(cli1);
        moq_pico_wt_managed_stop(srv);
        moq_pico_wt_managed_destroy(srv);
        if (c1_setup || c1_fatal) {
            fprintf(stderr, "[refuse] port %d HARD FAIL: first client "
                    "never received (setup=%d fatal=%d)\n",
                    port, c1_setup, c1_fatal);
            return RUN_HARD;
        }
        fprintf(stderr, "[refuse] port %d: first client no setup "
                "(retryable; port may be busy)\n", port);
        return RUN_RETRY;
    }

    /* Second client, now that the server holds one connection: its WT
     * CONNECT must be refused deterministically. The server returns -1
     * from its WT path callback, which h3zero answers with an HTTP 501;
     * the client maps the non-2xx status to connect_refused and the
     * managed facade latches fatal. So the second client must reach a
     * terminal FATAL state in bounded time, never reach setup, never
     * receive an object, and never expose a session. */
    client_app_t c2; memset(&c2, 0, sizeof(c2));
    atomic_init(&c2.got_object, 0);
    moq_pico_wt_managed_t *cli2 = make_client(p, &c2);
    int c2_created = (cli2 != NULL);
    int g2 = 0, c2_setup = 0, c2_fatal = 0, c2_session = 0;
    moq_result_t c2_wait = MOQ_OK;
    if (cli2) {
        /* Wait for the terminal (wait() reports CLOSED), not for an object
         * that will never come. A 5 s cap is generous; refusal lands
         * sub-second. */
        mono_deadline_t d = deadline_after_ms(5000);
        c2_wait = wait_until(cli2, &d, 100000, NULL, NULL);
        g2 = atomic_load(&c2.got_object);
        c2_fatal = moq_pico_wt_managed_is_fatal(cli2);
        c2_session = (moq_pico_wt_managed_session(cli2) != NULL);
        moq_pico_wt_managed_stop(cli2);
        c2_setup = c2.subscribed;
        moq_pico_wt_managed_destroy(cli2);
    }

    moq_pico_wt_managed_stop(cli1);
    moq_pico_wt_managed_destroy(cli1);
    moq_pico_wt_managed_stop(srv);
    moq_pico_wt_managed_destroy(srv);

    /* Contract: first served; second created, refused, and terminal-fatal
     * with no setup, no object, and no session exposed. */
    if (!c2_created) {
        fprintf(stderr, "[refuse] port %d HARD FAIL: second client "
                "create failed after first was served\n", port);
        return RUN_HARD;
    }
    if (g2 || c2_setup) {
        fprintf(stderr, "[refuse] port %d HARD FAIL: second client not "
                "refused (got_object=%d setup=%d fatal=%d)\n",
                port, g2, c2_setup, c2_fatal);
        return RUN_HARD;
    }
    if (!c2_fatal || c2_wait != MOQ_ERR_CLOSED || c2_session) {
        fprintf(stderr, "[refuse] port %d HARD FAIL: refusal not terminal "
                "(fatal=%d wait=%d session=%d)\n",
                port, c2_fatal, (int)c2_wait, c2_session);
        return RUN_HARD;
    }
    return RUN_OK;
}

/* Clean-close: the client subscribes, receives the object, then sends
 * GOAWAY. After the drain timer fires the session emits CLOSE_SESSION
 * and the facade reaches its terminal clean-closed state. We assert on
 * the client's OWN local close (deterministic; independent of whether
 * the outbound CLOSE_SESSION reaches the server):
 *   wait() → MOQ_ERR_CLOSED, is_closed()==true, is_fatal()==false,
 *   close_code()==MOQ_CLOSE_GOAWAY_TIMEOUT, and wake() also CLOSED. */
static run_status_t run_close(const char *cert, const char *key,
                              int port, int timeout_sec)
{
    server_app_t sapp; memset(&sapp, 0, sizeof(sapp));
    moq_pico_wt_managed_t *srv = make_server(cert, key, port, &sapp);
    if (!srv) return RUN_RETRY;
    settle(srv, 300);

    client_app_t capp; memset(&capp, 0, sizeof(capp));
    atomic_init(&capp.got_object, 0);
    capp.initiate_goaway = 1;
    /* 100ms drain: prompt, but exercises the real drain-timer path. */
    moq_pico_wt_managed_t *cli =
        make_client_ex(moq_pico_wt_managed_local_port(srv), &capp, 100000);
    if (!cli) {
        moq_pico_wt_managed_stop(srv);
        moq_pico_wt_managed_destroy(srv);
        return RUN_RETRY;
    }

    /* Reach the object path first (also triggers the client GOAWAY). */
    wait_for_object(cli, &capp, timeout_sec);
    if (!atomic_load(&capp.got_object)) {
        int fatal = moq_pico_wt_managed_is_fatal(cli);
        moq_pico_wt_managed_stop(cli);
        int setup = capp.subscribed;
        moq_pico_wt_managed_destroy(cli);
        moq_pico_wt_managed_stop(srv);
        moq_pico_wt_managed_destroy(srv);
        if (setup || fatal) {
            fprintf(stderr, "[close] port %d HARD FAIL: no object "
                    "(setup=%d fatal=%d)\n", port, setup, fatal);
            return RUN_HARD;
        }
        fprintf(stderr, "[close] port %d: no setup (retryable)\n", port);
        return RUN_RETRY;
    }

    /* (a) Client: the drain → clean close makes wait() terminal. */
    mono_deadline_t cd = deadline_after_ms(5000);
    moq_result_t wr = wait_until(cli, &cd, 200000, NULL, NULL);
    int is_closed = moq_pico_wt_managed_is_closed(cli);
    int is_fatal  = moq_pico_wt_managed_is_fatal(cli);
    uint64_t code = moq_pico_wt_managed_close_code(cli);
    moq_result_t wk = moq_pico_wt_managed_wake(cli);  /* terminal too */

    /* The network thread performs a bounded best-effort flush of the
     * queued CLOSE_SESSION capsule before its loop exits (loop_callback).
     * That happens autonomously on the network thread — wait() returning
     * MOQ_ERR_CLOSED above is NOT proof the flush completed or that the
     * peer observed the close, and this test does not assert either.
     *
     * Server-side we require only that the clean close never looks like
     * an error (never fatal). The inbound-capsule parse →
     * on_transport_close path and close-code propagation are proven
     * deterministically at the adapter layer (test_pico_wt_loopback:
     * test_goaway_close_not_fatal asserts the receiver reaches is_closed,
     * not fatal, with the propagated MOQ_CLOSE_GOAWAY_TIMEOUT). */
    int srv_fatal = moq_pico_wt_managed_is_fatal(srv);

    moq_pico_wt_managed_stop(cli);
    int goaway_rc = capp.goaway_rc;          /* network thread joined */
    moq_pico_wt_managed_destroy(cli);
    moq_pico_wt_managed_stop(srv);
    moq_pico_wt_managed_destroy(srv);

    if (wr != MOQ_ERR_CLOSED || !is_closed || srv_fatal) {
        fprintf(stderr, "[close] port %d HARD FAIL: clean close not "
                "complete (wait=%d cli_closed=%d cli_fatal=%d code=0x%llx "
                "srv_fatal=%d goaway_rc=%d)\n",
                port, (int)wr, is_closed, is_fatal,
                (unsigned long long)code, srv_fatal, goaway_rc);
        return RUN_HARD;
    }
    /* Client: clean local terminal close with the GOAWAY-drain code. */
    CHECK(goaway_rc == MOQ_OK);
    CHECK(wr == MOQ_ERR_CLOSED);
    CHECK(is_closed);
    CHECK(!is_fatal);
    CHECK(code == MOQ_CLOSE_GOAWAY_TIMEOUT);
    CHECK(wk == MOQ_ERR_CLOSED);
    /* Server never mistook the clean close for an error/reset. */
    CHECK(!srv_fatal);
    return RUN_OK;
}

/* Stop-close: unlike run_close, this does not use MoQ GOAWAY or a WT
 * CLOSE_SESSION capsule. The APP thread stops the client facade directly; the
 * packet loop must send a bounded local QUIC CONNECTION_CLOSE before exit so
 * the server does not retain the session until idle timeout. */
static run_status_t run_stop_close(const char *cert, const char *key,
                                   int port, int timeout_sec)
{
    server_app_t sapp; memset(&sapp, 0, sizeof(sapp));
    moq_pico_wt_managed_t *srv = make_server(cert, key, port, &sapp);
    if (!srv) return RUN_RETRY;
    settle(srv, 300);

    client_app_t capp; memset(&capp, 0, sizeof(capp));
    atomic_init(&capp.got_object, 0);
    moq_pico_wt_managed_t *cli =
        make_client(moq_pico_wt_managed_local_port(srv), &capp);
    if (!cli) {
        moq_pico_wt_managed_stop(srv);
        moq_pico_wt_managed_destroy(srv);
        return RUN_RETRY;
    }

    wait_for_object(cli, &capp, timeout_sec);
    if (!atomic_load(&capp.got_object)) {
        int fatal = moq_pico_wt_managed_is_fatal(cli) ||
                    moq_pico_wt_managed_is_fatal(srv);
        moq_pico_wt_managed_stop(cli);
        int setup = capp.subscribed;
        moq_pico_wt_managed_destroy(cli);
        moq_pico_wt_managed_stop(srv);
        moq_pico_wt_managed_destroy(srv);
        if (setup || fatal) {
            fprintf(stderr, "[stop_close] port %d HARD FAIL: no object "
                    "(setup=%d fatal=%d)\n", port, setup, fatal);
            return RUN_HARD;
        }
        fprintf(stderr, "[stop_close] port %d: no setup (retryable)\n", port);
        return RUN_RETRY;
    }

    CHECK(moq_pico_wt_managed_stop(cli) == MOQ_OK);
    moq_pico_wt_managed_destroy(cli);

    mono_deadline_t sd = deadline_after_ms(5000);
    (void)wait_until(srv, &sd, 100000, srv_closed_pred, srv);

    int srv_closed = moq_pico_wt_managed_is_closed(srv);
    int srv_fatal = moq_pico_wt_managed_is_fatal(srv);
    uint64_t code = moq_pico_wt_managed_close_code(srv);

    moq_pico_wt_managed_stop(srv);
    moq_pico_wt_managed_destroy(srv);

    if (!srv_closed || srv_fatal) {
        fprintf(stderr, "[stop_close] port %d HARD FAIL: server did not "
                "observe clean stop close (closed=%d fatal=%d code=0x%llx)\n",
                port, srv_closed, srv_fatal, (unsigned long long)code);
        return RUN_HARD;
    }
    CHECK(srv_closed);
    CHECK(!srv_fatal);
    CHECK(code == 0);
    return RUN_OK;
}

int main(int argc, char **argv)
{
    const char *cert = NULL, *key = NULL, *mode = "loopback";
    for (int i = 1; i < argc; i++) {
        if (!strcmp(argv[i], "--cert") && i + 1 < argc) cert = argv[++i];
        else if (!strcmp(argv[i], "--key") && i + 1 < argc) key = argv[++i];
        else if (!strcmp(argv[i], "--mode") && i + 1 < argc) mode = argv[++i];
    }
    deadline_fast_wake_control();
    if (!cert || !key) {
        fprintf(stderr, "usage: %s --cert <f> --key <f> "
                        "[--mode loopback|bigobj|refuse|close|"
                        "stop_close|pump_exit_close]\n", argv[0]);
        return 2;
    }
    int refuse = !strcmp(mode, "refuse");
    int close_mode = !strcmp(mode, "close");
    int stop_close = !strcmp(mode, "stop_close");
    int pump_exit_close = !strcmp(mode, "pump_exit_close");
    int nego = !strcmp(mode, "nego");
    int nego_refuse = !strcmp(mode, "nego_refuse");
    int nego_legacy = !strcmp(mode, "nego_legacy");
    int nego_legacy_18 = !strcmp(mode, "nego_legacy_18");
    int no_offer = !strcmp(mode, "no_offer");
    int no_offer_refused = !strcmp(mode, "no_offer_refused");
    int no_rsa = !strcmp(mode, "no_reset_stream_at");
    int bigobj = !strcmp(mode, "bigobj");
    int bigobj_smallwin = !strcmp(mode, "bigobj_smallwin");
    int bigobj_drain = !strcmp(mode, "bigobj_drain");
    int announce = !strcmp(mode, "announce");
    int announce_18 = !strcmp(mode, "announce_18");
    int announce_done_18 = !strcmp(mode, "announce_done_18");
    int announce_done_no_rsa = !strcmp(mode, "announce_done_no_rsa");
    int loopback_18 = !strcmp(mode, "loopback_18");
    int alpn_close_18 = !strcmp(mode, "alpn_close_18");
    int datagram = !strcmp(mode, "datagram");
    int datagram_18 = !strcmp(mode, "datagram_18");
    int loopback_22 = !strcmp(mode, "loopback_22");
    int nego_22_18 = !strcmp(mode, "nego_22_18");
    int nego_22_16 = !strcmp(mode, "nego_22_16");
    int done_wait = !strcmp(mode, "done_wait");
    int done_wait_floor = !strcmp(mode, "done_wait_floor");
    int done_wait_old = !strcmp(mode, "done_wait_old_layout");
    if (!refuse && !close_mode && !stop_close && !pump_exit_close && !nego &&
        !nego_refuse && !nego_legacy && !nego_legacy_18 && !no_offer &&
        !no_offer_refused && !no_rsa &&
        !bigobj && !bigobj_smallwin && !bigobj_drain && !announce &&
        !announce_18 && !announce_done_18 && !announce_done_no_rsa &&
        !loopback_18 && !alpn_close_18 && !datagram && !datagram_18 &&
        !loopback_22 && !nego_22_18 && !nego_22_16 && !done_wait &&
        !done_wait_floor && !done_wait_old &&
        strcmp(mode, "loopback") != 0) {
        fprintf(stderr, "unknown --mode '%s' (expected loopback|refuse|close|"
                "stop_close|pump_exit_close|nego|nego_refuse|nego_legacy|"
                "nego_legacy_18|no_offer|no_offer_refused|"
                "no_reset_stream_at|bigobj|bigobj_smallwin|bigobj_drain|"
                "announce|announce_18|announce_done_18|announce_done_no_rsa|"
                "loopback_18|alpn_close_18|datagram|datagram_18|loopback_22|"
                "nego_22_18|nego_22_16|done_wait|"
                "done_wait_floor|done_wait_old_layout)\n", mode);
        return 2;
    }

    /* Per-process pseudo-random high ports, to avoid the fixed-port bind
     * sensitivity that fails on constrained/busy hosts (the managed server binds
     * dual-stack; a contended v6 port can kill the network-thread bind). True
     * ephemeral (port 0) is not usable here: picoquic's packet-loop port-update
     * callback reports the loop's wakeup address, not the server's LISTENING
     * port, so local_port() cannot recover an OS-assigned listen port. Spreading
     * across a wide range per PID makes a collision very unlikely; a retryable
     * (no-setup) failure advances to the next candidate, a hard handshake
     * failure stops immediately. */
    unsigned pbase = 20000u + (unsigned)((uintptr_t)getpid() * 2654435761u) % 30000u;
    const int ports[] = { (int)pbase, (int)(pbase + 311),
                          (int)(pbase + 743), (int)(pbase + 1373) };
    run_status_t st = RUN_RETRY;
    for (size_t i = 0; i < sizeof(ports) / sizeof(ports[0]); i++) {
        st = refuse         ? run_refuse(cert, key, ports[i], 6)
           : close_mode     ? run_close(cert, key, ports[i], 6)
           : stop_close     ? run_stop_close(cert, key, ports[i], 6)
           : nego           ? run_nego(cert, key, ports[i], 6)
           : nego_refuse    ? run_nego_refuse(cert, key, ports[i], 6)
           : nego_legacy    ? run_nego_legacy(cert, key, ports[i], 6)
           : nego_legacy_18 ? run_nego_legacy_18(cert, key, ports[i], 6)
           : no_offer       ? run_no_offer(cert, key, ports[i], 6)
           : no_offer_refused ? run_no_offer_refused(cert, key, ports[i], 6)
           : no_rsa         ? run_no_reset_stream_at(cert, key, ports[i], 6)
           : bigobj         ? run_bigobj(cert, key, ports[i], 10, 0)
           : bigobj_smallwin ? run_bigobj(cert, key, ports[i], 10, 1)
           : bigobj_drain   ? run_bigobj_drain(cert, key, ports[i], 30)
           : announce       ? run_announce(cert, key, ports[i], 6, NULL)
           : announce_18    ? run_announce(cert, key, ports[i], 6, "moqt-18")
           : announce_done_18 ? run_announce_done(cert, key, ports[i], 6,
                                                  "moqt-18", 0)
           : announce_done_no_rsa ? run_announce_done(cert, key, ports[i], 6,
                                                      "moqt-18", 1)
           : loopback_18    ? run_loopback_proto(cert, key, ports[i], 6,
                                                 "moqt-18", 0)
           : alpn_close_18  ? run_alpn_close_18(cert, key, ports[i], 6)
           : datagram       ? run_datagram(cert, key, ports[i], 6, NULL)
           : datagram_18    ? run_datagram(cert, key, ports[i], 6, "moqt-18")
           : done_wait      ? run_done_wait(cert, key, ports[i], 20, 0)
           : done_wait_floor ? run_done_wait(cert, key, ports[i], 20, 1)
           : done_wait_old  ? run_done_wait(cert, key, ports[i], 20, 2)
#if defined(PICOQUIC_STREAM_TERMINAL_CONTRACT_VERSION) && \
    PICOQUIC_STREAM_TERMINAL_CONTRACT_VERSION >= 1
           : loopback_22    ? run_nego_ex(cert, key, ports[i], 6,
                                          "moqt-22, moqt-18, moqt-16",
                                          "moqt-22, moqt-18, moqt-16",
                                          MOQ_VERSION_DRAFT_22)
           : nego_22_18     ? run_nego_ex(cert, key, ports[i], 6,
                                          "moqt-22, moqt-18, moqt-16",
                                          "moqt-18, moqt-16",
                                          MOQ_VERSION_DRAFT_18)
           : nego_22_16     ? run_nego_ex(cert, key, ports[i], 6,
                                          "moqt-22, moqt-18, moqt-16",
                                          "moqt-16", MOQ_VERSION_DRAFT_16)
#else
           : loopback_22    ? run_nego_ex_refused(cert, key, ports[i],
                                          "moqt-22, moqt-18, moqt-16",
                                          "moqt-22, moqt-18, moqt-16")
           : nego_22_18     ? run_nego_ex_refused(cert, key, ports[i],
                                          "moqt-22, moqt-18, moqt-16",
                                          "moqt-18, moqt-16")
           : nego_22_16     ? run_nego_ex_refused(cert, key, ports[i],
                                          "moqt-22, moqt-18, moqt-16",
                                          "moqt-16")
#endif
           : pump_exit_close ? run_loopback_proto(cert, key, ports[i], 6,
                                                  NULL, 1)
                            : run_loopback_proto(cert, key, ports[i], 6,
                                                 NULL, 0);
        if (st != RUN_RETRY) break;
    }

    CHECK(st == RUN_OK);
    if (failures == 0)
        printf("test_pico_wt_managed_loopback (%s): PASS\n", mode);
    else
        fprintf(stderr, "test_pico_wt_managed_loopback (%s): %d failure(s)\n",
                mode, failures);
    return failures ? 1 : 0;
}
