/*
 * moq_pq_threaded — threaded picoquic adapter helper.
 *
 * CLIENT mode: creates the picoquic context and client connection at
 * create time and starts the network thread immediately. Without an
 * ALPN offer list (legacy single-version draft-16) the session and
 * adapter are created at create time too; with cfg.alpn_list set,
 * session creation is DEFERRED to the network thread until the
 * handshake negotiates an ALPN (or the peer's first data arrives,
 * whichever is first) so the session version matches the negotiation.
 *
 * SERVER mode: creates picoquic context and starts listening. Session
 * and adapter are created lazily on the network thread when the first
 * inbound connection fires picoquic_callback_ready. v0 supports one
 * active server connection.
 */

#include <moq/picoquic_threaded.h>
#include <moq/picoquic_verify.h>   /* moq_picoquic_set_cert_verifier (default) */
#include <picoquic_packet_loop.h>

#include "../common/moq_alpn.h"
#include "../common/moq_setup_tokens.h"
#include "../common/moq_adapter_binding.h"
#include "../common/moq_posix_compat.h"   /* pthread + clock_gettime (Windows shim) */
#include "../common/moq_pq_stream_backlog.h"
#include "picoquic_endpoint.h"   /* moq_pq_send_stats_t + per-conn getter */
#include "pq_wake_sched.h"
#ifdef MOQ_PQ_THREADED_TESTING
#include <picoquic_internal.h>   /* stream iteration, for a test seam only */
#endif

#include <errno.h>
#include <time.h>
#ifdef _WIN32
#include <ws2tcpip.h>   /* getaddrinfo */
#else
#include <netdb.h>
#endif
#include <stddef.h>
#include <stdio.h>
#include <string.h>

/* Winsock is reference counted per process. Each successful create pairs one
 * WSAStartup with one WSACleanup (destroy or the create failure path), so the
 * facade works in hosts that never initialized Winsock themselves. */
#ifdef _WIN32
static int pq_net_startup(void)
{
    WSADATA wsa;
    return WSAStartup(MAKEWORD(2, 2), &wsa) == 0 ? 0 : -1;
}
static void pq_net_cleanup(void) { WSACleanup(); }
#else
static int pq_net_startup(void) { return 0; }
static void pq_net_cleanup(void) {}
#endif

#include "pq_threaded_internal.h"
#include "pq_lane_group.h"

/* ------------------------------------------------------------------ */
/* Helpers                                                             */
/* ------------------------------------------------------------------ */

static bool cfg_has_field(const moq_pq_threaded_cfg_t *cfg,
                           size_t offset, size_t size)
{
    return cfg->struct_size >= offset && size <= cfg->struct_size - offset;
}

#define CFG_HAS(cfg, field) \
    cfg_has_field(cfg, offsetof(moq_pq_threaded_cfg_t, field), \
                  sizeof((cfg)->field))

static void mark_activity(moq_pq_threaded_t *t)
{
    pthread_mutex_lock(&t->mutex);
    t->activity_pending = true;
    t->activity_gen++;
    pthread_cond_broadcast(&t->cond);
    pthread_mutex_unlock(&t->mutex);
    if (t->group) {
        pthread_mutex_lock(&t->group->mutex);
        t->group->activity_pending = true;
        t->group->activity_gen++;
        pthread_cond_broadcast(&t->group->cond);
        pthread_mutex_unlock(&t->group->mutex);
    }
    if (t->on_activity)
        t->on_activity(pq_threaded_pump_self(t), t->on_activity_ctx);
}

static void build_session_cfg(moq_pq_threaded_t *t,
                                moq_session_cfg_t *scfg,
                                moq_perspective_t persp)
{
    moq_session_cfg_init_sized(scfg, sizeof(*scfg), &t->alloc, persp);
    scfg->send_request_capacity = t->send_request_capacity;
    /* The documented default (64), as pico_wt applies it: a granted
     * capacity of 0 would leave the peer unable to send any request. */
    scfg->initial_request_capacity =
        t->initial_request_capacity ? t->initial_request_capacity : 64;
    if (t->max_actions) scfg->max_actions = t->max_actions;
    if (t->max_events) scfg->max_events = t->max_events;
    if (t->max_data_streams) scfg->max_data_streams = t->max_data_streams;
    if (t->max_subscriptions) scfg->max_subscriptions = t->max_subscriptions;
    if (t->send_buffer_size) scfg->send_buffer_size = t->send_buffer_size;
    if (t->recv_buffer_size) scfg->recv_buffer_size = t->recv_buffer_size;
    if (t->goaway_timeout_us) scfg->goaway_timeout_us = t->goaway_timeout_us;
    if (t->done_wait_timeout_us) {
        scfg->done_wait_timeout_us = t->done_wait_timeout_us;
        scfg->done_wait_exact = t->done_wait_exact;
    }
    scfg->streaming_objects = t->streaming_objects;
    scfg->setup_auth_tokens = t->setup_tokens.tokens;
    scfg->setup_auth_token_count = t->setup_tokens.count;
}

/* ------------------------------------------------------------------ */
/* Server connection list (all mutations on the network thread)        */
/* ------------------------------------------------------------------ */

/* Mirror the first live connection into the legacy single-connection accessors
 * (moq_pq_threaded_session/_conn). Keeping this in sync under the mutex lets
 * those accessors stay thread-safe without the app thread ever touching conns[]
 * (which only the network thread mutates). Caller holds t->mutex. */
static void server_publish_first_locked(moq_pq_threaded_t *t)
{
    for (size_t i = 0; i < t->conn_count; i++) {
        if (t->conns[i]->retired) continue;   /* terminal, kept for its ack */
        t->session    = t->conns[i]->session;
        t->conn       = t->conns[i]->conn;
        t->active_cnx = t->conns[i]->cnx;
        return;
    }
    t->session = NULL;
    t->conn = NULL;
    t->active_cnx = NULL;
}

/* Append a heap-owned record. Caller holds t->mutex (conn_count is read
 * cross-thread). Returns false on OOM. */
static bool server_conns_append(moq_pq_threaded_t *t,
                                struct moq_pq_threaded_conn *c)
{
    if (t->conn_count == t->conn_cap) {
        size_t ncap = t->conn_cap ? t->conn_cap * 2 : 8;
        struct moq_pq_threaded_conn **na = t->alloc.realloc(
            t->conns, t->conn_cap * sizeof(*na),
            ncap * sizeof(*na), t->alloc.ctx);
        if (!na) return false;
        t->conns = na;
        t->conn_cap = ncap;
    }
    t->conns[t->conn_count++] = c;
    server_publish_first_locked(t);
    return true;
}

/* Tear down one connection record. do_close sends a picoquic CONNECTION_CLOSE
 * (close_code) first -- required for an app-requested close AND for a local /
 * service / bridge fatal (moq_pq_service only reports bridge-fatal; it does not
 * close the cnx), so the QUIC connection is not left dangling. Callers skip the
 * close only when the peer already closed it. moq_pq_conn_destroy then unbinds
 * the cnx callback, so no callback can route into the freed adapter. Network
 * thread. */
static void server_conn_free(moq_pq_threaded_t *t,
                             struct moq_pq_threaded_conn *c,
                             bool do_close,
                             uint64_t close_code)
{
    if (!c) return;
    if (do_close && c->cnx)
        picoquic_close(c->cnx, close_code);
    /* Fold this conn's send stats into the accumulator before it is destroyed,
     * so a pruned connection's counts survive to the stop-time report. */
    if (t->stats_enabled && c->conn) {
        moq_pq_send_stats_t s;
        moq_pq_conn_get_send_stats(c->conn, &s);
        t->st_acc_prepare += s.prepare_count;
        t->st_acc_provided += s.provided_bytes;
        t->st_acc_would_block += s.queue_would_block;
        if (s.queue_high_water > t->st_acc_high_water)
            t->st_acc_high_water = s.queue_high_water;
    }
    if (c->conn) moq_pq_conn_destroy(c->conn);
    if (c->session) moq_session_destroy(c->session);
    t->alloc.free(c, sizeof(*c), t->alloc.ctx);
    if (t->group) pq_lane_group_release(t);
}

/* Keep this record's duplicate cnx pointer in step with the raw adapter's
 * single ownership fact.
 *
 * The raw adapter releases the pointer inside the terminal picoquic callback,
 * which is the last moment it is valid. That callback routes STRAIGHT to
 * moq_pq_callback once moq_pq_conn_create has rebound it, so server_callback
 * below never sees it -- the after_callback hook is the only reliable place to
 * learn about the release. Signal-only, per the hook contract: it reads one
 * private accessor and writes this record.
 *
 * `conn` is used rather than `c->conn` so the hook is correct even for a
 * callback that lands before server_accept has finished wiring the record. */
static void server_conn_after_callback(moq_pq_conn_t *conn, void *user_ctx)
{
    struct moq_pq_threaded_conn *c = (struct moq_pq_threaded_conn *)user_ctx;
    if (!c) return;
    uint64_t events = moq_pq_conn_event_count(conn);
    if (events != c->events_seen) {
        c->events_seen = events;
        if (c->parent) c->parent->input_seq++;
    }
    if (!c->cnx) return;
    if (!moq_pq_conn_cnx_released(conn)) return;

    c->cnx = NULL;
    /* t->active_cnx is a published copy of conns[0]->cnx read under the mutex
     * by the legacy single-connection accessors. Recompute it now, or it stays
     * a stale pointer until the next append/prune. */
    if (c->parent) {
        pthread_mutex_lock(&c->parent->mutex);
        server_publish_first_locked(c->parent);
        pthread_mutex_unlock(&c->parent->mutex);
    }
}

static moq_result_t pq_bind_session(moq_pq_threaded_t *t, moq_session_t *session,
                                    picoquic_cnx_t *cnx);

/* Accept one new server connection: create its session + adapter at the
 * negotiated ALPN version, start it, and append a heap-owned record. Returns
 * the record or NULL (caller returns -1 so picoquic closes the cnx). Network
 * thread. */
static struct moq_pq_threaded_conn *server_accept(moq_pq_threaded_t *t,
                                                  picoquic_cnx_t *cnx,
                                                  uint64_t now)
{
    moq_session_cfg_t scfg;
    build_session_cfg(t, &scfg, MOQ_PERSPECTIVE_SERVER);
    /* Negotiated ALPN names the session version (§13). */
    const char *alpn = picoquic_tls_get_negotiated_alpn(cnx);
    moq_version_t v = (moq_version_t)0;
    if (alpn && moq_alpn_to_version(alpn, strlen(alpn), &v))
        scfg.version = v;
    else if (alpn)
        return NULL;   /* unmappable ALPN: refuse rather than guess */

    moq_session_t *session = NULL;
    if (moq_session_create(&scfg, now, &session) != MOQ_OK)
        return NULL;

    /* The record is allocated BEFORE the adapter, so the adapter's
     * after_callback hook has a valid ctx from its very first invocation --
     * moq_pq_service() below can already fire it. It is published to conns[]
     * only after start succeeds, so the existing failed-accept cleanup path is
     * unchanged. */
    struct moq_pq_threaded_conn *c = t->alloc.alloc(sizeof(*c), t->alloc.ctx);
    if (!c) {
        moq_session_destroy(session);
        return NULL;
    }
    memset(c, 0, sizeof(*c));
    c->parent = t;
    c->cnx = cnx;
    c->session = session;

    moq_pq_conn_cfg_t acfg;
    moq_pq_conn_cfg_init_sized(&acfg, sizeof(acfg));
    acfg.session = session;
    acfg.cnx = cnx;
    acfg.alloc = &t->alloc;
    acfg.send_queue_cap_bytes = t->send_queue_cap_bytes;
    acfg.user_ctx = c;
    acfg.after_callback = server_conn_after_callback;
    moq_pq_conn_t *conn = NULL;
    if (moq_pq_conn_create(&acfg, &conn) != 0) {
        moq_session_destroy(session);
        t->alloc.free(c, sizeof(*c), t->alloc.ctx);
        return NULL;
    }
    c->conn = conn;

    /* A profile that must be told how it is carried is bound first; a
     * connection whose facts it refuses is not accepted. Then start the
     * server session (uni-control profiles send their own SETUP; draft-16 is
     * a WRONG_STATE no-op). */
    moq_result_t src = pq_bind_session(t, session, cnx);
    if (src != MOQ_OK) {
        moq_pq_conn_destroy(conn);
        moq_session_destroy(session);
        t->alloc.free(c, sizeof(*c), t->alloc.ctx);
        return NULL;
    }
    src = moq_session_start(session, now);
    if (src != MOQ_OK && src != MOQ_ERR_WRONG_STATE) {
        moq_pq_conn_destroy(conn);
        moq_session_destroy(session);
        t->alloc.free(c, sizeof(*c), t->alloc.ctx);
        return NULL;
    }
    if (src == MOQ_OK && moq_pq_service(conn, now) < 0) {
        moq_pq_conn_destroy(conn);
        moq_session_destroy(session);
        t->alloc.free(c, sizeof(*c), t->alloc.ctx);
        return NULL;
    }

    c->negotiated = scfg.version ? scfg.version : MOQ_VERSION_DRAFT_16;

    pthread_mutex_lock(&t->mutex);
    bool ok = server_conns_append(t, c);
    pthread_mutex_unlock(&t->mutex);
    if (!ok) {
        moq_pq_conn_destroy(conn);
        moq_session_destroy(session);
        t->alloc.free(c, sizeof(*c), t->alloc.ctx);
        return NULL;
    }
    return c;
}

/* Service every live server connection; a per-conn failure marks it for prune
 * (does NOT terminate the whole threaded server). Network thread; conns[] is
 * mutated only on this thread, so no lock is needed to iterate. */
/* Another pass for events the application has yet to poll. The service after
 * the pump can take in input a full queue held back, and the peer may have
 * nothing more to send: no packet would then bring the next pass. An
 * application that polls nothing moves no events, so this settles. */
static void request_event_pass(moq_pq_threaded_t *t)
{
    pthread_mutex_lock(&t->mutex);
    (void)pq_wake_sched_on_wake(&t->sched);
    pthread_mutex_unlock(&t->mutex);
}

static void server_service_all(moq_pq_threaded_t *t, uint64_t now)
{
    if (t->stats_enabled) t->st_service_all++;
    for (size_t i = 0; i < t->conn_count; i++) {
        struct moq_pq_threaded_conn *c = t->conns[i];
#ifdef MOQ_PQ_THREADED_TESTING
        if (c->test_service_fatal) {
            c->test_service_fatal = false;
            /* Model a transport close surfacing in THIS service pass with
             * the REAL artifact: moq_session_on_transport_close queues
             * MOQ_EVENT_SESSION_CLOSED and the conn then classifies dead
             * via is_closed -- so the lifecycle test asserts the EVENT is
             * pollable in the observation window, not mere visibility. */
            if (c->session)
                (void)moq_session_on_transport_close(c->session, 0, now);
            c->fatal = true;    /* dead THIS pass, event queued above */
            continue;
        }
#endif
        if (c->fatal || c->close_requested || c->retired) continue;
        if (moq_pq_service(c->conn, now) < 0)
            c->fatal = true;
    }
}

#ifdef MOQ_PQ_THREADED_TESTING
/* Test seam (never shipped; the test-internals build only): a network-thread
 * hook run at a pass's drain stages -- 1 after the pump, before the post-pump
 * service; 2 after the drain state is published, mutex released. */
void moq_pq_threaded_test_set_stage_hook(
    moq_pq_threaded_t *t, void (*fn)(moq_pq_threaded_t *, int, void *), void *ctx);
void moq_pq_threaded_test_set_stage_hook(
    moq_pq_threaded_t *t, void (*fn)(moq_pq_threaded_t *, int, void *), void *ctx)
{
    /* Before the network thread runs passes, or while one is parked in it. */
    t->test_stage = fn;
    t->test_stage_ctx = ctx;
}
/* Test-only, network thread (inside a stage): the drain inputs the
 * single-connection pass published from, for the row to assert. */
typedef struct {
    size_t connections;           /* live connections the pass covered */
    bool   ready;                 /* every one ready */
    bool   session_pending;       /* any session holds pending output */
    bool   bridge_pending;        /* any bridge holds outbound actions */
    bool   backlog_empty;         /* no stream backlog anywhere */
    bool   acked;                 /* every send half acknowledged */
    bool   gen_unchanged;         /* no wake since the pass began */
} moq_pq_threaded_test_drain_facts_t;
void moq_pq_threaded_test_drain_facts(moq_pq_threaded_t *t,
                                      moq_pq_threaded_test_drain_facts_t *out);
void moq_pq_threaded_test_drain_facts(moq_pq_threaded_t *t,
                                      moq_pq_threaded_test_drain_facts_t *out)
{
    memset(out, 0, sizeof(*out));
    out->ready = out->backlog_empty = out->acked = true;
    if (t->perspective == MOQ_PERSPECTIVE_SERVER) {
        for (size_t i = 0; i < t->conn_count; i++) {
            struct moq_pq_threaded_conn *c = t->conns[i];
            if (!c->cnx) continue;
            out->connections++;
            out->ready &= picoquic_get_cnx_state(c->cnx) == picoquic_state_ready;
            out->session_pending |=
                moq_session_has_pending_output(moq_pq_conn_session(c->conn));
            out->bridge_pending |= moq_pq_conn_outbound_pending(c->conn);
            out->backlog_empty &= moq_pq_cnx_stream_backlog_empty(c->cnx);
            out->acked &= moq_pq_cnx_streams_acked(c->cnx) != 0;
        }
    } else if (t->active_cnx && t->conn) {
        out->connections = 1;
        out->ready = picoquic_get_cnx_state(t->active_cnx) == picoquic_state_ready;
        out->session_pending =
            moq_session_has_pending_output(moq_pq_conn_session(t->conn));
        out->bridge_pending = moq_pq_conn_outbound_pending(t->conn);
        out->backlog_empty = moq_pq_cnx_stream_backlog_empty(t->active_cnx);
        out->acked = moq_pq_cnx_streams_acked(t->active_cnx) != 0;
    }
    pthread_mutex_lock(&t->mutex);
    out->gen_unchanged = t->drain_gen == t->test_pass_gen;
    pthread_mutex_unlock(&t->mutex);
}
/* Test-only: the wake generation (every wake advances it), read under the
 * facade mutex from any thread -- how a test sees a drain loop's kicks. */
uint64_t moq_pq_threaded_test_drain_gen(moq_pq_threaded_t *t);
uint64_t moq_pq_threaded_test_drain_gen(moq_pq_threaded_t *t)
{
    pthread_mutex_lock(&t->mutex);
    uint64_t g = t->drain_gen;
    pthread_mutex_unlock(&t->mutex);
    return g;
}
/* Test-only: the peer-to-local direction of each bidirectional stream picoquic
 * still holds, by initiator -- open (neither FIN nor RESET received), ended by
 * a FIN, or ended by a RESET. A stream picoquic has already deleted is in
 * none of the three. Network thread (or a connection no thread drives). */
typedef struct {
    size_t open, fin, reset;
} moq_pq_threaded_test_bidi_halves_t;
void moq_pq_threaded_test_cnx_bidi_halves(picoquic_cnx_t *cnx, bool client_initiated,
                                          moq_pq_threaded_test_bidi_halves_t *out);
void moq_pq_threaded_test_cnx_bidi_halves(picoquic_cnx_t *cnx, bool client_initiated,
                                          moq_pq_threaded_test_bidi_halves_t *out)
{
    for (picoquic_stream_head_t *st = picoquic_first_stream(cnx); st;
         st = picoquic_next_stream(st)) {
        if (!PICOQUIC_IS_BIDIR_STREAM_ID(st->stream_id) ||
            (bool)PICOQUIC_IS_CLIENT_STREAM_ID(st->stream_id) != client_initiated)
            continue;
        if (st->reset_received) out->reset++;
        else if (st->fin_received) out->fin++;
        else out->open++;
    }
}
/* The same over every live connection of the facade, for the streams the
 * peer initiated or those this side initiated. */
void moq_pq_threaded_test_bidi_halves(moq_pq_threaded_t *t, bool peer_initiated,
                                      moq_pq_threaded_test_bidi_halves_t *out);
void moq_pq_threaded_test_bidi_halves(moq_pq_threaded_t *t, bool peer_initiated,
                                      moq_pq_threaded_test_bidi_halves_t *out)
{
    memset(out, 0, sizeof(*out));
    bool server = t->perspective == MOQ_PERSPECTIVE_SERVER;
    bool client_initiated = server ? peer_initiated : !peer_initiated;
    if (!server) {
        if (t->active_cnx)
            moq_pq_threaded_test_cnx_bidi_halves(t->active_cnx, client_initiated, out);
        return;
    }
    for (size_t i = 0; i < t->conn_count; i++)
        if (t->conns[i]->cnx)
            moq_pq_threaded_test_cnx_bidi_halves(t->conns[i]->cnx, client_initiated, out);
}

/* Test seam (never shipped; the test-internals build only): model a
 * transport close that surfaces in the NEXT service pass, queuing the real
 * MOQ_EVENT_SESSION_CLOSED. Armed from on_lane_pump, that is the post-pump
 * pass -- the exact window where a conn can die with no app pump between
 * its close event being queued and the prune destroying the session. */
void moq_pq_threaded_test_arm_service_fatal(moq_pq_threaded_conn_t *c);
void moq_pq_threaded_test_arm_service_fatal(moq_pq_threaded_conn_t *c)
{
    c->test_service_fatal = true;
}

/* Test seam (never shipped; the test-internals build only). The default
 * client cert-verifier installer, swappable so the policy oracle can force an
 * installation failure without mocking the whole constructor, plus call
 * counters. Production compiles none of this and calls
 * moq_picoquic_set_cert_verifier() directly. */
int (*moq_pq_threaded_test_cert_installer)(picoquic_quic_t *, const char *);
unsigned moq_pq_threaded_test_cert_install_calls;
unsigned moq_pq_threaded_test_null_verifier_calls;

/* Test seam (never shipped; the test-internals build only). Keepalive arming
 * is routed through a swappable hook plus a call counter and captured args, so
 * a unit test can prove the facade calls picoquic_enable_keep_alive exactly
 * once per connection, on a non-NULL cnx, with the converted microsecond
 * interval -- without a live handshake or a real idle timeout. Production
 * compiles none of this and calls picoquic_enable_keep_alive() directly. */
void (*moq_pq_threaded_test_keep_alive)(picoquic_cnx_t *, uint64_t);
unsigned moq_pq_threaded_test_keep_alive_calls;
picoquic_cnx_t *moq_pq_threaded_test_keep_alive_last_cnx;
uint64_t moq_pq_threaded_test_keep_alive_last_interval_us;
#endif

/* Arm QUIC keepalive on one connection this facade owns, when configured.
 * interval_ms == 0 disables keepalive (no call). A nonzero interval converts
 * to picoquic's microseconds with a 64-bit multiply. Called for the client
 * connection and every accepted server connection. */
static void pq_threaded_arm_keep_alive(moq_pq_threaded_t *t, picoquic_cnx_t *cnx)
{
    if (t->keep_alive_interval_ms == 0 || !cnx) return;
    uint64_t interval_us = (uint64_t)t->keep_alive_interval_ms * 1000u;
#ifdef MOQ_PQ_THREADED_TESTING
    if (moq_pq_threaded_test_keep_alive)
        moq_pq_threaded_test_keep_alive(cnx, interval_us);
    else
        picoquic_enable_keep_alive(cnx, interval_us);
    moq_pq_threaded_test_keep_alive_calls++;
    moq_pq_threaded_test_keep_alive_last_cnx = cnx;
    moq_pq_threaded_test_keep_alive_last_interval_us = interval_us;
#else
    picoquic_enable_keep_alive(cnx, interval_us);
#endif
}

static void client_final_pump(moq_pq_threaded_t *t, picoquic_quic_t *quic)
{
    /* Adapted to current main's lane-pump shape: the hook takes the
     * facade's single lane, and the per-connection accessors are valid
     * only inside the in_lane_pump window. */
    if (t->on_lane_pump) {
        t->in_lane_pump = true;
        (void)t->on_lane_pump(pq_threaded_pump_self(t), &t->lane,
                              picoquic_get_quic_time(quic), t->on_lane_pump_ctx);
        t->in_lane_pump = false;
    }
}

/* True once a connection should leave iteration: app-closed, service-fatal,
 * bridge-fatal, or cleanly closed by the peer. */
static bool server_conn_dead(const struct moq_pq_threaded_conn *c)
{
    return c->close_requested || c->fatal || c->retired ||
           (c->conn && (moq_pq_conn_is_fatal(c->conn) ||
                        moq_pq_conn_is_closed(c->conn)));
}

/* Record that an app pump has run with the currently-dead connections
 * still iterable: they may be pruned now. Network-thread only. */
static void server_mark_dead_observed(moq_pq_threaded_t *t)
{
    for (size_t i = 0; i < t->conn_count; i++) {
        struct moq_pq_threaded_conn *c = t->conns[i];
        if (server_conn_dead(c))
            c->dead_observed = true;
    }
}

/* True when some connection died WITHOUT an app pump since (peer close or
 * service/bridge fatal in the post-pump service pass). App-requested
 * closes don't count: the app initiated them. Network-thread only. */
static bool server_has_unobserved_dead(const moq_pq_threaded_t *t)
{
    for (size_t i = 0; i < t->conn_count; i++) {
        const struct moq_pq_threaded_conn *c = t->conns[i];
        if (!c->dead_observed && !c->close_requested && server_conn_dead(c))
            return true;
    }
    return false;
}

/* Remove dead connections after on_lane_pump, so lane iteration stayed stable during
 * the callback. Only connections whose terminal state an app pump could
 * observe (dead_observed; MOQ_EVENT_SESSION_CLOSED pollable) or that the
 * app itself closed are freed -- never a dead conn the app has not had a
 * pump to see. Compaction is network-thread-only; only conn_count is
 * published under the mutex for the cross-thread count accessor. */
/* Retire a terminal connection's transport and keep its record: the same
 * ordered CONNECTION_CLOSE and callback unbind a legacy prune performs, then
 * the session is told its transport closed (a no-op when it already knows),
 * so its SESSION_CLOSED is queued for the application. The adapter keeps its
 * bridge, which reports whether that event has been polled. Network thread,
 * after on_lane_pump returned. */
static void server_conn_retire(moq_pq_threaded_t *t,
                               struct moq_pq_threaded_conn *c, uint64_t now)
{
    bool already_closed = c->conn && moq_pq_conn_is_closed(c->conn);
    uint64_t code = c->close_requested
                        ? c->close_error_code
                        : (c->conn ? moq_pq_conn_fatal_code(c->conn) : 0);
    if (!already_closed && c->cnx)
        picoquic_close(c->cnx, code);
    if (c->conn) moq_pq_conn_release_transport(c->conn);
    c->cnx = NULL;
    if (c->session) (void)moq_session_on_transport_close(c->session, code, now);
    c->retired = true;
    (void)t;
}

static void server_prune(moq_pq_threaded_t *t, uint64_t now)
{
    size_t w = 0;
    bool retired_any = false;
    for (size_t r = 0; r < t->conn_count; r++) {
        struct moq_pq_threaded_conn *c = t->conns[r];
        if (t->retain_terminal) {
            if (server_conn_dead(c) &&
                (c->dead_observed || c->close_requested || c->retired)) {
                if (!c->retired) {
                    server_conn_retire(t, c, now);
                    retired_any = true;
                }
                if (c->acked) {
                    server_conn_free(t, c, false, 0);
                    continue;
                }
            }
            t->conns[w++] = c;
            continue;
        }
        if (server_conn_dead(c) && (c->dead_observed || c->close_requested)) {
            /* Close the cnx unless the peer already closed it. An app close
             * carries its requested code; a local/service/bridge fatal carries
             * the bridge fatal code (moq_pq_service left the cnx open). */
            bool already_closed = c->conn && moq_pq_conn_is_closed(c->conn);
            uint64_t code = c->close_requested
                                ? c->close_error_code
                                : (c->conn ? moq_pq_conn_fatal_code(c->conn) : 0);
            server_conn_free(t, c, !already_closed, code);
        } else
            t->conns[w++] = c;
    }
    if (w != t->conn_count || retired_any) {
        pthread_mutex_lock(&t->mutex);
        t->conn_count = w;
        server_publish_first_locked(t);
        pthread_mutex_unlock(&t->mutex);
    }
}

/* ------------------------------------------------------------------ */
/* Picoquic client callback                                            */
/* ------------------------------------------------------------------ */

static void free_target(moq_pq_threaded_t *t)
{
    if (t->target_bytes)
        t->alloc.free(t->target_bytes, t->target_bytes_len, t->alloc.ctx);
    t->target_bytes = NULL;
    t->target_bytes_len = 0;
    memset(&t->target, 0, sizeof(t->target));
    moq_setup_tokens_free(&t->alloc, &t->setup_tokens);
}

/* The transport facts of a connection whose handshake has completed: QUIC
 * DATAGRAM support is what each side's transport parameters say, so sending
 * follows the peer's and receiving the local advertisement. */
static uint32_t pq_binding_facts(picoquic_cnx_t *cnx)
{
    picoquic_tp_t const *local = picoquic_get_transport_parameters(cnx, 1);
    picoquic_tp_t const *remote = picoquic_get_transport_parameters(cnx, 0);
    uint32_t supported = MOQ_BINDING_HANDSHAKE_COMPLETE;
    if (local && local->max_datagram_frame_size > 0)
        supported |= MOQ_BINDING_LOCAL_QUIC_DATAGRAM | MOQ_BINDING_DATAGRAM_RECEIVE;
    if (remote && remote->max_datagram_frame_size > 0)
        supported |= MOQ_BINDING_PEER_QUIC_DATAGRAM | MOQ_BINDING_DATAGRAM_SEND;
    return supported;
}

static moq_result_t pq_bind_session(moq_pq_threaded_t *t, moq_session_t *session,
                                    picoquic_cnx_t *cnx)
{
    return moq_adapter_bind_session(session, MOQ_BINDING_RAW_QUIC,
                                    MOQ_BINDING_FACTS_ALL,
                                    pq_binding_facts(cnx), &t->target);
}

static void free_alpn_list(moq_pq_threaded_t *t)
{
    if (!t->alpn_list) return;
    for (size_t i = 0; i < t->alpn_count; i++) {
        if (t->alpn_list[i])
            t->alloc.free(t->alpn_list[i], strlen(t->alpn_list[i]) + 1,
                          t->alloc.ctx);
    }
    /* The pointer array was sized for the cfg count, but alpn_count tracks
     * how many entries were filled; the array itself was allocated with the
     * cfg count. Free with the filled count is wrong only if allocation
     * aborted midway -- store the array size alongside instead. */
    t->alloc.free(t->alpn_list, t->alpn_array_bytes, t->alloc.ctx);
    t->alpn_list = NULL;
    t->alpn_count = 0;
    t->alpn_array_bytes = 0;
}

/* Server-side ALPN selection with an offer list: walk the CLIENT's proposed
 * list in order and pick the first entry this server supports, so the
 * client's preference order decides (mirrors the WebTransport rule). Returns
 * `count` when nothing matches, which fails the handshake. */
static size_t threaded_alpn_select(picoquic_quic_t *quic,
                                   picoquic_iovec_t *list, size_t count)
{
    moq_pq_threaded_t *t = (moq_pq_threaded_t *)
        picoquic_get_default_callback_context(quic);
    if (!t) return count;
    for (size_t i = 0; i < count; i++) {
        for (size_t j = 0; j < t->alpn_count; j++) {
            size_t n = strlen(t->alpn_list[j]);
            if (list[i].len == n &&
                memcmp(list[i].base, t->alpn_list[j], n) == 0)
                return i;
        }
    }
    return count;
}

static uint64_t client_transport_error(picoquic_cnx_t *cnx)
{
    if (!cnx) return 0;
    uint64_t local_error = picoquic_get_local_error(cnx);
    return local_error != 0 ? local_error : picoquic_get_remote_error(cnx);
}

/* Fail the (not yet sessioned) client connection: latch fatal so wait()
 * returns in bounded time, and return -1 so picoquic closes the cnx. */
static int client_fail_deferred(moq_pq_threaded_t *t)
{
    uint64_t transport_error = client_transport_error(t->active_cnx);
    pthread_mutex_lock(&t->mutex);
    if (!t->fatal) {
        t->fatal = true;
        t->fatal_code = 0;   /* transport/handshake-level failure */
        t->terminal_error = transport_error;  /* endpoint classifies (TLS vs transport) */
    }
    pthread_mutex_unlock(&t->mutex);
    mark_activity(t);
    return -1;
}

static int client_callback(picoquic_cnx_t *cnx,
    uint64_t stream_id, uint8_t *bytes, size_t length,
    picoquic_call_back_event_t event, void *callback_ctx,
    void *stream_ctx)
{
    moq_pq_threaded_t *t = (moq_pq_threaded_t *)callback_ctx;

    /* Multi-version offer: the connection was created with a NULL ALPN, so
     * picoquic asks for the proposal list here (bytes = the TLS context).
     * Offer in cfg order -- the list IS the preference order. */
    if (event == picoquic_callback_request_alpn_list) {
        for (size_t i = 0; i < t->alpn_count; i++) {
            if (picoquic_add_proposed_alpn((void *)bytes,
                                           t->alpn_list[i]) != 0)
                return -1;
        }
        return 0;
    }

    /* Deferred client session (§13 ALPN readback): with an offer list the
     * session is created only once the handshake has negotiated an ALPN, so
     * moq_session_cfg_t.version can be set to match BEFORE any SETUP byte is
     * parsed. An unknown ALPN, or one outside the offered set, fails the
     * connection here -- never a silently mis-versioned session.
     *
     * The trigger includes the FIRST INBOUND DATA events, not just
     * almost_ready/ready: a draft-18 peer sends its SETUP on its own
     * unidirectional control stream immediately, and those bytes can arrive
     * in the same packet batch as handshake completion -- picoquic then
     * delivers stream data BEFORE the ready callbacks. Creating the session
     * here (1-RTT data implies the ALPN is negotiated) lets the event fall
     * through to the fresh adapter instead of being dropped, which would
     * lose the peer's SETUP forever. */
    if (t->client_deferred && !t->conn &&
        (event == picoquic_callback_almost_ready ||
         event == picoquic_callback_ready ||
         event == picoquic_callback_stream_data ||
         event == picoquic_callback_stream_fin ||
         event == picoquic_callback_datagram)) {
        const char *alpn = picoquic_tls_get_negotiated_alpn(cnx);
        moq_version_t v = (moq_version_t)0;
        bool offered = false;
        if (!alpn || !moq_alpn_to_version(alpn, strlen(alpn), &v))
            return client_fail_deferred(t);
        for (size_t i = 0; i < t->alpn_count; i++) {
            if (strcmp(alpn, t->alpn_list[i]) == 0) { offered = true; break; }
        }
        if (!offered)
            return client_fail_deferred(t);

        uint64_t now = picoquic_get_quic_time(picoquic_get_quic_ctx(cnx));
        moq_session_cfg_t scfg;
        build_session_cfg(t, &scfg, MOQ_PERSPECTIVE_CLIENT);
        scfg.version = v;
        moq_session_t *session = NULL;
        if (moq_session_create(&scfg, now, &session) != MOQ_OK)
            return client_fail_deferred(t);

        moq_pq_conn_cfg_t acfg;
        moq_pq_conn_cfg_init_sized(&acfg, sizeof(acfg));
        acfg.session = session;
        acfg.cnx = cnx;
        acfg.alloc = &t->alloc;
        acfg.send_queue_cap_bytes = t->send_queue_cap_bytes;
        moq_pq_conn_t *conn = NULL;
        if (moq_pq_conn_create(&acfg, &conn) != 0) {
            moq_session_destroy(session);
            return client_fail_deferred(t);
        }
        /* Bound (when the profile requires it) before the first SETUP byte
         * leaves: the handshake is complete here and the DATAGRAM facts are
         * final. */
        if (pq_bind_session(t, session, cnx) != MOQ_OK ||
            moq_session_start(session, now) != MOQ_OK ||
            moq_pq_service(conn, now) < 0) {
            moq_pq_conn_destroy(conn);
            moq_session_destroy(session);
            return client_fail_deferred(t);
        }

        pthread_mutex_lock(&t->mutex);
        t->session = session;
        t->conn = conn;
        t->negotiated = v;
        pthread_mutex_unlock(&t->mutex);
        mark_activity(t);
        /* Fall through: forward this event to the fresh adapter too. */
    }

    if (!t->conn) return 0;
    return moq_pq_callback(cnx, stream_id, bytes, length,
                            event, t->conn, stream_ctx);
}

/* ------------------------------------------------------------------ */
/* Picoquic server callback (lazy session/adapter creation)            */
/* ------------------------------------------------------------------ */

static int server_callback(picoquic_cnx_t *cnx,
    uint64_t stream_id, uint8_t *bytes, size_t length,
    picoquic_call_back_event_t event, void *callback_ctx,
    void *stream_ctx)
{
    moq_pq_threaded_t *t = (moq_pq_threaded_t *)callback_ctx;
    uint64_t now = picoquic_get_quic_time(picoquic_get_quic_ctx(cnx));

    /* Existing record for this cnx? conns[] is mutated only on this (network)
     * thread, so the scan needs no lock. */
    struct moq_pq_threaded_conn *rec = NULL;
    for (size_t i = 0; i < t->conn_count; i++)
        if (t->conns[i]->cnx == cnx) { rec = t->conns[i]; break; }

    if (event == picoquic_callback_almost_ready ||
        event == picoquic_callback_ready) {
        /* Already accepted (almost_ready then ready both fire): benign. */
        if (rec) return 0;
        /* Connection cap: reject a new connection past max_connections.
         * Returning -1 makes picoquic close the not-yet-bound cnx. */
        if (t->conn_count >= t->max_connections)
            return -1;
        /* In a group the cap is the group's total, taken here and returned
         * when the record is freed. */
        if (t->group && !pq_lane_group_admit(t))
            return -1;
        /* Accept: create session+adapter for THIS cnx and append a record. A
         * per-connection accept failure rejects only this cnx (-1) -- it does
         * NOT make the whole threaded server fatal. moq_pq_conn_create rebinds
         * the cnx callback to moq_pq_callback(conn), so subsequent events for
         * this cnx route straight to its own connection. */
        struct moq_pq_threaded_conn *c = server_accept(t, cnx, now);
        if (!c) {
            if (t->group) pq_lane_group_release(t);
            return -1;
        }
        /* An explicit adapter keepalive applies to every connection this
         * facade owns, accepted server connections included. No-op when 0. */
        pq_threaded_arm_keep_alive(t, cnx);
        t->input_seq++;
        pthread_mutex_lock(&t->mutex);
        if (t->negotiated == 0) t->negotiated = c->negotiated;
        pthread_mutex_unlock(&t->mutex);
        mark_activity(t);
        return 0;
    }

    /* Safety net: route a non-ready event to its connection (normally already
     * rebound to moq_pq_callback by moq_pq_conn_create). */
    if (rec && rec->conn && !server_conn_dead(rec))
        return moq_pq_callback(cnx, stream_id, bytes, length,
                                event, rec->conn, stream_ctx);
    return 0;
}

/* ------------------------------------------------------------------ */
/* Packet loop callback                                                */
/* ------------------------------------------------------------------ */

static bool client_cnx_is_live(picoquic_quic_t *quic,
                               picoquic_cnx_t *cnx)
{
    if (!cnx) return false;
    /* The client keeps a borrowed pointer after PicoQUIC may retire it.
     * Compare addresses in the live list before reading connection state. */
    for (picoquic_cnx_t *live = picoquic_get_first_cnx(quic); live;
         live = picoquic_get_next_cnx(live))
        if (live == cnx) return true;
    return false;
}

/* Sum picoquic's cumulative packets-sent across the instance's connection(s),
 * via the public default-path quality accessor. Network-thread only. */
static uint64_t pq_sum_pkts_sent(moq_pq_threaded_t *t, picoquic_quic_t *quic)
{
    uint64_t sum = 0;
    picoquic_path_quality_t q;
    if (t->perspective == MOQ_PERSPECTIVE_SERVER) {
        bool have_snapshot = false;
        for (size_t i = 0; i < t->conn_count; i++) {
            if (!t->conns[i]->cnx) continue;
            memset(&q, 0, sizeof(q));
            picoquic_get_default_path_quality(t->conns[i]->cnx, &q);
            if (!have_snapshot) {
                t->st_quality_last = q;
                have_snapshot = true;
            }
            sum += q.sent;
        }
    } else if (client_cnx_is_live(quic, t->active_cnx)) {
        memset(&q, 0, sizeof(q));
        picoquic_get_default_path_quality(t->active_cnx, &q);
        t->st_quality_last = q;
        sum += q.sent;
    }
    return sum;
}

static int loop_terminate(moq_pq_threaded_t *t)
{
    pthread_mutex_lock(&t->mutex);
    t->loop_running = false;
    t->loop_exited = true;
    pthread_cond_broadcast(&t->cond);
    pthread_mutex_unlock(&t->mutex);
    return PICOQUIC_NO_ERROR_TERMINATE_PACKET_LOOP;
}

static bool cnx_needs_local_close(picoquic_cnx_t *cnx)
{
    if (!cnx) return false;
    picoquic_state_enum st = picoquic_get_cnx_state(cnx);
    return st < picoquic_state_closing_received;
}

static bool client_cnx_needs_local_close(picoquic_quic_t *quic,
                                         picoquic_cnx_t *cnx)
{
    return client_cnx_is_live(quic, cnx) && cnx_needs_local_close(cnx);
}

/* The client's bridge failed a service pass. moq_pq_service reports the
 * fatal and leaves the cnx open, so the connection is closed here, carrying
 * the recorded fatal code, through the bounded local close: the packet loop
 * keeps running until the CONNECTION_CLOSE is out or the flush bound passes,
 * and only then terminates. Network thread. */
static void client_service_fatal(moq_pq_threaded_t *t)
{
    pthread_mutex_lock(&t->mutex);
    t->fatal = true;
    t->fatal_code = moq_pq_conn_fatal_code(t->conn);
    pthread_mutex_unlock(&t->mutex);
    if (!t->local_close_started) t->local_close_code = t->fatal_code;
    t->fatal_close = true;
}

static int local_close_step(moq_pq_threaded_t *t, picoquic_quic_t *quic)
{
    uint64_t now = picoquic_get_quic_time(quic);
    if (!t->local_close_started) {
        t->local_close_started = true;
        t->local_close_deadline_us =
            now + MOQ_PQ_THREADED_LOCAL_CLOSE_FLUSH_US;

        if (t->perspective == MOQ_PERSPECTIVE_CLIENT) {
            if (client_cnx_needs_local_close(quic, t->active_cnx))
                (void)picoquic_close(t->active_cnx, t->local_close_code);
        } else {
            for (size_t i = 0; i < t->conn_count; i++) {
                struct moq_pq_threaded_conn *c = t->conns[i];
                if (c && cnx_needs_local_close(c->cnx))
                    (void)picoquic_close(c->cnx, t->local_close_code);
            }
        }
    }

    bool pending = false;
    if (t->perspective == MOQ_PERSPECTIVE_CLIENT) {
        pending = client_cnx_needs_local_close(quic, t->active_cnx);
    } else {
        for (size_t i = 0; i < t->conn_count; i++) {
            struct moq_pq_threaded_conn *c = t->conns[i];
            if (c && cnx_needs_local_close(c->cnx)) {
                pending = true;
                break;
            }
        }
    }
    if (!pending || now >= t->local_close_deadline_us)
        return loop_terminate(t);
    return 0;
}

static int loop_callback_pump(picoquic_quic_t *quic,
    picoquic_packet_loop_cb_enum cb_mode,
    void *callback_ctx, void *callback_arg);

/* The earliest application service deadline this facade's own packet loop must
 * wake for: the global query and, for the one-lane facade, the per-lane query
 * (lane 0), whichever is sooner. A group lane folds its per-lane deadline in
 * the group loop (pq_lane_group.c), so this skips it there to avoid folding it
 * twice. An instant already woken for (at or before deadline_served) is dropped
 * per candidate, before the minimum, so a deadline stuck in the past wakes the
 * lane once rather than spinning, and a served global does not mask a later
 * lane deadline that is still pending. UINT64_MAX when nothing is set or every
 * pending instant was already served. */
static uint64_t facade_app_deadline_us(moq_pq_threaded_t *t)
{
    uint64_t d = UINT64_MAX;
    if (t->app_deadline_us) {
        uint64_t a = t->app_deadline_us(t->app_deadline_ctx);
        if (a > t->deadline_served && a < d) d = a;
    }
    if (!t->own_loop && t->app_lane_deadline_us) {
        uint64_t a = t->app_lane_deadline_us(t->app_lane_deadline_ctx,
                                             t->lane.index);
        if (a > t->deadline_served && a < d) d = a;
    }
    return d;
}

#ifdef MOQ_PQ_THREADED_TESTING
/* Test-only: the folded application deadline this facade would wake for, so the
 * per-candidate served filter and the minimum selection are checked without a
 * live loop. */
uint64_t moq_pq_threaded_test_app_deadline(moq_pq_threaded_t *t);
uint64_t moq_pq_threaded_test_app_deadline(moq_pq_threaded_t *t)
{
    return facade_app_deadline_us(t);
}
/* Test-only: the clamped wait an absolute deadline yields at a given now. */
int64_t moq_pq_threaded_test_deadline_until(uint64_t deadline_us, uint64_t now_us);
int64_t moq_pq_threaded_test_deadline_until(uint64_t deadline_us, uint64_t now_us)
{
    return deadline_until_us(deadline_us, now_us);
}
/* Test-only: the server connection hook (moq_pq_conn_cfg_t.after_callback of
 * every accepted connection), for a test that ties a connection's picoquic
 * callbacks to the facade's input sequence without a handshake. */
void moq_pq_threaded_test_conn_hook(moq_pq_conn_t *conn, void *user_ctx);
void moq_pq_threaded_test_conn_hook(moq_pq_conn_t *conn, void *user_ctx)
{
    server_conn_after_callback(conn, user_ctx);
}
#endif

int moq_pq_threaded_loop_callback(picoquic_quic_t *quic,
    picoquic_packet_loop_cb_enum cb_mode,
    void *callback_ctx, void *callback_arg)
{
    moq_pq_threaded_t *t = (moq_pq_threaded_t *)callback_ctx;

    if (cb_mode == picoquic_packet_loop_ready) {
        /* Ask to be polled for the next wake time before every select: the
         * channel for a wake requested during a pump (pump_busy). */
        if (callback_arg)
            ((picoquic_packet_loop_options_t *)callback_arg)->do_time_check = 1;
    } else if (cb_mode == picoquic_packet_loop_time_check) {
        packet_loop_time_check_arg_t *tc =
            (packet_loop_time_check_arg_t *)callback_arg;
        int64_t ignored = 0;
        /* The application's own deadline bounds the wait too, so a timer
         * fires on a loop that has no connection to carry a wake time. */
        if (tc) {
            uint64_t ad = facade_app_deadline_us(t);
            if (ad != UINT64_MAX) {
                int64_t until = deadline_until_us(ad, tc->current_time);
                if (until < tc->delta_t) tc->delta_t = until;
                /* Reached: wake for it this once, then do not offer it again. */
                if (ad <= tc->current_time) t->deadline_served = ad;
            }
        }
        pthread_mutex_lock(&t->mutex);
        pq_wake_sched_on_time_check(&t->sched, tc ? &tc->delta_t : &ignored);
        pthread_mutex_unlock(&t->mutex);
        return 0;
    }
    /* Any other callback means select has returned. A pass that pumps is the
     * rerun if one was owed, and answers that wake as a wake-up pass would
     * (see was_wake_up). */
    pthread_mutex_lock(&t->mutex);
    pq_wake_sched_on_pass(&t->sched,
                          cb_mode == picoquic_packet_loop_after_receive ||
                              cb_mode == picoquic_packet_loop_after_send ||
                              cb_mode == picoquic_packet_loop_wake_up,
                          cb_mode == picoquic_packet_loop_wake_up);
    pthread_mutex_unlock(&t->mutex);
    return loop_callback_pump(quic, cb_mode, callback_ctx, callback_arg);
}

static int loop_callback_pump(picoquic_quic_t *quic,
    picoquic_packet_loop_cb_enum cb_mode,
    void *callback_ctx, void *callback_arg)
{
    moq_pq_threaded_t *t = (moq_pq_threaded_t *)callback_ctx;

    if (cb_mode == picoquic_packet_loop_ready) {
        pthread_mutex_lock(&t->mutex);
        t->network_thread_id = pthread_self();
        t->network_thread_id_set = true;
        t->loop_came_up = true;
        t->loop_running = true;
        pthread_cond_broadcast(&t->cond);
        pthread_mutex_unlock(&t->mutex);
        return 0;
    }

    if (cb_mode != picoquic_packet_loop_after_receive &&
        cb_mode != picoquic_packet_loop_after_send &&
        cb_mode != picoquic_packet_loop_wake_up)
        return 0;

    if (t->stats_enabled) {
        if (cb_mode == picoquic_packet_loop_after_send) {
            t->st_after_send++;
            if (callback_arg)
                t->st_after_send_bytes += *(size_t *)callback_arg;
            uint64_t cur = pq_sum_pkts_sent(t, quic);
            uint64_t d = (cur >= t->st_pkts_last) ? cur - t->st_pkts_last : 0;
            t->st_pkts_total += d;
            if (d > 0) t->st_after_send_nz++;   /* phase that actually sent */
            if (d > t->st_pkts_max_burst) t->st_pkts_max_burst = d;
            t->st_pkts_last = cur;
        } else if (cb_mode == picoquic_packet_loop_after_receive) {
            t->st_after_recv++;
        } else {
            t->st_wake++;
        }
    }

    /* Clear wake_pending before any early return so the flag
     * doesn't stay stale when conn is not yet available. Remember the
     * mode: a wake-up cycle with no session/conn yet (deferred client
     * mid-handshake, server before the first accept) is still a pump
     * cycle by the public wake contract, so the pre-session early
     * returns below must mark activity for it -- otherwise a parked
     * wait() sleeps out the handshake deadline instead of waking. */
    bool was_wake_up = (cb_mode == picoquic_packet_loop_wake_up) ||
                       t->sched.rerun_pass;
    if (was_wake_up) {
        pthread_mutex_lock(&t->mutex);
        t->wake_pending = false;
        pthread_mutex_unlock(&t->mutex);
    }

    /* pass_gen: the wake generation this pass began under; work admitted
     * before a later wake is not covered by what this pass observes. */
    pthread_mutex_lock(&t->mutex);
    bool close_requested = t->stopped || t->pump_exit;
    uint64_t pass_gen = t->drain_gen;
    pthread_mutex_unlock(&t->mutex);
#ifdef MOQ_PQ_THREADED_TESTING
    t->test_pass_gen = pass_gen;
#endif
    if (close_requested || t->fatal_close)
        return local_close_step(t, quic);

    /* Client mode (deferred-offer): before the session exists, the only
     * terminal signal is the connection dying (e.g. ALPN no-overlap ends the
     * handshake). Detect it here -- the conn-gated check below cannot run. */
    if (t->perspective == MOQ_PERSPECTIVE_CLIENT && !t->conn &&
        t->active_cnx &&
        picoquic_get_cnx_state(t->active_cnx) == picoquic_state_disconnected) {
        uint64_t transport_error = client_transport_error(t->active_cnx);
        pthread_mutex_lock(&t->mutex);
        if (!t->fatal && !t->pump_exit) {
            t->fatal = true;
            t->fatal_code = 0;
            t->terminal_error = transport_error;
        }
        pthread_mutex_unlock(&t->mutex);
        client_final_pump(t, quic);
        mark_activity(t);
        return loop_terminate(t);
    }

    /* --- SERVER: service every connection, one on_lane_pump, then prune. A
     * per-connection failure only prunes that connection; the threaded server
     * stays up (only endpoint-wide failures terminate the packet loop). --- */
    if (t->perspective == MOQ_PERSPECTIVE_SERVER) {
        uint64_t snow = picoquic_get_quic_time(quic);
        /* A receive that brought no connection input (acknowledgements and
         * flow-control credit raise no callback) leaves every connection
         * where the last pass's post-pump service left it, so the service
         * before the pump has nothing to take in; it is skipped. The pump,
         * the service after it, the drain publication and the activity
         * mark run as on every pass. */
        bool quiet = cb_mode == picoquic_packet_loop_after_receive &&
                     t->input_seq == t->input_served;
        /* Input arriving from here on is new to the next receive. */
        t->input_served = t->input_seq;
        /* The pass runs, and pumps, with no connection too: an application
         * may have work of its own (another lane's push, a timer) whatever
         * its connection count. */
        if (quiet) {
            if (t->stats_enabled) t->st_quiet_recv++;
        } else {
            server_service_all(t, snow);
        }
        for (size_t i = 0; i < t->conn_count; i++)
            t->conns[i]->pump_pre_token =
                moq_pq_conn_event_token(t->conns[i]->conn);

        if (t->on_lane_pump) {
            t->in_lane_pump = true;
            int prc = t->on_lane_pump(pq_threaded_pump_self(t), &t->lane, snow,
                                      t->on_lane_pump_ctx);
            t->in_lane_pump = false;
            if (prc != 0) {
                pthread_mutex_lock(&t->mutex);
                t->pump_exit = true;
                pthread_mutex_unlock(&t->mutex);
                mark_activity(t);
                return local_close_step(t, quic);
            }
        }
        /* Every conn dead before/during that pump was observable by it. */
        server_mark_dead_observed(t);

#ifdef MOQ_PQ_THREADED_TESTING
        if (t->test_stage) t->test_stage(t, 1, t->test_stage_ctx);
#endif
        server_service_all(t, snow);
        bool events_progressed = false;
        for (size_t i = 0; i < t->conn_count; i++) {
            const moq_pq_conn_t *pc = t->conns[i]->conn;
            if (moq_pq_conn_event_token(pc) != t->conns[i]->pump_pre_token &&
                moq_pq_conn_has_events(pc))
                events_progressed = true;
        }
        if (t->on_lane_pump && events_progressed)
            request_event_pass(t);

        /* Terminal-conn observation window: a conn that turned dead in the
         * second service pass (peer close processed there, service/bridge
         * fatal) has had NO app pump since its MOQ_EVENT_SESSION_CLOSED was
         * queued, and the prune below would destroy the session with the
         * event un-polled -- an app that releases per-connection state on
         * SESSION_CLOSED would leak it permanently. Run ONE extra
         * SEQUENTIAL on_lane_pump so the app observes it in this same
         * packet-loop callback; the conn never survives into a later
         * iteration where the app could re-attach to a dying session.
         * App-requested closes (close_requested) skip the window: the app
         * initiated them and prunes after the current pump as before. */
        if (t->on_lane_pump && server_has_unobserved_dead(t)) {
            t->in_lane_pump = true;
            int prc = t->on_lane_pump(pq_threaded_pump_self(t), &t->lane, snow,
                                      t->on_lane_pump_ctx);
            t->in_lane_pump = false;
            if (prc != 0) {
                pthread_mutex_lock(&t->mutex);
                t->pump_exit = true;
                pthread_mutex_unlock(&t->mutex);
                mark_activity(t);
                return local_close_step(t, quic);
            }
            server_mark_dead_observed(t);
        }

        server_prune(t, snow);   /* safe: after on_lane_pump returned */

        /* Per-connection app-wake times (each cnx has its own deadline) and an
         * aggregate drain state for moq_endpoint_drain(). */
        bool all_drained = true;
        for (size_t i = 0; i < t->conn_count; i++) {
            struct moq_pq_threaded_conn *c = t->conns[i];
            /* Released by picoquic: nothing to wake and nothing left to flush.
             * This loop runs AFTER server_prune, so it is reached by exactly
             * the dead-but-unobserved records prune deliberately keeps. */
            if (!c->cnx)
                continue;
            moq_session_t *sess = moq_pq_conn_session(c->conn);
            if (sess) {
                uint64_t dl = moq_session_next_deadline_us(sess);
                uint64_t ad = facade_app_deadline_us(t);
                if (ad < dl) dl = ad;
                picoquic_set_app_wake_time(c->cnx,
                                            dl == UINT64_MAX ? 0 : dl);
            }
            if (!(picoquic_get_cnx_state(c->cnx) == picoquic_state_ready &&
                  !moq_session_has_pending_output(sess) &&
                  !moq_pq_conn_outbound_pending(c->conn) &&
                  moq_pq_cnx_stream_backlog_empty(c->cnx) &&
                  moq_pq_cnx_streams_acked(c->cnx)))
                all_drained = false;
        }
        pthread_mutex_lock(&t->mutex);
        t->tx_drained = all_drained && t->drain_gen == pass_gen;
        pthread_mutex_unlock(&t->mutex);
#ifdef MOQ_PQ_THREADED_TESTING
        if (t->test_stage) t->test_stage(t, 2, t->test_stage_ctx);
#endif

        mark_activity(t);
        return 0;
    }

    if (!t->conn) {
        /* Deferred client before ALPN negotiation: no session to service,
         * but a requested wake still completes as a no-op pump cycle. */
        if (was_wake_up)
            mark_activity(t);
        return 0;
    }

    uint64_t now = picoquic_get_quic_time(quic);

    /* Client mode: a transport disconnect before the MoQ session reaches
     * ESTABLISHED is a handshake/connect failure (cert rejection, connection
     * refused, dead peer).  picoquic delivers it as picoquic_callback_close,
     * which the bridge treats as a clean close (session CLOSED, not fatal) —
     * indistinguishable from a normal post-setup close.  Latch it as fatal
     * here so is_fatal() observes it and wait() returns in bounded time,
     * matching pico WT managed.  setup_reached is sticky: once the session
     * has been ESTABLISHED (or DRAINING, which only follows ESTABLISHED), a
     * later disconnect is a normal close and stays non-fatal. */
    if (t->perspective == MOQ_PERSPECTIVE_CLIENT && t->active_cnx &&
        !t->setup_reached) {
        moq_session_t *sess = moq_pq_conn_session(t->conn);
        moq_session_state_t st = sess ? moq_session_state(sess)
                                      : MOQ_SESS_IDLE;
        if (st == MOQ_SESS_ESTABLISHED || st == MOQ_SESS_DRAINING) {
            t->setup_reached = true;
        } else if (picoquic_get_cnx_state(t->active_cnx) ==
                   picoquic_state_disconnected) {
            uint64_t transport_error = client_transport_error(t->active_cnx);
            pthread_mutex_lock(&t->mutex);
            if (!t->fatal && !t->pump_exit) {
                t->fatal = true;
                t->fatal_code = 0;  /* transport/handshake-level failure */
                t->terminal_error = transport_error;  /* endpoint classifies (TLS vs transport) */
            }
            pthread_mutex_unlock(&t->mutex);
            client_final_pump(t, quic);
            mark_activity(t);
            return loop_terminate(t);
        }
    }

    /* service → on_lane_pump → service */
    if (moq_pq_service(t->conn, now) < 0) {
        client_service_fatal(t);
        client_final_pump(t, quic);
        mark_activity(t);
        return local_close_step(t, quic);
    }

    const uint64_t pre_token = moq_pq_conn_event_token(t->conn);
    if (t->on_lane_pump) {
        t->in_lane_pump = true;
        int prc = t->on_lane_pump(pq_threaded_pump_self(t), &t->lane, now,
                                  t->on_lane_pump_ctx);
        t->in_lane_pump = false;
        if (prc != 0) {
            pthread_mutex_lock(&t->mutex);
            t->pump_exit = true;
            pthread_mutex_unlock(&t->mutex);
            mark_activity(t);
            return local_close_step(t, quic);
        }
    }

#ifdef MOQ_PQ_THREADED_TESTING
    if (t->test_stage) t->test_stage(t, 1, t->test_stage_ctx);
#endif
    if (moq_pq_service(t->conn, now) < 0) {
        client_service_fatal(t);
        /* The pump earlier in THIS cycle ran before the fatal was latched:
         * it could not have observed it. One final observing pump. */
        client_final_pump(t, quic);
        mark_activity(t);
        return local_close_step(t, quic);
    }

    if (t->on_lane_pump && moq_pq_conn_event_token(t->conn) != pre_token &&
        moq_pq_conn_has_events(t->conn))
        request_event_pass(t);

    /* Set app wake time for session deadlines. */
    if (t->active_cnx) {
        moq_session_t *sess = moq_pq_conn_session(t->conn);
        if (sess) {
            uint64_t dl = moq_session_next_deadline_us(sess);
            uint64_t ad = facade_app_deadline_us(t);
            if (ad < dl) dl = ad;
            picoquic_set_app_wake_time(t->active_cnx,
                                        dl == UINT64_MAX ? 0 : dl);
        }
    }

    /* Publish graceful-drain state (network thread) for moq_endpoint_drain().
     * Drained: the session holds no pending output
     * (moq_session_has_pending_output: no unpolled action, no retained
     * FIN/RESET/STOP, response or cancellation -- a pass that stopped at the
     * bridge's budget leaves some), the bridge holds no outbound action, no
     * stream has queued/ready
     * reliable data or an unsent FIN (every byte and FIN handed to picoquic),
     * and the peer has acknowledged every stream's send half
     * (moq_pq_cnx_streams_acked: sent bytes, FIN, RESET and reliable prefix --
     * never a peer FIN, and not the packet backlog, which ACK-only packets keep
     * non-empty on an idle connection). Published only when no wake arrived
     * since the pass began, so it never predates work queued before that
     * wake. Network-thread-only and side-effect free. */
    {
        bool drained =
            t->active_cnx &&
            picoquic_get_cnx_state(t->active_cnx) == picoquic_state_ready &&
            !moq_session_has_pending_output(moq_pq_conn_session(t->conn)) &&
            !moq_pq_conn_outbound_pending(t->conn) &&
            moq_pq_cnx_stream_backlog_empty(t->active_cnx) &&
            moq_pq_cnx_streams_acked(t->active_cnx);
        pthread_mutex_lock(&t->mutex);
        t->tx_drained = drained && t->drain_gen == pass_gen;
        pthread_mutex_unlock(&t->mutex);
    }
#ifdef MOQ_PQ_THREADED_TESTING
    if (t->test_stage) t->test_stage(t, 2, t->test_stage_ctx);
#endif

    mark_activity(t);
    return 0;
}

/* ------------------------------------------------------------------ */
/* cfg_init                                                            */
/* ------------------------------------------------------------------ */

/* Frozen prefix size: the layout that existed before goaway_timeout_us was
 * appended. The pointer-only initializer cannot know the caller's storage size,
 * so it touches only this prefix -- safe for an old binary whose
 * moq_pq_threaded_cfg_t ended before goaway_timeout_us. (sni/alpn_* predate
 * goaway and stay inside this prefix, so they remain enabled under the
 * pointer-only init; every field appended past it -- goaway_timeout_us,
 * max_connections, idle_timeout_ms, keep_alive_interval_ms, ca_file --
 * defaults to disabled/zero behind CFG_HAS.) */
#define MOQ_PQ_THREADED_CFG_V0_SIZE \
    (offsetof(moq_pq_threaded_cfg_t, goaway_timeout_us))

/* Clear and stamp ONLY the frozen prefix: writing sizeof(*cfg) here would
 * overflow an old caller that allocated the v0 struct, through alpn_count.
 * Appended fields past the prefix stay disabled (struct_size == prefix);
 * callers that want them use moq_pq_threaded_cfg_init_sized(). */
void moq_pq_threaded_cfg_init(moq_pq_threaded_cfg_t *cfg)
{
    moq_pq_threaded_cfg_init_sized(cfg, MOQ_PQ_THREADED_CFG_V0_SIZE);
}

/* setup_auth_tokens starts at or past the sizeof of the layout that ended at
 * ca_file, so an old caller's tail padding is never read as the field. */
_Static_assert(offsetof(moq_pq_threaded_cfg_t, setup_auth_tokens) >=
               ((offsetof(moq_pq_threaded_cfg_t, ca_file) + sizeof(const char *) +
                 _Alignof(moq_pq_threaded_cfg_t) - 1u) &
                ~(size_t)(_Alignof(moq_pq_threaded_cfg_t) - 1u)),
               "setup_auth_tokens must start past the previous sizeof");

/* target starts at or past the sizeof of the layout that ended at
 * setup_auth_token_count, so an old caller's tail padding is never read. */
_Static_assert(offsetof(moq_pq_threaded_cfg_t, target) >=
               ((offsetof(moq_pq_threaded_cfg_t, setup_auth_token_count) + sizeof(size_t) +
                 _Alignof(moq_pq_threaded_cfg_t) - 1u) &
                ~(size_t)(_Alignof(moq_pq_threaded_cfg_t) - 1u)),
               "target must start past the previous sizeof");

void moq_pq_threaded_cfg_init_sized(moq_pq_threaded_cfg_t *cfg, size_t cfg_size)
{
    if (!cfg) return;
    /* Clear exactly what the caller allocated, never more than this library's
     * struct knows about. A caller older than the library passes a smaller
     * cfg_size (we clear/stamp that prefix); a caller newer than the library
     * passes a larger one (we clamp to our sizeof and leave its extra fields
     * to its own initializer). */
    size_t n = cfg_size < sizeof(*cfg) ? cfg_size : sizeof(*cfg);
    if (n < sizeof(cfg->struct_size)) return;  /* too small to even stamp */
    memset(cfg, 0, n);
    cfg->struct_size = (uint32_t)n;
}

/* ------------------------------------------------------------------ */
/* create                                                              */
/* ------------------------------------------------------------------ */

static moq_result_t create_facade(const moq_pq_threaded_cfg_t *cfg,
                                  const pq_lane_opts_t *opts,
                                  moq_pq_threaded_t **out)
{
    if (out) *out = NULL;
    if (!cfg || !out) return MOQ_ERR_INVAL;

    if (cfg->struct_size < offsetof(moq_pq_threaded_cfg_t, alloc) +
        sizeof(cfg->alloc))
        return MOQ_ERR_INVAL;

    if (!cfg->alloc || !cfg->alloc->alloc || !cfg->alloc->free ||
        !cfg->alloc->realloc)
        return MOQ_ERR_INVAL;

    moq_perspective_t persp = CFG_HAS(cfg, perspective)
        ? cfg->perspective : 0;
    if (persp != MOQ_PERSPECTIVE_CLIENT && persp != MOQ_PERSPECTIVE_SERVER)
        return MOQ_ERR_INVAL;

    if (!CFG_HAS(cfg, on_lane_pump) || !cfg->on_lane_pump)
        return MOQ_ERR_INVAL;

    /* One lane runs one network thread. A server's lane_count > 1 is the
     * lane group, dispatched by the public create; a client's is refused. */
    if (!opts && CFG_HAS(cfg, lane_count) && cfg->lane_count > 1)
        return MOQ_ERR_UNSUPPORTED;

    int port = CFG_HAS(cfg, port) ? cfg->port : 0;
    if (port <= 0 || port > 65535)
        return MOQ_ERR_INVAL;

    const char *cert = CFG_HAS(cfg, cert_path) ? cfg->cert_path : NULL;
    const char *key  = CFG_HAS(cfg, key_path)  ? cfg->key_path  : NULL;
    const char *ca_file = CFG_HAS(cfg, ca_file) ? cfg->ca_file : NULL;

    if (persp == MOQ_PERSPECTIVE_CLIENT) {
        const char *host = CFG_HAS(cfg, host) ? cfg->host : NULL;
        if (!host || host[0] == '\0')
            return MOQ_ERR_INVAL;
    }

    if (persp == MOQ_PERSPECTIVE_SERVER) {
        if (!cert || cert[0] == '\0' || !key || key[0] == '\0')
            return MOQ_ERR_INVAL;
    }

    /* Terminal retention is a server-child contract; a client's single
     * connection has nothing to acknowledge. */
    bool retain = CFG_HAS(cfg, retain_terminal_until_ack) &&
                  cfg->retain_terminal_until_ack;
    if (retain && persp != MOQ_PERSPECTIVE_SERVER)
        return MOQ_ERR_INVAL;
    /* The socket option carries an int: a size it cannot represent is
     * refused, not silently clamped. */
    if (CFG_HAS(cfg, socket_buffer_bytes) &&
        cfg->socket_buffer_bytes > (uint32_t)INT32_MAX)
        return MOQ_ERR_INVAL;

    /* Allocate wrapper. */
    moq_pq_threaded_t *t = (moq_pq_threaded_t *)cfg->alloc->alloc(
        sizeof(moq_pq_threaded_t), cfg->alloc->ctx);
    if (!t) return MOQ_ERR_NOMEM;
    memset(t, 0, sizeof(*t));

    t->alloc = *cfg->alloc;
    t->perspective = persp;
    t->port = port;
    t->retain_terminal = retain;
    t->streaming_objects =
        CFG_HAS(cfg, streaming_objects) && cfg->streaming_objects;
    if (CFG_HAS(cfg, socket_buffer_bytes))
        t->socket_buffer_bytes = cfg->socket_buffer_bytes;
    if (persp == MOQ_PERSPECTIVE_SERVER && CFG_HAS(cfg, bind_address) &&
        cfg->bind_address) {
        size_t alen = cfg->bind_address->sa_family == AF_INET
                          ? sizeof(struct sockaddr_in)
                      : cfg->bind_address->sa_family == AF_INET6
                          ? sizeof(struct sockaddr_in6)
                          : 0;
        if (alen == 0) {
            t->alloc.free(t, sizeof(*t), t->alloc.ctx);
            return MOQ_ERR_INVAL;
        }
        memcpy(&t->bind_address, cfg->bind_address, alen);
    }
    {   /* Characterization telemetry: opt-in, off unless env set to non-"0". */
        const char *se = getenv("MOQ_PQ_THREADED_STATS");
        t->stats_enabled = se && *se && strcmp(se, "0") != 0;
    }

    /* Copy session tuning. */
    if (CFG_HAS(cfg, send_request_capacity))
        t->send_request_capacity = cfg->send_request_capacity;
    if (CFG_HAS(cfg, initial_request_capacity))
        t->initial_request_capacity = cfg->initial_request_capacity;
    if (CFG_HAS(cfg, max_actions))
        t->max_actions = cfg->max_actions;
    if (CFG_HAS(cfg, max_events))
        t->max_events = cfg->max_events;
    if (CFG_HAS(cfg, max_data_streams))
        t->max_data_streams = cfg->max_data_streams;
    if (CFG_HAS(cfg, max_subscriptions))
        t->max_subscriptions = cfg->max_subscriptions;
    if (CFG_HAS(cfg, send_buffer_size))
        t->send_buffer_size = cfg->send_buffer_size;
    if (CFG_HAS(cfg, recv_buffer_size))
        t->recv_buffer_size = cfg->recv_buffer_size;
    if (CFG_HAS(cfg, goaway_timeout_us))
        t->goaway_timeout_us = cfg->goaway_timeout_us;
    if (CFG_HAS(cfg, send_queue_cap_bytes))
        t->send_queue_cap_bytes = cfg->send_queue_cap_bytes;
    if (CFG_HAS(cfg, done_wait_timeout_us))
        t->done_wait_timeout_us = cfg->done_wait_timeout_us;
    if (CFG_HAS(cfg, done_wait_exact)) {
        uint8_t b;   /* a caller's byte, never read through the bool type */
        memcpy(&b, (const uint8_t *)cfg + offsetof(moq_pq_threaded_cfg_t, done_wait_exact), 1);
        t->done_wait_exact = b != 0;
    }
    if (CFG_HAS(cfg, keep_alive_interval_ms))
        t->keep_alive_interval_ms = cfg->keep_alive_interval_ms;
    t->max_connections =
        (CFG_HAS(cfg, max_connections) && cfg->max_connections)
            ? cfg->max_connections
            : MOQ_PQ_THREADED_DEFAULT_MAX_CONNECTIONS;
    if (CFG_HAS(cfg, insecure_skip_verify))
        t->insecure_skip_verify = cfg->insecure_skip_verify;
    if (CFG_HAS(cfg, configure_quic)) {
        t->configure_quic_fn = cfg->configure_quic;
        t->configure_quic_ctx = cfg->configure_quic_ctx;
    }
    t->on_lane_pump = cfg->on_lane_pump;
    t->on_lane_pump_ctx = CFG_HAS(cfg, on_lane_pump_ctx) ? cfg->on_lane_pump_ctx : NULL;
    /* app_deadline_us + app_deadline_ctx are ONE ABI block: read only when
     * struct_size covers THROUGH app_deadline_ctx. */
    if (CFG_HAS(cfg, app_deadline_ctx)) {
        t->app_deadline_us = cfg->app_deadline_us;
        t->app_deadline_ctx = cfg->app_deadline_ctx;
    }
    /* app_lane_deadline_us + app_lane_deadline_ctx are ONE ABI block: read
     * only when struct_size covers THROUGH app_lane_deadline_ctx. The one-lane
     * facade folds it for lane 0, as the header promises. */
    if (CFG_HAS(cfg, app_lane_deadline_ctx)) {
        t->app_lane_deadline_us = cfg->app_lane_deadline_us;
        t->app_lane_deadline_ctx = cfg->app_lane_deadline_ctx;
    }
    t->lane.owner = t;
    t->lane.index = opts ? opts->index : 0;
    t->group = opts ? opts->group : NULL;
    t->own_loop = opts != NULL;
    t->wake_fd = opts ? opts->wake_fd : -1;
    if (CFG_HAS(cfg, on_activity)) {
        t->on_activity = cfg->on_activity;
        t->on_activity_ctx = cfg->on_activity_ctx;
    }

    /* Init mutex and condvar. */
    if (pthread_mutex_init(&t->mutex, NULL) != 0) {
        t->alloc.free(t, sizeof(*t), t->alloc.ctx);
        return MOQ_ERR_INTERNAL;
    }
    if (pthread_cond_init(&t->cond, NULL) != 0) {
        pthread_mutex_destroy(&t->mutex);
        t->alloc.free(t, sizeof(*t), t->alloc.ctx);
        return MOQ_ERR_INTERNAL;
    }
    if (pq_net_startup() != 0) {
        pthread_cond_destroy(&t->cond);
        pthread_mutex_destroy(&t->mutex);
        t->alloc.free(t, sizeof(*t), t->alloc.ctx);
        return MOQ_ERR_INTERNAL;
    }

    /* ---- Version offer (ABI-appended cfg fields) ---- */

    if (CFG_HAS(cfg, alpn_count) && cfg->alpn_count > 0) {
        if (!CFG_HAS(cfg, alpn_list) || !cfg->alpn_list ||
            cfg->alpn_count > 8)
            goto fail_cfg_strings;
        t->alpn_list = (char **)t->alloc.alloc(
            cfg->alpn_count * sizeof(char *), t->alloc.ctx);
        if (!t->alpn_list) goto fail_cfg_strings;
        t->alpn_array_bytes = cfg->alpn_count * sizeof(char *);
        memset(t->alpn_list, 0, cfg->alpn_count * sizeof(char *));
        for (size_t i = 0; i < cfg->alpn_count; i++) {
            const char *a = cfg->alpn_list[i];
            if (!a || a[0] == '\0') goto fail_cfg_strings;
            size_t n = strlen(a) + 1;
            t->alpn_list[i] = (char *)t->alloc.alloc(n, t->alloc.ctx);
            if (!t->alpn_list[i]) goto fail_cfg_strings;
            memcpy(t->alpn_list[i], a, n);
            t->alpn_count = i + 1;
        }
    }
#if !defined(PICOQUIC_STREAM_TERMINAL_CONTRACT_VERSION) || PICOQUIC_STREAM_TERMINAL_CONTRACT_VERSION < 1
    /* Draft-22 needs exact STOP and ACK-through-FIN stream outcomes, which
     * this picoquic does not report, so the attach would refuse its session.
     * An offer naming it is refused here instead of being negotiated and then
     * closed without a reason. */
    for (size_t i = 0; i < t->alpn_count; i++) {
        moq_version_t v;
        if (moq_alpn_to_version(t->alpn_list[i], strlen(t->alpn_list[i]), &v) &&
            v == MOQ_VERSION_DRAFT_22) {
            free_alpn_list(t);
            pq_net_cleanup();
            pthread_cond_destroy(&t->cond);
            pthread_mutex_destroy(&t->mutex);
            t->alloc.free(t, sizeof(*t), t->alloc.ctx);
            return MOQ_ERR_UNSUPPORTED;
        }
    }
#endif
    const char *sni = (CFG_HAS(cfg, sni) && cfg->sni) ? cfg->sni : cfg->host;

    /* ---- Connection target (ABI-appended cfg field) ---- */

    {
        const moq_connection_target_t *target =
            CFG_HAS(cfg, target) ? cfg->target : NULL;
        moq_connection_target_t derived;
        char derived_buf[1024];
        if (!target && persp == MOQ_PERSPECTIVE_CLIENT) {
            /* No URI was named: the dial parameters are the identity. */
            if (!moq_adapter_target_from_dial(derived_buf, sizeof(derived_buf),
                                              cfg->host, port, NULL, &derived))
                goto fail_cfg_strings;
            target = &derived;
        }
        moq_result_t trc = moq_adapter_target_copy(&t->alloc, target, &t->target,
                                                   &t->target_bytes,
                                                   &t->target_bytes_len);
        if (trc != MOQ_OK) {
            free_alpn_list(t);
            pq_net_cleanup();
            pthread_cond_destroy(&t->cond);
            pthread_mutex_destroy(&t->mutex);
            t->alloc.free(t, sizeof(*t), t->alloc.ctx);
            return trc;
        }
        if (persp == MOQ_PERSPECTIVE_SERVER && !t->target.accept_uri)
            t->target.accept_uri = moq_adapter_accept_any_uri;
    }
    if (CFG_HAS(cfg, setup_auth_token_count) && cfg->setup_auth_token_count > 0) {
        size_t arena = (CFG_HAS(cfg, send_buffer_size) && cfg->send_buffer_size)
            ? cfg->send_buffer_size : MOQ_SETUP_TOKENS_DEFAULT_ARENA;
        moq_result_t src = moq_setup_tokens_fit(cfg->setup_auth_tokens,
                cfg->setup_auth_token_count, t->target_bytes_len, arena)
            ? moq_setup_tokens_copy(&t->alloc, cfg->setup_auth_tokens,
                                    cfg->setup_auth_token_count, &t->setup_tokens)
            : MOQ_ERR_INVAL;
        if (src != MOQ_OK) {
            free_alpn_list(t);
            free_target(t);
            pq_net_cleanup();
            pthread_cond_destroy(&t->cond);
            pthread_mutex_destroy(&t->mutex);
            t->alloc.free(t, sizeof(*t), t->alloc.ctx);
            return src;
        }
    }

    /* ---- Common: create picoquic context ---- */

    uint64_t now = picoquic_current_time();

    if (persp == MOQ_PERSPECTIVE_SERVER) {
        /* With an offer list the first entry is the default ALPN and the
         * select function matches the client's proposal order against the
         * whole list; without one, the legacy single draft-16 ALPN. */
        const char *default_alpn = t->alpn_count > 0 ? t->alpn_list[0]
                                                     : MOQ_PQ_ALPN_DEFAULT;
        /* The transport cap must match cfg.max_connections: picoquic fixes
         * max_nb_connections at context create (adjust can only lower it),
         * so a smaller value here would silently override the configured
         * cap before server_callback ever saw the connection. Fits uint32_t:
         * sourced from the uint32_t cfg field or the 1024 default. */
        t->quic = picoquic_create((uint32_t)t->max_connections, cert, key,
            NULL, default_alpn, server_callback, t,
            opts ? opts->cnx_id_cb : NULL, opts ? opts->cnx_id_ctx : NULL,
            NULL, now, NULL, NULL,
            opts ? opts->ticket_key : NULL, opts ? opts->ticket_key_len : 0);
        if (t->quic && t->alpn_count > 1)
            picoquic_set_alpn_select_fn_v2(t->quic, threaded_alpn_select);
    } else {
        t->quic = picoquic_create(1, NULL, NULL, NULL,
            MOQ_PQ_ALPN_DEFAULT, NULL, NULL,
            NULL, NULL, NULL, now, NULL, NULL, NULL, 0);
    }
    if (!t->quic) goto fail_quic;
    /* The group's connection ID length, before any connection exists. */
    if (opts && opts->cid_len &&
        picoquic_set_default_connection_id_length(t->quic, opts->cid_len) != 0)
        goto fail_configure;

    /* Negotiate QUIC DATAGRAM in both directions so the adapter's advertised
     * CAP_DATAGRAM is real rather than silently dropped: this is the max
     * datagram frame size we will accept (picoquic also auto-mirrors a peer's
     * nonzero value on the server, but we set it explicitly on both client and
     * server contexts). Applied to the default transport parameters before any
     * connection is created, so every cnx (the client cnx below, or inbound
     * server cnxs) inherits it. A configure_quic_fn override still runs after
     * and may change it. */
    picoquic_set_default_tp_value(t->quic, picoquic_tp_max_datagram_frame_size,
                                  PICOQUIC_MAX_PACKET_SIZE);

    /* Advertise reset_stream_at: where the peer advertises it too, a data
     * stream reset keeps its stream header (RESET_STREAM_AT) so the receiver
     * can still tell which subscription, fetch or fill ended. Without it the
     * adapter resets plainly. */
    picoquic_set_default_tp_value(t->quic, picoquic_tp_reset_stream_at, 1);

    /* Advertise enough inbound QUIC receive credit for large MoQ objects. MoQ
     * subgroup objects arrive on unidirectional streams; picoquic's defaults
     * (initial_max_stream_data_uni = 65535, initial_max_data = 1 MiB) cap how
     * much of an inbound object can be received before the stream blocks on
     * flow control. Raise both to match the session's receive budget so a
     * large object is admitted in full. Applied to the default TPs before any
     * cnx is created (the client cnx below and inbound server cnxs inherit
     * it); a configure_quic_fn override still runs after and may change it. */
    picoquic_set_default_tp_value(t->quic,
        picoquic_tp_initial_max_stream_data_uni, MOQ_PQ_RECV_FLOW_CONTROL);
    picoquic_set_default_tp_value(t->quic,
        picoquic_tp_initial_max_data, MOQ_PQ_RECV_FLOW_CONTROL);

    /* QUIC idle timeout (cfg.idle_timeout_ms): defense-in-depth for peers
     * that vanish WITHOUT a CONNECTION_CLOSE -- picoquic reaps the quiet
     * connection after this long and the adapter surfaces SESSION_CLOSED
     * through the terminal-conn observation window. Graceful peers should
     * still close at the MoQ/transport level; aggressive values can kill
     * legitimately quiet-but-live connections (keepalive is a separate
     * knob, not implied here). Applied to the context default before any
     * cnx is created; a configure_quic_fn override still runs after and
     * may change it. 0 = picoquic's default (~30s). */
    if (CFG_HAS(cfg, idle_timeout_ms) && cfg->idle_timeout_ms)
        picoquic_set_default_idle_timeout(t->quic, cfg->idle_timeout_ms);

    /* Client certificate policy -- fail-closed by default. picoquic's built-in
     * default has no CA store and accepts any peer certificate, so the
     * safe-looking default config must install a real verifier itself. A
     * default client installs the configured backend verifier against ca_file
     * BEFORE any configure_quic hook (a custom hook then transactionally replaces
     * it, and picoquic disposes the one it replaced), and creation FAILS if that
     * verifier cannot be installed rather than connecting unauthenticated. The
     * OpenSSL backend can use system roots when ca_file is NULL; mbedTLS-only
     * builds require ca_file. insecure_skip_verify installs the explicit null
     * verifier (test-only). Server perspective is unchanged: it verifies no
     * client certificate by default, and insecure_skip_verify still selects the
     * null verifier. */
    if (persp == MOQ_PERSPECTIVE_CLIENT) {
        if (t->insecure_skip_verify) {
            picoquic_set_null_verifier(t->quic);
#ifdef MOQ_PQ_THREADED_TESTING
            moq_pq_threaded_test_null_verifier_calls++;
#endif
        } else {
#ifdef MOQ_PQ_THREADED_TESTING
            int vrc = moq_pq_threaded_test_cert_installer
                ? moq_pq_threaded_test_cert_installer(t->quic, ca_file)
                : moq_picoquic_set_cert_verifier(t->quic, ca_file);
            moq_pq_threaded_test_cert_install_calls++;
#else
            int vrc = moq_picoquic_set_cert_verifier(t->quic, ca_file);
#endif
            if (vrc != 0)
                goto fail_configure;
        }
    } else if (t->insecure_skip_verify) {
        picoquic_set_null_verifier(t->quic);
    }

    if (t->configure_quic_fn) {
        if (t->configure_quic_fn(t->quic, t->configure_quic_ctx) != 0)
            goto fail_configure;
    }

    /* A lane group owns the context invariants the hook must not move out from
     * under it, so they are re-asserted here, after the hook and before any
     * connection or thread (opts->cid_len marks a group lane; the one-lane
     * facade keeps the hook's choices):
     *   - the routed connection-ID length, which the router reads;
     *   - stateless-reset sending on, which the group's cross-lane reset
     *     detection relies on (a lane answers an unknown CID with a reset);
     *   - early data refused, because every lane shares one ticket key and
     *     0-RTT across lanes would be replayable. Session resumption (1-RTT)
     *     still works; only early data is rejected;
     *   - the advertised receive packet-size ceiling (the max_packet_size
     *     transport parameter) held at what a lane's receive path accepts: a
     *     larger value lets a peer send datagrams the group drops as oversize.
     *     This is the UDP payload bound, not max_datagram_frame_size. */
    if (opts && opts->cid_len) {
        if (picoquic_set_default_connection_id_length(t->quic, opts->cid_len) != 0)
            goto fail_configure;
        picoquic_set_stateless_reset_sending(t->quic, 1);
        picoquic_set_accept_0rtt(t->quic, 0);
        if (picoquic_set_default_tp_value(t->quic, picoquic_tp_max_packet_size,
                                          PICOQUIC_MAX_PACKET_SIZE) != 0)
            goto fail_configure;
    }

    /* ---- CLIENT: create connection + session + adapter ---- */

    if (persp == MOQ_PERSPECTIVE_CLIENT) {
        struct addrinfo hints, *res = NULL;
        memset(&hints, 0, sizeof(hints));
        hints.ai_family = AF_UNSPEC;
        hints.ai_socktype = SOCK_DGRAM;
        char port_str[8];
        snprintf(port_str, sizeof(port_str), "%d", port);
        if (getaddrinfo(cfg->host, port_str, &hints, &res) != 0 || !res)
            goto fail_configure;
        /* The lookup can block for seconds. The connection's start time
         * anchors picoquic's handshake timer, so it is taken after it. */
        now = picoquic_current_time();

        /* With an ALPN offer list the connection starts with a NULL ALPN
         * (picoquic asks client_callback for the proposal list) and the
         * session is created at the ready callback once the negotiated
         * ALPN is known; _session() returns NULL until then. The legacy
         * single-ALPN path keeps the eager draft-16 session. The SNI is
         * carried separately from the host (TLS server-name + verifier). */
        picoquic_cnx_t *cnx = picoquic_create_client_cnx(
            t->quic, res->ai_addr, now, 0,
            sni, t->alpn_count > 0 ? NULL : MOQ_PQ_ALPN_DEFAULT,
            client_callback, t);
        freeaddrinfo(res);
        if (!cnx) goto fail_configure;

        /* Keep an otherwise-quiet client connection (e.g. a publisher with no
         * subscriber) alive against a peer/relay idle timeout. No-op when
         * keep_alive_interval_ms is 0. */
        pq_threaded_arm_keep_alive(t, cnx);

        if (t->alpn_count > 0) {
            t->client_deferred = true;
            pthread_mutex_lock(&t->mutex);
            t->active_cnx = cnx;
            pthread_mutex_unlock(&t->mutex);
        } else {
            moq_session_cfg_t scfg;
            build_session_cfg(t, &scfg, MOQ_PERSPECTIVE_CLIENT);

            moq_session_t *session = NULL;
            if (moq_session_create(&scfg, now, &session) != MOQ_OK)
                goto fail_configure;

            moq_pq_conn_cfg_t acfg;
            moq_pq_conn_cfg_init_sized(&acfg, sizeof(acfg));
            acfg.session = session;
            acfg.cnx = cnx;
            acfg.alloc = &t->alloc;
            acfg.send_queue_cap_bytes = t->send_queue_cap_bytes;
            moq_pq_conn_t *conn = NULL;
            if (moq_pq_conn_create(&acfg, &conn) != 0) {
                moq_session_destroy(session);
                goto fail_configure;
            }

            if (moq_session_start(session, now) != MOQ_OK ||
                moq_pq_service(conn, now) < 0) {
                moq_pq_conn_destroy(conn);
                moq_session_destroy(session);
                goto fail_configure;
            }

            pthread_mutex_lock(&t->mutex);
            t->session = session;
            t->conn = conn;
            t->active_cnx = cnx;
            t->negotiated = MOQ_VERSION_DRAFT_16;
            pthread_mutex_unlock(&t->mutex);
        }
    }

    /* ---- Common: start network thread ----
     * The packet loop opens its sockets ON the network thread; a bind
     * failure there (e.g. the dual-stack ephemeral pairing losing its
     * v6 port to another process) kills the loop BEFORE the ready
     * callback with no error surfaced to the creator, leaving a zombie
     * facade that never connects and never reports. Wait (bounded) for
     * the loop's ready flag and retry the start on a startup death --
     * a client rebind draws a fresh ephemeral port pair; a server with
     * a genuinely taken port fails create() so the caller can act. */
    memset(&t->loop_param, 0, sizeof(t->loop_param));
    if (persp == MOQ_PERSPECTIVE_SERVER)
        t->loop_param.local_port = (uint16_t)port;
    if (t->bind_address.ss_family != 0)
        t->loop_param.local_addr[0] = t->bind_address;
    t->loop_param.socket_buffer_size = (int)t->socket_buffer_bytes;

    if (opts) {
        /* A lane of a group: the group starts the loop on its own thread. */
        *out = t;
        return MOQ_OK;
    }

    picoquic_network_thread_ctx_t *tctx = NULL;
    for (int attempt = 0; attempt < 3 && !tctx; attempt++) {
        pthread_mutex_lock(&t->mutex);
        t->loop_came_up = false;
        pthread_mutex_unlock(&t->mutex);
        int thread_ret = 0;
        picoquic_network_thread_ctx_t *cand =
            picoquic_start_network_thread(t->quic, &t->loop_param,
                moq_pq_threaded_loop_callback, t, &thread_ret);
        if (!cand) continue;
        /* Wait on OUR ready latch, not thread_ctx->thread_is_ready: the
         * loop clears that flag again when it exits, so a loop that came
         * up and exited promptly (e.g. on_lane_pump requested exit on the
         * first cycle -- a legitimate lifecycle) would read as a failed
         * start. The latch only ever sets; a pre-ready death never sets
         * it, so the bounded wait below simply times out (no transport-
         * owned state is consulted). Socket open is a handful of
         * syscalls; 2s is a generous bound. */
        bool came_up = false;
        {
            /* Wait ONLY on facade-owned state: loop_came_up under t->mutex,
             * signalled by the ready callback. The transport-owned
             * cand->return_code is written by the packet loop thread with no
             * shared lock -- reading it here would race (TSan-visible against
             * sockloop). A pre-ready death simply never signals, so the
             * bounded timedwait expires and the thread is torn down. */
            struct timespec deadline;
            bool has_deadline = clock_gettime(CLOCK_REALTIME, &deadline) == 0;
            if (has_deadline) deadline.tv_sec += 2;
            pthread_mutex_lock(&t->mutex);
            while (!t->loop_came_up && has_deadline) {
                if (pthread_cond_timedwait(&t->cond, &t->mutex,
                                           &deadline) != 0)
                    break;   /* timeout or error: give up waiting */
            }
            came_up = t->loop_came_up;
            pthread_mutex_unlock(&t->mutex);
        }
        if (came_up)
            tctx = cand;
        else
            picoquic_delete_network_thread(cand);
    }
    if (!tctx) {
        moq_pq_conn_t *fc = NULL;
        moq_session_t *fs = NULL;
        pthread_mutex_lock(&t->mutex);
        fc = t->conn;    t->conn = NULL;
        fs = t->session; t->session = NULL;
        pthread_mutex_unlock(&t->mutex);
        if (fc) moq_pq_conn_destroy(fc);
        if (fs) moq_session_destroy(fs);
        goto fail_configure;
    }

    pthread_mutex_lock(&t->mutex);
    t->thread_ctx = tctx;
    pthread_mutex_unlock(&t->mutex);

    *out = t;
    return MOQ_OK;

fail_configure:
    picoquic_free(t->quic);
    t->quic = NULL;
fail_quic:
fail_cfg_strings:
    free_alpn_list(t);
    free_target(t);
    pq_net_cleanup();
    pthread_cond_destroy(&t->cond);
    pthread_mutex_destroy(&t->mutex);
    t->alloc.free(t, sizeof(*t), t->alloc.ctx);
    return MOQ_ERR_INTERNAL;
}

moq_result_t moq_pq_threaded_create(const moq_pq_threaded_cfg_t *cfg,
                                     moq_pq_threaded_t **out)
{
    if (out) *out = NULL;
    if (!cfg || !out) return MOQ_ERR_INVAL;
    if (CFG_HAS(cfg, lane_count) && cfg->lane_count > 1 &&
        CFG_HAS(cfg, perspective) && cfg->perspective == MOQ_PERSPECTIVE_SERVER)
        return pq_lane_group_create(cfg, out);
    return create_facade(cfg, NULL, out);
}

moq_result_t moq_pq_threaded_create_lane(const moq_pq_threaded_cfg_t *cfg,
                                         const pq_lane_opts_t *opts,
                                         moq_pq_threaded_t **out)
{
    return create_facade(cfg, opts, out);
}

/* ------------------------------------------------------------------ */
/* stop                                                                */
/* ------------------------------------------------------------------ */

moq_result_t moq_pq_threaded_stop(moq_pq_threaded_t *t)
{
    if (!t) return MOQ_ERR_INVAL;
    if (t->group_ctx) return pq_lane_group_stop(t->group_ctx);

    pthread_mutex_lock(&t->mutex);

    /* Detect stop from network thread. */
    if (t->network_thread_id_set &&
        pthread_equal(pthread_self(), t->network_thread_id)) {
        pthread_mutex_unlock(&t->mutex);
        return MOQ_ERR_WRONG_STATE;
    }

    if (t->stopped) {
        /* Another stop owns the teardown: return once it has joined. */
        while (!t->stop_done)
            pthread_cond_wait(&t->cond, &t->mutex);
        bool was_fatal = t->fatal;
        pthread_mutex_unlock(&t->mutex);
        return was_fatal ? MOQ_ERR_CLOSED : MOQ_OK;
    }

    picoquic_network_thread_ctx_t *ctx = t->thread_ctx;
    t->thread_ctx = NULL;
    t->stopped = true;
    t->activity_pending = true;
    pthread_cond_broadcast(&t->cond);

    while (t->wake_in_flight > 0)
        pthread_cond_wait(&t->cond, &t->mutex);

    pthread_mutex_unlock(&t->mutex);

    if (ctx) {
        /* Pipe-wake the loop so it observes t->stopped, starts the bounded
         * local CONNECTION_CLOSE flush on the network thread, and clears
         * loop_running before picoquic_delete_network_thread closes the wake
         * pipe. Closing a polled fd is not a reliable wakeup on every
         * platform; the timed backstop covers any exit path that bypasses the
         * callback. */
        (void)picoquic_wake_up_network_thread(ctx);
        struct timespec deadline;
        if (clock_gettime(CLOCK_REALTIME, &deadline) == 0) {
            deadline.tv_sec += 3;
            pthread_mutex_lock(&t->mutex);
            while (t->loop_running) {
                if (pthread_cond_timedwait(&t->cond, &t->mutex,
                                           &deadline) != 0)
                    break;
            }
            pthread_mutex_unlock(&t->mutex);
        }
        /* A failed clock/wait only skips the graceful wait, never the join.
         * All wake borrowers already left through the fence above. */
        picoquic_delete_network_thread(ctx);
    } else if (t->own_loop) {
        /* The group's loop observes t->stopped on its next turn, runs the
         * bounded local close, and exits; the group joins the thread. */
        pq_lane_group_lane_stop(t);
    }

    /* Characterization telemetry: read only network-thread snapshots after
     * join; PicoQUIC may already have freed its connection objects. */
    if (t->stats_enabled) {
        /* Seed from conns pruned before stop, then fold in the live conns. */
        moq_pq_send_stats_t agg, one;
        agg.prepare_count = t->st_acc_prepare;
        agg.provided_bytes = t->st_acc_provided;
        agg.queue_would_block = t->st_acc_would_block;
        agg.queue_high_water = t->st_acc_high_water;
        if (t->perspective == MOQ_PERSPECTIVE_SERVER) {
            for (size_t i = 0; i < t->conn_count; i++) {
                moq_pq_conn_get_send_stats(t->conns[i]->conn, &one);
                agg.prepare_count += one.prepare_count;
                agg.provided_bytes += one.provided_bytes;
                agg.queue_would_block += one.queue_would_block;
                if (one.queue_high_water > agg.queue_high_water)
                    agg.queue_high_water = one.queue_high_water;
            }
        } else {
            moq_pq_conn_get_send_stats(t->conn, &one);
            agg.prepare_count += one.prepare_count;
            agg.provided_bytes += one.provided_bytes;
            agg.queue_would_block += one.queue_would_block;
            if (one.queue_high_water > agg.queue_high_water)
                agg.queue_high_water = one.queue_high_water;
        }
        picoquic_path_quality_t q = t->st_quality_last;
        /* pkts/positive-send is the real cadence signal: no-output loop turns
         * (after_send with 0 packets) do not dilute it. */
        double ppw = t->st_after_send ?
            (double)t->st_pkts_total / (double)t->st_after_send : 0.0;
        double ppp = t->st_after_send_nz ?
            (double)t->st_pkts_total / (double)t->st_after_send_nz : 0.0;
        fprintf(stderr,
            "MOQ_PQ_STATS role=%s after_send=%llu after_send_nonzero=%llu "
            "after_send_bytes=%llu pkts=%llu pkts_per_send_avg=%.2f "
            "pkts_per_positive_send_avg=%.2f pkts_per_send_max=%llu "
            "after_recv=%llu wake=%llu service_all=%llu "
            "prepare=%llu provided=%llu q_high_water=%llu q_would_block=%llu "
            "cwin=%llu rtt_us=%llu pacing_Bps=%llu bytes_sent=%llu "
            "quiet_recv=%llu\n",
            t->perspective == MOQ_PERSPECTIVE_SERVER ? "server" : "client",
            (unsigned long long)t->st_after_send,
            (unsigned long long)t->st_after_send_nz,
            (unsigned long long)t->st_after_send_bytes,
            (unsigned long long)t->st_pkts_total, ppw, ppp,
            (unsigned long long)t->st_pkts_max_burst,
            (unsigned long long)t->st_after_recv,
            (unsigned long long)t->st_wake,
            (unsigned long long)t->st_service_all,
            (unsigned long long)agg.prepare_count,
            (unsigned long long)agg.provided_bytes,
            (unsigned long long)agg.queue_high_water,
            (unsigned long long)agg.queue_would_block,
            (unsigned long long)q.cwin, (unsigned long long)q.rtt,
            (unsigned long long)q.pacing_rate,
            (unsigned long long)q.bytes_sent,
            (unsigned long long)t->st_quiet_recv);
    }

    pthread_mutex_lock(&t->mutex);
    bool was_fatal = t->fatal;
    t->stop_done = true;
    pthread_cond_broadcast(&t->cond);
    pthread_mutex_unlock(&t->mutex);

    return was_fatal ? MOQ_ERR_CLOSED : MOQ_OK;
}

/* ------------------------------------------------------------------ */
/* destroy                                                             */
/* ------------------------------------------------------------------ */

void moq_pq_threaded_destroy(moq_pq_threaded_t *t)
{
    if (!t) return;
    if (t->group_ctx) {
        pq_lane_group_destroy(t->group_ctx);
        t->group_ctx = NULL;
        /* the group facade itself: no context, no connections */
        free_alpn_list(t);
        free_target(t);
        pthread_cond_destroy(&t->cond);
        pthread_mutex_destroy(&t->mutex);
        moq_alloc_t alloc = t->alloc;
        alloc.free(t, sizeof(*t), alloc.ctx);
        return;
    }

    /* The network thread is already stopped and joined (moq_pq_threaded_stop),
     * so nothing races this teardown. Server connections: destroy each record
     * (unbinds its cnx callback); the picoquic_free below closes/deletes the
     * cnx objects, so no ordered close is needed here. The legacy client
     * single conn (t->conn/t->session) is a mirror of conns[0] in server mode,
     * so only destroy it directly in client mode to avoid a double free. */
    if (t->perspective == MOQ_PERSPECTIVE_SERVER) {
        for (size_t i = 0; i < t->conn_count; i++)
            server_conn_free(t, t->conns[i], false, 0);
        t->conn_count = 0;
    } else {
        if (t->conn) moq_pq_conn_destroy(t->conn);
        if (t->session) moq_session_destroy(t->session);
    }
    if (t->conns)
        t->alloc.free(t->conns, t->conn_cap * sizeof(*t->conns), t->alloc.ctx);
    if (t->quic)
        picoquic_free(t->quic);
    free_alpn_list(t);
    free_target(t);

    pq_net_cleanup();
    pthread_cond_destroy(&t->cond);
    pthread_mutex_destroy(&t->mutex);
    moq_alloc_t alloc = t->alloc;
    alloc.free(t, sizeof(*t), alloc.ctx);
}

/* ------------------------------------------------------------------ */
/* Accessors                                                           */
/* ------------------------------------------------------------------ */

moq_session_t *moq_pq_threaded_session(moq_pq_threaded_t *t)
{
    if (!t || t->group_ctx) return NULL;   /* a group has no single session */
    pthread_mutex_lock(&t->mutex);
    moq_session_t *s = t->session;
    pthread_mutex_unlock(&t->mutex);
    return s;
}

moq_version_t moq_pq_threaded_negotiated_version(const moq_pq_threaded_t *t)
{
    if (!t || t->group_ctx) return (moq_version_t)0;
    moq_pq_threaded_t *mt = (moq_pq_threaded_t *)t;
    pthread_mutex_lock(&mt->mutex);
    moq_version_t v = t->negotiated;
    pthread_mutex_unlock(&mt->mutex);
    return v;
}

moq_pq_conn_t *moq_pq_threaded_conn(moq_pq_threaded_t *t)
{
    if (!t || t->group_ctx) return NULL;
    pthread_mutex_lock(&t->mutex);
    moq_pq_conn_t *c = t->conn;
    pthread_mutex_unlock(&t->mutex);
    return c;
}

/* -- Per-connection API (server) --------------------------------------- *
 * next_conn / conn_session / conn_close are network-thread-only (inside
 * on_lane_pump), where conns[] is stable (only this thread appends/prunes, and
 * prune runs after on_lane_pump returns) -- so they need no lock. Off-thread (or
 * post-teardown) callers are rejected via pq_on_network_thread() to avoid
 * racing prune/realloc/free. conn_count is a cross-thread read, taken under
 * the mutex. */

/* True only for the picoquic loop thread. The id is published once the loop
 * starts; the loop thread observes its own write, so it always matches. Any
 * other thread sees the id unset or mismatched -- both reject -- so no false
 * accept is possible and, unlike drain_state's locked check, no lock is
 * needed here (a racy read can only produce a spurious reject, never a
 * false accept). */
static bool pq_on_network_thread(const moq_pq_threaded_t *t)
{
    return t->network_thread_id_set &&
           pthread_equal(pthread_self(), t->network_thread_id);
}

/* The per-connection API is valid ONLY inside on_lane_pump, not merely on
 * the network thread: on_activity (and the adapter's own service passes)
 * also run on this thread, but outside the pump window. in_lane_pump is
 * written/read only on the network thread, so the plain-bool read is safe
 * after the network-thread check. This is the pico analogue of the MsQuic
 * and mvfst pump markers. */
static bool pq_in_pump_window(const moq_pq_threaded_t *t)
{
    return pq_on_network_thread(t) && t->in_lane_pump;
}

/* -- Lanes ---------------------------------------------------------- */

uint32_t moq_pq_threaded_lane_count(const moq_pq_threaded_t *t)
{
    if (!t) return 0u;
    return t->group_ctx ? pq_lane_group_count(t->group_ctx) : 1u;
}

moq_pq_threaded_lane_t *moq_pq_threaded_lane(moq_pq_threaded_t *t,
                                             uint32_t index)
{
    if (!t) return NULL;
    if (t->group_ctx) {
        moq_pq_threaded_t *lane = pq_lane_group_lane(t->group_ctx, index);
        return lane ? &lane->lane : NULL;
    }
    if (index != 0) return NULL;
    return &t->lane;
}

uint32_t moq_pq_threaded_lane_index(const moq_pq_threaded_lane_t *lane)
{
    return lane ? lane->index : 0u;
}

moq_pq_threaded_lane_t *moq_pq_threaded_conn_lane(moq_pq_threaded_conn_t *conn)
{
    if (!conn || !conn->parent) return NULL;
    return &conn->parent->lane;
}

moq_pq_threaded_conn_t *moq_pq_threaded_lane_next_conn(
    moq_pq_threaded_lane_t *lane, moq_pq_threaded_conn_t *prev)
{
    if (!lane || !lane->owner) return NULL;
    moq_pq_threaded_t *t = lane->owner;
    if (&t->lane != lane || !pq_in_pump_window(t) || t->conn_count == 0)
        return NULL;
    if (!prev) return t->conns[0];
    for (size_t i = 0; i + 1 < t->conn_count; i++)
        if (t->conns[i] == prev) return t->conns[i + 1];
    return NULL;   /* prev was the last live conn, or is stale */
}

moq_session_t *moq_pq_threaded_conn_session(moq_pq_threaded_conn_t *conn)
{
    if (!conn || !pq_in_pump_window(conn->parent)) return NULL;
    return conn->session;
}

moq_result_t moq_pq_threaded_conn_close(moq_pq_threaded_conn_t *conn,
                                        uint64_t error_code)
{
    if (!conn || !pq_in_pump_window(conn->parent)) return MOQ_ERR_INVAL;
    /* Deferred: the record is pruned (with an ordered CONNECTION_CLOSE) after
     * the current on_lane_pump returns, so lane iteration stays valid. */
    conn->close_requested = true;
    conn->close_error_code = error_code;
    return MOQ_OK;
}

void moq_picoquic_threaded_conn_set_user(moq_pq_threaded_conn_t *conn,
                                         void *user)
{
    if (conn && pq_in_pump_window(conn->parent)) conn->user = user;
}

void *moq_picoquic_threaded_conn_user(const moq_pq_threaded_conn_t *conn)
{
    return conn && pq_in_pump_window(conn->parent) ? conn->user : NULL;
}

moq_result_t moq_picoquic_threaded_conn_ack_terminal(moq_pq_threaded_conn_t *conn)
{
    if (!conn) return MOQ_ERR_INVAL;
    moq_pq_threaded_t *t = conn->parent;
    if (!t || !t->retain_terminal || !pq_in_pump_window(t))
        return MOQ_ERR_WRONG_STATE;
    if (conn->acked) return MOQ_OK;
    /* Terminal, and its SESSION_CLOSED already transferred by a poll. A
     * connection closed by the application is told it is closed only when
     * its transport is retired after this pump, so it is acknowledgeable on a
     * later one. */
    if (!server_conn_dead(conn) || !moq_pq_conn_terminal_observed(conn->conn))
        return MOQ_ERR_WRONG_STATE;
    conn->acked = true;
    return MOQ_OK;
}

size_t moq_pq_threaded_conn_count(const moq_pq_threaded_t *t)
{
    if (!t) return 0;
    if (t->group_ctx) return pq_lane_group_conn_count(t->group_ctx);
    moq_pq_threaded_t *mt = (moq_pq_threaded_t *)t;
    pthread_mutex_lock(&mt->mutex);
    size_t n = mt->conn_count;
    pthread_mutex_unlock(&mt->mutex);
    return n;
}

/* Graceful-drain probe for moq_endpoint_drain()'s backend vtable. 1 = local
 * stream flush done (no queued/ready stream data or unsent FIN; NOT a packet-ACK
 * check), 0 = still draining, -2 = called on the network thread. Computed on the
 * network thread (loop) and read here under the mutex. */
int moq_pq_threaded_drain_state(moq_pq_threaded_t *t)
{
    if (!t) return 0;
    if (t->group_ctx) return pq_lane_group_drain_state(t->group_ctx);
    pthread_mutex_lock(&t->mutex);
    if (t->network_thread_id_set &&
        pthread_equal(pthread_self(), t->network_thread_id)) {
        pthread_mutex_unlock(&t->mutex);
        return -2;
    }
    int drained = t->tx_drained ? 1 : 0;
    pthread_mutex_unlock(&t->mutex);
    return drained;
}

bool moq_pq_threaded_is_fatal(const moq_pq_threaded_t *t)
{
    if (!t) return false;
    if (t->group_ctx) return pq_lane_group_is_fatal(t->group_ctx);
    moq_pq_threaded_t *mt = (moq_pq_threaded_t *)t;
    pthread_mutex_lock(&mt->mutex);
    bool f = mt->fatal;
    pthread_mutex_unlock(&mt->mutex);
    return f;
}

uint64_t moq_pq_threaded_fatal_code(const moq_pq_threaded_t *t)
{
    if (!t) return 0;
    if (t->group_ctx) return pq_lane_group_fatal_code(t->group_ctx);
    moq_pq_threaded_t *mt = (moq_pq_threaded_t *)t;
    pthread_mutex_lock(&mt->mutex);
    uint64_t c = mt->fatal_code;
    pthread_mutex_unlock(&mt->mutex);
    return c;
}

uint64_t moq_pq_threaded_terminal_error(const moq_pq_threaded_t *t)
{
    if (!t) return 0;
    moq_pq_threaded_t *mt = (moq_pq_threaded_t *)t;
    pthread_mutex_lock(&mt->mutex);
    uint64_t e = mt->terminal_error;
    pthread_mutex_unlock(&mt->mutex);
    return e;
}

/* ------------------------------------------------------------------ */
/* wake                                                                */
/* ------------------------------------------------------------------ */

moq_result_t moq_pq_threaded_lane_wake(moq_pq_threaded_lane_t *lane)
{
    if (!lane || !lane->owner) return MOQ_ERR_INVAL;
    return moq_pq_threaded_wake(lane->owner);
}

moq_result_t moq_pq_threaded_wake(moq_pq_threaded_t *t)
{
    if (!t) return MOQ_ERR_INVAL;
    if (t->group_ctx) return pq_lane_group_wake_all(t->group_ctx);

    pthread_mutex_lock(&t->mutex);
    /* Whatever the caller queued before this wake is unobserved until a pass
     * that begins after it: the cached drain state no longer stands. */
    t->drain_gen++;
    t->tx_drained = false;
    if (t->stopped || t->fatal || t->pump_exit ||
        (!t->thread_ctx && !t->own_loop)) {
        pthread_mutex_unlock(&t->mutex);
        return MOQ_ERR_CLOSED;
    }
#ifdef _WIN32
    /* No Windows constructor can produce a group-owned loop. */
    if (t->own_loop) {
        pthread_mutex_unlock(&t->mutex);
        return MOQ_ERR_UNSUPPORTED;
    }
#endif
    if (t->wake_pending) {
        pthread_mutex_unlock(&t->mutex);
        return MOQ_OK;
    }
    if (pq_wake_sched_on_wake(&t->sched) == PQ_WAKE_RERUN) {
        /* The network thread is not blocked: the next time check runs a pass
         * for this wake, without a pipe write (see pq_wake_sched.h). */
        pthread_mutex_unlock(&t->mutex);
        return MOQ_OK;
    }
    t->wake_pending = true;
    t->wake_in_flight++;
    picoquic_network_thread_ctx_t *ctx = t->thread_ctx;
#ifndef _WIN32
    int wake_fd = t->wake_fd;
#endif
    pthread_mutex_unlock(&t->mutex);

    int rc;
#ifndef _WIN32
    if (t->own_loop) {
        /* The group's loop drains its pipe every turn; a full pipe already
         * holds a wake, so EAGAIN is a delivered wake. */
        uint8_t one = 1;
        ssize_t n = write(wake_fd, &one, 1);
        rc = (n == 1 || (n < 0 && (errno == EAGAIN || errno == EWOULDBLOCK)))
                 ? 0 : -1;
    } else
#endif
    {
        rc = picoquic_wake_up_network_thread(ctx);
    }

    pthread_mutex_lock(&t->mutex);
    t->wake_in_flight--;
    if (t->wake_in_flight == 0)
        pthread_cond_broadcast(&t->cond);
    if (rc != 0) {
        t->wake_pending = false;
        pthread_mutex_unlock(&t->mutex);
        return MOQ_ERR_INTERNAL;
    }
    pthread_mutex_unlock(&t->mutex);
    return MOQ_OK;
}

/* ------------------------------------------------------------------ */
/* wait                                                                */
/* ------------------------------------------------------------------ */

moq_result_t moq_pq_threaded_wait(moq_pq_threaded_t *t,
                                    uint64_t timeout_us)
{
    if (!t) return MOQ_ERR_INVAL;

    pthread_mutex_lock(&t->mutex);

    if (t->stopped || t->fatal || t->pump_exit) {
        pthread_mutex_unlock(&t->mutex);
        return MOQ_ERR_CLOSED;
    }
    if (t->activity_pending) {
        t->activity_pending = false;
        pthread_mutex_unlock(&t->mutex);
        return MOQ_OK;
    }

    if (timeout_us == 0) {
        pthread_mutex_unlock(&t->mutex);
        return MOQ_DONE;
    }
    const uint64_t gen = t->activity_gen;

    struct timespec deadline = {0};
    bool has_deadline = (timeout_us != UINT64_MAX);
    if (has_deadline) {
        if (clock_gettime(CLOCK_REALTIME, &deadline) != 0) {
            pthread_mutex_unlock(&t->mutex);
            return MOQ_ERR_INTERNAL;
        }
        deadline.tv_sec  += (time_t)(timeout_us / 1000000ULL);
        deadline.tv_nsec += (long)((timeout_us % 1000000ULL) * 1000ULL);
        if (deadline.tv_nsec >= 1000000000L) {
            deadline.tv_sec++;
            deadline.tv_nsec -= 1000000000L;
        }
    }

    bool wait_failed = false;
    while (!t->activity_pending && t->activity_gen == gen && !t->stopped &&
           !t->fatal && !t->pump_exit) {
        int wrc = has_deadline
            ? pthread_cond_timedwait(&t->cond, &t->mutex, &deadline)
            : pthread_cond_wait(&t->cond, &t->mutex);
        if (wrc != 0) {
            wait_failed = !has_deadline || wrc != ETIMEDOUT;
            break;
        }
    }

    moq_result_t result;
    if (t->stopped || t->fatal || t->pump_exit) {
        result = MOQ_ERR_CLOSED;
    } else if (t->activity_pending || t->activity_gen != gen) {
        /* Another waiter may have consumed the flag: the generation still
         * shows the activity this wait was blocked for. */
        t->activity_pending = false;
        result = MOQ_OK;
    } else if (wait_failed) {
        result = MOQ_ERR_INTERNAL;
    } else {
        result = MOQ_DONE;
    }
    pthread_mutex_unlock(&t->mutex);
    return result;
}
