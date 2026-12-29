/*
 * moq_pico_wt_managed — managed picoquic WebTransport facade.
 *
 * Owns the QUIC context, one picoquic network thread, the WT CONNECT
 * lifecycle, and the MoQ session + adapter. Threading and wake/wait
 * machinery mirror moq_pq_threaded; the transport setup and servicing
 * use picoquic h3zero/picowt + moq_pico_wt_service. Supports CLIENT and
 * SERVER perspectives.
 */

#include <moq/pico_wt_managed.h>
#include <moq/picoquic_verify.h>

#include "../common/moq_alpn.h"
#include "../common/moq_setup_tokens.h"
#include "../common/moq_adapter_binding.h"
#include "../common/moq_posix_compat.h"   /* pthread + clock_gettime (Windows shim) */
#include "../common/moq_pq_stream_backlog.h"
#include "pico_wt_adapter.h"

#include <picoquic.h>
#include <picoquic_packet_loop.h>
#include <picoquic_utils.h>
#include <pico_webtransport.h>
#include <h3zero_common.h>

#include <errno.h>
#ifdef _WIN32
#include <ws2tcpip.h>   /* getaddrinfo, inet_pton */
#else
#include <arpa/inet.h>
#include <netdb.h>
#include <unistd.h>
#endif
#include <stddef.h>
#include <stdio.h>
#include <string.h>
#include <time.h>

#define PICO_WT_MANAGED_ALPN "h3"

/* Winsock is reference counted per process. Each successful create pairs one
 * WSAStartup with one WSACleanup (destroy or the create failure path), so the
 * facade works in hosts that never initialized Winsock themselves. */
#ifdef _WIN32
static int wt_net_startup(void)
{
    WSADATA wsa;
    return WSAStartup(MAKEWORD(2, 2), &wsa) == 0 ? 0 : -1;
}
static void wt_net_cleanup(void) { WSACleanup(); }
#else
static int wt_net_startup(void) { return 0; }
static void wt_net_cleanup(void) {}
#endif

/* Advertised inbound flow-control credit, per unidirectional stream and
 * connection-wide. picoquic's defaults (initial_max_stream_data_uni 64 KiB,
 * initial_max_data 1 MiB) cap how much of an inbound MoQ object is admitted
 * before the stream blocks on flow control. Sized to the session's receive
 * budget so a large object is admitted in full. */
#define PICO_WT_MANAGED_RECV_FLOW_CONTROL (16u * 1024u * 1024u)
#ifndef PICO_WT_MANAGED_LOCAL_CLOSE_FLUSH_US
#define PICO_WT_MANAGED_LOCAL_CLOSE_FLUSH_US 250000ull
#endif

/* Advertise the inbound uni-stream + connection receive credit on the default
 * transport parameters, so every cnx created from this quic context (client
 * cnx and inbound server cnxs) inherits it. picowt's per-cnx parameter setup
 * only min-raises (>= 16 KiB), so it preserves these. A configure_quic hook
 * still runs after and may override. */
static void managed_raise_recv_windows(picoquic_quic_t *quic)
{
    picoquic_set_default_tp_value(quic,
        picoquic_tp_initial_max_stream_data_uni,
        PICO_WT_MANAGED_RECV_FLOW_CONTROL);
    picoquic_set_default_tp_value(quic,
        picoquic_tp_initial_max_data, PICO_WT_MANAGED_RECV_FLOW_CONTROL);
}

#if defined(MOQ_PICO_WT_TESTING)
#include "tests/pico_wt_test_seam.h"
/* TEST-ONLY per-facade instrumentation. Written only on the network thread
 * (the WT callback), read only after that thread has been joined by
 * moq_pico_wt_managed_stop(), which supplies the happens-before edge. */
typedef struct { int event; const void *ctx; } moq_pwt_test_ev_t;

void (*moq_pico_wt_managed_test_keep_alive)(picoquic_cnx_t *, uint64_t);
unsigned moq_pico_wt_managed_test_keep_alive_calls;
picoquic_cnx_t *moq_pico_wt_managed_test_keep_alive_last_cnx;
uint64_t moq_pico_wt_managed_test_keep_alive_last_interval_us;
void (*moq_pico_wt_managed_test_abort_stream)(picoquic_cnx_t *, uint64_t,
                                              uint64_t);
#endif

/* Pre-accept stream buffer (client). A server may open its streams and write
 * on them in the same flight as its CONNECT response -- a draft-18 server sends
 * its SETUP on its control stream right away -- and QUIC does not order
 * streams, so that data can be delivered before the client has learned that
 * the session exists. WebTransport (draft-ietf-webtrans-http3 §4.6) says to
 * buffer such streams until the session is established, within limits: a
 * stream over the limit is refused with WT_BUFFERED_STREAM_REJECTED, and a
 * datagram is dropped.
 *
 * Each delivery is kept as one entry -- bytes, a FIN, or the peer's
 * STOP_SENDING -- in arrival order, and replayed into the adapter once the
 * session exists. The limits bound the streams, the entries, and the storage
 * those entries take (each entry is charged its payload plus its node). */
#define MOQ_PWM_EARLY_MAX_STREAMS 8u
#define MOQ_PWM_EARLY_MAX_ENTRIES 64u
#define MOQ_PWM_EARLY_MAX_BYTES   (16u * 1024u)

typedef enum {
    PWM_EARLY_DATA = 0,
    PWM_EARLY_FIN,
    PWM_EARLY_STOP
} pwm_early_kind_t;

typedef struct pwm_early_chunk {
    struct pwm_early_chunk *next;
    uint64_t sid;
    size_t   len;
    uint8_t  kind;          /* pwm_early_kind_t */
    /* `len` payload bytes follow */
} pwm_early_chunk_t;

struct moq_pico_wt_managed {
    moq_alloc_t        alloc;

    /* Copied config. */
    moq_perspective_t  perspective;
    char              *host;
    char              *sni;            /* TLS server name only */
    const char        *authority;      /* client CONNECT :authority, in
                                          target_bytes */
    char              *path;
    char              *wt_protocols;   /* offer (client) / supported (server);
                                        * NULL = legacy no-negotiation */
    moq_version_t      negotiated;     /* 0 until known (under mutex) */
    int                port;
    bool               send_request_capacity;
    uint64_t           initial_request_capacity;
    uint64_t           goaway_timeout_us;
    uint64_t           done_wait_timeout_us;   /* 0 = library default */
    bool               done_wait_exact;        /* with a non-zero wait: no floor */
    uint32_t           keep_alive_interval_ms;
    bool               insecure_skip_verify;
    int              (*configure_quic)(picoquic_quic_t *, void *);
    void              *configure_quic_ctx;
    int              (*on_pump)(moq_pico_wt_managed_t *, uint64_t, void *);
    void              *on_pump_ctx;
    void             (*on_activity)(moq_pico_wt_managed_t *, void *);
    void              *on_activity_ctx;
    uint64_t         (*app_deadline_us)(void *);   /* optional service deadline */
    void              *app_deadline_ctx;
    moq_setup_tokens_t setup_tokens;    /* presented in each SETUP */

    /* Client: peer WebTransport stream data that arrived before the CONNECT
     * response (network thread only). See the pre-accept buffer below. */
    struct pwm_early_chunk *early_head;
    struct pwm_early_chunk *early_tail;
    size_t             early_bytes;      /* charged storage */
    size_t             early_entries;
    size_t             early_nstreams;
    struct {
        uint64_t             sid;
        h3zero_stream_ctx_t *sc;         /* NULL once h3zero freed it */
        bool                 retired;    /* complete, and freed by h3zero */
    }                  early_streams[MOQ_PWM_EARLY_MAX_STREAMS];
    bool               early_ended;      /* CONNECT answered: buffer closed */

    /* The client's connection target (copied bytes); a server binds each
     * session with the identity its CONNECT named instead. */
    moq_connection_target_t target;
    uint8_t           *target_bytes;
    size_t             target_bytes_len;

    /* Owned transport. */
    picoquic_quic_t   *quic;
    picoquic_cnx_t    *cnx;             /* client connection */
    h3zero_callback_ctx_t *h3_ctx;      /* client */
    h3zero_stream_ctx_t   *ctrl_ctx;    /* client */
    picoquic_packet_loop_param_t loop_param;

    /* Server WT path handler (create-time, persistent for the QUIC
     * context's lifetime). */
    picohttp_server_path_item_t  path_table[1];
    picohttp_server_parameters_t server_param;

    /* Mutex-protected state. */
    pthread_mutex_t    mutex;
    pthread_cond_t     cond;
    picoquic_network_thread_ctx_t *thread_ctx;
    moq_session_t     *session;
    moq_pico_wt_conn_t *conn;
    picoquic_cnx_t    *active_cnx;
    bool               reset_stream_at_synthesized; /* client faked the peer TP
                                                      * (propagated to the conn's
                                                      * endpoint ctx) */
    bool               fatal;
    uint64_t           fatal_code;
    uint64_t           terminal_error;  /* picoquic local error captured at a
                                         * client handshake/transport failure;
                                         * 0 otherwise. Classified by the service
                                         * endpoint (TLS vs transport). */
    bool               closed;
    uint64_t           close_code;
    bool               close_flush_started;       /* network thread only */
    uint64_t           close_flush_deadline_us;    /* network thread only */
    bool               stopped;
    bool               loop_came_up;   /* loop reached ready (latched) */
    bool               startup_retiring; /* mutex: rejected until joined */
    bool               pump_exit;
    bool               loop_running;   /* packet loop is active; stop waits
                                         * for the callback to clear it */
    bool               local_close_started;    /* network thread only */
    bool               quic_lost_reported;     /* network thread only */
    uint64_t           local_close_deadline_us; /* network thread only */
    bool               tx_drained;      /* network thread: the stream output
                                         * is flushed and acknowledged, as of a
                                         * pass no wake overtook. Read by
                                         * drain_state(). */
    uint64_t           drain_gen;       /* advanced by every wake (mutex): a
                                         * pass publishes tx_drained only if
                                         * none arrived since it began */
    bool               activity_pending;
    /* Advanced with every activity mark (mutex): a wait that is blocked
     * returns once it moves, so one mark releases every waiter, while
     * activity_pending keeps a mark that no wait was blocked for. */
    uint64_t           activity_gen;
    bool               stop_done;       /* stop()'s teardown finished (mutex) */
    bool               wake_pending;
    int                wake_in_flight;
    pthread_t          network_thread_id;
    bool               network_thread_id_set;

#if defined(MOQ_PICO_WT_TESTING)
    /* TEST-ONLY: server control-stream identity + callback event inventory */
    picoquic_cnx_t   *test_ctrl_cnx;
    uint64_t          test_ctrl_sid;
    int               test_ctrl_have;
    moq_pico_wt_conn_t *test_detached_conn;  /* stale, for classification only */
    moq_pwt_test_ev_t test_ev[MOQ_PWT_EV_MAX];
    size_t            test_ev_n;
    size_t            test_ev_overflow;
    unsigned          test_connect_enqueued;     /* deferred CONNECT queued */
    unsigned          test_connect_left_pending; /* still pending after SETTINGS */
    char              test_connect_authority[256]; /* server: last CONNECT */
    char              test_connect_sni[256];       /* server: its TLS SNI */
    char              test_connect_path[256];      /* server: its :path */
    /* Drain-state observation: a network-thread hook run after a pass has
     * published its drain state, and the generation that pass began under. */
    void            (*test_stage)(moq_pico_wt_managed_t *, int, void *);
    void             *test_stage_ctx;
    uint64_t          test_pass_gen;
#endif
};

/* -- cfg helpers ---------------------------------------------------- */

static bool cfg_has_field(const moq_pico_wt_managed_cfg_t *cfg,
                           size_t offset, size_t size)
{
    return cfg->struct_size >= offset && size <= cfg->struct_size - offset;
}
#define CFG_HAS(cfg, field) \
    cfg_has_field(cfg, offsetof(moq_pico_wt_managed_cfg_t, field), \
                  sizeof((cfg)->field))

/* Exact membership of `tok` in a comma-separated protocol list, with
 * optional whitespace around entries -- a substring search (strstr) would
 * admit a selection that merely appears INSIDE an offered token (e.g.
 * "moqt-16" against an offer of "xmoqt-16"), violating the contract that
 * an un-offered selection is a terminal fatal. */
static bool wt_offer_contains(const char *list, const char *tok)
{
    size_t tok_len = strlen(tok);
    const char *p = list;
    while (*p) {
        while (*p == ' ' || *p == '\t' || *p == ',') p++;
        const char *start = p;
        while (*p && *p != ',') p++;
        const char *end = p;
        while (end > start && (end[-1] == ' ' || end[-1] == '\t')) end--;
        /* Tolerate RFC 8941 quoted-string members: strip one surrounding
         * pair of double-quotes so a quoted offer ("moqt-16") matches a
         * de-quoted token (moqt-16). The endpoint emits the offer quoted;
         * tests and legacy callers may pass bare tokens -- both work. */
        if (end - start >= 2 && start[0] == '"' && end[-1] == '"') {
            start++;
            end--;
        }
        if (tok_len > 0 && (size_t)(end - start) == tok_len &&
            memcmp(start, tok, tok_len) == 0)
            return true;
    }
    return false;
}

/* True when an offer names at least one member. A WT-Available-Protocols
 * field with no member is an empty List, which is the same as no field (RFC
 * 8941 Section 3.1: an empty List is not serialized at all). */
static bool wt_offer_has_member(const char *list)
{
    for (const char *p = list; *p; p++)
        if (*p != ' ' && *p != '\t' && *p != ',')
            return true;
    return false;
}

static char *dup_str(const moq_alloc_t *a, const char *s)
{
    if (!s) return NULL;
    size_t n = strlen(s) + 1;
    char *p = (char *)a->alloc(n, a->ctx);
    if (p) memcpy(p, s, n);
    return p;
}

static void allow_peer_missing_reset_stream_at(moq_pico_wt_managed_t *m,
                                               picoquic_cnx_t *cnx)
{
    if (!m || !cnx)
        return;

    picoquic_tp_t const *remote_const =
        picoquic_get_transport_parameters(cnx, 0);
    if (!remote_const || remote_const->is_reset_stream_at_enabled ||
        remote_const->max_datagram_frame_size == 0)
        return;

    /* Default WT interop compatibility: some deployed WT relays (e.g. moqx)
     * advertise every required H3/WT setting EXCEPT reset_stream_at. picowt
     * gates sending the WebTransport CONNECT on the parsed peer transport
     * parameters, so without this the CONNECT is never sent, the WT session
     * never establishes, and the relay idle-closes the connection (NO_ERROR)
     * before any MoQ control flows. We mark the peer as accepted here, before
     * h3zero processes SETTINGS and drains the pending CONNECT.
     *
     * Self-gating + safe: it is a no-op for a peer that already advertises
     * reset_stream_at, and applies only to the CLIENT path (the server path
     * does not install this callback). Kept in libmoq's adapter rather than
     * patching picoquic.
     *
     * Synthesizing the peer TP unblocks CONNECT (picowt gates it on the parsed
     * peer TP) but does NOT enable reliable-reset: picoquic already latched
     * cnx->is_reset_stream_at_enabled = (local && remote) while parsing the
     * peer's parameters, so mutating remote_parameters here cannot flip it. A
     * later stream abort that requests a reliable_size preamble
     * (picowt_reset_stream) would then be rejected LOCALLY by
     * picoquic_reset_stream_at (PICOQUIC_ERROR_ILLEGAL_TRANSPORT_EXTENSION) and
     * become a fatal bridge error that closes the connection -- exactly what
     * draft-18 announce withdrawal hit. We record that the capability was faked
     * so the endpoint downgrades those aborts to a plain RESET_STREAM (see
     * ep_reset). */
    ((picoquic_tp_t *)remote_const)->is_reset_stream_at_enabled = 1;
    m->reset_stream_at_synthesized = true;
    if (m->conn)
        m->conn->endpoint_ctx.reset_stream_at_synthesized = true;
}

static int managed_client_wt_cb(picoquic_cnx_t *cnx, uint8_t *bytes,
    size_t length, picohttp_call_back_event_t event,
    h3zero_stream_ctx_t *stream_ctx, void *app_ctx);

static int managed_client_h3_callback(picoquic_cnx_t *cnx,
    uint64_t stream_id, uint8_t *bytes, size_t length,
    picoquic_call_back_event_t fin_or_event, void *callback_ctx,
    void *v_stream_ctx)
{
    moq_pico_wt_managed_t *m = (moq_pico_wt_managed_t *)callback_ctx;
    if (!m || !m->h3_ctx)
        return -1;
    allow_peer_missing_reset_stream_at(m, cnx);
    /* The connection ended (the peer's close, or a stateless reset): report
     * it as it happens, before the facade can stop looking. A session that
     * already ended keeps its terminal. */
    if ((fin_or_event == picoquic_callback_close ||
         fin_or_event == picoquic_callback_application_close ||
         fin_or_event == picoquic_callback_stateless_reset) &&
        m->conn != NULL && !m->quic_lost_reported) {
        m->quic_lost_reported = true;
        pico_wt_conn_on_quic_lost(m->conn, cnx,
            picoquic_get_quic_time(picoquic_get_quic_ctx(cnx)));
    }
#if defined(MOQ_PICO_WT_TESTING)
    /* TEST-ONLY: classify what became of a CONNECT deferred until the
     * server's SETTINGS, across the h3zero call that receives them. h3zero
     * either queues it on the CONNECT stream (no longer pending; this says
     * nothing about the wire), refuses it for the peer's settings (no longer
     * pending, and the facade latches fatal), or fails to submit it: it is
     * then left pending and h3zero closes the connection. Left pending covers
     * both a CONNECT that could not be prepared and one that could not be
     * queued. A connection close may delete the h3zero context, so those
     * events are not read. */
    bool connect_pending = fin_or_event != picoquic_callback_close &&
        fin_or_event != picoquic_callback_application_close &&
        fin_or_event != picoquic_callback_stateless_reset &&
        m->ctrl_ctx != NULL && !m->h3_ctx->settings.settings_received &&
        m->h3_ctx->pending_wt_connect == m->ctrl_ctx;
#endif
    int rc = h3zero_callback(cnx, stream_id, bytes, length, fin_or_event,
                             m->h3_ctx, v_stream_ctx);
#if defined(MOQ_PICO_WT_TESTING)
    if (connect_pending && m->h3_ctx->settings.settings_received) {
        if (m->h3_ctx->pending_wt_connect == NULL) {
            if (rc == 0 && !m->fatal)
                m->test_connect_enqueued++;
        } else if (m->h3_ctx->pending_wt_connect == m->ctrl_ctx) {
            m->test_connect_left_pending++;
        }
    }
#endif
    /* h3zero binds a complete WT header to its session prefix, but emits no
     * path callback without payload or FIN. Admit that stream now so CONNECT
     * acceptance can rebind it too. Re-find it: parsing may create or delete
     * the context supplied by picoquic. Partial headers and refused streams
     * have no facade binding; repeated DATA does not add another slot. */
    if (rc == 0 && fin_or_event == picoquic_callback_stream_data &&
        m->conn == NULL) {
        h3zero_stream_ctx_t *sc = h3zero_find_stream(m->h3_ctx, stream_id);
        if (sc != NULL && sc != m->ctrl_ctx &&
            sc->path_callback == managed_client_wt_cb &&
            sc->path_callback_ctx == m)
            rc = managed_client_wt_cb(cnx, NULL, 0,
                picohttp_callback_post_data, sc, m);
    }
    return rc;
}

static void mark_activity(moq_pico_wt_managed_t *m)
{
    pthread_mutex_lock(&m->mutex);
    m->activity_pending = true;
    m->activity_gen++;
    pthread_cond_broadcast(&m->cond);
    pthread_mutex_unlock(&m->mutex);
    if (m->on_activity)
        m->on_activity(m, m->on_activity_ctx);
}

static void managed_arm_keep_alive(moq_pico_wt_managed_t *m,
                                   picoquic_cnx_t *cnx)
{
    if (!m || !cnx || m->keep_alive_interval_ms == 0)
        return;
    uint64_t interval_us = (uint64_t)m->keep_alive_interval_ms * 1000u;
#if defined(MOQ_PICO_WT_TESTING)
    if (moq_pico_wt_managed_test_keep_alive)
        moq_pico_wt_managed_test_keep_alive(cnx, interval_us);
    else
        picoquic_enable_keep_alive(cnx, interval_us);
    moq_pico_wt_managed_test_keep_alive_calls++;
    moq_pico_wt_managed_test_keep_alive_last_cnx = cnx;
    moq_pico_wt_managed_test_keep_alive_last_interval_us = interval_us;
#else
    picoquic_enable_keep_alive(cnx, interval_us);
#endif
}

static void build_session_cfg(moq_pico_wt_managed_t *m,
                               moq_session_cfg_t *scfg,
                               moq_perspective_t persp)
{
    moq_session_cfg_init_sized(scfg, sizeof(*scfg), &m->alloc, persp);
    scfg->send_request_capacity = m->send_request_capacity;
    scfg->initial_request_capacity =
        m->initial_request_capacity ? m->initial_request_capacity : 64;
    scfg->goaway_timeout_us = m->goaway_timeout_us;
    if (m->done_wait_timeout_us) {
        scfg->done_wait_timeout_us = m->done_wait_timeout_us;
        scfg->done_wait_exact = m->done_wait_exact;
    }
    scfg->setup_auth_tokens = m->setup_tokens.tokens;
    scfg->setup_auth_token_count = m->setup_tokens.count;
}

/* Server ALPN selector: pick "h3" (returns its index, or count if the
 * peer did not offer it). Local — avoids depending on picoquic's demo
 * server helper. */
static size_t managed_alpn_select(picoquic_quic_t *quic,
    picoquic_iovec_t *list, size_t count)
{
    (void)quic;
    for (size_t i = 0; i < count; i++)
        if (list[i].len == 2 && memcmp(list[i].base, "h3", 2) == 0)
            return i;
    return count;
}

/* draft-ietf-webtrans-http3-15 3.3 registry: WebTransport session aborted
 * because application protocol negotiation failed. Private to this adapter --
 * it is a WebTransport wire code, never a MoQ close/fatal code. */
#define MOQ_WT_ALPN_ERROR 0x0817b3ddu

/* -- Pre-accept stream buffer (network thread) ---------------------- */

static size_t pwm_early_charge(size_t len)
{
    return sizeof(pwm_early_chunk_t) + len;
}

static size_t pwm_early_slot(const moq_pico_wt_managed_t *m, uint64_t sid)
{
    for (size_t i = 0; i < m->early_nstreams; i++)
        if (m->early_streams[i].sid == sid) return i;
    return SIZE_MAX;
}

static void pwm_early_free_chunk(moq_pico_wt_managed_t *m, pwm_early_chunk_t *ch)
{
    m->early_bytes -= pwm_early_charge(ch->len);
    m->early_entries--;
    m->alloc.free(ch, pwm_early_charge(ch->len), m->alloc.ctx);
}

/* Drop every buffered entry of `sid`. */
static void pwm_early_drop_stream(moq_pico_wt_managed_t *m, uint64_t sid)
{
    pwm_early_chunk_t **pp = &m->early_head;
    m->early_tail = NULL;
    while (*pp) {
        pwm_early_chunk_t *ch = *pp;
        if (ch->sid == sid) {
            *pp = ch->next;
            pwm_early_free_chunk(m, ch);
        } else {
            m->early_tail = ch;
            pp = &ch->next;
        }
    }
}

/* Forget a buffered stream: its entries and its slot. */
/* True when the buffered entries of `sid` end the stream (its FIN). */
static bool pwm_early_has_fin(const moq_pico_wt_managed_t *m, uint64_t sid)
{
    for (const pwm_early_chunk_t *ch = m->early_head; ch; ch = ch->next)
        if (ch->sid == sid && ch->kind == PWM_EARLY_FIN)
            return true;
    return false;
}

static void pwm_early_release(moq_pico_wt_managed_t *m, size_t slot)
{
    pwm_early_drop_stream(m, m->early_streams[slot].sid);
    m->early_streams[slot] = m->early_streams[--m->early_nstreams];
}

/* Detach a stream from this facade: h3zero delivers nothing more for a stream
 * with no callback, so a stream refused or abandoned here costs no state. */
static void pwm_unbind(h3zero_stream_ctx_t *sc)
{
    if (sc) {
        sc->path_callback = NULL;
        sc->path_callback_ctx = NULL;
    }
}

/* Close a peer stream we will never read: STOP_SENDING for its receive half
 * and, on a bidirectional stream, RESET_STREAM for the send half we never
 * used. */
static void pwm_abort_stream(picoquic_cnx_t *cnx, uint64_t sid, uint64_t code)
{
#if defined(MOQ_PICO_WT_TESTING)
    if (moq_pico_wt_managed_test_abort_stream) {
        moq_pico_wt_managed_test_abort_stream(cnx, sid, code);
        return;
    }
#endif
    (void)picoquic_stop_sending(cnx, sid, code);
    if (PICOQUIC_IS_BIDIR_STREAM_ID(sid))
        (void)picoquic_reset_stream(cnx, sid, code);
}

/* Refuse a stream: close it with `code`, drop what it buffered, and detach it.
 * `slot` is SIZE_MAX for a stream that never got one. */
static void pwm_early_refuse(moq_pico_wt_managed_t *m, picoquic_cnx_t *cnx,
                             h3zero_stream_ctx_t *sc, size_t slot,
                             uint64_t code)
{
    pwm_abort_stream(cnx, sc->stream_id, code);
    if (slot != SIZE_MAX) pwm_early_release(m, slot);
    pwm_unbind(sc);
}

/* Buffer one delivery made before the CONNECT response. A stream beyond the
 * stream limit, or one whose entry would pass the entry or storage limit, is
 * refused with WT_BUFFERED_STREAM_REJECTED; other streams keep theirs. An
 * empty delivery that is neither a FIN nor a STOP carries nothing and keeps no
 * entry, but it still registers its stream. The receive wrapper uses this to
 * admit a parsed header with no payload or FIN, so replay can rebind it to
 * the session before later bytes arrive. Returns 0: a refused stream never
 * closes the connection. */
static int pwm_early_buffer(moq_pico_wt_managed_t *m, picoquic_cnx_t *cnx,
                            h3zero_stream_ctx_t *sc, const uint8_t *bytes,
                            size_t len, pwm_early_kind_t kind)
{
    size_t slot = pwm_early_slot(m, sc->stream_id);
    if (slot == SIZE_MAX) {
        if (m->early_nstreams == MOQ_PWM_EARLY_MAX_STREAMS) {
            pwm_early_refuse(m, cnx, sc, SIZE_MAX,
                             H3ZERO_WEBTRANSPORT_BUFFERED_STREAM_REJECTED);
            return 0;
        }
        slot = m->early_nstreams++;
        m->early_streams[slot].sid = sc->stream_id;
        m->early_streams[slot].sc = sc;
        m->early_streams[slot].retired = false;
    }
    if (kind == PWM_EARLY_DATA && len == 0)
        return 0;
    pwm_early_chunk_t *ch = NULL;
    if (m->early_entries < MOQ_PWM_EARLY_MAX_ENTRIES &&
        len <= MOQ_PWM_EARLY_MAX_BYTES - sizeof(pwm_early_chunk_t) &&
        pwm_early_charge(len) <= MOQ_PWM_EARLY_MAX_BYTES - m->early_bytes)
        ch = (pwm_early_chunk_t *)m->alloc.alloc(pwm_early_charge(len),
                                                 m->alloc.ctx);
    if (ch == NULL) {
        pwm_early_refuse(m, cnx, sc, slot,
                         H3ZERO_WEBTRANSPORT_BUFFERED_STREAM_REJECTED);
        return 0;
    }
    ch->next = NULL;
    ch->sid = sc->stream_id;
    ch->len = len;
    ch->kind = (uint8_t)kind;
    if (len > 0) memcpy(ch + 1, bytes, len);
    if (m->early_tail) m->early_tail->next = ch;
    else               m->early_head = ch;
    m->early_tail = ch;
    m->early_bytes += pwm_early_charge(len);
    m->early_entries++;
    return 0;
}

/* Free every buffered entry and forget the buffered streams. */
static void pwm_early_clear(moq_pico_wt_managed_t *m)
{
    while (m->early_head) {
        pwm_early_chunk_t *ch = m->early_head;
        m->early_head = ch->next;
        pwm_early_free_chunk(m, ch);
    }
    m->early_tail = NULL;
    m->early_nstreams = 0;
}

/* The session will never exist: close every buffered stream with
 * WT_SESSION_GONE (§6), drop what was buffered, and close the buffer, so a
 * later delivery cannot start a new one. */
static void pwm_early_abandon(moq_pico_wt_managed_t *m, picoquic_cnx_t *cnx)
{
    for (size_t i = 0; i < m->early_nstreams; i++) {
        pwm_abort_stream(cnx, m->early_streams[i].sid,
                         H3ZERO_WEBTRANSPORT_SESSION_GONE);
        pwm_unbind(m->early_streams[i].sc);
    }
    pwm_early_clear(m);
    m->early_ended = true;
}

#if defined(MOQ_PICO_WT_TESTING)
int (*moq_pico_wt_managed_test_replay)(picoquic_cnx_t *, uint8_t *, size_t,
                                       int, struct st_h3zero_stream_ctx_t *,
                                       void *);
#endif

/* `complete`: the stream's FIN arrived early, so the transport already
 * delivered all of it and may have retired it. The adapter is told so for
 * the duration of the delivery and must not try to take the stream's window. */
static void pwm_early_deliver(picoquic_cnx_t *cnx, uint8_t *bytes, size_t len,
                              picohttp_call_back_event_t event,
                              h3zero_stream_ctx_t *sc, moq_pico_wt_conn_t *conn,
                              bool complete)
{
#if defined(MOQ_PICO_WT_TESTING)
    if (moq_pico_wt_managed_test_replay) {
        (void)moq_pico_wt_managed_test_replay(cnx, bytes, len, (int)event, sc,
                                              conn);
        return;
    }
#endif
    if (complete) pico_wt_conn_rx_replay_complete_begin(conn, sc->stream_id);
    (void)moq_pico_wt_callback(cnx, bytes, len, event, sc, conn);
    if (complete) pico_wt_conn_rx_replay_complete_end(conn);
}

/* The session exists: hand every buffered stream to the adapter. Each
 * stream's h3zero context still names this facade's callback (h3zero bound it
 * when the stream arrived, and the adapter rebinds only the session prefix and
 * the CONNECT stream), so it is rebound to the adapter first; then the entries
 * are replayed in arrival order, as if just delivered. A complete stream that
 * picoquic already retired has no h3zero context left: its entries are
 * delivered through a stand-in context that carries only its stream id, the
 * one field the adapter reads from it. Any other stream whose h3zero context
 * is gone has nothing to deliver to: its entries are dropped. */
static void pwm_early_replay(moq_pico_wt_managed_t *m, picoquic_cnx_t *cnx,
                             moq_pico_wt_conn_t *conn)
{
    h3zero_stream_ctx_t retired_ctx;
    for (size_t i = 0; i < m->early_nstreams; i++) {
        h3zero_stream_ctx_t *sc = m->early_streams[i].sc;
        if (sc == NULL && !m->early_streams[i].retired) continue;
        if (sc != NULL) {
            sc->path_callback = moq_pico_wt_callback;
            sc->path_callback_ctx = conn;
        }
    }
    while (m->early_head) {
        pwm_early_chunk_t *ch = m->early_head;
        m->early_head = ch->next;
        size_t slot = pwm_early_slot(m, ch->sid);
        h3zero_stream_ctx_t *sc =
            slot == SIZE_MAX ? NULL : m->early_streams[slot].sc;
        if (sc == NULL && slot != SIZE_MAX && m->early_streams[slot].retired) {
            memset(&retired_ctx, 0, sizeof(retired_ctx));
            retired_ctx.stream_id = ch->sid;
            retired_ctx.path_callback = moq_pico_wt_callback;
            retired_ctx.path_callback_ctx = conn;
            sc = &retired_ctx;
        }
        if (sc) {
            picohttp_call_back_event_t ev =
                ch->kind == PWM_EARLY_STOP ? picohttp_callback_stop_sending
              : ch->kind == PWM_EARLY_FIN  ? picohttp_callback_post_fin
                                           : picohttp_callback_post_data;
            pwm_early_deliver(cnx, ch->len ? (uint8_t *)(ch + 1) : NULL,
                              ch->len, ev, sc, conn,
                              ch->kind == PWM_EARLY_FIN ||
                                  pwm_early_has_fin(m, ch->sid));
        }
        pwm_early_free_chunk(m, ch);
    }
    m->early_tail = NULL;
    m->early_nstreams = 0;
    m->early_ended = true;
}

/* The transport facts of an established WebTransport session: the handshake
 * is complete, QUIC DATAGRAM support follows each side's transport
 * parameters, and sending datagrams additionally needs the peer's HTTP/3
 * datagram setting (h3zero advertises the local one whenever the local
 * QUIC parameter is set). */
static uint32_t wt_binding_facts(picoquic_cnx_t *cnx, const h3zero_callback_ctx_t *h3)
{
    picoquic_tp_t const *local = picoquic_get_transport_parameters(cnx, 1);
    picoquic_tp_t const *remote = picoquic_get_transport_parameters(cnx, 0);
    uint32_t supported = MOQ_BINDING_HANDSHAKE_COMPLETE;
    bool local_dg = local && local->max_datagram_frame_size > 0;
    bool peer_dg = remote && remote->max_datagram_frame_size > 0;
    bool peer_h3_dg = h3 && h3->settings.settings_received && h3->settings.h3_datagram;
    if (local_dg) supported |= MOQ_BINDING_LOCAL_QUIC_DATAGRAM | MOQ_BINDING_DATAGRAM_RECEIVE;
    if (peer_dg) supported |= MOQ_BINDING_PEER_QUIC_DATAGRAM;
    if (peer_dg && peer_h3_dg) supported |= MOQ_BINDING_DATAGRAM_SEND;
    return supported;
}

/* -- WT client control-stream callback (network thread) ------------- */

static int managed_client_wt_cb(picoquic_cnx_t *cnx, uint8_t *bytes,
    size_t length, picohttp_call_back_event_t event,
    h3zero_stream_ctx_t *stream_ctx, void *app_ctx)
{
    moq_pico_wt_managed_t *m = (moq_pico_wt_managed_t *)app_ctx;

    if (event == picohttp_callback_connecting)
        return 0;

    /* Peer stream events reaching this callback arrive before the CONNECT
     * response (the stream is buffered), or after it was answered and before
     * the stream was detached. A reset aborts the peer's stream: its buffered
     * entries are moot. h3zero freeing a stream's context forgets it, unless
     * the stream is complete (see the free case). Early datagrams are dropped
     * (§4.6). */
    if (stream_ctx && stream_ctx != m->ctrl_ctx) {
        uint64_t sid = stream_ctx->stream_id;
        size_t slot = pwm_early_slot(m, sid);
        switch (event) {
        case picohttp_callback_free:
            if (slot != SIZE_MAX) {
                m->early_streams[slot].sc = NULL;
                /* h3zero frees a stream's context as soon as picoquic retires
                 * the stream, which for a peer stream whose bytes and FIN have
                 * all arrived happens before the CONNECT is answered. Those
                 * buffered entries are complete and still owed to the session;
                 * only an unfinished stream's are moot. */
                if (pwm_early_has_fin(m, sid))
                    m->early_streams[slot].retired = true;
                else
                    pwm_early_release(m, slot);
            }
            return 0;
        case picohttp_callback_reset:
            if (slot != SIZE_MAX) pwm_early_release(m, slot);
            pwm_unbind(stream_ctx);
            return 0;
        case picohttp_callback_post_data:
        case picohttp_callback_post_fin:
        case picohttp_callback_stop_sending:
            if (m->conn != NULL) return 0;
            if (m->early_ended) {
                /* The CONNECT was answered and no session reads this stream. */
                pwm_abort_stream(cnx, sid, H3ZERO_WEBTRANSPORT_SESSION_GONE);
                pwm_unbind(stream_ctx);
                return 0;
            }
            return pwm_early_buffer(m, cnx, stream_ctx, bytes, length,
                event == picohttp_callback_stop_sending ? PWM_EARLY_STOP
              : event == picohttp_callback_post_fin     ? PWM_EARLY_FIN
                                                        : PWM_EARLY_DATA);
        default:
            break;
        }
    }

    if (event == picohttp_callback_connect_refused) {
        /* Server refused the WT session (non-2xx CONNECT response, e.g.
         * HTTP 501 for a one-connection server's second CONNECT). Latch a
         * terminal fatal so wait() returns MOQ_ERR_CLOSED promptly instead
         * of an indefinite no-setup wait. fatal_code stays 0: the refusal
         * callback carries no HTTP status, and 0 is the consistent
         * transport/handshake-level code (same as cert reject / refused). */
        pwm_early_abandon(m, cnx);
        pthread_mutex_lock(&m->mutex);
        m->fatal = true;
        m->fatal_code = 0;
        pthread_mutex_unlock(&m->mutex);
        mark_activity(m);
        return 0;
    }
    if (event != picohttp_callback_connect_accepted)
        return 0;

    uint64_t now = picoquic_get_quic_time(picoquic_get_quic_ctx(cnx));

    moq_session_cfg_t scfg;
    build_session_cfg(m, &scfg, MOQ_PERSPECTIVE_CLIENT);
    /* When an offer was sent, the selected WT-Protocol token decides the
     * session version (the token is parsed, de-quoted, and readable here,
     * BEFORE the session exists). A server-echoed token that is unknown or
     * one we did not offer is a terminal fatal -- never a silent default.
     *
     * A MISSING token is the legacy no-subprotocol case: moxygen-based
     * relays (e.g. moqx) accept the WebTransport CONNECT without echoing
     * WT-Protocol and negotiate the MoQ version in CLIENT/SERVER_SETUP
     * instead. LibMoQ binds ONE concrete profile at session creation and
     * cannot infer draft-18 without a transport-selected token, so it falls
     * back to draft-16 ONLY when draft-16 was offered; an offer that omits
     * draft-16 (e.g. EXACT draft-18) stays terminal fatal -- never a silent
     * draft-18 -> draft-16 downgrade. This is a draft-16 legacy fallback for
     * WT peers that omit WT-Protocol, not in-band multi-version negotiation. */
    if (m->wt_protocols) {
        const char *tok =
            (const char *)stream_ctx->ps.stream_state.header.wt_protocol;
        moq_version_t v = (moq_version_t)0;
        if (tok && tok[0] != '\0') {
            /* unknown token, or one we never offered: negotiation FAILED */
            if (!moq_alpn_to_version(tok, strlen(tok), &v) ||
                !wt_offer_contains(m->wt_protocols, tok))
                goto alpn_fail;
            scfg.version = v;
        } else {
            const char *d16 = moq_alpn_for_version(MOQ_VERSION_DRAFT_16);
            /* no token AND no legacy draft-16 in the offer: negotiation FAILED.
             * (With draft-16 offered this stays the documented fallback.) */
            if (!d16 || !wt_offer_contains(m->wt_protocols, d16))
                goto alpn_fail;
            scfg.version = MOQ_VERSION_DRAFT_16;
        }
    }
    moq_session_t *session = NULL;
    if (moq_session_create(&scfg, now, &session) != MOQ_OK)
        goto fail;

    moq_pico_wt_conn_cfg_t wc;
    moq_pico_wt_conn_cfg_init_sized(&wc, sizeof(wc));
    wc.session = session;
    wc.cnx = cnx;
    wc.h3_ctx = m->h3_ctx;
    wc.ctrl_ctx = m->ctrl_ctx;
    wc.alloc = &m->alloc;
    moq_pico_wt_conn_t *conn = NULL;
    if (moq_pico_wt_conn_create(&wc, &conn) != 0) {
        moq_session_destroy(session);
        goto fail;
    }
    /* Carry a synthesized-capability decision (faked before the conn existed,
     * to unblock CONNECT) into the endpoint so stream aborts downgrade to a
     * plain RESET_STREAM instead of a reliable_size preamble picoquic would
     * refuse locally (reliable-reset was never actually negotiated). */
    conn->endpoint_ctx.reset_stream_at_synthesized = m->reset_stream_at_synthesized;

    /* A profile that must be told how it is carried is bound before its
     * first SETUP byte: inside a WebTransport session, with this
     * connection's facts and the CONNECT's target. */
    if (moq_adapter_bind_session(session, MOQ_BINDING_WEBTRANSPORT_H3,
                                 MOQ_BINDING_FACTS_ALL,
                                 wt_binding_facts(cnx, m->h3_ctx),
                                 &m->target) != MOQ_OK) {
        moq_pico_wt_conn_destroy(conn);
        moq_session_destroy(session);
        goto fail;
    }
    /* A SETUP that cannot be queued (its buffer cannot be allocated, or it
     * cannot fit the send arena) leaves an IDLE session that never
     * establishes. The facade still takes ownership of the session and the
     * adapter -- destroying the adapter inside its own stream callback is not
     * safe -- and the connection ends as a failed one (fatal, code 0). */
    bool started = moq_session_start(session, now) == MOQ_OK;

    /* Peer stream data that arrived ahead of the CONNECT response now has a
     * session: hand it over. A session that cannot start never consumes it. */
    if (started) pwm_early_replay(m, cnx, conn);
    else         pwm_early_abandon(m, cnx);

    pthread_mutex_lock(&m->mutex);
    m->session = session;
    m->conn = conn;
    m->active_cnx = cnx;
    m->negotiated = scfg.version ? scfg.version : MOQ_VERSION_DRAFT_16;
    if (!started) {
        m->fatal = true;
        m->fatal_code = 0;
    }
    pthread_mutex_unlock(&m->mutex);
    mark_activity(m);
    return 0;

alpn_fail:
    /* draft-ietf-webtrans-http3-15 3.3: a client that REQUIRES application
     * protocol negotiation MUST close the WebTransport session with
     * WT_ALPN_ERROR when a successful response omits WT-Protocol (and no
     * legacy fallback applies) or selects a token it never offered. This is a
     * WebTransport WIRE error: it is sent on the wire and deliberately does
     * NOT become a MoQ bridge code -- the local terminal below is unchanged
     * (fatal, fatal_code 0). The send result is not turned into new state; a
     * failure to enqueue still leaves the same local terminal. */
    (void)picowt_send_close_session_message(cnx, stream_ctx,
                                            MOQ_WT_ALPN_ERROR, NULL);
    /* fall through to the shared local terminal */
fail:
    pwm_early_abandon(m, cnx);
    pthread_mutex_lock(&m->mutex);
    m->fatal = true;
    m->fatal_code = 0;
    pthread_mutex_unlock(&m->mutex);
    mark_activity(m);
    return -1;
}

/* -- WT server control-stream callback (network thread) ------------- */

static int managed_server_wt_cb(picoquic_cnx_t *cnx, uint8_t *bytes,
    size_t length, picohttp_call_back_event_t event,
    h3zero_stream_ctx_t *stream_ctx, void *app_ctx)
{
#if defined(MOQ_PICO_WT_TESTING)
    /* TEST-ONLY inventory. Network thread only. app_ctx is NOT always the
     * facade -- h3zero delivers body/FIN with the ADAPTER context -- so the
     * facade is derived from the connection's path table, whose app_ctx the
     * facade itself installed. The raw context is stored verbatim and
     * classified only after quiescence; nothing here locks or dereferences it. */
    {
        h3zero_callback_ctx_t *ih3 = (h3zero_callback_ctx_t *)
            picoquic_get_callback_context(cnx);
        moq_pico_wt_managed_t *im =
            (ih3 != NULL && ih3->path_table != NULL && ih3->path_table_nb > 0)
                ? (moq_pico_wt_managed_t *)ih3->path_table[0].path_app_ctx
                : NULL;
        if (im != NULL) {
            if (im->test_ev_n < MOQ_PWT_EV_MAX) {
                im->test_ev[im->test_ev_n].event = (int)event;
                im->test_ev[im->test_ev_n].ctx   = app_ctx;
                im->test_ev_n++;
            } else {
                im->test_ev_overflow++;
            }
        }
    }
#endif

    moq_pico_wt_managed_t *m = (moq_pico_wt_managed_t *)app_ctx;

    /* CONTEXT, decided by event. CONNECT is a direct path-table call, so
     * `app_ctx` is the FACADE (`m`). moq_pico_wt_conn_create() then rebinds
     * the control stream's path_callback and path_callback_ctx to the
     * ADAPTER, and h3zero delivers the CONNECT stream's body and FIN through
     * that binding. (h3zero re-resolves the path table, and sends the
     * synthetic POST notification, only for POST requests.) Should any other
     * event still arrive here, it carries the stream's retained context and
     * is forwarded as is.
     *
     * The adapter's context is never rebound here: leaving it in place is what
     * keeps clear_all_stream_callbacks()/detach_from_picoquic() able to
     * recognise and clear this stream, i.e. the adapter keeps ownership and no
     * callback can reach a detached adapter. */
    if (event == picohttp_callback_post)
        return 0;   /* synthetic notification on the facade context; no-op */

    if (event != picohttp_callback_connect)
        return moq_pico_wt_callback(cnx, bytes, length, event,
                                    stream_ctx, app_ctx);

#if defined(MOQ_PICO_WT_TESTING)
    /* TEST-ONLY: what the client's CONNECT and handshake named. */
    {
        size_t alen = stream_ctx->ps.stream_state.header.authority_length;
        if (alen >= sizeof(m->test_connect_authority))
            alen = sizeof(m->test_connect_authority) - 1;
        if (alen)
            memcpy(m->test_connect_authority,
                   stream_ctx->ps.stream_state.header.authority, alen);
        m->test_connect_authority[alen] = '\0';
        size_t plen = stream_ctx->ps.stream_state.header.path_length;
        if (plen >= sizeof(m->test_connect_path))
            plen = sizeof(m->test_connect_path) - 1;
        if (plen)
            memcpy(m->test_connect_path,
                   stream_ctx->ps.stream_state.header.path, plen);
        m->test_connect_path[plen] = '\0';
        const char *sni = picoquic_tls_get_sni(cnx);
        snprintf(m->test_connect_sni, sizeof(m->test_connect_sni), "%s",
                 sni ? sni : "");
    }
#endif

    /* One active connection: refuse a second CONNECT. (Callbacks are
     * serialized on the single network thread, so this is race-free.)
     * Returning -1 on picohttp_callback_connect makes h3zero answer with
     * an explicit HTTP 501 (FIN'd) on the CONNECT stream; the client maps
     * the non-2xx status to picohttp_callback_connect_refused, which
     * managed_client_wt_cb latches as fatal. So refusal is a deterministic
     * client-terminal fatal, not a silent timeout. */
    if (m->conn)
        return -1;
    /* Only a WebTransport CONNECT opens a session. The route's
     * connect_protocol already makes h3zero refuse anything else; this keeps
     * the callback correct on its own. */
    if (!picowt_is_webtransport_connect(stream_ctx))
        return -1;

    h3zero_callback_ctx_t *h3 =
        (h3zero_callback_ctx_t *)picoquic_get_callback_context(cnx);
    if (h3zero_declare_stream_prefix(h3, stream_ctx->stream_id,
                                     managed_server_wt_cb, m) != 0)
        return -1;

    uint64_t now = picoquic_get_quic_time(picoquic_get_quic_ctx(cnx));
    moq_session_cfg_t scfg;
    build_session_cfg(m, &scfg, MOQ_PERSPECTIVE_SERVER);
    /* Server-side negotiation: with a supported list configured, a client
     * offer is matched in THE CLIENT'S order (picowt_select_wt_protocol
     * writes the pick into the response's WT-Protocol header) and the
     * session version follows the pick; no overlap refuses the CONNECT
     * (explicit non-2xx). A client that sent no offer can learn no selection
     * (WT-Protocol answers an offer), so it gets the version both sides mean
     * without one: draft-16, the session default and the version a client
     * takes when a response carries no WT-Protocol. That holds only when the
     * list names draft-16; otherwise the CONNECT is refused the same way,
     * never answered with a version the list does not name. With no list
     * there is no negotiation: every client gets draft-16. An offer that
     * names no member is no offer. */
    const char *offer =
        (const char *)stream_ctx->ps.stream_state.header.wt_available_protocols;
    if (m->wt_protocols && offer != NULL && wt_offer_has_member(offer)) {
        moq_version_t v = (moq_version_t)0;
        if (picowt_select_wt_protocol(stream_ctx, m->wt_protocols) != 0)
            return -1;
        const char *sel = stream_ctx->ps.stream_state.wt_protocol;
        if (!sel || !moq_alpn_to_version(sel, strlen(sel), &v))
            return -1;
        scfg.version = v;
    } else if (m->wt_protocols) {
        const char *d16 = moq_alpn_for_version(MOQ_VERSION_DRAFT_16);
        if (!d16 || !wt_offer_contains(m->wt_protocols, d16))
            return -1;
    }
    moq_session_t *session = NULL;
    if (moq_session_create(&scfg, now, &session) != MOQ_OK)
        goto fail;

    moq_pico_wt_conn_cfg_t wc;
    moq_pico_wt_conn_cfg_init_sized(&wc, sizeof(wc));
    wc.session = session;
    wc.cnx = cnx;
    wc.h3_ctx = h3;
    wc.ctrl_ctx = stream_ctx;
    wc.alloc = &m->alloc;
    moq_pico_wt_conn_t *conn = NULL;
    if (moq_pico_wt_conn_create(&wc, &conn) != 0) {
        moq_session_destroy(session);
        goto fail;
    }
    managed_arm_keep_alive(m, cnx);

    /* Bind a profile that requires it with the identity the client's
     * CONNECT named (:authority and :path), then start the server session:
     * uni-control-pair profiles send their own SETUP from start; a draft-16
     * server defines start as MOQ_ERR_WRONG_STATE (the client initiates),
     * the draft-neutral no-op. */
    {
        moq_connection_target_t named;
        memset(&named, 0, sizeof(named));
        named.struct_size = (uint32_t)sizeof(named);
        named.target_present = MOQ_BINDING_TARGET_COMPLETE;
        named.authority.data = stream_ctx->ps.stream_state.header.authority;
        named.authority.len = stream_ctx->ps.stream_state.header.authority_length;
        named.path_query.data = stream_ctx->ps.stream_state.header.path;
        named.path_query.len = stream_ctx->ps.stream_state.header.path_length;
        moq_result_t src = moq_adapter_bind_session(
            session, MOQ_BINDING_WEBTRANSPORT_H3, MOQ_BINDING_FACTS_ALL,
            wt_binding_facts(cnx, h3), &named);
        if (src != MOQ_OK) {
            moq_pico_wt_conn_destroy(conn);
            moq_session_destroy(session);
            goto fail;
        }
        src = moq_session_start(session, now);
        if (src != MOQ_OK && src != MOQ_ERR_WRONG_STATE) {
            moq_pico_wt_conn_destroy(conn);
            moq_session_destroy(session);
            goto fail;
        }
    }

#if defined(MOQ_PICO_WT_TESTING)
    /* TEST-ONLY: remember this server's WT control stream so the ownership
     * oracle can inspect its callback binding. */
    m->test_ctrl_cnx  = cnx;
    m->test_ctrl_sid  = stream_ctx->stream_id;
    m->test_ctrl_have = 1;
#endif
    pthread_mutex_lock(&m->mutex);
    m->session = session;
    m->conn = conn;
    m->active_cnx = cnx;
    m->negotiated = scfg.version ? scfg.version : MOQ_VERSION_DRAFT_16;
    pthread_mutex_unlock(&m->mutex);
    mark_activity(m);
    return 0;  /* accept the WT session */

fail:
    pthread_mutex_lock(&m->mutex);
    m->fatal = true;
    m->fatal_code = 0;
    pthread_mutex_unlock(&m->mutex);
    mark_activity(m);
    return -1;
}

/* -- Packet-loop callback (network thread) -------------------------- */
static void client_final_pump(moq_pico_wt_managed_t *m, picoquic_quic_t *quic)
{
    if (m->on_pump)
        (void)m->on_pump(m, picoquic_get_quic_time(quic), m->on_pump_ctx);
}

static int loop_terminate(moq_pico_wt_managed_t *m)
{
    pthread_mutex_lock(&m->mutex);
    m->loop_running = false;
    pthread_cond_broadcast(&m->cond);
    pthread_mutex_unlock(&m->mutex);
    return PICOQUIC_NO_ERROR_TERMINATE_PACKET_LOOP;
}

static bool cnx_needs_local_close(picoquic_quic_t *quic,
                                  picoquic_cnx_t *cnx)
{
    if (!cnx) return false;
    picoquic_cnx_t *live = picoquic_get_first_cnx(quic);
    while (live && live != cnx)
        live = picoquic_get_next_cnx(live);
    if (!live) return false;
    picoquic_state_enum st = picoquic_get_cnx_state(cnx);
    return st < picoquic_state_closing_received;
}

static int local_close_step(moq_pico_wt_managed_t *m, picoquic_quic_t *quic)
{
    uint64_t now = picoquic_get_quic_time(quic);
    pthread_mutex_lock(&m->mutex);
    bool already_terminal = m->closed || m->fatal;
    pthread_mutex_unlock(&m->mutex);
    if (already_terminal)
        return loop_terminate(m);

    picoquic_cnx_t *cnx = m->active_cnx ? m->active_cnx : m->cnx;
    if (!m->local_close_started) {
        m->local_close_started = true;
        m->local_close_deadline_us =
            now + PICO_WT_MANAGED_LOCAL_CLOSE_FLUSH_US;
        if (cnx_needs_local_close(quic, cnx))
            (void)picoquic_close(cnx, 0);
    }

    if (!cnx_needs_local_close(quic, cnx) ||
        now >= m->local_close_deadline_us)
        return loop_terminate(m);
    return 0;
}

static int loop_callback(picoquic_quic_t *quic,
                          picoquic_packet_loop_cb_enum cb_mode,
    void *callback_ctx, void *callback_arg)
{
    moq_pico_wt_managed_t *m = (moq_pico_wt_managed_t *)callback_ctx;

    pthread_mutex_lock(&m->mutex);
    if (m->startup_retiring) {
        pthread_mutex_unlock(&m->mutex);
        /* The creator rejected this attempt before READY. Keep rejecting
         * subsequent callbacks too: the provider may call port_update even
         * after READY requests termination. No packet work may begin. */
        return PICOQUIC_NO_ERROR_TERMINATE_PACKET_LOOP;
    }
    if (cb_mode == picoquic_packet_loop_ready) {
        m->network_thread_id = pthread_self();
        m->network_thread_id_set = true;
        m->loop_came_up = true;
        m->loop_running = true;
        pthread_cond_broadcast(&m->cond);
        pthread_mutex_unlock(&m->mutex);
        if (callback_arg)
            ((picoquic_packet_loop_options_t *)callback_arg)
                ->do_time_check = 1;
        return 0;
    }
    pthread_mutex_unlock(&m->mutex);

    if (cb_mode == picoquic_packet_loop_wake_up) {
        pthread_mutex_lock(&m->mutex);
        m->wake_pending = false;
        pthread_mutex_unlock(&m->mutex);
    } else if (cb_mode == picoquic_packet_loop_time_check) {
        packet_loop_time_check_arg_t *tc =
            (packet_loop_time_check_arg_t *)callback_arg;
        if (tc && tc->delta_t > 20000) tc->delta_t = 20000;
    } else if (cb_mode != picoquic_packet_loop_after_receive &&
               cb_mode != picoquic_packet_loop_after_send) {
        return 0;
    }

    pthread_mutex_lock(&m->mutex);
    bool close_requested = m->stopped || m->pump_exit;
    pthread_mutex_unlock(&m->mutex);
    if (close_requested)
        return local_close_step(m, quic);

    /* Client connect failure: if the QUIC connection reaches the
     * disconnected state before the WT session is up (handshake
     * timeout, connection refused, cert rejected), surface it as fatal
     * so the app does not wait forever. */
    if (m->perspective == MOQ_PERSPECTIVE_CLIENT && m->cnx && !m->conn &&
        picoquic_get_cnx_state(m->cnx) == picoquic_state_disconnected) {
        uint64_t local_err = picoquic_get_local_error(m->cnx);
        pthread_mutex_lock(&m->mutex);
        if (!m->fatal && !m->closed) {
            m->fatal = true;
            /* fatal_code stays 0 (no MoQ/bridge protocol fatal happened); the
             * transport reason lives in terminal_error for the endpoint to
             * classify (cert rejection => a QUIC CRYPTO_ERROR). */
            m->fatal_code = 0;
            m->terminal_error = local_err;
        }
        pthread_mutex_unlock(&m->mutex);
        client_final_pump(m, quic);
        mark_activity(m);
        return loop_terminate(m);
    }

    /* Snapshot conn (set by the WT callback on this same thread). */
    moq_pico_wt_conn_t *conn = m->conn;
    if (!conn)
        return 0;

    /* Report the connection's end once. A session that already ended keeps
     * its terminal; the report decides only a session still open. */
    if (m->cnx && !m->quic_lost_reported &&
        picoquic_get_cnx_state(m->cnx) == picoquic_state_disconnected) {
        m->quic_lost_reported = true;
        pico_wt_conn_on_quic_lost(conn, m->cnx, picoquic_get_quic_time(quic));
    }

    uint64_t now = picoquic_get_quic_time(quic);

    /* The wake generation this pass began under: work admitted before a
     * later wake is not covered by what this pass observes. */
    pthread_mutex_lock(&m->mutex);
    uint64_t pass_gen = m->drain_gen;
    pthread_mutex_unlock(&m->mutex);
#if defined(MOQ_PICO_WT_TESTING)
    m->test_pass_gen = pass_gen;
#endif

    /* service → on_pump → service (all on the network thread). */
    if (moq_pico_wt_service(conn, now) < 0) {
        pthread_mutex_lock(&m->mutex);
        m->fatal = true;
        m->fatal_code = moq_transport_bridge_fatal_code(conn->bridge);
        pthread_mutex_unlock(&m->mutex);
        client_final_pump(m, quic);
        mark_activity(m);
        return loop_terminate(m);
    }

    const uint64_t pre_token =
        moq_transport_bridge_event_progress_token(conn->bridge);
    if (m->on_pump) {
        int prc = m->on_pump(m, now, m->on_pump_ctx);
        if (prc != 0) {
            pthread_mutex_lock(&m->mutex);
            m->pump_exit = true;
            pthread_mutex_unlock(&m->mutex);
            mark_activity(m);
            return local_close_step(m, quic);
        }
    }
#if defined(MOQ_PICO_WT_TESTING)
    /* After the pump, before the post-pump service. */
    if (m->test_stage) m->test_stage(m, 1, m->test_stage_ctx);
#endif

    if (moq_pico_wt_service(conn, now) < 0) {
        pthread_mutex_lock(&m->mutex);
        m->fatal = true;
        m->fatal_code = moq_transport_bridge_fatal_code(conn->bridge);
        pthread_mutex_unlock(&m->mutex);
        /* The pump earlier in THIS cycle ran before the fatal was latched:
         * it could not have observed it. One final observing pump. */
        client_final_pump(m, quic);
        mark_activity(m);
        return loop_terminate(m);
    }

    /* Events moved and some remain: the application is owed another pump
     * now. The peer may have nothing more to send, and every time check
     * pumps, so not blocking after this one is enough. An application that
     * polls nothing moves no events, so this settles. */
    if (cb_mode == picoquic_packet_loop_time_check && callback_arg &&
        m->on_pump &&
        moq_transport_bridge_event_progress_token(conn->bridge) != pre_token &&
        moq_transport_bridge_has_events(conn->bridge))
        ((packet_loop_time_check_arg_t *)callback_arg)->delta_t = 0;

    /* Cache terminal state for thread-safe accessors. fatal wins over
     * closed if the bridge reports both. */
    bool fatal_now, closed_now;
    pthread_mutex_lock(&m->mutex);
    if (moq_pico_wt_conn_is_fatal(conn)) {
        m->fatal = true;
        m->fatal_code = moq_transport_bridge_fatal_code(conn->bridge);
    }
    if (moq_pico_wt_conn_is_closed(conn)) {
        m->closed = true;
        m->close_code = moq_pico_wt_conn_close_code(conn);
    }
    fatal_now = m->fatal;
    closed_now = m->closed;
    pthread_mutex_unlock(&m->mutex);

    /* Fatal is terminal immediately — there is no clean frame worth
     * preserving. wait()/wake() are already terminal (m->fatal). The pump
     * earlier in this cycle ran before the fatal was cached above, so run
     * one final observing pump before the loop exits. */
    if (fatal_now) {
        client_final_pump(m, quic);
        mark_activity(m);
        return loop_terminate(m);
    }

    /* Clean close: wait()/wake() are already terminal (m->closed), so a
     * consumer that only loops on wait() observes the close immediately
     * without polling. Keep the loop running briefly so picoquic can push
     * the queued CLOSE_SESSION/FIN out (a WT session close is a
     * control-stream capsule, not a QUIC close, so we must drive the
     * send). We let the loop's normal send pass run — forcing an
     * immediate wake here would re-enter before the send and skip it.
     *
     * Do not query the picoquic cnx here: once the peer close is processed
     * picoquic may have released it before this adapter tears down. The
     * bounded grace period is the ownership-safe flush policy. */
    if (closed_now) {
        mark_activity(m);
        if (!m->close_flush_started) {
            m->close_flush_started = true;
            m->close_flush_deadline_us = now + 200000;  /* 200ms cap */
        }
        if (now >= m->close_flush_deadline_us)
            return loop_terminate(m);
        return 0;
    }

    /* Wake at the next deadline: the session's, folded with the optional app
     * service deadline (e.g. periodic catalog refresh) so an idle managed loop
     * still wakes to fire it. app_deadline_us is a pure cached read (no facade
     * re-entry). */
    if (m->active_cnx) {
        uint64_t dl = moq_session_next_deadline_us(
            moq_pico_wt_conn_session(conn));
        if (m->app_deadline_us) {
            uint64_t ad = m->app_deadline_us(m->app_deadline_ctx);
            if (ad < dl) dl = ad;
        }
        picoquic_set_app_wake_time(m->active_cnx,
                                   dl == UINT64_MAX ? 0 : dl);
    }

    /* Publish the graceful-drain state (network thread). Drained: the session
     * holds no pending output (moq_session_has_pending_output: no unpolled
     * action, no retained FIN/RESET/STOP, response or cancellation -- a pass
     * that stopped at the bridge's budget leaves some), the bridge
     * holds no outbound action, no stream has queued/ready reliable data or an
     * unsent FIN (every byte and FIN handed to picoquic), and the peer has
     * acknowledged every stream's send half (moq_pq_cnx_streams_acked: sent
     * bytes, FIN, RESET and reliable prefix -- never a peer FIN, and not the
     * packet backlog, picoquic_is_cnx_backlog_empty, which ACK-only packets
     * keep non-empty on an idle connection). Published only when no wake
     * arrived since the pass began, so it never predates work queued before
     * that wake. Network-thread-only and side-effect free. */
    {
        bool drained =
            m->active_cnx &&
            picoquic_get_cnx_state(m->active_cnx) == picoquic_state_ready &&
            !moq_session_has_pending_output(moq_pico_wt_conn_session(conn)) &&
            !moq_transport_bridge_has_outbound_pending(conn->bridge) &&
            moq_pq_cnx_stream_backlog_empty(m->active_cnx) &&
            moq_pq_cnx_streams_acked(m->active_cnx);
        pthread_mutex_lock(&m->mutex);
        m->tx_drained = drained && m->drain_gen == pass_gen;
        pthread_mutex_unlock(&m->mutex);
    }
#if defined(MOQ_PICO_WT_TESTING)
    /* The drain state is published and the facade mutex released. */
    if (m->test_stage) m->test_stage(m, 2, m->test_stage_ctx);
#endif

    mark_activity(m);
    return 0;
}

/* -- cfg_init ------------------------------------------------------- */

/* A pointer-only initializer cannot know an old caller's allocation size.
 * Freeze it at the v0 prefix, through wt_protocols; the sized form
 * enables appended fields. */
#define PICO_WT_MANAGED_CFG_V0_SIZE \
    (offsetof(moq_pico_wt_managed_cfg_t, wt_protocols) + \
     sizeof(((moq_pico_wt_managed_cfg_t *)0)->wt_protocols))

void moq_pico_wt_managed_cfg_init(moq_pico_wt_managed_cfg_t *cfg)
{
    moq_pico_wt_managed_cfg_init_sized(cfg, PICO_WT_MANAGED_CFG_V0_SIZE);
}

/* setup_auth_tokens starts at or past the sizeof of the layout that ended at
 * keep_alive_interval_ms, so an old caller's tail padding is never read. */
_Static_assert(offsetof(moq_pico_wt_managed_cfg_t, setup_auth_tokens) >=
               ((offsetof(moq_pico_wt_managed_cfg_t, keep_alive_interval_ms) +
                 sizeof(uint32_t) + _Alignof(moq_pico_wt_managed_cfg_t) - 1u) &
                ~(size_t)(_Alignof(moq_pico_wt_managed_cfg_t) - 1u)),
               "setup_auth_tokens must start past the previous sizeof");

/* target starts at or past the sizeof of the layout that ended at
 * setup_auth_token_count, so an old caller's tail padding is never read. */
_Static_assert(offsetof(moq_pico_wt_managed_cfg_t, target) >=
               ((offsetof(moq_pico_wt_managed_cfg_t, setup_auth_token_count) + sizeof(size_t) +
                 _Alignof(moq_pico_wt_managed_cfg_t) - 1u) &
                ~(size_t)(_Alignof(moq_pico_wt_managed_cfg_t) - 1u)),
               "target must start past the previous sizeof");

void moq_pico_wt_managed_cfg_init_sized(moq_pico_wt_managed_cfg_t *cfg,
                                        size_t cfg_size)
{
    if (!cfg) return;
    size_t n = cfg_size < sizeof(*cfg) ? cfg_size : sizeof(*cfg);
    if (n < sizeof(cfg->struct_size)) return;   /* too small to even stamp */
    memset(cfg, 0, n);
    cfg->struct_size = (uint32_t)n;
}

/* -- create --------------------------------------------------------- */

/* True if `host` is a numeric IP literal (v4 or v6) rather than a DNS name.
 * SNI (RFC 6066) is a DNS name and must not carry an IP literal, so the SNI /
 * verified-name default differs for IP hosts (see the create path). */
static bool host_is_ip_literal(const char *host)
{
    unsigned char buf[16];
    return inet_pton(AF_INET, host, buf) == 1 ||
           inet_pton(AF_INET6, host, buf) == 1;
}

static void free_strings(moq_pico_wt_managed_t *m)
{
    if (m->host) m->alloc.free(m->host, strlen(m->host) + 1, m->alloc.ctx);
    if (m->sni)  m->alloc.free(m->sni, strlen(m->sni) + 1, m->alloc.ctx);
    if (m->path) m->alloc.free(m->path, strlen(m->path) + 1, m->alloc.ctx);
    if (m->wt_protocols)
        m->alloc.free(m->wt_protocols, strlen(m->wt_protocols) + 1,
                      m->alloc.ctx);
    m->host = m->sni = m->path = NULL;
    m->authority = NULL;
    m->wt_protocols = NULL;
    if (m->target_bytes)
        m->alloc.free(m->target_bytes, m->target_bytes_len, m->alloc.ctx);
    m->target_bytes = NULL;
    m->target_bytes_len = 0;
    memset(&m->target, 0, sizeof(m->target));
    moq_setup_tokens_free(&m->alloc, &m->setup_tokens);
}

moq_result_t moq_pico_wt_managed_create(
    const moq_pico_wt_managed_cfg_t *cfg, moq_pico_wt_managed_t **out)
{
    if (out) *out = NULL;
    if (!cfg || !out) return MOQ_ERR_INVAL;
    if (cfg->struct_size < offsetof(moq_pico_wt_managed_cfg_t, alloc) +
        sizeof(cfg->alloc))
        return MOQ_ERR_INVAL;
    if (!cfg->alloc || !cfg->alloc->alloc || !cfg->alloc->free ||
        !cfg->alloc->realloc)
        return MOQ_ERR_INVAL;

    moq_perspective_t persp = CFG_HAS(cfg, perspective)
        ? cfg->perspective : 0;
    if (persp != MOQ_PERSPECTIVE_CLIENT && persp != MOQ_PERSPECTIVE_SERVER)
        return MOQ_ERR_INVAL;
    if (!CFG_HAS(cfg, on_pump) || !cfg->on_pump)
        return MOQ_ERR_INVAL;

    int port = CFG_HAS(cfg, port) ? cfg->port : 0;
    if (port <= 0 || port > 65535) return MOQ_ERR_INVAL;
    const char *host = CFG_HAS(cfg, host) ? cfg->host : NULL;
    const char *cert = CFG_HAS(cfg, cert_path) ? cfg->cert_path : NULL;
    const char *key  = CFG_HAS(cfg, key_path)  ? cfg->key_path  : NULL;
    if (persp == MOQ_PERSPECTIVE_CLIENT) {
        if (!host || host[0] == '\0') return MOQ_ERR_INVAL;
    } else {                                        /* SERVER */
        if (!cert || cert[0] == '\0' || !key || key[0] == '\0')
            return MOQ_ERR_INVAL;
    }

    moq_pico_wt_managed_t *m = (moq_pico_wt_managed_t *)cfg->alloc->alloc(
        sizeof(*m), cfg->alloc->ctx);
    if (!m) return MOQ_ERR_NOMEM;
    memset(m, 0, sizeof(*m));
    m->alloc = *cfg->alloc;
    m->perspective = persp;
    m->port = port;

    /* The server's route path; the client's comes from its CONNECT
     * identity below. */
    const char *cfg_path = (CFG_HAS(cfg, path) && cfg->path) ? cfg->path : NULL;
    bool dup_ok = true;
    if (persp == MOQ_PERSPECTIVE_SERVER) {
        m->path = dup_str(&m->alloc, cfg_path ? cfg_path : "/moq");
        dup_ok = m->path != NULL;
    }
    if (persp == MOQ_PERSPECTIVE_CLIENT) {
        m->host = dup_str(&m->alloc, host);
        /* Choose the SNI / verified server name. An explicit cfg->sni always
         * wins. Otherwise: for a DNS host, default to the host (the default
         * verifier then checks the cert against the real name we connected to).
         * For an IP-literal host there is no DNS name to send as SNI (RFC 6066),
         * so never feed the IP to picoquic -- use a benign valid SNI
         * ("localhost", the historical default). The exception is the one case
         * that would silently verify against that placeholder: relying on the
         * BUILT-IN default verifier (verified mode AND no configure_quic hook to
         * override it) to authenticate a bare IP with no expected name -> fail
         * closed (MOQ_ERR_INVAL) so the caller supplies cfg->sni. insecure mode
         * and caller-supplied configure_quic verifiers are the caller's call. */
        const char *sni_src = NULL;
        bool insecure = CFG_HAS(cfg, insecure_skip_verify) &&
                        cfg->insecure_skip_verify;
        bool has_configure = CFG_HAS(cfg, configure_quic) && cfg->configure_quic;
        if (CFG_HAS(cfg, sni) && cfg->sni) {
            sni_src = cfg->sni;
        } else if (!host_is_ip_literal(host)) {
            sni_src = host;
        } else if (insecure || has_configure) {
            sni_src = "localhost";
        } else {
            /* IP host authenticated by the default verifier, no expected
             * name -> cannot verify. */
            free_strings(m);
            m->alloc.free(m, sizeof(*m), m->alloc.ctx);
            return MOQ_ERR_INVAL;
        }
        m->sni = dup_str(&m->alloc, sni_src);
        dup_ok = dup_ok && m->host && m->sni;
    }
    /* One CONNECT identity: the explicit target, else host:port and the
     * configured path; the CONNECT sends exactly what the session binds
     * (moq_adapter_wt_client_target). A server binds each session with the
     * identity its CONNECT named instead. */
    if (persp == MOQ_PERSPECTIVE_CLIENT) {
        const char *connect_path = NULL;
        moq_result_t trc = moq_adapter_wt_client_target(
            &m->alloc, CFG_HAS(cfg, target) ? cfg->target : NULL, host, port,
            cfg_path, "/moq", &m->target, &m->target_bytes,
            &m->target_bytes_len, &m->authority, &connect_path);
        if (trc == MOQ_ERR_INVAL) {
            free_strings(m);
            m->alloc.free(m, sizeof(*m), m->alloc.ctx);
            return MOQ_ERR_INVAL;
        }
        if (trc == MOQ_OK) m->path = dup_str(&m->alloc, connect_path);
        dup_ok = dup_ok && trc == MOQ_OK && m->path != NULL;
    }
    if (CFG_HAS(cfg, setup_auth_token_count) && cfg->setup_auth_token_count > 0) {
        /* Sessions take the default send arena; the target is not sent over
         * WebTransport but is counted, which only tightens the bound. */
        moq_result_t src = moq_setup_tokens_fit(cfg->setup_auth_tokens,
                cfg->setup_auth_token_count, m->target_bytes_len,
                MOQ_SETUP_TOKENS_DEFAULT_ARENA)
            ? moq_setup_tokens_copy(&m->alloc, cfg->setup_auth_tokens,
                                    cfg->setup_auth_token_count, &m->setup_tokens)
            : MOQ_ERR_INVAL;
        if (src == MOQ_ERR_INVAL) {
            free_strings(m);
            m->alloc.free(m, sizeof(*m), m->alloc.ctx);
            return MOQ_ERR_INVAL;
        }
        dup_ok = dup_ok && src == MOQ_OK;
    }
    if (CFG_HAS(cfg, wt_protocols) && cfg->wt_protocols &&
        cfg->wt_protocols[0] != '\0') {
        m->wt_protocols = dup_str(&m->alloc, cfg->wt_protocols);
        dup_ok = dup_ok && m->wt_protocols;
    }
    if (!dup_ok) {
        free_strings(m);
        m->alloc.free(m, sizeof(*m), m->alloc.ctx);
        return MOQ_ERR_NOMEM;
    }
#if !defined(PICOQUIC_STREAM_TERMINAL_CONTRACT_VERSION) || PICOQUIC_STREAM_TERMINAL_CONTRACT_VERSION < 1
    /* Draft-22 needs exact STOP and ACK-through-FIN stream outcomes, which
     * this picoquic does not report, so the attach would refuse its session.
     * An offer naming it is refused here instead of being negotiated and then
     * closed without a reason. */
    if (m->wt_protocols &&
        wt_offer_contains(m->wt_protocols,
                          moq_alpn_for_version(MOQ_VERSION_DRAFT_22))) {
        free_strings(m);
        m->alloc.free(m, sizeof(*m), m->alloc.ctx);
        return MOQ_ERR_UNSUPPORTED;
    }
#endif

    if (CFG_HAS(cfg, send_request_capacity))
        m->send_request_capacity = cfg->send_request_capacity;
    if (CFG_HAS(cfg, initial_request_capacity))
        m->initial_request_capacity = cfg->initial_request_capacity;
    if (CFG_HAS(cfg, goaway_timeout_us))
        m->goaway_timeout_us = cfg->goaway_timeout_us;
    if (CFG_HAS(cfg, done_wait_timeout_us))
        m->done_wait_timeout_us = cfg->done_wait_timeout_us;
    if (CFG_HAS(cfg, done_wait_exact)) {
        uint8_t b;   /* a caller's byte, never read through the bool type */
        memcpy(&b, (const uint8_t *)cfg + offsetof(moq_pico_wt_managed_cfg_t, done_wait_exact), 1);
        m->done_wait_exact = b != 0;
    }
    if (CFG_HAS(cfg, keep_alive_interval_ms))
        m->keep_alive_interval_ms = cfg->keep_alive_interval_ms;
    if (CFG_HAS(cfg, insecure_skip_verify))
        m->insecure_skip_verify = cfg->insecure_skip_verify;
    if (CFG_HAS(cfg, configure_quic)) {
        m->configure_quic = cfg->configure_quic;
        m->configure_quic_ctx = cfg->configure_quic_ctx;
    }
    m->on_pump = cfg->on_pump;
    m->on_pump_ctx = CFG_HAS(cfg, on_pump_ctx) ? cfg->on_pump_ctx : NULL;
    /* app_deadline_us + app_deadline_ctx form ONE ABI block: only read when
     * struct_size covers THROUGH app_deadline_ctx. */
    if (CFG_HAS(cfg, app_deadline_ctx)) {
        m->app_deadline_us = cfg->app_deadline_us;
        m->app_deadline_ctx = cfg->app_deadline_ctx;
    }
    if (CFG_HAS(cfg, on_activity)) {
        m->on_activity = cfg->on_activity;
        m->on_activity_ctx = cfg->on_activity_ctx;
    }

    if (pthread_mutex_init(&m->mutex, NULL) != 0) {
        free_strings(m);
        m->alloc.free(m, sizeof(*m), m->alloc.ctx);
        return MOQ_ERR_INTERNAL;
    }
    if (pthread_cond_init(&m->cond, NULL) != 0) {
        pthread_mutex_destroy(&m->mutex);
        free_strings(m);
        m->alloc.free(m, sizeof(*m), m->alloc.ctx);
        return MOQ_ERR_INTERNAL;
    }
    if (wt_net_startup() != 0) {
        pthread_cond_destroy(&m->cond);
        pthread_mutex_destroy(&m->mutex);
        free_strings(m);
        m->alloc.free(m, sizeof(*m), m->alloc.ctx);
        return MOQ_ERR_INTERNAL;
    }

    uint64_t now = picoquic_current_time();

    if (persp == MOQ_PERSPECTIVE_SERVER) {
        /* Designated initializers: picohttp_server_path_item_t grows new
         * trailing fields upstream (origin_validator, connect_error_status,
         * ...); naming the fields we set zero-fills the rest to their
         * defaults and stays warning-clean under
         * -Werror=missing-field-initializers as the struct evolves.
         * connect_protocol makes this a WebTransport route: h3zero accepts an
         * extended CONNECT only on a path that names its :protocol, and a
         * path without one only takes classic CONNECT. */
        m->path_table[0] = (picohttp_server_path_item_t){
            .path = m->path,
            .path_length = strlen(m->path),
            .path_callback = managed_server_wt_cb,
            .path_app_ctx = m,
            .connect_protocol = H3ZERO_WEBTRANSPORT_H3_PROTOCOL,
            .connect_protocol_length =
                sizeof(H3ZERO_WEBTRANSPORT_H3_PROTOCOL) - 1,
        };
        m->server_param.path_table = m->path_table;
        m->server_param.path_table_nb = 1;

        m->quic = picoquic_create(8, cert, key, NULL,
            PICO_WT_MANAGED_ALPN, h3zero_callback, &m->server_param,
            NULL, NULL, NULL, now, NULL, NULL, NULL, 0);
        if (!m->quic) goto fail_quic;
        picoquic_set_alpn_select_fn_v2(m->quic, managed_alpn_select);
        picowt_set_default_transport_parameters(m->quic);
        managed_raise_recv_windows(m->quic);
        if (m->configure_quic &&
            m->configure_quic(m->quic, m->configure_quic_ctx) != 0)
            goto fail_configure;
        /* Session + adapter created lazily in managed_server_wt_cb. */
    } else {
        m->quic = picoquic_create(1, NULL, NULL, NULL,
            PICO_WT_MANAGED_ALPN, NULL, NULL, NULL, NULL, NULL, now,
            NULL, NULL, NULL, 0);
        if (!m->quic) goto fail_quic;
        managed_raise_recv_windows(m->quic);
        /* Fail closed by default. picoquic's built-in default has no CA store
         * and ACCEPTS any peer cert, so the safe-looking default config must
         * install a real verifier itself -- otherwise insecure_skip_verify=false
         * silently accepts a MITM cert. insecure_skip_verify=true is the only
         * way to opt out (explicit null verifier, tests/demos). The default
         * verifier uses the system trust store and checks the server name
         * (m->sni, defaulted to the connect host); a configure_quic hook still
         * runs AFTER it, so callers can swap in a private-CA verifier or other
         * TLS policy. A verifier that cannot be installed (e.g. no system trust
         * store) fails create rather than connecting unauthenticated. */
        if (m->insecure_skip_verify) {
            picoquic_set_null_verifier(m->quic);
        } else if (moq_picoquic_set_cert_verifier(m->quic, NULL) != 0) {
            goto fail_configure;
        }
        if (m->configure_quic &&
            m->configure_quic(m->quic, m->configure_quic_ctx) != 0)
            goto fail_configure;

        struct addrinfo hints, *res = NULL;
        memset(&hints, 0, sizeof(hints));
        hints.ai_family = AF_UNSPEC;
        hints.ai_socktype = SOCK_DGRAM;
        char port_str[8];
        snprintf(port_str, sizeof(port_str), "%d", port);
        if (getaddrinfo(m->host, port_str, &hints, &res) != 0 || !res)
            goto fail_configure;
        /* The lookup can block for seconds. The connection's start time
         * anchors picoquic's handshake timer, so it is taken after it. */
        now = picoquic_current_time();
        int prc = picowt_prepare_client_cnx(m->quic, res->ai_addr,
            &m->cnx, &m->h3_ctx, &m->ctrl_ctx, now, m->sni);
        freeaddrinfo(res);
        if (prc != 0) goto fail_configure;

        picowt_set_transport_parameters(m->cnx);
        if (picowt_connect(m->cnx, m->h3_ctx, m->ctrl_ctx, m->authority,
                           m->path, managed_client_wt_cb, m,
                           m->wt_protocols) != 0)
            goto fail_configure;
        /* Always install the client H3 callback: it tolerates a peer that omits
         * the reset_stream_at transport parameter (default WT interop; a no-op
         * for compliant peers) -- see allow_peer_missing_reset_stream_at. */
        picoquic_set_callback(m->cnx, managed_client_h3_callback, m);
        if (picoquic_start_client_cnx(m->cnx) != 0)
            goto fail_configure;
        managed_arm_keep_alive(m, m->cnx);
    }

    memset(&m->loop_param, 0, sizeof(m->loop_param));
    if (persp == MOQ_PERSPECTIVE_SERVER)
        m->loop_param.local_port = (uint16_t)port;
    /* The packet loop opens its sockets ON the network thread; a bind
     * failure there (e.g. the dual-stack ephemeral pairing losing its
     * v6 port to another process) kills the loop BEFORE the ready
     * callback with no error surfaced -- a zombie facade. Wait
     * (bounded) for the ready flag and retry on a startup death. */
    picoquic_network_thread_ctx_t *tctx = NULL;
    for (int attempt = 0; attempt < 3 && !tctx; attempt++) {
        pthread_mutex_lock(&m->mutex);
        m->loop_came_up = false;
        m->startup_retiring = false;
        pthread_mutex_unlock(&m->mutex);
        int thread_ret = 0;
        picoquic_network_thread_ctx_t *cand =
            picoquic_start_network_thread(m->quic, &m->loop_param,
                loop_callback, m, &thread_ret);
        if (!cand) continue;
        /* Only the facade latch is synchronized with the ready callback.
         * The provider writes return_code without our mutex, and clears
         * thread_is_ready again on exit. A loop that reached readiness and
         * exited promptly is still a successful start; a pre-ready failure
         * instead reaches the deadline before its candidate is joined. */
        struct timespec deadline;
        bool has_deadline = clock_gettime(CLOCK_REALTIME, &deadline) == 0;
        if (has_deadline) deadline.tv_sec += 2;
        pthread_mutex_lock(&m->mutex);
        while (!m->loop_came_up && has_deadline) {
            if (pthread_cond_timedwait(&m->cond, &m->mutex, &deadline) != 0)
                break;
        }
        bool came_up = m->loop_came_up;
        /* Commit retirement before unlocking. A late READY must not start
         * work or publish session/adapter ownership while we join. The
         * decision remains set until deletion finishes, before any retry. */
        m->startup_retiring = !came_up;
        pthread_mutex_unlock(&m->mutex);
        if (came_up)
            tctx = cand;
        else
            picoquic_delete_network_thread(cand);
    }
    if (!tctx) goto fail_configure;

    pthread_mutex_lock(&m->mutex);
    m->thread_ctx = tctx;
    pthread_mutex_unlock(&m->mutex);

    *out = m;
    return MOQ_OK;

fail_configure:
    /* A client cnx whose setup got past picowt_prepare_client_cnx owns an
     * h3zero context (and its per-stream contexts); delete it before the cnx is
     * freed, so a failed connect does not leak it. NULL for the server path.
     * The connection still names a callback that receives this context (h3zero's
     * own before the facade's wrapper is installed), and picoquic_free() below
     * calls it while deleting the connection: detach it first. */
    if (m->h3_ctx) {
        if (m->cnx) picoquic_set_callback(m->cnx, NULL, NULL);
        pico_wt_h3_delete_context(m->cnx, m->h3_ctx);
        m->h3_ctx = NULL;
        m->ctrl_ctx = NULL;
    }
    picoquic_free(m->quic);
    m->quic = NULL;
fail_quic:
    wt_net_cleanup();
    pthread_cond_destroy(&m->cond);
    pthread_mutex_destroy(&m->mutex);
    free_strings(m);
    m->alloc.free(m, sizeof(*m), m->alloc.ctx);
    return MOQ_ERR_INTERNAL;
}

/* -- stop ----------------------------------------------------------- */

moq_result_t moq_pico_wt_managed_stop(moq_pico_wt_managed_t *m)
{
    if (!m) return MOQ_ERR_INVAL;
    pthread_mutex_lock(&m->mutex);
    if (m->network_thread_id_set &&
        pthread_equal(pthread_self(), m->network_thread_id)) {
        pthread_mutex_unlock(&m->mutex);
        return MOQ_ERR_WRONG_STATE;
    }
    if (m->stopped) {
        /* Another stop owns the teardown: return once it has joined. */
        while (!m->stop_done)
            pthread_cond_wait(&m->cond, &m->mutex);
        bool was_fatal = m->fatal;
        pthread_mutex_unlock(&m->mutex);
        return was_fatal ? MOQ_ERR_CLOSED : MOQ_OK;
    }
    picoquic_network_thread_ctx_t *ctx = m->thread_ctx;
    m->thread_ctx = NULL;
    m->stopped = true;
    m->activity_pending = true;
    pthread_cond_broadcast(&m->cond);
    while (m->wake_in_flight > 0)
        pthread_cond_wait(&m->cond, &m->mutex);
    pthread_mutex_unlock(&m->mutex);

    if (ctx) {
        (void)picoquic_wake_up_network_thread(ctx);
        struct timespec deadline;
        if (clock_gettime(CLOCK_REALTIME, &deadline) == 0) {
            deadline.tv_sec += 3;
            pthread_mutex_lock(&m->mutex);
            while (m->loop_running) {
                if (pthread_cond_timedwait(&m->cond, &m->mutex,
                                           &deadline) != 0)
                    break;
            }
            pthread_mutex_unlock(&m->mutex);
        }
        /* Clock/wait errors skip only the graceful wait. Wake borrowers
         * have left through the fence above; the provider still must join. */
        picoquic_delete_network_thread(ctx);
    }

    pthread_mutex_lock(&m->mutex);
    bool was_fatal = m->fatal;
    m->stop_done = true;
    pthread_cond_broadcast(&m->cond);
    pthread_mutex_unlock(&m->mutex);
    return was_fatal ? MOQ_ERR_CLOSED : MOQ_OK;
}

/* -- destroy -------------------------------------------------------- */

void moq_pico_wt_managed_destroy(moq_pico_wt_managed_t *m)
{
    if (!m) return;
    pwm_early_clear(m);   /* the network thread is gone: nothing to send on */
    if (m->conn) moq_pico_wt_conn_destroy(m->conn);
    if (m->session) moq_session_destroy(m->session);
    /* The managed client owns the h3zero context returned by
     * picowt_prepare_client_cnx. conn_destroy only detaches/deregisters it
     * (attach mode does not own it), so the managed path deletes it here --
     * after the conn is torn down and before picoquic_free() frees the cnx it
     * references. This empties the per-stream h3zero context tree that ASan
     * flagged as leaked. The server path leaves m->h3_ctx NULL (picoquic owns
     * the server-side h3 contexts), so this is client-only. The connection's
     * callback still reaches this context; it is detached before the context is
     * freed, since picoquic_free() calls it while deleting the connection. */
    if (m->h3_ctx) {
        if (m->cnx) picoquic_set_callback(m->cnx, NULL, NULL);
        pico_wt_h3_delete_context(m->cnx, m->h3_ctx);
        m->h3_ctx = NULL;
        m->ctrl_ctx = NULL;
    }
    if (m->quic) picoquic_free(m->quic);
    wt_net_cleanup();
    pthread_cond_destroy(&m->cond);
    pthread_mutex_destroy(&m->mutex);
    free_strings(m);
    moq_alloc_t alloc = m->alloc;
    alloc.free(m, sizeof(*m), alloc.ctx);
}

/* -- accessors ------------------------------------------------------ */

moq_session_t *moq_pico_wt_managed_session(moq_pico_wt_managed_t *m)
{
    if (!m) return NULL;
    pthread_mutex_lock(&m->mutex);
    moq_session_t *s = m->session;
    pthread_mutex_unlock(&m->mutex);
    return s;
}

moq_version_t moq_pico_wt_managed_negotiated_version(
    const moq_pico_wt_managed_t *m)
{
    if (!m) return (moq_version_t)0;
    moq_pico_wt_managed_t *mm = (moq_pico_wt_managed_t *)m;
    pthread_mutex_lock(&mm->mutex);
    moq_version_t v = m->negotiated;
    pthread_mutex_unlock(&mm->mutex);
    return v;
}

static bool locked_bool(const moq_pico_wt_managed_t *m, size_t which)
{
    moq_pico_wt_managed_t *mm = (moq_pico_wt_managed_t *)m;
    pthread_mutex_lock(&mm->mutex);
    bool v = which == 0 ? mm->fatal : mm->closed;
    pthread_mutex_unlock(&mm->mutex);
    return v;
}

bool moq_pico_wt_managed_is_fatal(const moq_pico_wt_managed_t *m)
{
    return m ? locked_bool(m, 0) : false;
}
bool moq_pico_wt_managed_is_closed(const moq_pico_wt_managed_t *m)
{
    return m ? locked_bool(m, 1) : false;
}
/* Graceful-drain probe for moq_endpoint_drain()'s backend vtable. Returns
 * 1 = stream output flushed and acknowledged as of a pass that began after the
 * last wake (no bridge action, no queued/ready reliable stream data or unsent
 * FIN, every stream's send half acknowledged by the peer), 0 = still draining
 * or not yet observed since the last wake, -2 = called on the network thread
 * (caller -> WRONG_STATE). The state is computed on the network thread
 * (loop_callback) and read here under the mutex; this never touches picoquic
 * from the app thread. */
int moq_pico_wt_managed_drain_state(moq_pico_wt_managed_t *m)
{
    if (!m) return 0;
    pthread_mutex_lock(&m->mutex);
    if (m->network_thread_id_set &&
        pthread_equal(pthread_self(), m->network_thread_id)) {
        pthread_mutex_unlock(&m->mutex);
        return -2;
    }
    int drained = m->tx_drained ? 1 : 0;
    pthread_mutex_unlock(&m->mutex);
    return drained;
}
uint64_t moq_pico_wt_managed_fatal_code(const moq_pico_wt_managed_t *m)
{
    if (!m) return 0;
    moq_pico_wt_managed_t *mm = (moq_pico_wt_managed_t *)m;
    pthread_mutex_lock(&mm->mutex);
    uint64_t c = mm->fatal_code;
    pthread_mutex_unlock(&mm->mutex);
    return c;
}
uint64_t moq_pico_wt_managed_close_code(const moq_pico_wt_managed_t *m)
{
    if (!m) return 0;
    moq_pico_wt_managed_t *mm = (moq_pico_wt_managed_t *)m;
    pthread_mutex_lock(&mm->mutex);
    uint64_t c = mm->close_code;
    pthread_mutex_unlock(&mm->mutex);
    return c;
}
uint64_t moq_pico_wt_managed_terminal_error(const moq_pico_wt_managed_t *m)
{
    if (!m) return 0;
    moq_pico_wt_managed_t *mm = (moq_pico_wt_managed_t *)m;
    pthread_mutex_lock(&mm->mutex);
    uint64_t e = mm->terminal_error;
    pthread_mutex_unlock(&mm->mutex);
    return e;
}

int moq_pico_wt_managed_local_port(const moq_pico_wt_managed_t *m)
{
    return m ? m->port : 0;  /* configured listen/target port */
}

/* -- wake ----------------------------------------------------------- */

moq_result_t moq_pico_wt_managed_wake(moq_pico_wt_managed_t *m)
{
    if (!m) return MOQ_ERR_INVAL;
    pthread_mutex_lock(&m->mutex);
    /* Whatever the caller queued before this wake is unobserved until a pass
     * that begins after it: the cached drain state no longer stands. */
    m->drain_gen++;
    m->tx_drained = false;
    if (m->stopped || m->fatal || m->closed || m->pump_exit ||
        !m->thread_ctx) {
        pthread_mutex_unlock(&m->mutex);
        return MOQ_ERR_CLOSED;
    }
    if (m->wake_pending) {
        pthread_mutex_unlock(&m->mutex);
        return MOQ_OK;
    }
    m->wake_pending = true;
    m->wake_in_flight++;
    picoquic_network_thread_ctx_t *ctx = m->thread_ctx;
    pthread_mutex_unlock(&m->mutex);

    int rc = picoquic_wake_up_network_thread(ctx);

    pthread_mutex_lock(&m->mutex);
    m->wake_in_flight--;
    if (m->wake_in_flight == 0)
        pthread_cond_broadcast(&m->cond);
    if (rc != 0) {
        m->wake_pending = false;
        pthread_mutex_unlock(&m->mutex);
        return MOQ_ERR_INTERNAL;
    }
    pthread_mutex_unlock(&m->mutex);
    return MOQ_OK;
}

/* -- wait ----------------------------------------------------------- */

moq_result_t moq_pico_wt_managed_wait(moq_pico_wt_managed_t *m,
                                       uint64_t timeout_us)
{
    if (!m) return MOQ_ERR_INVAL;
    pthread_mutex_lock(&m->mutex);

    if (m->stopped || m->fatal || m->closed || m->pump_exit) {
        pthread_mutex_unlock(&m->mutex);
        return MOQ_ERR_CLOSED;
    }
    if (m->activity_pending) {
        m->activity_pending = false;
        pthread_mutex_unlock(&m->mutex);
        return MOQ_OK;
    }
    if (timeout_us == 0) {
        pthread_mutex_unlock(&m->mutex);
        return MOQ_DONE;
    }
    const uint64_t gen = m->activity_gen;

    struct timespec deadline = {0};
    bool has_deadline = (timeout_us != UINT64_MAX);
    if (has_deadline) {
        if (clock_gettime(CLOCK_REALTIME, &deadline) != 0) {
            pthread_mutex_unlock(&m->mutex);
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
    while (!m->activity_pending && m->activity_gen == gen && !m->stopped &&
           !m->fatal && !m->closed && !m->pump_exit) {
        int wrc = has_deadline
            ? pthread_cond_timedwait(&m->cond, &m->mutex, &deadline)
            : pthread_cond_wait(&m->cond, &m->mutex);
        if (wrc != 0) {
            wait_failed = !has_deadline || wrc != ETIMEDOUT;
            break;
        }
    }

    moq_result_t result;
    if (m->stopped || m->fatal || m->closed || m->pump_exit) {
        result = MOQ_ERR_CLOSED;
    } else if (m->activity_pending || m->activity_gen != gen) {
        /* Another waiter may have consumed the flag: the generation still
         * shows the activity this wait was blocked for. */
        m->activity_pending = false;
        result = MOQ_OK;
    } else if (wait_failed) {
        result = MOQ_ERR_INTERNAL;
    } else {
        result = MOQ_DONE;
    }
    pthread_mutex_unlock(&m->mutex);
    return result;
}

#if defined(MOQ_PICO_WT_TESTING)
/* TEST-ONLY ownership seam (absent from the shipped library, nothing exported).
 * Reports the WT CONTROL stream's callback/context binding together with the
 * adapter pointer, so a test can assert the invariant that
 * clear_all_stream_callbacks()/detach_from_picoquic() depend on: the control
 * stream's path_callback_ctx must be the ADAPTER, otherwise adapter teardown
 * cannot recognise -- and therefore cannot clear -- this callback. */
/* Classify the callback bound to the server's WT control stream. The
 * comparison happens HERE so no caller converts a function pointer through an
 * object pointer type.
 *
 * Thread contract: the caller must have joined the owning network thread
 * (moq_pico_wt_managed_stop) before calling. h3zero's stream tree is walked
 * here, which is only safe once no callback can run. */
static moq_pwt_cb_kind_t pwt_cb_kind(picohttp_post_data_cb_fn cb)
{
    if (cb == NULL)                    return MOQ_PWT_CB_NONE;
    if (cb == moq_pico_wt_callback)    return MOQ_PWT_CB_ADAPTER;
    if (cb == managed_server_wt_cb)    return MOQ_PWT_CB_FACADE;
    return MOQ_PWT_CB_OTHER;
}

static moq_pwt_ctx_kind_t pwt_ctx_kind(const moq_pico_wt_managed_t *m,
                                       const void *ctx)
{
    if (ctx == NULL)                     return MOQ_PWT_CTX_NONE;
    if (ctx == (const void *)m)          return MOQ_PWT_CTX_FACADE;
    if (ctx == (const void *)m->conn)    return MOQ_PWT_CTX_ADAPTER;
    /* a detached (freed) adapter still classifies as ADAPTER, so a binding
     * left pointing at it cannot be mistaken for "cleared". The pointer is
     * only ever COMPARED, never dereferenced. */
    if (m->test_detached_conn != NULL &&
        ctx == (const void *)m->test_detached_conn) return MOQ_PWT_CTX_ADAPTER;
    return MOQ_PWT_CTX_OTHER;
}

int moq_pico_wt_managed_test_ctrl_binding(moq_pico_wt_managed_t *m,
                                          moq_pwt_cb_kind_t  *out_cb,
                                          moq_pwt_ctx_kind_t *out_ctx)
{
    if (m == NULL) return -1;
    if (out_cb)  *out_cb  = MOQ_PWT_CB_NONE;
    if (out_ctx) *out_ctx = MOQ_PWT_CTX_NONE;
    if (!m->test_ctrl_have) return -1;

    h3zero_callback_ctx_t *h3ctx = (h3zero_callback_ctx_t *)
        picoquic_get_callback_context(m->test_ctrl_cnx);
    if (h3ctx == NULL) return 0;
    h3zero_stream_ctx_t *sc = h3zero_find_stream(h3ctx, m->test_ctrl_sid);
    if (sc == NULL) return 0;            /* stream already deleted */

    if (out_cb)  *out_cb  = pwt_cb_kind(sc->path_callback);
    if (out_ctx) *out_ctx = pwt_ctx_kind(m, sc->path_callback_ctx);
    return 1;
}

size_t moq_pico_wt_managed_test_event_count(moq_pico_wt_managed_t *m)
{ return m ? m->test_ev_n : 0; }

size_t moq_pico_wt_managed_test_event_overflow(moq_pico_wt_managed_t *m)
{ return m ? m->test_ev_overflow : 0; }

int moq_pico_wt_managed_test_event_at(moq_pico_wt_managed_t *m, size_t i,
                                      int *out_event,
                                      moq_pwt_ctx_kind_t *out_ctx)
{
    if (m == NULL || i >= m->test_ev_n) return -1;
    if (out_event) *out_event = m->test_ev[i].event;
    if (out_ctx)   *out_ctx   = pwt_ctx_kind(m, m->test_ev[i].ctx);
    return 0;
}

moq_pico_wt_conn_t *moq_pico_wt_managed_test_conn(moq_pico_wt_managed_t *m)
{ return m ? m->conn : NULL; }

picoquic_cnx_t *moq_pico_wt_managed_test_cnx(moq_pico_wt_managed_t *m)
{ return m ? m->active_cnx : NULL; }

void moq_pico_wt_managed_test_set_stage_hook(
    moq_pico_wt_managed_t *m,
    void (*fn)(moq_pico_wt_managed_t *, int, void *), void *ctx)
{
    if (!m) return;
    m->test_stage = fn;
    m->test_stage_ctx = ctx;
}

uint64_t moq_pico_wt_managed_test_drain_gen(moq_pico_wt_managed_t *m)
{
    pthread_mutex_lock(&m->mutex);
    uint64_t g = m->drain_gen;
    pthread_mutex_unlock(&m->mutex);
    return g;
}

void moq_pico_wt_managed_test_drain_facts(moq_pico_wt_managed_t *m,
                                          moq_pwt_test_drain_facts_t *out)
{
    memset(out, 0, sizeof(*out));
    if (!m || !m->active_cnx || !m->conn) return;
    moq_pico_wt_conn_t *conn = m->conn;
    out->ready = picoquic_get_cnx_state(m->active_cnx) == picoquic_state_ready;
    out->session_pending =
        moq_session_has_pending_output(moq_pico_wt_conn_session(conn));
    out->bridge_pending = moq_transport_bridge_has_outbound_pending(conn->bridge);
    out->backlog_empty = moq_pq_cnx_stream_backlog_empty(m->active_cnx);
    out->acked = moq_pq_cnx_streams_acked(m->active_cnx) != 0;
    pthread_mutex_lock(&m->mutex);
    out->gen_unchanged = m->drain_gen == m->test_pass_gen;
    pthread_mutex_unlock(&m->mutex);
}

unsigned moq_pico_wt_managed_test_connect_enqueued(moq_pico_wt_managed_t *m)
{ return m ? m->test_connect_enqueued : 0; }

unsigned moq_pico_wt_managed_test_connect_left_pending(moq_pico_wt_managed_t *m)
{ return m ? m->test_connect_left_pending : 0; }

const char *moq_pico_wt_managed_test_connect_authority(moq_pico_wt_managed_t *m)
{ return m ? m->test_connect_authority : ""; }

const char *moq_pico_wt_managed_test_connect_sni(moq_pico_wt_managed_t *m)
{ return m ? m->test_connect_sni : ""; }

const char *moq_pico_wt_managed_test_connect_path(moq_pico_wt_managed_t *m)
{ return m ? m->test_connect_path : ""; }

const moq_connection_target_t *moq_pico_wt_managed_test_target(
    moq_pico_wt_managed_t *m)
{ return m ? &m->target : NULL; }

void moq_pico_wt_managed_test_detach_conn(moq_pico_wt_managed_t *m)
{
    if (!m) return;
    pthread_mutex_lock(&m->mutex);
    moq_pico_wt_conn_t *conn = m->conn;
    m->conn = NULL;
    m->test_detached_conn = conn;      /* compared, never dereferenced */
    pthread_mutex_unlock(&m->mutex);
    /* NOT the facade teardown order: this extracts the owned pointer after
     * quiescence and invokes the exact adapter destructor, leaving m->conn
     * NULL so the facade can still be destroyed without a double free. */
    if (conn) moq_pico_wt_conn_destroy(conn);
}
#endif /* MOQ_PICO_WT_TESTING */
