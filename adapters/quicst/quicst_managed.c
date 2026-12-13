/*
 * moq_quicst_managed: raw MoQ over QUIC on quicst (client).
 *
 * Layout of this file:
 *   - streams        per-stream records (receive hold, send backlog)
 *   - endpoint ops   moq_transport_endpoint_ops_t over the quicst C API
 *   - inbound        quicst events and stream reads -> transport bridge
 *   - network thread the single thread that owns the quicst endpoint, the
 *                    bridge and the session
 *   - public API     create / stop / wake / wait / state accessors
 *
 * Threading: everything touching the quicst endpoint, the bridge or the
 * session runs on the network thread. Other threads use wake() (a quicst
 * waker plus a flag), wait() (a condition variable) and the atomic state
 * accessors.
 */
#define _GNU_SOURCE

#include <moq/rcbuf.h>
#include <moq/quicst_managed.h>

#include <moq/transport_binding.h>
#include <moq/transport_bridge.h>

#include "moq_adapter_binding.h"
#include "moq_alpn.h"

#include <quicst.h>

#include <errno.h>
#include <netdb.h>
#include <pthread.h>
#include <stdatomic.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/socket.h>
#include <time.h>

/* Unsent bytes a stream may hold before write() reports WOULD_BLOCK. An idle
 * stream takes any single write (a refusal then would never be retried). */
#define QSM_SEND_BACKLOG_MAX (1024u * 1024u)
#define QSM_READ_CHUNK 65536u
/* Drive passes per loop turn before yielding to wait for the transport. */
#define QSM_MAX_PASSES 8

typedef struct qsm_stream {
    struct qsm_stream *next;
    uint64_t id;
    bool bidi;
    bool local;       /* opened by us */
    /* receive */
    bool readable;    /* the engine may have bytes (or a FIN) for us */
    bool paused;      /* bridge asked us to stop reading until it drains */
    bool fin_fed;     /* the bridge took this stream's FIN */
    bool rx_done;     /* reset by the peer, or fin_fed */
    uint8_t *held;    /* a chunk the bridge refused (INPUT_NOT_CONSUMED) */
    size_t held_len;
    bool held_fin;
    bool has_held;
    moq_transport_uni_prefix_t uni_prefix; /* stream type bytes of a peer uni stream */
    /* send */
    uint8_t *tx;      /* backlog the engine has not taken yet */
    size_t tx_len;
    size_t tx_off;
    size_t tx_cap;
    bool fin_pending; /* FIN to send once the backlog empties */
    bool tx_done;     /* FIN sent or send half reset */
    uint64_t total_in; /* bytes the bridge handed us on this stream */
} qsm_stream_t;

struct moq_quicst_managed {
    moq_alloc_t alloc;
    moq_quicst_managed_cfg_t cfg;
    char *host;
    char *sni;
    char *ca_file;
    char *alpn;
    char *wt_path;
    char *wt_origin;
    char *wt_protocols;        /* NULL, or the offer with no whitespace */
    moq_connection_target_t target;
    uint8_t *target_bytes;
    size_t target_bytes_len;
    bool has_target;

    qs_endpoint *ep;
    qs_waker *waker;
    uint64_t conn;
    uint16_t local_port;

    moq_session_t *session;
    moq_transport_bridge_t *bridge;
    qsm_stream_t *streams;

    bool connected;
    bool started;
    bool ctrl_latched;
    uint64_t ctrl_id;
    uint64_t dgram_max;
    bool close_fed;
    bool close_seen;
    bool close_clean;
    uint64_t close_code;
    bool in_pump;
    bool pump_exit;

    /* Server side: a connection the listener accepted shares its endpoint and thread. */
    struct moq_quicst_listener *lis;
    bool accepted;             /* handed to the application; the pump runs only after */
    atomic_bool app_stop;      /* the application is done with it */
    atomic_bool detached;      /* the listener no longer touches it */
    atomic_bool dead;          /* endpoint calls are over (ops must not reach quicst) */
    struct moq_quicst_managed *lnext;  /* the listener's list of live connections */
    struct moq_quicst_managed *anext;  /* the accept queue */

    pthread_t thread;
    bool thread_started;
    pthread_mutex_t mu;
    pthread_cond_t cv;
    bool activity_pending;     /* guarded by mu */
    atomic_bool wake_flag;
    atomic_bool stop_flag;
    atomic_bool terminal;
    atomic_bool fatal;
    atomic_uint_fast64_t fatal_code;
    atomic_bool closed;
    atomic_bool flushed;       /* last snapshot: no local byte/FIN/reset obligation remains */
    atomic_uint_fast64_t close_code_a;
    atomic_uint version_seen;
    bool stopped;
};

static _Thread_local const moq_quicst_managed_t *tls_in_pump;

static void moq_quicst_listener_note_wake_(struct moq_quicst_listener *l);
static moq_result_t conn_release_to_listener(moq_quicst_managed_t *m);
static void lis_conn_released(struct moq_quicst_listener *l);

static uint64_t qsm_now_us(void)
{
    struct timespec ts;

    clock_gettime(CLOCK_MONOTONIC, &ts);
    return (uint64_t)ts.tv_sec * 1000000u + (uint64_t)ts.tv_nsec / 1000u;
}

static char *qsm_strdup(const moq_alloc_t *a, const char *s)
{
    if (s == NULL)
        return NULL;
    size_t n = strlen(s) + 1;
    char *p = a->alloc(n, a->ctx);

    if (p != NULL)
        memcpy(p, s, n);
    return p;
}

static void qsm_strfree(const moq_alloc_t *a, char *s)
{
    if (s != NULL)
        a->free(s, strlen(s) + 1, a->ctx);
}

/* A protocol offer as quicst takes it: "a,b", without the optional spaces. */
static char *qsm_offer(const moq_alloc_t *a, const char *s)
{
    size_t n = 1;

    for (const char *p = s; *p != '\0'; p++)
        n += *p != ' ' && *p != '\t';
    char *out = a->alloc(n, a->ctx);

    if (out != NULL) {
        char *w = out;

        for (const char *p = s; *p != '\0'; p++)
            if (*p != ' ' && *p != '\t')
                *w++ = *p;
        *w = '\0';
    }
    return out;
}

/* ---- streams --------------------------------------------------------------------------- */

static qsm_stream_t *stream_find(moq_quicst_managed_t *m, uint64_t id)
{
    for (qsm_stream_t *s = m->streams; s != NULL; s = s->next)
        if (s->id == id)
            return s;
    return NULL;
}

static qsm_stream_t *stream_add(moq_quicst_managed_t *m, uint64_t id, bool local)
{
    qsm_stream_t *s = m->alloc.alloc(sizeof(*s), m->alloc.ctx);

    if (s == NULL)
        return NULL;
    memset(s, 0, sizeof(*s));
    s->id = id;
    s->local = local;
    s->bidi = (id & 0x2u) == 0;
    s->readable = !local;
    /* a stream has no receive half when it is our own unidirectional one,
     * and no send half when it is the peer's */
    if (local && !s->bidi)
        s->rx_done = true;
    if (!local && !s->bidi)
        s->tx_done = true;
    s->next = m->streams;
    m->streams = s;
    return s;
}

static void stream_release(moq_quicst_managed_t *m, qsm_stream_t *s)
{
    if (s->held != NULL)
        m->alloc.free(s->held, s->held_len, m->alloc.ctx);
    if (s->tx != NULL)
        m->alloc.free(s->tx, s->tx_cap, m->alloc.ctx);
    m->alloc.free(s, sizeof(*s), m->alloc.ctx);
}

/* Forget a stream once nothing more can happen on it. */
static void stream_maybe_free(moq_quicst_managed_t *m, qsm_stream_t *s)
{
    if (!s->rx_done || !s->tx_done || s->has_held || s->tx_len > s->tx_off)
        return;
    for (qsm_stream_t **pp = &m->streams; *pp != NULL; pp = &(*pp)->next) {
        if (*pp == s) {
            *pp = s->next;
            stream_release(m, s);
            return;
        }
    }
}

static bool tx_reserve(moq_quicst_managed_t *m, qsm_stream_t *s, size_t extra)
{
    size_t live = s->tx_len - s->tx_off;

    if (s->tx_off > 0 && s->tx_off == s->tx_len) {
        s->tx_len = s->tx_off = 0;
    } else if (s->tx_off > 0 && s->tx_len + extra > s->tx_cap) {
        memmove(s->tx, s->tx + s->tx_off, live);
        s->tx_len = live;
        s->tx_off = 0;
    }
    if (s->tx_len + extra <= s->tx_cap)
        return true;
    size_t cap = s->tx_cap ? s->tx_cap : 4096;

    while (cap < s->tx_len + extra)
        cap *= 2;
    uint8_t *p = m->alloc.alloc(cap, m->alloc.ctx);

    if (p == NULL)
        return false;
    if (s->tx != NULL) {
        memcpy(p, s->tx, s->tx_len);
        m->alloc.free(s->tx, s->tx_cap, m->alloc.ctx);
    }
    s->tx = p;
    s->tx_cap = cap;
    return true;
}

/* Hand as much backlog as the engine takes; then the FIN if it is due. */
static void stream_flush(moq_quicst_managed_t *m, qsm_stream_t *s)
{
    if (s->tx_done)
        return;
    while (s->tx_len > s->tx_off) {
        int64_t n = qs_stream_write(m->ep, m->conn, s->id, s->tx + s->tx_off,
                                    s->tx_len - s->tx_off);
        if (n <= 0)
            break;
        s->tx_off += (size_t)n;
    }
    if (s->tx_len == s->tx_off && s->tx_cap > 64 * 1024 && s->tx != NULL) {
        /* do not keep a large buffer for an idle stream */
        m->alloc.free(s->tx, s->tx_cap, m->alloc.ctx);
        s->tx = NULL;
        s->tx_cap = 0;
        s->tx_len = s->tx_off = 0;
    }
    if (s->fin_pending && s->tx_len == s->tx_off) {
        if (qs_stream_finish(m->ep, m->conn, s->id) == QS_OK) {
            s->fin_pending = false;
            s->tx_done = true;
        }
    }
}

/* ---- endpoint ops ---------------------------------------------------------------------- */

static moq_transport_result_t ep_open(void *ctx, bool bidi, uint64_t *out)
{
    moq_quicst_managed_t *m = ctx;

    if (atomic_load(&m->dead))
        return MOQ_TRANSPORT_ERROR;
    uint64_t id = 0;
    int rc = qs_stream_open(m->ep, m->conn, bidi ? 1 : 0, &id);

    if (rc == QS_ERR_AGAIN)
        return MOQ_TRANSPORT_WOULD_BLOCK;
    if (rc != QS_OK)
        return MOQ_TRANSPORT_ERROR;
    if (stream_add(m, id, true) == NULL)
        return MOQ_TRANSPORT_ERROR;
    *out = id;
    return MOQ_TRANSPORT_OK;
}

static moq_transport_result_t ep_open_uni(void *ctx, uint64_t *out)
{
    return ep_open(ctx, false, out);
}

static moq_transport_result_t ep_open_bidi(void *ctx, uint64_t *out)
{
    return ep_open(ctx, true, out);
}

/* Keep what the engine did not take: it goes out from the backlog when there is room. */
static bool tx_append(moq_quicst_managed_t *m, qsm_stream_t *s,
                      const uint8_t *data, size_t len)
{
    if (len == 0)
        return true;
    if (!tx_reserve(m, s, len))
        return false;
    memcpy(s->tx + s->tx_len, data, len);
    s->tx_len += len;
    return true;
}

static moq_transport_result_t ep_write(void *ctx, uint64_t id,
                                       const uint8_t *data, size_t len,
                                       bool fin)
{
    moq_quicst_managed_t *m = ctx;

    if (atomic_load(&m->dead))
        return MOQ_TRANSPORT_ERROR;
    qsm_stream_t *s = stream_find(m, id);

    if (s == NULL || s->tx_done || s->fin_pending)
        return MOQ_TRANSPORT_ERROR;
    size_t backlog = s->tx_len - s->tx_off;

    /* All-or-nothing: a busy stream refuses once its backlog is full; an
     * idle one takes any single write. */
    if (len > 0 && backlog >= QSM_SEND_BACKLOG_MAX)
        return MOQ_TRANSPORT_WOULD_BLOCK;
    size_t off = 0;

    if (backlog == 0) {
        while (off < len) {
            int64_t n = qs_stream_write(m->ep, m->conn, id, data + off, len - off);

            if (n < 0)
                return MOQ_TRANSPORT_ERROR;
            if (n == 0)
                break;
            off += (size_t)n;
        }
    }
    if (off < len && !tx_append(m, s, data + off, len - off))
        return MOQ_TRANSPORT_ERROR;
    s->total_in += len;
    if (fin)
        s->fin_pending = true;
    stream_flush(m, s);
    return MOQ_TRANSPORT_OK;
}

static moq_transport_result_t ep_reset_stream(void *ctx, uint64_t id,
                                              uint64_t code)
{
    moq_quicst_managed_t *m = ctx;

    if (atomic_load(&m->dead))
        return MOQ_TRANSPORT_ERROR;
    qsm_stream_t *s = stream_find(m, id);
    int rc = qs_stream_reset(m->ep, m->conn, id, code);

    /* Already finished or forgotten: reset is idempotent. */
    if (rc != QS_OK && rc != QS_ERR_STREAM_CLOSED && rc != QS_ERR_NOT_FOUND)
        return MOQ_TRANSPORT_ERROR;
    if (s != NULL) {
        s->tx_len = s->tx_off = 0;
        s->fin_pending = false;
        s->tx_done = true;
    }
    return MOQ_TRANSPORT_OK;
}

/* Reliable reset: the first `reliable_size` bytes still arrive. They must be inside the engine
 * before it can promise them, so a backlog that has not reached that point yet is a WOULD_BLOCK
 * the bridge retries. DROPPED when the peer did not offer the extension (plain reset follows). */
static moq_transport_result_t ep_reset_stream_at(void *ctx, uint64_t id,
                                                 uint64_t code,
                                                 uint64_t reliable_size)
{
    moq_quicst_managed_t *m = ctx;

    if (atomic_load(&m->dead))
        return MOQ_TRANSPORT_ERROR;
    qsm_stream_t *s = stream_find(m, id);

    if (s == NULL || s->tx_done)
        return MOQ_TRANSPORT_DROPPED;
    stream_flush(m, s);
    uint64_t in_engine = s->total_in - (uint64_t)(s->tx_len - s->tx_off);

    if (in_engine < reliable_size)
        return MOQ_TRANSPORT_WOULD_BLOCK;
    int rc = qs_stream_reset_at(m->ep, m->conn, id, code, reliable_size);

    if (rc == QS_ERR_STATE)
        return MOQ_TRANSPORT_DROPPED;
    if (rc != QS_OK)
        return MOQ_TRANSPORT_ERROR;
    s->tx_len = s->tx_off = 0;
    s->fin_pending = false;
    s->tx_done = true;
    return MOQ_TRANSPORT_OK;
}

/* Payloads at least this large are handed to the engine by reference; smaller ones are copied,
 * which costs less than tracking a reference. */
#define QSM_SHARE_MIN 4096

static void qsm_payload_release(void *ctx, const uint8_t *data, size_t len)
{
    (void)data;
    (void)len;
    moq_rcbuf_decref(ctx);
}

/* Like ep_write for a reference-counted payload, without copying it into the stream: the engine
 * holds a reference until the peer acknowledges the bytes, the stream is reset or the connection
 * closes. All engine calls, and therefore every release, happen on the thread that owns the
 * connection, which keeps the rcbuf within its shard. */
static moq_transport_result_t ep_write_payload(void *ctx, uint64_t id,
                                               moq_rcbuf_t *buf, bool fin)
{
    moq_quicst_managed_t *m = ctx;
    const uint8_t *data = moq_rcbuf_data(buf);
    size_t len = moq_rcbuf_len(buf);

    if (len < QSM_SHARE_MIN)
        return ep_write(ctx, id, data, len, fin);
    if (atomic_load(&m->dead))
        return MOQ_TRANSPORT_ERROR;
    qsm_stream_t *s = stream_find(m, id);

    if (s == NULL || s->tx_done || s->fin_pending)
        return MOQ_TRANSPORT_ERROR;
    size_t backlog = s->tx_len - s->tx_off;

    if (backlog >= QSM_SEND_BACKLOG_MAX)
        return MOQ_TRANSPORT_WOULD_BLOCK;
    size_t off = 0;

    if (backlog == 0) {
        qs_buf *shared = qs_buf_wrap(data, len, qsm_payload_release,
                                     moq_rcbuf_incref(buf));

        if (shared == NULL) {
            moq_rcbuf_decref(buf);
        } else {
            while (off < len) {
                int64_t n = qs_stream_write_shared(m->ep, m->conn, id, shared,
                                                   off, len - off);

                if (n < 0) {
                    qs_buf_free(shared);
                    return MOQ_TRANSPORT_ERROR;
                }
                if (n == 0)
                    break;
                off += (size_t)n;
            }
            qs_buf_free(shared);
        }
    }
    if (off < len && !tx_append(m, s, data + off, len - off))
        return MOQ_TRANSPORT_ERROR;
    s->total_in += len;
    if (fin)
        s->fin_pending = true;
    stream_flush(m, s);
    return MOQ_TRANSPORT_OK;
}

/* Drop whatever is held for a stream and stop reading it. */
static void rx_abandon(moq_quicst_managed_t *m, qsm_stream_t *s)
{
    if (s->held != NULL)
        m->alloc.free(s->held, s->held_len, m->alloc.ctx);
    s->held = NULL;
    s->held_len = 0;
    s->has_held = false;
    s->paused = false;
    s->readable = false;
    s->rx_done = true;
}

static moq_transport_result_t ep_stop_sending(void *ctx, uint64_t id,
                                              uint64_t code)
{
    moq_quicst_managed_t *m = ctx;

    if (atomic_load(&m->dead))
        return MOQ_TRANSPORT_ERROR;
    int rc = qs_stream_stop_sending(m->ep, m->conn, id, code);
    qsm_stream_t *s = stream_find(m, id);

    /* The bridge cancels a stream it has held too long: nothing more is delivered on it. */
    if (s != NULL && s->has_held)
        rx_abandon(m, s);

    if (rc != QS_OK && rc != QS_ERR_STREAM_CLOSED && rc != QS_ERR_NOT_FOUND &&
        rc != QS_ERR_RESET)
        return MOQ_TRANSPORT_ERROR;
    return MOQ_TRANSPORT_OK;
}

static moq_transport_result_t ep_send_datagram(void *ctx, const uint8_t *data,
                                               size_t len)
{
    moq_quicst_managed_t *m = ctx;

    if (atomic_load(&m->dead))
        return MOQ_TRANSPORT_ERROR;

    if (m->dgram_max == 0)
        return MOQ_TRANSPORT_DROPPED;
    if (len > m->dgram_max)
        return MOQ_TRANSPORT_TOO_LARGE;
    return qs_datagram_send(m->ep, m->conn, data, len) == QS_OK
               ? MOQ_TRANSPORT_OK
               : MOQ_TRANSPORT_DROPPED;
}

static size_t ep_max_datagram_size(void *ctx)
{
    moq_quicst_managed_t *m = ctx;

    return (size_t)m->dgram_max;
}

static moq_transport_result_t ep_close_transport(void *ctx, uint64_t code,
                                                 const uint8_t *reason,
                                                 size_t reason_len)
{
    moq_quicst_managed_t *m = ctx;

    if (atomic_load(&m->dead))
        return MOQ_TRANSPORT_ERROR;
    char why[128];

    if (reason_len >= sizeof(why))
        reason_len = sizeof(why) - 1;
    if (reason != NULL && reason_len > 0)
        memcpy(why, reason, reason_len);
    else
        reason_len = 0;
    why[reason_len] = '\0';
    /* A local close is orderly and carries the application's code; record it
     * first so the CLOSED event does not read as a failure. */
    if (!m->close_seen) {
        m->close_seen = true;
        m->close_clean = true;
        m->close_code = code;
    }
    return qs_conn_close(m->ep, m->conn, code, why) == QS_OK
               ? MOQ_TRANSPORT_OK
               : MOQ_TRANSPORT_ERROR;
}

static moq_transport_result_t ep_set_stream_priority(void *ctx, uint64_t id,
                                                     uint32_t key)
{
    moq_quicst_managed_t *m = ctx;

    if (atomic_load(&m->dead))
        return MOQ_TRANSPORT_ERROR;
    int rc = qs_stream_set_priority(m->ep, m->conn, id, key);

    /* A stream already gone has nothing left to schedule. */
    if (rc != QS_OK && rc != QS_ERR_NOT_FOUND && rc != QS_ERR_STREAM_CLOSED)
        return MOQ_TRANSPORT_ERROR;
    return MOQ_TRANSPORT_OK;
}

/* ---- inbound --------------------------------------------------------------------------- */

/* A failure with no bridge yet (a WebTransport session that never came to be). */
static void fail_unbound(moq_quicst_managed_t *m, uint64_t code)
{
    atomic_store(&m->fatal_code, code);
    atomic_store(&m->fatal, true);
    atomic_store(&m->terminal, true);
}

static void bridge_fail(moq_quicst_managed_t *m, uint64_t code)
{
    if (m->bridge == NULL) {
        fail_unbound(m, code);
        return;
    }
    (void)moq_transport_bridge_on_transport_error(m->bridge, code, qsm_now_us());
}

/* Deliver one chunk (and maybe the FIN) of a peer stream. */
static moq_result_t feed(moq_quicst_managed_t *m, qsm_stream_t *s,
                         const uint8_t *data, size_t len, bool fin)
{
    uint64_t now = qsm_now_us();
    moq_result_t rc;

    if (s->bidi && !moq_transport_bridge_uses_uni_control(m->bridge)) {
        if (!m->ctrl_latched && (s->id & 0x1u) == 0u) {
            m->ctrl_id = s->id;
            m->ctrl_latched = true;
        }
        if (m->ctrl_latched && s->id == m->ctrl_id)
            return moq_transport_bridge_on_peer_control_bytes(
                m->bridge, s->id, data, len, fin, now);
    }
    if (s->bidi)
        return moq_transport_bridge_on_peer_bidi_bytes(m->bridge, s->id, data,
                                                       len, fin, now);
    rc = moq_transport_bridge_on_peer_uni_prefix_bytes(
        m->bridge, s->id, &s->uni_prefix, data, len, fin, now);
    return rc;
}

static void rx_hold(moq_quicst_managed_t *m, qsm_stream_t *s,
                    const uint8_t *data, size_t len, bool fin)
{
    s->held = len ? m->alloc.alloc(len, m->alloc.ctx) : NULL;
    if (len && s->held == NULL) {
        bridge_fail(m, 0x1);
        return;
    }
    if (len)
        memcpy(s->held, data, len);
    s->held_len = len;
    s->held_fin = fin;
    s->has_held = true;
    s->paused = true;
}

/* The bridge has no room for a new peer stream and keeps no record of it: cancel it here. */
static void rx_refuse(moq_quicst_managed_t *m, qsm_stream_t *s)
{
    uint64_t code = moq_session_version(m->session) == MOQ_VERSION_DRAFT_16
                        ? MOQ_STREAM_ERROR_CANCELLED
                        : MOQ_STREAM_ERROR_EXCESSIVE_LOAD;
    uint64_t id = s->id;
    bool bidi = s->bidi;

    rx_abandon(m, s);
    if (ep_stop_sending(m, id, code) != MOQ_TRANSPORT_OK ||
        (bidi && ep_reset_stream(m, id, code) != MOQ_TRANSPORT_OK))
        bridge_fail(m, 0x1);
}

/* Pull what the engine has for a stream and give it to the bridge. */
static void stream_pump_rx(moq_quicst_managed_t *m, qsm_stream_t *s)
{
    uint8_t buf[QSM_READ_CHUNK];

    while (s->readable && !s->rx_done) {
        if (s->paused) {
            if (moq_transport_bridge_stream_has_pending(m->bridge, s->id))
                return;
            s->paused = false;
        }
        if (s->has_held) {
            moq_result_t rc = feed(m, s, s->held, s->held_len, s->held_fin);

            if (rc == MOQ_ERR_INPUT_NOT_CONSUMED) {
                s->paused = true;
                return;
            }
            if (rc == MOQ_BRIDGE_INGRESS_REFUSE_CANCEL) {
                rx_refuse(m, s);
                return;
            }
            bool fin = s->held_fin;

            if (s->held != NULL)
                m->alloc.free(s->held, s->held_len, m->alloc.ctx);
            s->held = NULL;
            s->held_len = 0;
            s->has_held = false;
            if (rc == MOQ_ERR_WOULD_BLOCK) {
                s->paused = true;
                if (fin) {
                    s->fin_fed = true;
                    s->rx_done = true;
                }
                return;
            }
            if (rc < 0) {
                bridge_fail(m, 0x1);
                return;
            }
            if (fin) {
                s->fin_fed = true;
                s->rx_done = true;
                return;
            }
            continue;
        }
        int fin = 0;
        int64_t n = qs_stream_read(m->ep, m->conn, s->id, buf, sizeof(buf), &fin);

        if (n == QS_ERR_RESET || n == QS_ERR_NOT_FOUND) {
            s->readable = false;
            return;
        }
        if (n < 0) {
            bridge_fail(m, 0x1);
            return;
        }
        if (n == 0 && !fin) {
            s->readable = false;
            return;
        }
        moq_result_t rc = feed(m, s, buf, (size_t)n, fin != 0);

        if (rc == MOQ_ERR_INPUT_NOT_CONSUMED) {
            rx_hold(m, s, buf, (size_t)n, fin != 0);
            return;
        }
        if (rc == MOQ_BRIDGE_INGRESS_REFUSE_CANCEL) {
            rx_refuse(m, s);
            return;
        }
        if (rc == MOQ_ERR_WOULD_BLOCK) {
            s->paused = true;
            if (fin) {
                s->fin_fed = true;
                s->rx_done = true;
            }
            return;
        }
        if (rc < 0) {
            bridge_fail(m, 0x1);
            return;
        }
        if (fin) {
            s->fin_fed = true;
            s->rx_done = true;
            return;
        }
    }
}

static void feed_datagrams(moq_quicst_managed_t *m)
{
    uint8_t buf[2048];
    int64_t n;

    while ((n = qs_datagram_recv(m->ep, m->conn, buf, sizeof(buf))) >= 0)
        (void)moq_transport_bridge_on_peer_datagram(m->bridge, buf, (size_t)n,
                                                    qsm_now_us());
}

static void refresh_datagram_limit(moq_quicst_managed_t *m)
{
    qs_conn_stats st;

    memset(&st, 0, sizeof(st));
    if (qs_conn_get_stats(m->ep, m->conn, &st) == QS_OK)
        m->dgram_max = st.max_datagram_payload;
}

static bool bind_transport(moq_quicst_managed_t *m)
{
    uint32_t known = MOQ_BINDING_HANDSHAKE_COMPLETE |
                     MOQ_BINDING_LOCAL_QUIC_DATAGRAM |
                     MOQ_BINDING_PEER_QUIC_DATAGRAM |
                     MOQ_BINDING_DATAGRAM_SEND | MOQ_BINDING_DATAGRAM_RECEIVE;
    uint32_t supported = MOQ_BINDING_HANDSHAKE_COMPLETE |
                         MOQ_BINDING_LOCAL_QUIC_DATAGRAM |
                         MOQ_BINDING_DATAGRAM_RECEIVE;

    refresh_datagram_limit(m);
    if (m->dgram_max > 0)
        supported |= MOQ_BINDING_PEER_QUIC_DATAGRAM | MOQ_BINDING_DATAGRAM_SEND;
    moq_result_t rc = moq_adapter_bind_session(
        m->session,
        m->cfg.webtransport ? MOQ_BINDING_WEBTRANSPORT_H3 : MOQ_BINDING_RAW_QUIC,
        known, supported,
        m->has_target ? &m->target : NULL);

    if (rc == MOQ_OK)
        return true;
    bridge_fail(m, rc == MOQ_ERR_UNSUPPORTED ? 0x3 : 0x1);
    return false;
}

static moq_result_t build_session(moq_quicst_managed_t *m, moq_version_t version);

/* The server accepted the session: its protocol choice settles the MoQ version. */
static bool wt_session_accepted(moq_quicst_managed_t *m)
{
    moq_version_t version = m->cfg.version;

    if (m->wt_protocols != NULL) {
        char chosen[64];
        int n = qs_wt_get(m->ep, m->conn, QS_WT_PROTOCOL, chosen, sizeof(chosen));

        /* quicst has already refused a choice that was not offered */
        if (n <= 0 || (size_t)n >= sizeof(chosen) ||
            !moq_alpn_to_version(chosen, (size_t)n, &version)) {
            fail_unbound(m, 0);
            (void)qs_conn_close(m->ep, m->conn, 0, "no usable WebTransport protocol");
            return false;
        }
    }
    if (build_session(m, version) != MOQ_OK) {
        fail_unbound(m, 0);
        (void)qs_conn_close(m->ep, m->conn, 0, "");
        return false;
    }
    return true;
}

static void handle_event(moq_quicst_managed_t *m, const qs_event *ev)
{
    qsm_stream_t *s;

    switch (ev->kind) {
    case QS_EV_CONNECTED:
        m->connected = true;
        if (!m->started) {
            if (m->cfg.webtransport && !wt_session_accepted(m))
                break;
            m->started = true;
            if (!bind_transport(m))
                break;
            (void)moq_session_start(m->session, qsm_now_us());
        }
        break;
    case QS_EV_STREAM_OPENED:
        if (stream_find(m, ev->stream) == NULL &&
            stream_add(m, ev->stream, false) == NULL)
            bridge_fail(m, 0x1);
        break;
    case QS_EV_STREAM_READABLE:
        s = stream_find(m, ev->stream);
        if (s == NULL && (ev->stream & 0x1u) != 0)
            s = stream_add(m, ev->stream, false); /* opened and written at once */
        if (s != NULL)
            s->readable = true;
        break;
    case QS_EV_STREAM_RESET:
        (void)moq_transport_bridge_on_peer_stream_reset(
            m->bridge, ev->stream, ev->code, qsm_now_us());
        s = stream_find(m, ev->stream);
        if (s != NULL) {
            s->rx_done = true;
            s->readable = false;
            if (s->has_held) {
                m->alloc.free(s->held, s->held_len, m->alloc.ctx);
                s->held = NULL;
                s->held_len = 0;
                s->has_held = false;
            }
        }
        break;
    case QS_EV_STREAM_STOPPED:
        (void)moq_transport_bridge_on_peer_stop_sending(
            m->bridge, ev->stream, ev->code, qsm_now_us());
        break;
    case QS_EV_DATAGRAM:
        feed_datagrams(m);
        break;
    case QS_EV_STREAM_COMMITTED:
        /* The peer acknowledged every byte through the FIN: the bridge may retire the
         * mapping it kept so a late reset could still reach the stream. */
        (void)moq_transport_bridge_on_local_stream_committed(
            m->bridge, ev->stream, qsm_now_us());
        break;
    case QS_EV_STREAM_DRAINED:
        /* The engine's send queue for the stream emptied (not an acknowledgment): the bridge
         * lets the next write re-key it, or drops it from the send order after its FIN. */
        moq_transport_bridge_on_stream_drained(m->bridge, ev->stream);
        break;
    case QS_EV_STREAM_CLOSED:
        /* Finished in both directions. Not reported once the connection is going away:
         * that is the connection's terminal, not a per-stream completion. */
        if (!m->close_seen)
            (void)moq_transport_bridge_on_peer_stream_terminal(
                m->bridge, ev->stream, qsm_now_us());
        break;
    case QS_EV_CLOSED:
        if (!m->close_seen) {
            m->close_seen = true;
            /* An application close (either side) is orderly: the session layer
             * judges the code. Anything else is a transport failure. */
            m->close_clean = (ev->flags & QS_FLAG_APP) != 0;
            m->close_code = ev->code;
        }
        break;
    default:
        break;
    }
}

static void feed_close(moq_quicst_managed_t *m)
{
    if (!m->close_seen || m->close_fed)
        return;
    m->close_fed = true;
    if (m->close_clean) {
        (void)moq_transport_bridge_on_transport_close(
            m->bridge, m->close_code, qsm_now_us());
        atomic_store(&m->close_code_a, m->close_code);
        atomic_store(&m->closed, true);
    } else {
        (void)moq_transport_bridge_on_transport_error(
            m->bridge, m->close_code, qsm_now_us());
    }
}

/* Reap streams that finished in both directions. */
static void sweep_streams(moq_quicst_managed_t *m)
{
    qsm_stream_t *s = m->streams;

    while (s != NULL) {
        qsm_stream_t *next = s->next;

        stream_maybe_free(m, s);
        s = next;
    }
}

/* One round of work between the engine and the bridge. */
static void drive_conn(moq_quicst_managed_t *m)
{
    if (m->bridge == NULL) {
        /* closed before there was a session to tell: refused, or never connected */
        if (m->close_seen && !m->close_fed) {
            m->close_fed = true;
            fail_unbound(m, 0);
        }
        return;
    }
    if (m->connected)
        refresh_datagram_limit(m);
    for (qsm_stream_t *s = m->streams; s != NULL; s = s->next) {
        if (s->readable && !s->rx_done)
            stream_pump_rx(m, s);
        stream_flush(m, s);
    }
    feed_close(m);
    (void)moq_transport_bridge_service(m->bridge, qsm_now_us());
    sweep_streams(m);
}

/* A client owns its endpoint: drain every event, then work. */
static void drive(moq_quicst_managed_t *m)
{
    qs_event ev;

    while (qs_next_event(m->ep, &ev))
        handle_event(m, &ev);
    drive_conn(m);
}

/* ---- network thread -------------------------------------------------------------------- */

static void note_activity(moq_quicst_managed_t *m)
{
    pthread_mutex_lock(&m->mu);
    m->activity_pending = true;
    pthread_cond_broadcast(&m->cv);
    pthread_mutex_unlock(&m->mu);
}

static void latch_terminal(moq_quicst_managed_t *m)
{
    if (m->bridge == NULL)
        return;
    if (moq_transport_bridge_is_fatal(m->bridge)) {
        atomic_store(&m->fatal_code, moq_transport_bridge_fatal_code(m->bridge));
        atomic_store(&m->fatal, true);
    }
    if (moq_transport_bridge_is_closed(m->bridge)) {
        atomic_store(&m->close_code_a, moq_transport_bridge_close_code(m->bridge));
        atomic_store(&m->closed, true);
    }
    if (moq_transport_bridge_is_terminal(m->bridge))
        atomic_store(&m->terminal, true);
    if (m->started && moq_session_state(m->session) == MOQ_SESS_ESTABLISHED)
        atomic_store(&m->version_seen, (unsigned)moq_session_version(m->session));
}

/* Whether anything accepted for sending is still unfinished: session output, bridge actions
 * the engine refused, per-stream backlog and FINs, or bytes/FINs/resets the peer has not
 * acknowledged. Network thread only; the result is published for poll_flush. */
static void note_flush(moq_quicst_managed_t *m)
{
    bool flushed = false;

    if (m->started && m->connected && !atomic_load(&m->terminal) &&
        !moq_session_has_pending_output(m->session) &&
        !moq_transport_bridge_has_outbound_pending(m->bridge)) {
        flushed = true;
        for (const qsm_stream_t *s = m->streams; s != NULL; s = s->next)
            if (s->local && !s->tx_done && (s->tx_len > s->tx_off || s->fin_pending)) {
                flushed = false;
                break;
            }
        if (flushed && !m->close_seen)
            flushed = qs_conn_flushed(m->ep, m->conn) == 1;
    }
    atomic_store(&m->flushed, flushed);
}

static uint64_t next_wait_ms(moq_quicst_managed_t *m, bool busy)
{
    uint64_t now = qsm_now_us();
    uint64_t until = UINT64_MAX;
    uint64_t d;

    if (busy)
        return 0;
    if (m->started) {
        d = moq_session_next_deadline_us(m->session);
        if (d != UINT64_MAX && d < until)
            until = d;
    }
    if (m->cfg.app_deadline_us != NULL) {
        d = m->cfg.app_deadline_us(m->cfg.app_deadline_ctx);
        if (d < until)
            until = d;
    }
    if (m->bridge != NULL &&
        (moq_transport_bridge_has_outbound_pending(m->bridge) ||
         moq_transport_bridge_has_pending(m->bridge))) {
        /* retry blocked work soon; acks and timers wake us earlier */
        uint64_t soon = now + 2000;

        if (soon < until)
            until = soon;
    }
    if (until == UINT64_MAX)
        return 200;                  /* bound the worst case of a missed wake */
    if (until <= now)
        return 0;
    uint64_t ms = (until - now + 999) / 1000;

    return ms > 200 ? 200 : ms;
}

/* Work between the engine and one connection's bridge and pump, repeated while it makes
 * progress. Returns true if more is due at once. `events`: a client drains its endpoint's events
 * on every pass; a listener has dispatched them already. */
static bool run_passes(moq_quicst_managed_t *m, bool events)
{
    bool busy = false;

    for (int pass = 0; pass < QSM_MAX_PASSES; pass++) {
        if (events)
            drive(m);
        else
            drive_conn(m);
        latch_terminal(m); /* the pump reads the version and terminal state */
        uint64_t token = m->bridge != NULL
            ? moq_transport_bridge_event_progress_token(m->bridge) : 0;

        if (m->lis == NULL || m->accepted) {
            m->in_pump = true;
            tls_in_pump = m;
            int stop = m->cfg.on_pump(m, qsm_now_us(), m->cfg.user_ctx);

            tls_in_pump = NULL;
            m->in_pump = false;
            if (stop)
                m->pump_exit = true;
        }
        if (m->bridge != NULL)
            (void)moq_transport_bridge_service(m->bridge, qsm_now_us());
        latch_terminal(m);
        note_flush(m);
        note_activity(m);
        if (m->pump_exit)
            break;
        /* Pump again only if the cycle moved events and some remain: an
         * application that does not drain its events moves none, so this
         * cannot spin. */
        if (atomic_load(&m->wake_flag) ||
            (m->bridge != NULL &&
             token != moq_transport_bridge_event_progress_token(m->bridge) &&
             moq_transport_bridge_has_events(m->bridge))) {
            busy = true;
            continue;
        }
        break;
    }
    if (m->pump_exit) {
        atomic_store(&m->terminal, true);
        note_activity(m);
    }
    return busy;
}

static void *network_main(void *arg)
{
    moq_quicst_managed_t *m = arg;
    bool busy = true;

    while (!atomic_load(&m->stop_flag)) {
        int timeout = (int)next_wait_ms(m, busy);

        if (atomic_exchange(&m->wake_flag, false))
            timeout = 0;
        if (qs_poll(m->ep, timeout) < 0) {
            bridge_fail(m, 0x1);
            latch_terminal(m);
            note_activity(m);
            break;
        }
        busy = run_passes(m, true);
        if (m->pump_exit)
            break;
    }
    /* Leave the connection orderly if it is still up, and let the close go out. */
    if (m->connected && !m->close_seen)
        (void)qs_conn_close(m->ep, m->conn, 0, "");
    for (int i = 0; i < 3; i++)
        (void)qs_poll(m->ep, 0);
    latch_terminal(m);
    note_activity(m);
    return NULL;
}

/* ---- create / stop / destroy ------------------------------------------------------------ */

static void free_all(moq_quicst_managed_t *m)
{
    while (m->streams != NULL) {
        qsm_stream_t *s = m->streams;

        m->streams = s->next;
        stream_release(m, s);
    }
    if (m->bridge != NULL)
        moq_transport_bridge_destroy(m->bridge);
    if (m->session != NULL)
        moq_session_destroy(m->session);
    if (m->lis == NULL && m->waker != NULL)
        qs_waker_free(m->waker);
    if (m->lis == NULL && m->ep != NULL)
        qs_endpoint_free(m->ep);
    if (m->target_bytes != NULL)
        m->alloc.free(m->target_bytes, m->target_bytes_len, m->alloc.ctx);
    qsm_strfree(&m->alloc, m->host);
    qsm_strfree(&m->alloc, m->sni);
    qsm_strfree(&m->alloc, m->ca_file);
    qsm_strfree(&m->alloc, m->alpn);
    qsm_strfree(&m->alloc, m->wt_path);
    qsm_strfree(&m->alloc, m->wt_origin);
    qsm_strfree(&m->alloc, m->wt_protocols);
    pthread_cond_destroy(&m->cv);
    pthread_mutex_destroy(&m->mu);
    moq_alloc_t a = m->alloc;

    a.free(m, sizeof(*m), a.ctx);
}

/* The MoQ session and its transport bridge, for the version the ALPN settled on. */
static moq_result_t build_session(moq_quicst_managed_t *m, moq_version_t version)
{
    moq_session_cfg_t scfg;

    moq_session_cfg_init_sized(&scfg, sizeof(scfg), &m->alloc,
                               m->cfg.perspective);
    scfg.version = version;
    if (m->cfg.send_request_capacity)
        scfg.send_request_capacity = 1;
    if (m->cfg.initial_request_capacity != 0)
        scfg.initial_request_capacity = m->cfg.initial_request_capacity;
    if (moq_session_create(&scfg, qsm_now_us(), &m->session) < 0)
        return MOQ_ERR_INTERNAL;
    static const moq_transport_endpoint_ops_t zero_ops;
    static moq_transport_endpoint_ops_t ops;

    ops = zero_ops;
    ops.struct_size = sizeof(ops);
    ops.capabilities = MOQ_TRANSPORT_CAP_DATAGRAM | MOQ_TRANSPORT_CAP_HOLD_INPUT |
                       MOQ_TRANSPORT_CAP_HOLD_BIDI_INPUT |
                       MOQ_TRANSPORT_CAP_COMMIT_REPORT |
                       MOQ_TRANSPORT_CAP_RELIABLE_RESET |
                       MOQ_TRANSPORT_CAP_STREAM_DRAINED |
                       MOQ_TRANSPORT_CAP_WRITE_PAYLOAD;
    ops.open_uni = ep_open_uni;
    ops.open_bidi = ep_open_bidi;
    ops.write = ep_write;
    ops.write_payload = ep_write_payload;
    ops.reset_stream = ep_reset_stream;
    ops.stop_sending = ep_stop_sending;
    ops.send_datagram = ep_send_datagram;
    ops.max_datagram_size = ep_max_datagram_size;
    ops.close_transport = ep_close_transport;
    ops.set_stream_priority = ep_set_stream_priority;
    ops.reset_stream_at = ep_reset_stream_at;
    moq_transport_bridge_cfg_t bcfg;

    moq_transport_bridge_cfg_init_sized(&bcfg, sizeof(bcfg), &m->alloc);
    return moq_transport_bridge_create(&bcfg, m->session, &ops, m, &m->bridge);
}

/* Resolve host:port to numeric text for quicst (which takes addresses). */
static bool resolve(const char *host, uint16_t port, char *out, size_t cap,
                    bool *v6)
{
    struct addrinfo hints, *res = NULL;
    char portstr[8];
    char ip[64];
    bool ok = false;

    memset(&hints, 0, sizeof(hints));
    hints.ai_socktype = SOCK_DGRAM;
    hints.ai_family = AF_UNSPEC;
    snprintf(portstr, sizeof(portstr), "%u", (unsigned)port);
    if (getaddrinfo(host, portstr, &hints, &res) != 0 || res == NULL)
        return false;
    /* prefer IPv4: the common relay deployment and the least surprising on
     * hosts without IPv6 routes */
    struct addrinfo *pick = res;

    for (struct addrinfo *a = res; a != NULL; a = a->ai_next)
        if (a->ai_family == AF_INET) {
            pick = a;
            break;
        }
    if (getnameinfo(pick->ai_addr, pick->ai_addrlen, ip, sizeof(ip), NULL, 0,
                    NI_NUMERICHOST) == 0) {
        int n;

        *v6 = pick->ai_family == AF_INET6;
        n = snprintf(out, cap, *v6 ? "[%s]:%u" : "%s:%u", ip, (unsigned)port);
        ok = n > 0 && (size_t)n < cap;
    }
    freeaddrinfo(res);
    return ok;
}

void moq_quicst_managed_cfg_init(moq_quicst_managed_cfg_t *cfg)
{
    if (cfg == NULL)
        return;
    memset(cfg, 0, sizeof(*cfg));
    cfg->struct_size = (uint32_t)sizeof(*cfg);
    cfg->perspective = MOQ_PERSPECTIVE_CLIENT;
}

moq_result_t moq_quicst_managed_create(const moq_quicst_managed_cfg_t *cfg,
                                       moq_quicst_managed_t **out)
{
    if (cfg == NULL || out == NULL || cfg->alloc == NULL ||
        cfg->on_pump == NULL || cfg->host == NULL || cfg->host[0] == '\0' ||
        cfg->struct_size < sizeof(*cfg))
        return MOQ_ERR_INVAL;
    if (cfg->perspective != MOQ_PERSPECTIVE_CLIENT)
        return MOQ_ERR_UNSUPPORTED;
    *out = NULL;
    moq_version_t version = cfg->version ? cfg->version : (moq_version_t)16;
    const char *alpn = moq_alpn_for_version(version);

    if (alpn == NULL)
        return MOQ_ERR_UNSUPPORTED;

    moq_quicst_managed_t *m = cfg->alloc->alloc(sizeof(*m), cfg->alloc->ctx);

    if (m == NULL)
        return MOQ_ERR_NOMEM;
    memset(m, 0, sizeof(*m));
    m->alloc = *cfg->alloc;
    m->cfg = *cfg;
    m->cfg.alloc = &m->alloc;
    m->cfg.version = version;
    pthread_mutex_init(&m->mu, NULL);
    pthread_cond_init(&m->cv, NULL);
    atomic_init(&m->wake_flag, false);
    atomic_init(&m->stop_flag, false);
    atomic_init(&m->terminal, false);
    atomic_init(&m->fatal, false);
    atomic_init(&m->closed, false);
    atomic_init(&m->fatal_code, 0);
    atomic_init(&m->close_code_a, 0);
    atomic_init(&m->version_seen, 0);
    m->host = qsm_strdup(&m->alloc, cfg->host);
    m->sni = qsm_strdup(&m->alloc, cfg->sni != NULL && cfg->sni[0] ? cfg->sni
                                                                     : cfg->host);
    m->ca_file = qsm_strdup(&m->alloc, cfg->ca_file);
    m->alpn = qsm_strdup(&m->alloc, cfg->webtransport ? "h3" : alpn);
    if (cfg->webtransport) {
        m->wt_path = qsm_strdup(&m->alloc, cfg->wt_path != NULL && cfg->wt_path[0]
                                               ? cfg->wt_path : "/moq");
        m->wt_origin = qsm_strdup(&m->alloc, cfg->wt_origin);
        if (cfg->wt_protocols != NULL)
            m->wt_protocols = qsm_offer(&m->alloc, cfg->wt_protocols);
        if (m->wt_path == NULL || (cfg->wt_origin != NULL && m->wt_origin == NULL) ||
            (cfg->wt_protocols != NULL && m->wt_protocols == NULL)) {
            free_all(m);
            return MOQ_ERR_NOMEM;
        }
        if (m->wt_protocols != NULL && m->wt_protocols[0] == '\0') {
            qsm_strfree(&m->alloc, m->wt_protocols);
            m->wt_protocols = NULL;
        }
    }
    if (m->host == NULL || m->sni == NULL || m->alpn == NULL ||
        (cfg->ca_file != NULL && m->ca_file == NULL)) {
        free_all(m);
        return MOQ_ERR_NOMEM;
    }
    /* A WebTransport session names its target; without one, it is what is dialled. */
    moq_connection_target_t dialled;
    char authority[300];
    const moq_connection_target_t *target = cfg->target;

    if (cfg->webtransport && target == NULL) {
        int n = snprintf(authority, sizeof(authority),
                         strchr(m->sni, ':') != NULL ? "[%s]:%u" : "%s:%u",
                         m->sni, (unsigned)cfg->port);

        if (n < 0 || (size_t)n >= sizeof(authority)) {
            free_all(m);
            return MOQ_ERR_INVAL;
        }
        memset(&dialled, 0, sizeof(dialled));
        dialled.struct_size = (uint32_t)sizeof(dialled);
        dialled.target_present = MOQ_BINDING_TARGET_COMPLETE;
        dialled.authority = (moq_bytes_t){ (const uint8_t *)authority, (size_t)n };
        dialled.path_query = (moq_bytes_t){ (const uint8_t *)m->wt_path,
                                            strlen(m->wt_path) };
        target = &dialled;
    }
    moq_result_t rc = moq_adapter_target_copy(&m->alloc, target,
                                              &m->target, &m->target_bytes,
                                              &m->target_bytes_len);

    if (rc != MOQ_OK) {
        free_all(m);
        return rc;
    }
    m->has_target = target != NULL;

    /* session and bridge; over WebTransport they wait for the server's answer */
    rc = cfg->webtransport ? MOQ_OK : build_session(m, version);
    if (rc != MOQ_OK) {
        free_all(m);
        return rc;
    }

    /* quicst endpoint and connection */
    qs_config qc;
    char err[256] = "";

    qs_config_default(&qc);
    qc.report_drained = 1;
    qc.alpn = m->alpn;
    qc.ca_path = m->ca_file;
    qc.insecure_skip_verify = cfg->insecure_skip_verify ? 1 : 0;
    qc.keep_alive_ms = cfg->keep_alive_interval_ms;
    if (cfg->idle_timeout_ms != 0)
        qc.idle_timeout_ms = cfg->idle_timeout_ms;
    /* MoQ opens many streams; the peer decides how many of ours it takes. */
    m->ep = qs_endpoint_new(&qc, 0, err, sizeof(err));
    if (m->ep == NULL) {
        free_all(m);
        return MOQ_ERR_INTERNAL;
    }
    char remote[160];
    bool v6 = false;

    if (!resolve(cfg->host, cfg->port, remote, sizeof(remote), &v6)) {
        free_all(m);
        return MOQ_ERR_INVAL;
    }
    if (qs_bind(m->ep, v6 ? "[::]:0" : "0.0.0.0:0") != QS_OK) {
        free_all(m);
        return MOQ_ERR_INTERNAL;
    }
    char local[96];

    if (qs_local_addr(m->ep, local, sizeof(local)) > 0) {
        const char *colon = strrchr(local, ':');

        if (colon != NULL)
            m->local_port = (uint16_t)atoi(colon + 1);
    }
    m->waker = qs_waker_new(m->ep);
    m->conn = cfg->webtransport
        ? qs_wt_connect(m->ep, remote, m->sni, m->wt_path, m->wt_origin,
                        m->wt_protocols)
        : qs_connect(m->ep, remote, m->sni);
    if (m->waker == NULL || m->conn == 0) {
        free_all(m);
        return MOQ_ERR_INTERNAL;
    }
    if (pthread_create(&m->thread, NULL, network_main, m) != 0) {
        free_all(m);
        return MOQ_ERR_INTERNAL;
    }
    m->thread_started = true;
    *out = m;
    return MOQ_OK;
}

moq_result_t moq_quicst_managed_stop(moq_quicst_managed_t *m)
{
    if (m == NULL)
        return MOQ_ERR_INVAL;
    if (tls_in_pump == m)
        return MOQ_ERR_WRONG_STATE;
    if (m->stopped)
        return MOQ_OK;
    if (m->lis != NULL)
        return conn_release_to_listener(m);
    atomic_store(&m->stop_flag, true);
    qs_waker_wake(m->waker);
    if (m->thread_started) {
        pthread_join(m->thread, NULL);
        m->thread_started = false;
    }
    m->stopped = true;
    atomic_store(&m->terminal, true);
    note_activity(m);
    return MOQ_OK;
}

void moq_quicst_managed_destroy(moq_quicst_managed_t *m)
{
    if (m == NULL)
        return;
    (void)moq_quicst_managed_stop(m);
    if (m->lis != NULL)
        lis_conn_released(m->lis);
    free_all(m);
}

moq_session_t *moq_quicst_managed_session(moq_quicst_managed_t *m)
{
    if (m == NULL || tls_in_pump != m)
        return NULL;
    return m->session;
}

moq_result_t moq_quicst_managed_wake(moq_quicst_managed_t *m)
{
    if (m == NULL)
        return MOQ_ERR_INVAL;
    if (atomic_load(&m->stop_flag) || atomic_load(&m->terminal))
        return MOQ_ERR_CLOSED;
    atomic_store(&m->wake_flag, true);
    if (m->lis != NULL)
        moq_quicst_listener_note_wake_(m->lis);
    qs_waker_wake(m->waker);
    return MOQ_OK;
}

moq_result_t moq_quicst_managed_poll_flush(const moq_quicst_managed_t *m)
{
    if (m == NULL)
        return MOQ_ERR_INVAL;
    if (tls_in_pump == m)
        return MOQ_ERR_WRONG_STATE;
    if (atomic_load(&m->stop_flag) || atomic_load(&m->terminal))
        return MOQ_ERR_CLOSED;
    return atomic_load(&m->flushed) ? MOQ_OK : MOQ_DONE;
}

moq_result_t moq_quicst_managed_wait(moq_quicst_managed_t *m,
                                     uint64_t timeout_us)
{
    if (m == NULL)
        return MOQ_ERR_INVAL;
    if (tls_in_pump == m)
        return MOQ_ERR_WRONG_STATE;
    struct timespec abs;
    bool bounded = timeout_us != UINT64_MAX;

    if (bounded) {
        clock_gettime(CLOCK_REALTIME, &abs);
        abs.tv_sec += (time_t)(timeout_us / 1000000u);
        abs.tv_nsec += (long)(timeout_us % 1000000u) * 1000;
        if (abs.tv_nsec >= 1000000000L) {
            abs.tv_sec += 1;
            abs.tv_nsec -= 1000000000L;
        }
    }
    pthread_mutex_lock(&m->mu);
    for (;;) {
        if (m->activity_pending) {
            m->activity_pending = false;
            pthread_mutex_unlock(&m->mu);
            return MOQ_OK;
        }
        if (atomic_load(&m->stop_flag) || atomic_load(&m->terminal)) {
            pthread_mutex_unlock(&m->mu);
            return MOQ_ERR_CLOSED;
        }
        if (bounded) {
            if (pthread_cond_timedwait(&m->cv, &m->mu, &abs) != 0) {
                bool activity = m->activity_pending;

                if (activity)
                    m->activity_pending = false;
                bool term = !activity && (atomic_load(&m->stop_flag) ||
                                          atomic_load(&m->terminal));
                pthread_mutex_unlock(&m->mu);
                return activity ? MOQ_OK : (term ? MOQ_ERR_CLOSED : MOQ_DONE);
            }
        } else {
            pthread_cond_wait(&m->cv, &m->mu);
        }
    }
}

bool moq_quicst_managed_is_fatal(const moq_quicst_managed_t *m)
{
    return m != NULL && atomic_load(&m->fatal);
}

uint64_t moq_quicst_managed_fatal_code(const moq_quicst_managed_t *m)
{
    return m != NULL ? (uint64_t)atomic_load(&m->fatal_code) : 0;
}

bool moq_quicst_managed_is_closed(const moq_quicst_managed_t *m)
{
    return m != NULL && atomic_load(&m->closed);
}

uint64_t moq_quicst_managed_close_code(const moq_quicst_managed_t *m)
{
    return m != NULL ? (uint64_t)atomic_load(&m->close_code_a) : 0;
}

moq_version_t moq_quicst_managed_negotiated_version(
    const moq_quicst_managed_t *m)
{
    return m != NULL ? (moq_version_t)atomic_load(&m->version_seen) : 0;
}

uint16_t moq_quicst_managed_local_port(const moq_quicst_managed_t *m)
{
    return m != NULL ? m->local_port : 0;
}

/* ---- server: listener and accepted connections --------------------------------------------- */

#define QSM_MAX_VERSIONS 8

struct moq_quicst_listener {
    moq_alloc_t alloc;
    moq_quicst_listener_cfg_t cfg;
    moq_version_t versions[QSM_MAX_VERSIONS];
    size_t nversions;
    char *alpns;
    char *cert_file;
    char *key_file;
    char *bind_addr;

    qs_endpoint *ep;
    qs_waker *waker;
    uint16_t port;

    pthread_t thread;
    bool thread_started;
    atomic_bool stop_flag;
    atomic_bool wake_any;
    bool stopped;

    /* The live connections: touched only by the network thread. */
    moq_quicst_managed_t *conns;

    pthread_mutex_t mu;        /* guards everything below */
    pthread_cond_t cv;
    moq_quicst_managed_t *aq_head, *aq_tail;
    size_t handed_out;         /* accepted by the application, not yet destroyed */
    bool activity;
};

static void moq_quicst_listener_note_wake_(moq_quicst_listener_t *l)
{
    atomic_store(&l->wake_any, true);
}

static void lis_conn_released(moq_quicst_listener_t *l)
{
    pthread_mutex_lock(&l->mu);
    if (l->handed_out > 0)
        l->handed_out--;
    pthread_mutex_unlock(&l->mu);
}

static moq_quicst_managed_t *lis_find(moq_quicst_listener_t *l, uint64_t conn)
{
    for (moq_quicst_managed_t *c = l->conns; c != NULL; c = c->lnext)
        if (c->conn == conn)
            return c;
    return NULL;
}

static void lis_unlink(moq_quicst_listener_t *l, moq_quicst_managed_t *m)
{
    for (moq_quicst_managed_t **pp = &l->conns; *pp != NULL; pp = &(*pp)->lnext)
        if (*pp == m) {
            *pp = m->lnext;
            return;
        }
}

/* The listener lets go of a connection: no endpoint call is made for it again. Everything it
 * learned is latched first, so the application still sees how it ended. */
static void lis_detach(moq_quicst_listener_t *l, moq_quicst_managed_t *m)
{
    lis_unlink(l, m);
    if (m->bridge != NULL)
        latch_terminal(m);
    atomic_store(&m->dead, true);
    atomic_store(&m->terminal, true);
    pthread_mutex_lock(&m->mu);
    atomic_store(&m->detached, true);
    m->activity_pending = true;
    pthread_cond_broadcast(&m->cv);
    pthread_mutex_unlock(&m->mu);
}

static moq_quicst_managed_t *conn_new(moq_quicst_listener_t *l, uint64_t id)
{
    moq_quicst_managed_t *m = l->alloc.alloc(sizeof(*m), l->alloc.ctx);

    if (m == NULL)
        return NULL;
    memset(m, 0, sizeof(*m));
    m->alloc = l->alloc;
    m->cfg.struct_size = (uint32_t)sizeof(m->cfg);
    m->cfg.alloc = &m->alloc;
    m->cfg.perspective = MOQ_PERSPECTIVE_SERVER;
    m->cfg.on_pump = l->cfg.on_pump;
    m->cfg.user_ctx = l->cfg.user_ctx;
    m->cfg.send_request_capacity = l->cfg.send_request_capacity;
    m->cfg.initial_request_capacity = l->cfg.initial_request_capacity;
    m->cfg.app_deadline_us = l->cfg.app_deadline_us;
    m->cfg.app_deadline_ctx = l->cfg.app_deadline_ctx;
    m->lis = l;
    m->ep = l->ep;
    m->waker = l->waker;
    m->conn = id;
    m->local_port = l->port;
    pthread_mutex_init(&m->mu, NULL);
    pthread_cond_init(&m->cv, NULL);
    atomic_init(&m->wake_flag, false);
    atomic_init(&m->stop_flag, false);
    atomic_init(&m->terminal, false);
    atomic_init(&m->fatal, false);
    atomic_init(&m->closed, false);
    atomic_init(&m->fatal_code, 0);
    atomic_init(&m->close_code_a, 0);
    atomic_init(&m->version_seen, 0);
    atomic_init(&m->detached, false);
    atomic_init(&m->dead, false);
    atomic_init(&m->app_stop, false);
    return m;
}

static void lis_dispatch(moq_quicst_listener_t *l, const qs_event *ev)
{
    moq_quicst_managed_t *c = ev->kind == QS_EV_ACCEPTED ? NULL : lis_find(l, ev->conn);

    switch (ev->kind) {
    case QS_EV_ACCEPTED:
        c = conn_new(l, ev->conn);
        if (c == NULL) {
            (void)qs_conn_close(l->ep, ev->conn, 0x1, "out of memory");
            return;
        }
        c->lnext = l->conns;
        l->conns = c;
        return;
    case QS_EV_CONNECTED: {
        char alpn[64];
        moq_version_t v = 0;

        if (c == NULL || c->bridge != NULL)
            return;
        if (qs_conn_alpn(l->ep, c->conn, alpn, sizeof(alpn)) < 0 ||
            !moq_alpn_to_version(alpn, strlen(alpn), &v) ||
            build_session(c, v) != MOQ_OK) {
            (void)qs_conn_close(l->ep, c->conn, 0x1, "no MoQ version");
            return;
        }
        handle_event(c, ev);
        pthread_mutex_lock(&l->mu);
        if (l->aq_tail != NULL)
            l->aq_tail->anext = c;
        else
            l->aq_head = c;
        l->aq_tail = c;
        l->activity = true;
        pthread_cond_broadcast(&l->cv);
        pthread_mutex_unlock(&l->mu);
        return;
    }
    case QS_EV_CLOSED:
        if (c == NULL) {
            /* one the application already let go of */
            qs_conn_release(l->ep, ev->conn);
            return;
        }
        if (c->bridge == NULL) {
            /* never got as far as a MoQ session: nobody has seen it */
            lis_unlink(l, c);
            qs_conn_release(l->ep, c->conn);
            atomic_store(&c->dead, true);
            c->lis = l; /* shared endpoint: free_all leaves it alone */
            free_all(c);
            return;
        }
        handle_event(c, ev);
        return;
    default:
        if (c != NULL && c->bridge != NULL)
            handle_event(c, ev);
        return;
    }
}

static void *listener_main(void *arg)
{
    moq_quicst_listener_t *l = arg;
    bool busy = true;

    while (!atomic_load(&l->stop_flag)) {
        uint64_t wait = 200;

        for (moq_quicst_managed_t *c = l->conns; c != NULL; c = c->lnext) {
            if (c->bridge == NULL)
                continue;
            uint64_t w = next_wait_ms(c, busy);

            if (w < wait)
                wait = w;
        }
        if (busy || atomic_exchange(&l->wake_any, false))
            wait = 0;
        if (qs_poll(l->ep, (int)wait) < 0)
            break;
        qs_event ev;

        while (qs_next_event(l->ep, &ev))
            lis_dispatch(l, &ev);
        busy = false;
        moq_quicst_managed_t *c = l->conns;

        while (c != NULL) {
            moq_quicst_managed_t *next = c->lnext;

            if (c->bridge != NULL) {
                atomic_store(&c->wake_flag, false);
                if (run_passes(c, false))
                    busy = true;
                if (atomic_load(&c->app_stop)) {
                    /* the application is done: say goodbye, let go */
                    if (!c->close_seen)
                        (void)qs_conn_close(l->ep, c->conn, 0, "");
                    lis_detach(l, c);
                } else if (c->close_fed) {
                    qs_conn_release(l->ep, c->conn);
                    lis_detach(l, c);
                }
            }
            c = next;
        }
    }
    /* Stopping: every connection is told goodbye and released from the listener. */
    for (moq_quicst_managed_t *c = l->conns; c != NULL; c = l->conns) {
        if (c->bridge == NULL) {
            lis_unlink(l, c); /* never reached the application */
            free_all(c);
            continue;
        }
        if (!c->close_seen)
            (void)qs_conn_close(l->ep, c->conn, 0, "");
        lis_detach(l, c);
    }
    for (int i = 0; i < 3; i++)
        (void)qs_poll(l->ep, 0);
    pthread_mutex_lock(&l->mu);
    l->activity = true;
    pthread_cond_broadcast(&l->cv);
    pthread_mutex_unlock(&l->mu);
    return NULL;
}

/* An accepted connection is destroyed or stopped by the application: the listener thread
 * closes it and lets go; this waits for that. */
static moq_result_t conn_release_to_listener(moq_quicst_managed_t *m)
{
    moq_quicst_listener_t *l = m->lis;

    if (!atomic_load(&m->detached)) {
        atomic_store(&m->app_stop, true);
        atomic_store(&l->wake_any, true);
        qs_waker_wake(l->waker);
        pthread_mutex_lock(&m->mu);
        while (!atomic_load(&m->detached) && !l->stopped)
            pthread_cond_wait(&m->cv, &m->mu);
        pthread_mutex_unlock(&m->mu);
    }
    m->stopped = true;
    return MOQ_OK;
}

void moq_quicst_listener_cfg_init(moq_quicst_listener_cfg_t *cfg)
{
    if (cfg == NULL)
        return;
    memset(cfg, 0, sizeof(*cfg));
    cfg->struct_size = (uint32_t)sizeof(*cfg);
}

static void lis_free(moq_quicst_listener_t *l)
{
    qsm_strfree(&l->alloc, l->alpns);
    qsm_strfree(&l->alloc, l->cert_file);
    qsm_strfree(&l->alloc, l->key_file);
    qsm_strfree(&l->alloc, l->bind_addr);
    if (l->waker != NULL)
        qs_waker_free(l->waker);
    if (l->ep != NULL)
        qs_endpoint_free(l->ep);
    pthread_cond_destroy(&l->cv);
    pthread_mutex_destroy(&l->mu);
    moq_alloc_t a = l->alloc;

    a.free(l, sizeof(*l), a.ctx);
}

moq_result_t moq_quicst_listener_create(const moq_quicst_listener_cfg_t *cfg,
                                        moq_quicst_listener_t **out)
{
    if (cfg == NULL || out == NULL || cfg->alloc == NULL ||
        cfg->on_pump == NULL || cfg->cert_file == NULL ||
        cfg->key_file == NULL || cfg->struct_size < sizeof(*cfg))
        return MOQ_ERR_INVAL;
    *out = NULL;
    moq_quicst_listener_t *l = cfg->alloc->alloc(sizeof(*l), cfg->alloc->ctx);

    if (l == NULL)
        return MOQ_ERR_NOMEM;
    memset(l, 0, sizeof(*l));
    l->alloc = *cfg->alloc;
    l->cfg = *cfg;
    l->cfg.alloc = &l->alloc;
    pthread_mutex_init(&l->mu, NULL);
    pthread_cond_init(&l->cv, NULL);
    atomic_init(&l->stop_flag, false);
    atomic_init(&l->wake_any, false);
    if (cfg->version_count == 0) {
        l->versions[0] = (moq_version_t)16;
        l->nversions = 1;
    } else {
        if (cfg->versions == NULL || cfg->version_count > QSM_MAX_VERSIONS) {
            lis_free(l);
            return MOQ_ERR_INVAL;
        }
        for (size_t i = 0; i < cfg->version_count; i++) {
            for (size_t j = 0; j < i; j++)
                if (cfg->versions[j] == cfg->versions[i]) {
                    lis_free(l);
                    return MOQ_ERR_INVAL;
                }
            l->versions[i] = cfg->versions[i];
        }
        l->nversions = cfg->version_count;
    }
    size_t cap = 1;

    for (size_t i = 0; i < l->nversions; i++) {
        const char *a = moq_alpn_for_version(l->versions[i]);

        if (a == NULL) {
            lis_free(l);
            return MOQ_ERR_UNSUPPORTED;
        }
        cap += strlen(a) + 1;
    }
    l->alpns = l->alloc.alloc(cap, l->alloc.ctx);
    if (l->alpns == NULL) {
        lis_free(l);
        return MOQ_ERR_NOMEM;
    }
    l->alpns[0] = '\0';
    for (size_t i = 0; i < l->nversions; i++) {
        if (i > 0)
            strcat(l->alpns, ",");
        strcat(l->alpns, moq_alpn_for_version(l->versions[i]));
    }
    char addr[160];
    const char *host = cfg->bind_host != NULL && cfg->bind_host[0] ? cfg->bind_host
                                                                    : "0.0.0.0";

    snprintf(addr, sizeof(addr), strchr(host, ':') != NULL ? "[%s]:%u" : "%s:%u",
             host, (unsigned)cfg->port);
    l->cert_file = qsm_strdup(&l->alloc, cfg->cert_file);
    l->key_file = qsm_strdup(&l->alloc, cfg->key_file);
    l->bind_addr = qsm_strdup(&l->alloc, addr);
    if (l->cert_file == NULL || l->key_file == NULL || l->bind_addr == NULL) {
        lis_free(l);
        return MOQ_ERR_NOMEM;
    }
    qs_config qc;
    char err[256] = "";

    qs_config_default(&qc);
    qc.report_drained = 1;
    qc.alpn = l->alpns;
    qc.cert_path = l->cert_file;
    qc.key_path = l->key_file;
    qc.retry = cfg->retry ? 1 : 0;
    qc.keep_alive_ms = cfg->keep_alive_interval_ms;
    if (cfg->idle_timeout_ms != 0)
        qc.idle_timeout_ms = cfg->idle_timeout_ms;
    l->ep = qs_endpoint_new(&qc, 1, err, sizeof(err));
    if (l->ep == NULL ||
        (cfg->struct_size >= offsetof(moq_quicst_listener_cfg_t, worker_count) + sizeof(cfg->worker_count) &&
                 cfg->worker_count > 1
             ? qs_bind_reuseport(l->ep, l->bind_addr, cfg->worker_index, cfg->worker_count)
             : qs_bind(l->ep, l->bind_addr)) != QS_OK) {
        lis_free(l);
        return MOQ_ERR_INTERNAL;
    }
    char local[96];

    if (qs_local_addr(l->ep, local, sizeof(local)) > 0) {
        const char *colon = strrchr(local, ':');

        if (colon != NULL)
            l->port = (uint16_t)atoi(colon + 1);
    }
    l->waker = qs_waker_new(l->ep);
    if (l->waker == NULL || pthread_create(&l->thread, NULL, listener_main, l) != 0) {
        lis_free(l);
        return MOQ_ERR_INTERNAL;
    }
    l->thread_started = true;
    *out = l;
    return MOQ_OK;
}

moq_result_t moq_quicst_listener_accept(moq_quicst_listener_t *l,
                                        moq_quicst_managed_t **out)
{
    if (l == NULL || out == NULL)
        return MOQ_ERR_INVAL;
    *out = NULL;
    pthread_mutex_lock(&l->mu);
    moq_quicst_managed_t *c = l->aq_head;

    if (c != NULL) {
        l->aq_head = c->anext;
        if (l->aq_head == NULL)
            l->aq_tail = NULL;
        c->anext = NULL;
        l->handed_out++;
    }
    pthread_mutex_unlock(&l->mu);
    if (c == NULL)
        return atomic_load(&l->stop_flag) ? MOQ_ERR_CLOSED : MOQ_DONE;
    c->accepted = true;
    moq_quicst_managed_wake(c); /* its first pump */
    *out = c;
    return MOQ_OK;
}

moq_result_t moq_quicst_listener_wait(moq_quicst_listener_t *l, uint64_t timeout_us)
{
    if (l == NULL)
        return MOQ_ERR_INVAL;
    struct timespec abs;
    bool bounded = timeout_us != UINT64_MAX;

    if (bounded) {
        clock_gettime(CLOCK_REALTIME, &abs);
        abs.tv_sec += (time_t)(timeout_us / 1000000u);
        abs.tv_nsec += (long)(timeout_us % 1000000u) * 1000;
        if (abs.tv_nsec >= 1000000000L) {
            abs.tv_sec += 1;
            abs.tv_nsec -= 1000000000L;
        }
    }
    pthread_mutex_lock(&l->mu);
    for (;;) {
        if (l->aq_head != NULL || l->activity) {
            l->activity = false;
            pthread_mutex_unlock(&l->mu);
            return MOQ_OK;
        }
        if (atomic_load(&l->stop_flag)) {
            pthread_mutex_unlock(&l->mu);
            return MOQ_ERR_CLOSED;
        }
        if (bounded) {
            if (pthread_cond_timedwait(&l->cv, &l->mu, &abs) != 0) {
                pthread_mutex_unlock(&l->mu);
                return MOQ_DONE;
            }
        } else {
            pthread_cond_wait(&l->cv, &l->mu);
        }
    }
}

moq_result_t moq_quicst_listener_stop(moq_quicst_listener_t *l)
{
    if (l == NULL)
        return MOQ_ERR_INVAL;
    if (l->stopped)
        return MOQ_OK;
    atomic_store(&l->stop_flag, true);
    qs_waker_wake(l->waker);
    if (l->thread_started) {
        pthread_join(l->thread, NULL);
        l->thread_started = false;
    }
    l->stopped = true;
    /* waiters on a connection that was still being closed */
    pthread_mutex_lock(&l->mu);
    pthread_cond_broadcast(&l->cv);
    pthread_mutex_unlock(&l->mu);
    return MOQ_OK;
}

moq_result_t moq_quicst_listener_destroy(moq_quicst_listener_t *l)
{
    if (l == NULL)
        return MOQ_OK;
    (void)moq_quicst_listener_stop(l);
    pthread_mutex_lock(&l->mu);
    size_t out = l->handed_out;

    pthread_mutex_unlock(&l->mu);
    if (out != 0)
        return MOQ_ERR_WRONG_STATE; /* accepted connections must be destroyed first */
    while (l->aq_head != NULL) { /* never accepted: the listener's to free */
        moq_quicst_managed_t *c = l->aq_head;

        l->aq_head = c->anext;
        free_all(c);
    }
    lis_free(l);
    return MOQ_OK;
}

uint16_t moq_quicst_listener_port(const moq_quicst_listener_t *l)
{
    return l != NULL ? l->port : 0;
}
