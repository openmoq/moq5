/*
 * moq_picoquic.c — Picoquic adapter using the shared transport bridge.
 *
 * Routes picoquic callback events to moq_transport_bridge_t inbound
 * handlers. Outbound actions are dispatched by the bridge through the
 * picoquic endpoint ops (picoquic_endpoint.c).
 *
 * The bridge owns: stream mapping, pending state (outbound + inbound),
 * tombstones, close/drain semantics, and service ordering.
 * This file owns: picoquic callback routing, public API surface.
 */

#include <moq/picoquic.h>
#include <moq/transport_bridge.h>
#include "picoquic_endpoint.h"
#include <stdlib.h>
#include <string.h>

struct moq_pq_conn {
    moq_session_t              *session;
    picoquic_cnx_t             *cnx;
    moq_alloc_t                 alloc;
    void                       *user_ctx;
    void                      (*after_callback)(moq_pq_conn_t *conn,
                                                 void *user_ctx);
    /* picoquic callbacks other than prepare_to_send received so far: what a
     * service pass may have new input from (moq_pq_conn_event_count). */
    uint64_t                    events;

    moq_transport_bridge_t     *bridge;
    moq_transport_endpoint_ops_t endpoint_ops;
    pq_endpoint_ctx_t           endpoint_ctx;

    /* Bidi-control profiles (draft-16): the control stream is the FIRST
     * client-initiated bidirectional stream, identified by position/content
     * (MoQT §6.1) rather than a fixed QUIC stream ID. Latched on first sight
     * (UINT64_MAX = not yet seen) so peers that carry control on a non-zero
     * bidi stream interoperate. */
    uint64_t                    control_bidi_id;

    /* Per-stream receive backpressure state (see the block comment below the
     * struct). NULL/0 until the first inbound data stream is seen. */
    struct pq_rx_stream        *rx;
    size_t                      rx_count;
    size_t                      rx_cap;

    /* The peer-unidirectional stream credit (initial_max_streams_uni)
     * this endpoint's transport parameters carried when the adapter attached.
     * Attach comes after the caller's transport-parameter preparation; a
     * later picoquic_set_transport_parameters on the connection is outside
     * the attach contract (see <moq/picoquic.h>), and a change of this value
     * found by a service pass fails the connection closed. */
    uint64_t                    tp_max_streams_uni;
#ifdef MOQ_PICOQUIC_TESTING
    uint64_t                    release_terminals;   /* test witness */
#endif
};

#ifdef MOQ_PICOQUIC_TESTING
static int g_pq_test_fail_stream_ctx = 0;
void (*moq_pq_test_terminal_observer)(moq_pq_conn_t *, uint64_t) = NULL;
#endif

/* -- Per-stream receive backpressure --------------------------------- *
 * Raw picoquic auto-grows each stream's receive window as bytes are consumed
 * (MAX_STREAM_DATA doubles once the app passes half the window), so a stalled
 * application -- the bridge returning MOQ_ERR_WOULD_BLOCK and retaining the
 * input -- does NOT stop the peer: the advertised window keeps advancing and
 * the sender keeps filling the connection. This gives the ADAPTER byte-level
 * receive flow control, so an application stall becomes real QUIC backpressure:
 *
 *   - On first sight of ANY inbound stream the adapter puts it under picoquic
 *     application-controlled flow control (picoquic_set_app_flow_control),
 *     which freezes that stream's window; the adapter then owns every advance.
 *   - The window is kept `budget` bytes ahead of the app's forward progress,
 *     where budget is the local initial_max_stream_data_* this endpoint
 *     advertised for the stream's category and initiator -- so the adapter
 *     never grants MORE than the operator's configured window. A zero budget is
 *     honored as zero (a bare FIN is admitted, payload is not); unreadable
 *     transport parameters fail closed rather than fabricate credit. While a
 *     stream has retained bridge work the window is NOT advanced
 *     (picoquic_open_flow_control is withheld), so the peer stalls once it
 *     exhausts the frozen window: durable backpressure.
 *   - picoquic delivers bytes already inside the advertised window even after
 *     the bridge first blocks -- consumed_offset advances before the data
 *     callback and the callback cannot decline delivery. Those bytes are
 *     retained bounded per stream (the bound is the advertised window; the peer
 *     cannot exceed it without a flow-control violation) and replayed IN ORDER
 *     after service() clears that stream's pending state, re-pausing if the
 *     replay itself blocks. Nothing is dropped, duplicated, or reordered.
 *
 * CONTROL streams get the same per-stream mechanism (independent control: a
 * control stall pauses only the control stream, never a media stream, and vice
 * versa). Routing kind is preserved: a paused control stream replays through
 * on_peer_control_bytes.
 *
 * Credit grants are BATCHED (quantum = budget/2): picoquic_open_flow_control's
 * expected_data_size both re-anchors the stream window (consumed + expected --
 * self-limiting) and blindly increments the connection-wide MAX_DATA by the
 * same amount (frames.c picoquic_format_max_data_frame). Granting on every
 * callback would therefore inflate connection credit unboundedly; granting at
 * most once per budget/2 of application progress bounds the ADAPTER-INDUCED
 * connection MAX_DATA increments to <= 2x the app's forward progress (+ the
 * initial window). That bound covers only this adapter's contribution:
 * picoquic's own automatic MAX_DATA growth (delivery-anchored,
 * 2*offset_received > maxdata_local) remains active and is not bounded by the
 * adapter. Connection-level credit is NOT directly application-controlled:
 * picoquic's only conn-level control (picoquic_set_max_data_control) stops
 * picoquic_open_flow_control from raising MAX_DATA (the max_data_limit guard),
 * leaving the connection window at the caller's limit -- raw attach callers
 * must NOT enable it (see the public header). TOTAL connection arrest is therefore DERIVATIVE: once every
 * stream's frozen window is exhausted, delivery stops, which stops both the
 * automatic advance (anchored to offset_received) and the adapter's bounded
 * increments.
 *
 * Grants are issued only while the connection is READY:
 * picoquic_open_flow_control silently no-ops in any other state, so a grant
 * attempted earlier is retained as OWED (granted is not advanced) and issued
 * by the post-service sweep once the connection is READY.
 */

/* Bridge routing kind for an inbound stream (preserved across pause/replay). */
typedef enum pq_rx_kind {
    PQ_RX_UNI = 0,     /* peer unidirectional data (d18 also classifies its uni
                          control internally on this path) */
    PQ_RX_BIDI,        /* request bidi */
    PQ_RX_CONTROL      /* d16 bidi control stream */
} pq_rx_kind_t;

typedef struct pq_rx_stream {
    uint64_t stream_id;
    uint8_t *buf;         /* bytes delivered while paused, awaiting in-order replay */
    size_t   buf_off;     /* first byte still owed; the ones before are replayed */
    size_t   buf_len;     /* bytes still owed, from buf_off */
    size_t   buf_cap;
    uint64_t delivered;   /* cumulative callback bytes == picoquic consumed_offset */
    uint64_t blocked;     /* bytes of the chunk the session last WOULD_BLOCKed on */
    uint64_t budget;      /* window headroom kept ahead of the app's forward progress */
    uint64_t granted;     /* absolute window last advertised (delivered + expected) */
    uint8_t  kind;        /* pq_rx_kind_t: replay routing */
    /* Bridge-managed parser bytes, accepted separately from held input. */
    moq_transport_uni_prefix_t uni_prefix;
    bool     app_fc;      /* picoquic_set_app_flow_control(cnx, id, 1) issued */
    bool     paused;      /* has retained/blocked work; MUST NOT feed the bridge */
    bool     buf_fin;     /* a peer FIN follows the retained bytes */
    bool     fin_blocked; /* the FIN rode the chunk that blocked (bridge retains
                             it as fin_retained; the stream is over on drain) */
    /* Receive admission (MOQ_TRANSPORT_CAP_HOLD_INPUT): the bridge refused a
     * chunk of a stream the session could not admit yet. The adapter owes
     * exactly that chunk: it sits at the front of `buf` (held_len bytes,
     * held_fin its FIN flag), later bytes and a later FIN queue behind it
     * in order, and nothing counts as bridge-owned (`blocked` stays 0) until
     * the redelivery is accepted. */
    bool     held_input;
    bool     held_fin;
    size_t   held_len;
    bool     admission_stopped; /* discard until a real receive terminal/release */
    /* This adapter STOPped the receive half and neither its FIN nor a RESET
     * has reached the adapter. From the STOP on picoquic delivers no more
     * bytes and no FIN, only a RESET, so for a peer that ends the stream with
     * its FIN the stream's release is the one remaining signal: the stream
     * carries this connection as its picoquic context to receive it
     * (pq_rx_on_release). */
    bool     release_watch;
    /* picoquic released the stream while retained bytes were still owed to
     * the bridge: its terminal follows them (pq_rx_after_service). */
    bool     released;
    bool     active;
} pq_rx_stream_t;

/* -- Helpers -------------------------------------------------------- */

static uint64_t pq_now_us(picoquic_cnx_t *cnx)
{
    return picoquic_get_quic_time(picoquic_get_quic_ctx(cnx));
}

/* Find the tracked receive state for stream_id, or NULL. */
static pq_rx_stream_t *pq_rx_find(moq_pq_conn_t *c, uint64_t stream_id)
{
    for (size_t i = 0; i < c->rx_count; i++)
        if (c->rx[i].active && c->rx[i].stream_id == stream_id)
            return &c->rx[i];
    return NULL;
}

/* The local receive window this endpoint advertised for `stream_id`'s category
 * -- the exact amount the adapter is allowed to keep outstanding. Selected by
 * stream category AND initiator (RFC 9000 §18.2): a peer unidirectional stream
 * uses initial_max_stream_data_uni; a bidirectional stream uses
 * initial_max_stream_data_bidi_local when WE initiated it (the peer sends on
 * our locally-created stream) and _bidi_remote when the PEER initiated it.
 *
 * Zero is a REAL budget (the peer may close the stream but send no payload) --
 * it is never replaced with a fabricated default. Returns false when the
 * transport parameters cannot be read at all: the accounting basis is
 * unavailable and the caller must fail closed. */
static bool pq_rx_budget_for(moq_pq_conn_t *c, uint64_t stream_id,
                             uint64_t *out)
{
    /* A released cnx has no transport parameters to read: fail closed, as the
     * unreadable-parameters case above already requires. */
    if (!c->cnx) return false;
    const picoquic_tp_t *tp = picoquic_get_transport_parameters(c->cnx, 1);
    if (tp == NULL) return false;
    if (!PICOQUIC_IS_BIDIR_STREAM_ID(stream_id)) {
        *out = tp->initial_max_stream_data_uni;
    } else {
        bool local_initiated =
            (PICOQUIC_IS_CLIENT_STREAM_ID(stream_id) != 0) ==
            (picoquic_is_client(c->cnx) != 0);
        *out = local_initiated ? tp->initial_max_stream_data_bidi_local
                               : tp->initial_max_stream_data_bidi_remote;
    }
    return true;
}

/* Find-or-create tracked state for an inbound stream. Returns NULL on
 * allocation failure OR when the budget basis is unreadable (the caller treats
 * both as fatal). */
static pq_rx_stream_t *pq_rx_get(moq_pq_conn_t *c, uint64_t stream_id,
                                 pq_rx_kind_t kind)
{
    pq_rx_stream_t *st = pq_rx_find(c, stream_id);
    if (st != NULL) return st;

    /* Resolve the budget BEFORE acquiring a slot, so a fail-closed return
     * never leaves a half-initialized table entry behind. */
    uint64_t budget = 0;
    if (!pq_rx_budget_for(c, stream_id, &budget))
        return NULL;            /* TPs unreadable: fail closed */

    /* Reuse a retired slot before growing. */
    for (size_t i = 0; i < c->rx_count; i++)
        if (!c->rx[i].active) { st = &c->rx[i]; break; }

    if (st == NULL) {
        if (c->rx_count == c->rx_cap) {
            size_t ncap = c->rx_cap ? c->rx_cap * 2 : 8;
            /* Checked growth: reject a table so large the byte math would wrap
             * (unreachable for real stream counts; still never overflow). */
            if (ncap <= c->rx_cap || ncap > SIZE_MAX / sizeof(*c->rx))
                return NULL;
            size_t oldb = c->rx_cap * sizeof(*c->rx);
            pq_rx_stream_t *n = (pq_rx_stream_t *)c->alloc.realloc(
                c->rx, oldb, ncap * sizeof(*c->rx), c->alloc.ctx);
            if (n == NULL) return NULL;
            c->rx = n;
            c->rx_cap = ncap;
        }
        st = &c->rx[c->rx_count++];
    }

    memset(st, 0, sizeof(*st));
    st->stream_id = stream_id;
    st->kind = (uint8_t)kind;
    st->budget = budget;
    st->granted = st->budget;   /* the frozen initial window is `budget` from 0 */
    st->active = true;
    return st;
}

/* Retire a stream's receive state (reset/stop/FIN-complete/close/terminal): free
 * its retained buffer and free the slot for reuse. Exactly-once: idempotent on
 * an unknown/already-retired stream. */
static void pq_rx_drop(moq_pq_conn_t *c, uint64_t stream_id)
{
    pq_rx_stream_t *st = pq_rx_find(c, stream_id);
    if (st == NULL) return;
    if (st->buf != NULL)
        c->alloc.free(st->buf, st->buf_cap, c->alloc.ctx);
    memset(st, 0, sizeof(*st));   /* active = false */
}

/* Attach `ctx` as picoquic's context for a stream. A refusal is reported, so
 * a stopped receive half is never left without the signal that ends it. */
static int pq_set_stream_ctx(moq_pq_conn_t *c, uint64_t stream_id, void *ctx)
{
#ifdef MOQ_PICOQUIC_TESTING
    if (g_pq_test_fail_stream_ctx > 0) {
        g_pq_test_fail_stream_ctx--;
        return -1;
    }
#endif
    if (c->cnx == NULL) return -1;
    return picoquic_set_app_stream_ctx(c->cnx, stream_id, ctx) == 0 ? 0 : -1;
}

/* Positive receive-half terminal, never a claim about the bidi send half.
 * Core-owned buffered input keeps its existing drain obligation. */
static void pq_rx_stop_terminal(void *owner, uint64_t stream_id)
{
    moq_pq_conn_t *c = (moq_pq_conn_t *)owner;
    pq_rx_stream_t *st = pq_rx_find(c, stream_id);
    if (st == NULL || (!st->held_input && !st->admission_stopped)) return;
    if (st->release_watch && c->cnx != NULL)
        picoquic_unlink_app_stream_ctx(c->cnx, stream_id);
    pq_rx_drop(c, stream_id);
}

/* Asked before a STOP_SENDING (pq_endpoint_ctx_t.rx_terminal_discard). True
 * only for a stream this adapter still holds a refused chunk of whose receive
 * half its own record shows terminal at the transport: the held chunk carried
 * the FIN (held_fin), or a later callback retained behind it did (buf_fin).
 * picoquic reports a FIN only once every byte before it was delivered, and may
 * then release the stream, so a STOP_SENDING would have nothing to stop. A
 * peer RESET needs no fact here: its callback drops this state and settles
 * the bridge's hold before any cancellation can be issued. The held bytes are
 * discarded -- never delivered: the session never admitted the stream. */
static bool pq_rx_terminal_discard(void *owner, uint64_t stream_id)
{
    moq_pq_conn_t *c = (moq_pq_conn_t *)owner;
    pq_rx_stream_t *st = pq_rx_find(c, stream_id);
    if (st == NULL || !st->held_input || !(st->held_fin || st->buf_fin))
        return false;
    pq_rx_stop_terminal(c, stream_id);
    return true;
}

/* Told after an accepted STOP_SENDING (pq_endpoint_ctx_t.rx_stopped): the
 * cancellation discharges a held chunk, so it and anything retained behind it
 * are dropped and no later service pass redelivers them. Its stopped slot
 * watches the provider's actual end rather than accepting the stream again.
 * A stream the session
 * itself stops keeps its state: what the adapter retained still settles the
 * bridge's discarding entry, and when that does not include the FIN the
 * stream is watched for picoquic's release (release_watch). Nonzero when the
 * watch cannot be attached. */
static int pq_rx_stopped(void *owner, uint64_t stream_id)
{
    moq_pq_conn_t *c = (moq_pq_conn_t *)owner;
    pq_rx_stream_t *st = pq_rx_find(c, stream_id);
    if (st == NULL) {
        /* A bidi whose receive half delivered nothing yet still owes its
         * whole-stream end; an untracked uni already reported its own. */
        if (!PICOQUIC_IS_BIDIR_STREAM_ID(stream_id)) return 0;
        st = pq_rx_get(c, stream_id, PQ_RX_BIDI);
        if (st == NULL) return -1;
        if (pq_set_stream_ctx(c, stream_id, c) != 0) {
            pq_rx_drop(c, stream_id);
            return -1;
        }
        st->release_watch = true;
        return 0;
    }
    memset(&st->uni_prefix, 0, sizeof(st->uni_prefix));
    if (st->held_input) {
        if (pq_set_stream_ctx(c, stream_id, c) != 0) return -1;
        st->release_watch = true;
        if (st->buf != NULL)
            c->alloc.free(st->buf, st->buf_cap, c->alloc.ctx);
        st->buf = NULL;
        st->buf_off = st->buf_len = st->buf_cap = st->held_len = 0;
        st->held_input = st->held_fin = st->buf_fin = st->fin_blocked = false;
        st->blocked = 0;
        st->paused = false;
        st->admission_stopped = true;
        return 0;
    }
    if (st->buf_fin || st->fin_blocked) return 0;
    if (pq_set_stream_ctx(c, stream_id, c) != 0) return -1;
    st->release_watch = true;
    return 0;
}

/* Told after a call that cleared picoquic's context for the stream
 * (pq_endpoint_ctx_t.rx_rebind): a watched stopped receive half gets its
 * mark back. */
static int pq_rx_rebind(void *owner, uint64_t stream_id)
{
    moq_pq_conn_t *c = (moq_pq_conn_t *)owner;
    pq_rx_stream_t *st = pq_rx_find(c, stream_id);
    if (st == NULL || !st->release_watch) return 0;
    return pq_set_stream_ctx(c, stream_id, c);
}

/* Withdraw the mark of every stopped receive half from picoquic before the
 * adapter lets go of the connection, so no release names it afterwards. */
static void pq_rx_unbind_all(moq_pq_conn_t *c, picoquic_cnx_t *cnx)
{
    for (size_t i = 0; i < c->rx_count; i++) {
        if (c->rx[i].active && c->rx[i].release_watch) {
            picoquic_unlink_app_stream_ctx(cnx, c->rx[i].stream_id);
            c->rx[i].release_watch = false;
        }
    }
}

static void pq_rx_free_all(moq_pq_conn_t *c)
{
    for (size_t i = 0; i < c->rx_count; i++)
        if (c->rx[i].buf != NULL)
            c->alloc.free(c->rx[i].buf, c->rx[i].buf_cap, c->alloc.ctx);
    if (c->rx != NULL)
        c->alloc.free(c->rx, c->rx_cap * sizeof(*c->rx), c->alloc.ctx);
    c->rx = NULL;
    c->rx_count = 0;
    c->rx_cap = 0;
}

/* Append `len` bytes (and an optional trailing FIN) to a paused stream's
 * retention buffer. Bound: the UNPROCESSED total for the stream -- the chunk
 * blocked in the session plus everything already retained plus this chunk --
 * can never exceed the advertised window (the peer cannot send past it without
 * a flow-control violation, which picoquic rejects), so exceeding it is an
 * impossible transport state -> false (fatal). All arithmetic is
 * overflow-checked. false is also returned on allocation failure. */
static bool pq_rx_retain(moq_pq_conn_t *c, pq_rx_stream_t *st,
                         const uint8_t *bytes, size_t len, bool fin)
{
    if (len > 0) {
        /* blocked + buf_len + len <= budget, phrased without wrap: each partial
         * sum is checked before it is used. */
        uint64_t held = st->blocked + (uint64_t)st->buf_len;
        if (held < st->blocked)                    /* wrapped: impossible state */
            return false;
        if ((uint64_t)len > st->budget || held > st->budget - (uint64_t)len)
            return false;   /* peer overran the advertised window: impossible */
        size_t need = st->buf_len + len;           /* <= budget: no size_t wrap
                                                    * (budget <= varint max and
                                                    * both fit the window) */
        if (need < st->buf_len)
            return false;                          /* paranoia: wrapped */
        if (st->buf_off > 0 && need > st->buf_cap - st->buf_off) {
            memmove(st->buf, st->buf + st->buf_off, st->buf_len);
            st->buf_off = 0;
        }
        if (need > st->buf_cap - st->buf_off) {
            size_t ncap = st->buf_cap ? st->buf_cap : 512;
            while (ncap < need) {
                if (ncap > SIZE_MAX / 2) { ncap = need; break; }
                ncap *= 2;
            }
            if ((uint64_t)ncap > st->budget) ncap = need;
            uint8_t *n = (uint8_t *)c->alloc.realloc(
                st->buf, st->buf_cap, ncap, c->alloc.ctx);
            if (n == NULL) return false;
            st->buf = n;
            st->buf_cap = ncap;
        }
        memcpy(st->buf + st->buf_off + st->buf_len, bytes, len);
        st->buf_len = need;
    }
    if (fin) st->buf_fin = true;
    return true;
}

/* The most retained input one replay call hands the bridge. The session may
 * keep all of a call's bytes, against its receive budget; what it has not
 * been given stays here, inside the stream's window. */
#define PQ_RX_REPLAY_PIECE ((size_t)64u * 1024u)

/* `len` retained bytes reached the bridge. */
static void pq_rx_consume(moq_pq_conn_t *c, pq_rx_stream_t *st, size_t len)
{
    st->buf_off += len;
    st->buf_len -= len;
    if (st->buf_len == 0) {
        if (st->buf != NULL)
            c->alloc.free(st->buf, st->buf_cap, c->alloc.ctx);
        st->buf = NULL;
        st->buf_off = st->buf_cap = 0;
    }
}

/* Feed inbound stream bytes to the bridge, preserving the stream's routing
 * kind (a paused d16 control stream replays through the control path). */
static moq_result_t pq_feed_bridge(moq_pq_conn_t *c, pq_rx_stream_t *st,
                                   const uint8_t *bytes, size_t len, bool fin,
                                   uint64_t now)
{
    switch ((pq_rx_kind_t)st->kind) {
    case PQ_RX_CONTROL:
        return moq_transport_bridge_on_peer_control_bytes(
            c->bridge, st->stream_id, bytes, len, fin, now);
    case PQ_RX_BIDI:
        return moq_transport_bridge_on_peer_bidi_bytes(
            c->bridge, st->stream_id, bytes, len, fin, now);
    case PQ_RX_UNI:
    default:
        return moq_transport_bridge_on_peer_uni_prefix_bytes(
            c->bridge, st->stream_id, &st->uni_prefix, bytes, len, fin, now);
    }
}

/* REFUSE_CANCEL owns no bytes, FIN or bridge record. Stage only the real
 * receive-terminal facts for the endpoint; an accepted STOP discards payload
 * but keeps the receive slot until the provider's actual terminal/release. */
static int pq_rx_refuse(moq_pq_conn_t *c, pq_rx_stream_t *st,
                         bool fin, uint64_t now)
{
    uint64_t sid = st->stream_id;
    bool bidi = st->kind == PQ_RX_BIDI;
    if (st->kind == PQ_RX_CONTROL) goto fatal;
    st->held_input = true;
    st->held_fin |= fin;
    uint64_t code = moq_session_version(c->session) == MOQ_VERSION_DRAFT_16
        ? MOQ_STREAM_ERROR_CANCELLED : MOQ_STREAM_ERROR_EXCESSIVE_LOAD;
    if (c->endpoint_ops.stop_sending(&c->endpoint_ctx, sid, code) != MOQ_TRANSPORT_OK)
        goto fatal;
    /* Endpoint notifications may retire st; keep only scalar identity here. */
    if (bidi && c->endpoint_ops.reset_stream(&c->endpoint_ctx, sid, code) != MOQ_TRANSPORT_OK)
        goto fatal;
    return 0;
fatal:
    moq_transport_bridge_on_transport_error(c->bridge, 0, now);
    return -1;
}

/* Advance the peer's receive window to keep at most `budget` bytes ahead of the
 * app's forward progress. held = bytes the app has NOT yet processed (retained
 * adapter-side + the chunk blocked in the session). While held >= budget no
 * credit is granted -> the window stays frozen and the peer stalls. Anchoring on
 * picoquic's consumed_offset (== st->delivered) means we only ever replenish the
 * credit the application actually released.
 *
 * Grants are BATCHED: at most one grant per budget/2 of window advance. Each
 * picoquic_open_flow_control call blindly increments the connection-wide
 * MAX_DATA by its argument (in addition to re-anchoring the stream window), so
 * per-callback grants would inflate connection credit without bound; batching
 * bounds the connection advance to <= 2x the stream's forward progress.
 *
 * Returns 0, or -1 if picoquic rejected the grant -- the claimed flow-control
 * ownership no longer holds, which the caller must treat as fatal. Bookkeeping
 * (granted) is published only on success. */
static int pq_rx_refresh_credit(moq_pq_conn_t *c, pq_rx_stream_t *st)
{
    if (!st->app_fc || st->admission_stopped) return 0;
    uint64_t held = (uint64_t)st->buf_len + st->blocked;
    if (held < st->blocked || held >= st->budget)
        return 0;                                   /* no headroom: frozen */
    uint64_t headroom = st->budget - held;
    uint64_t target = st->delivered + headroom;     /* processed + budget */
    if (target < st->delivered) return 0;           /* wrap guard */
    uint64_t quantum = st->budget / 2;
    if (quantum == 0) quantum = 1;
    if (st->granted + quantum < st->granted ||      /* wrap guard */
        target < st->granted + quantum)
        return 0;                                   /* batch: not enough owed */
    /* picoquic_open_flow_control SILENTLY no-ops unless the connection is
     * exactly READY (sender.c: cnx_state == ready && max_data_limit == 0), so a
     * pre-ready grant would be recorded but never sent. Leave the grant OWED
     * (granted unchanged -- target keeps exceeding it) and let the post-service
     * sweep issue it once the connection is READY. */
    if (!c->cnx ||
        picoquic_get_cnx_state(c->cnx) != picoquic_state_ready)
        return 0;                               /* released, or not yet READY */
    if (picoquic_open_flow_control(c->cnx, st->stream_id, headroom) != 0)
        return -1;
    st->granted = target;
    return 0;
}

/* One inbound stream callback (uni data, request bidi, or d16 bidi control --
 * the kind preserves routing). Returns 0, or -1 after signalling a fatal
 * transport error (OOM / impossible transport state / rejected flow-control
 * ownership). */
static int pq_rx_on_data(moq_pq_conn_t *c, uint64_t sid, pq_rx_kind_t kind,
                         const uint8_t *bytes, size_t len, bool fin,
                         uint64_t now)
{
    pq_rx_stream_t *st = pq_rx_find(c, sid);
    if (st != NULL && st->admission_stopped) {
        if (fin) {
            if (st->release_watch) picoquic_unlink_app_stream_ctx(c->cnx, sid);
            pq_rx_drop(c, sid);
        }
        return 0;
    }
    st = pq_rx_get(c, sid, kind);
    if (st == NULL) {                        /* untrackable / TPs unreadable */
        moq_transport_bridge_on_transport_error(c->bridge, 0, now);
        return -1;
    }
    if (len > 0 && st->budget == 0) {
        /* A REAL zero budget admits a bare FIN but no payload: nonzero bytes
         * are past the advertised window -- an impossible transport state. */
        moq_transport_bridge_on_transport_error(c->bridge, 0, now);
        return -1;
    }
    if (!st->app_fc) {                       /* first sight: take the window */
        if (!c->cnx || picoquic_set_app_flow_control(c->cnx, sid, 1) != 0) {
            /* The window is NOT ours: the backpressure invariant cannot hold.
             * Fatal, and app_fc stays false (no bookkeeping published). */
            moq_transport_bridge_on_transport_error(c->bridge, 0, now);
            return -1;
        }
        st->app_fc = true;
    }
    st->delivered += len;                    /* == picoquic consumed_offset */

    if (st->paused) {
        /* The bridge retains prior input and MUST NOT be given more until
         * service() clears it. Retain these bytes bounded and replay in order. */
        if (!pq_rx_retain(c, st, bytes, len, fin)) {
            moq_transport_bridge_on_transport_error(c->bridge, 0, now);
            return -1;
        }
        return 0;
    }

    moq_result_t rc = pq_feed_bridge(c, st, bytes, len, fin, now);
    if (rc == MOQ_BRIDGE_INGRESS_REFUSE_CANCEL)
        return pq_rx_refuse(c, st, fin, now);
    if (rc == MOQ_ERR_WOULD_BLOCK) {
        /* The session buffered this chunk internally and is blocked draining it;
         * a trailing FIN (if any) is retained by the bridge and ends the stream
         * once the drain delivers it. Freeze here. */
        st->paused = true;
        st->blocked = len;
        if (fin) st->fin_blocked = true;
        return 0;
    }
    if (rc == MOQ_ERR_INPUT_NOT_CONSUMED) {
        /* Refused at admission: the bridge took nothing of this chunk (nor
         * its FIN). Keep exactly this chunk under the stream's window budget
         * and freeze the window; the post-service sweep redelivers it once
         * the session can admit a stream again. Retention failure is the
         * adapter's explicit failure contract, never a silent acceptance. */
        if (!pq_rx_retain(c, st, bytes, len, fin)) {
            moq_transport_bridge_on_transport_error(c->bridge, 0, now);
            return -1;
        }
        st->paused = true;
        st->held_input = true;
        st->held_len = len;
        st->held_fin = fin;
        return 0;
    }
    if (rc < 0)                              /* bridge already went fatal */
        return -1;
    if (fin) {                               /* stream fully consumed: retire it */
        pq_rx_drop(c, sid);
        return 0;
    }
    if (pq_rx_refresh_credit(c, st) != 0) {  /* app made progress: advance window */
        moq_transport_bridge_on_transport_error(c->bridge, 0, now);
        return -1;
    }
    return 0;
}

/* The stream's whole terminal goes to the bridge: picoquic has retired it,
 * both directions over at the transport. That fact names no cause -- FIN or
 * RESET -- commits no bytes, and says nothing about our own sends having
 * been received; the bridge and session decide what it settles. */
static void pq_rx_report_terminal(moq_pq_conn_t *c, uint64_t sid, uint64_t now)
{
#ifdef MOQ_PICOQUIC_TESTING
    c->release_terminals++;
    if (moq_pq_test_terminal_observer) moq_pq_test_terminal_observer(c, sid);
#endif
    (void)moq_transport_bridge_on_peer_stream_terminal(c->bridge, sid, now);
}

/* picoquic retired a stream that carries this connection as its context.
 * The adapter lets go of its own record of a watched stream, after any bytes
 * it still owes the bridge for it: a stream still paused keeps them, and its
 * terminal follows their replay. A stream the adapter tracks without a watch
 * keeps its record -- the release alone ends nothing the adapter owns.
 * Nothing is reported once the connection is on its way out. */
static void pq_rx_on_release(moq_pq_conn_t *c, picoquic_cnx_t *cnx,
                             uint64_t sid, uint64_t now)
{
    if (picoquic_get_cnx_state(cnx) >= picoquic_state_disconnecting) return;
    pq_rx_stream_t *st = pq_rx_find(c, sid);
    if (st != NULL && st->release_watch) {
        st->release_watch = false;
        if (st->paused) {
            st->released = true;
            return;
        }
        pq_rx_drop(c, sid);
    }
    pq_rx_report_terminal(c, sid, now);
}

/* After service() drained retained bridge work: for each paused stream whose
 * pending state cleared, replay any bytes retained while it was paused and, if
 * that drains too, resume the window. Called on the picoquic loop thread. */
static void pq_rx_after_service(moq_pq_conn_t *c, uint64_t now)
{
    /* The attach contract fixes the transport parameters: a changed
     * peer-unidirectional stream credit means a later
     * picoquic_set_transport_parameters reset picoquic's stream accounting
     * under this adapter. Fail closed. A released cnx has nothing to read. */
    if (c->cnx) {
        const picoquic_tp_t *tp = picoquic_get_transport_parameters(c->cnx, 1);
        if (tp == NULL ||
            tp->initial_max_streams_uni != c->tp_max_streams_uni) {
            moq_transport_bridge_on_transport_error(c->bridge, 0, now);
            return;
        }
    }
    for (size_t i = 0; i < c->rx_count; i++) {
        pq_rx_stream_t *st = &c->rx[i];
        if (!st->active || st->admission_stopped) continue;
        if (!st->paused) {
            /* Owed-grant sweep: a grant deferred while the connection was not
             * yet READY (or batched past a quantum) is issued here, on the
             * first service after it becomes eligible -- it must not strand
             * waiting for further progress events on the stream. */
            if (pq_rx_refresh_credit(c, st) != 0) {
                moq_transport_bridge_on_transport_error(c->bridge, 0, now);
                return;
            }
            continue;
        }
        if (moq_transport_bridge_stream_has_pending(c->bridge, st->stream_id))
            continue;                         /* still blocked: stay frozen */

        st->blocked = 0;                      /* the blocked chunk was processed */

        if (st->fin_blocked) {
            /* The FIN rode the chunk that blocked: the bridge retained it and
             * has now delivered it with the drain -- the stream is over. Retire
             * (never re-grant credit on a finished stream). */
            pq_rx_drop(c, st->stream_id);
            continue;
        }

        /* Replay in order. A chunk the bridge refused goes first, with its
         * own bytes and FIN flag; refused again (another stream took the
         * entry first), it stays owed for the next service pass. */
        bool owed = false;                    /* still paused, or retired */
        while (st->held_input || st->buf_len > 0 || st->buf_fin) {
            size_t n = st->held_len;
            bool fin = st->held_fin;
            if (!st->held_input) {
                n = st->buf_len < PQ_RX_REPLAY_PIECE ? st->buf_len
                                                     : PQ_RX_REPLAY_PIECE;
                fin = st->buf_fin && n == st->buf_len;
            }
            moq_result_t rc = pq_feed_bridge(
                c, st, n > 0 ? st->buf + st->buf_off : NULL, n, fin, now);
            if (rc == MOQ_ERR_INPUT_NOT_CONSUMED) {
                st->held_input = true;
                st->held_len = n;
                st->held_fin = fin;
                owed = true;
                break;
            }
            if (rc == MOQ_BRIDGE_INGRESS_REFUSE_CANCEL) {
                if (pq_rx_refuse(c, st, fin, now) != 0) return;
                owed = true;
                break;
            }
            st->held_input = false;
            st->held_len = 0;
            st->held_fin = false;
            if (rc < 0 && rc != MOQ_ERR_WOULD_BLOCK) {   /* bridge went fatal */
                moq_transport_bridge_on_transport_error(c->bridge, 0, now);
                return;
            }
            if (!st->active || st->admission_stopped) {
                owed = true;                  /* stopped while it was fed */
                break;
            }
            pq_rx_consume(c, st, n);
            if (fin) st->buf_fin = false;
            if (rc == MOQ_ERR_WOULD_BLOCK) {
                /* The session took it and is still draining it; a FIN with it
                 * is the bridge's. What is behind it waits for the drain. */
                st->blocked = n;
                if (fin) st->fin_blocked = true;
                owed = true;
                break;
            }
            if (fin) {                        /* stream done */
                pq_rx_drop(c, st->stream_id);
                owed = true;
                break;
            }
        }
        if (owed) continue;

        st->paused = false;
        if (st->released) {
            /* picoquic retired the stream while these bytes were owed. */
            uint64_t sid = st->stream_id;
            pq_rx_drop(c, sid);
            pq_rx_report_terminal(c, sid, now);
            continue;
        }
        if (pq_rx_refresh_credit(c, st) != 0) {   /* released credit: advance */
            moq_transport_bridge_on_transport_error(c->bridge, 0, now);
            return;
        }
    }
}

#ifdef MOQ_PICOQUIC_TESTING
#include "tests/support/pq_test_seam.h"

static bool g_pq_test_hold_bidi = false;

void moq_pq_test_create_with_hold_bidi(bool on)
{
    g_pq_test_hold_bidi = on;
}

void moq_pq_test_set_hold_input(moq_pq_conn_t *conn, bool on)
{
    if (on)
        conn->endpoint_ops.capabilities |= MOQ_TRANSPORT_CAP_HOLD_INPUT;
    else
        conn->endpoint_ops.capabilities &=
            ~(uint32_t)MOQ_TRANSPORT_CAP_HOLD_INPUT;
}

bool moq_pq_test_rx_state(moq_pq_conn_t *conn, uint64_t stream_id,
                          moq_pq_test_rx_t *out)
{
    memset(out, 0, sizeof(*out));
    pq_rx_stream_t *st = pq_rx_find(conn, stream_id);
    if (st == NULL) return false;
    out->active = st->active;
    out->paused = st->paused;
    out->buf_fin = st->buf_fin;
    out->fin_blocked = st->fin_blocked;
    out->blocked = st->blocked;
    out->delivered = st->delivered;
    out->granted = st->granted;
    out->budget = st->budget;
    out->held_input = st->held_input;
    out->held_len = st->held_len;
    out->held_fin = st->held_fin;
    out->prefix_len = st->uni_prefix.len;
    out->buf_len = st->buf_len;
    out->buf = st->buf ? st->buf + st->buf_off : NULL;
    out->release_watch = st->release_watch;
    out->released = st->released;
    return true;
}

const void *moq_pq_test_rx_base(moq_pq_conn_t *conn)
{
    return conn->rx;
}

bool moq_pq_test_bridge_pending(moq_pq_conn_t *conn, uint64_t stream_id)
{
    return moq_transport_bridge_stream_has_pending(conn->bridge, stream_id);
}

size_t moq_pq_test_rx_active(moq_pq_conn_t *conn)
{
    size_t n = 0;
    for (size_t i = 0; i < conn->rx_count; i++)
        n += conn->rx[i].active;
    return n;
}

void moq_pq_test_endpoint(moq_pq_conn_t *conn,
                          const moq_transport_endpoint_ops_t **ops,
                          void **ctx)
{
    *ops = &conn->endpoint_ops;
    *ctx = &conn->endpoint_ctx;
}

moq_transport_endpoint_ops_t *moq_pq_test_endpoint_ops(moq_pq_conn_t *conn)
{
    return &conn->endpoint_ops;
}

void moq_pq_test_fail_stream_ctx(int n)
{
    g_pq_test_fail_stream_ctx = n;
}

uint64_t moq_pq_test_release_terminals(moq_pq_conn_t *conn)
{
    return conn->release_terminals;
}
#endif

/* -- Public API ----------------------------------------------------- */

/* Frozen v0 layout size: the prefix present in every released version of this
 * struct, ending just before the first appended field (user_ctx). The pointer-
 * only initializer cannot know the caller's storage size, so it touches only
 * this prefix -- safe for an old binary whose moq_pq_conn_cfg_t was exactly
 * this size. */
#define MOQ_PQ_CONN_CFG_V0_SIZE (offsetof(moq_pq_conn_cfg_t, user_ctx))

/* Clear and stamp ONLY the v0 prefix: writing sizeof(*cfg) here would
 * overflow an old caller that allocated the smaller v0 struct. Appended
 * fields stay disabled (struct_size == v0 size); callers that want them use
 * moq_pq_conn_cfg_init_sized(). */
void moq_pq_conn_cfg_init(moq_pq_conn_cfg_t *cfg)
{
    moq_pq_conn_cfg_init_sized(cfg, MOQ_PQ_CONN_CFG_V0_SIZE);
}

void moq_pq_conn_cfg_init_sized(moq_pq_conn_cfg_t *cfg, size_t cfg_size)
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

/* The bridge's share of the 1 MiB outbound budget, never below one default
 * queue. */
static uint64_t pq_bridge_retained(uint64_t queue_cap)
{
    const uint64_t total = MOQ_PQ_SEND_QUEUE_CAP_DEFAULT +
                           MOQ_TRANSPORT_BRIDGE_RETAINED_DEFAULT;
    const uint64_t floor = MOQ_PQ_SEND_QUEUE_CAP_DEFAULT;
    return queue_cap < total - floor ? total - queue_cap : floor;
}

int moq_pq_conn_create(const moq_pq_conn_cfg_t *cfg,
                         moq_pq_conn_t **out)
{
    if (!cfg || !out) return -1;
    *out = NULL;

    size_t min_size = offsetof(moq_pq_conn_cfg_t, alloc)
                    + sizeof(cfg->alloc);
    if (cfg->struct_size < min_size) return -1;
    if (!cfg->session || !cfg->cnx || !cfg->alloc) return -1;
    if (!cfg->alloc->alloc || !cfg->alloc->free || !cfg->alloc->realloc)
        return -1;
#if !defined(PICOQUIC_STREAM_TERMINAL_CONTRACT_VERSION) || PICOQUIC_STREAM_TERMINAL_CONTRACT_VERSION < 1
    if (moq_session_version(cfg->session) == MOQ_VERSION_DRAFT_22)
        return -1; /* Exact STOP and ACK-through-FIN outcomes are required. */
#endif

    /* The transport parameters are final by now (attach contract) and are
     * the receive accounting's basis: unreadable ones refuse the attach
     * before anything is allocated or any callback is taken. picoquic
     * returns them for every valid connection; this guards the contract. */
    const picoquic_tp_t *tp = picoquic_get_transport_parameters(cfg->cnx, 1);
    if (tp == NULL) return -1;

    moq_pq_conn_t *c = (moq_pq_conn_t *)cfg->alloc->alloc(
        sizeof(moq_pq_conn_t), cfg->alloc->ctx);
    if (!c) return -1;
    memset(c, 0, sizeof(*c));

    c->session = cfg->session;
    c->cnx = cfg->cnx;
    c->alloc = *cfg->alloc;
    c->control_bidi_id = UINT64_MAX;   /* no control stream latched yet */
    if (cfg->struct_size >= offsetof(moq_pq_conn_cfg_t, user_ctx) +
        sizeof(cfg->user_ctx))
        c->user_ctx = cfg->user_ctx;
    if (cfg->struct_size >= offsetof(moq_pq_conn_cfg_t, after_callback) +
        sizeof(cfg->after_callback))
        c->after_callback = cfg->after_callback;

    c->tp_max_streams_uni = tp->initial_max_streams_uni;
    uint64_t queue_cap = MOQ_PQ_SEND_QUEUE_CAP_DEFAULT;
    if (cfg->struct_size >= offsetof(moq_pq_conn_cfg_t, send_queue_cap_bytes) +
        sizeof(cfg->send_queue_cap_bytes) && cfg->send_queue_cap_bytes)
        queue_cap = cfg->send_queue_cap_bytes;

    /* Initialize endpoint ops and bridge. */
    if (pq_endpoint_init(&c->endpoint_ops, &c->endpoint_ctx, cfg->cnx,
                         &c->alloc, queue_cap) != 0) {
        c->alloc.free(c, sizeof(*c), c->alloc.ctx);
        return -1;
    }
    c->endpoint_ctx.rx_terminal_discard = pq_rx_terminal_discard;
    c->endpoint_ctx.rx_stop_terminal = pq_rx_stop_terminal;
    c->endpoint_ctx.rx_stopped = pq_rx_stopped;
    c->endpoint_ctx.rx_rebind = pq_rx_rebind;
    c->endpoint_ctx.rx_owner = c;
    /* Every ingress/replay site handles bounded refusal before advertising. */
    c->endpoint_ops.capabilities |= MOQ_TRANSPORT_CAP_HOLD_BIDI_INPUT;
#ifdef MOQ_PICOQUIC_TESTING
    if (g_pq_test_hold_bidi)
        c->endpoint_ops.capabilities |= MOQ_TRANSPORT_CAP_HOLD_BIDI_INPUT;
#endif

    moq_transport_bridge_cfg_t bcfg;
    moq_transport_bridge_cfg_init_sized(&bcfg, sizeof(bcfg), cfg->alloc);
    bcfg.max_retained_bytes = pq_bridge_retained(queue_cap);
    moq_result_t brc = moq_transport_bridge_create(
        &bcfg, cfg->session, &c->endpoint_ops, &c->endpoint_ctx,
        &c->bridge);
    if (brc < 0) {
        pq_endpoint_cleanup(&c->endpoint_ctx);
        c->alloc.free(c, sizeof(*c), c->alloc.ctx);
        return -1;
    }

    picoquic_set_callback(cfg->cnx, moq_pq_callback, c);

    *out = c;
    return 0;
}

/* Detach the adapter from a cnx that lives on, to send its close for one. An
 * app wake time left armed would reach picoquic's null callback when it comes
 * due, and the error that returns ends the caller's packet loop: every
 * connection on it stops, and the close is never sent. */
static void pq_unbind_cnx(picoquic_cnx_t *cnx)
{
    picoquic_set_app_wake_time(cnx, 0);
    picoquic_set_callback(cnx, NULL, NULL);
}

void moq_pq_conn_destroy(moq_pq_conn_t *conn)
{
    if (!conn) return;
    /* Unbind a cnx this adapter still owns. A cnx picoquic already reclaimed
     * was unbound at its terminal callback and the pointer dropped there, so
     * touching it here would be a use-after-free. The live case is the raw
     * facade's contract and must not regress: a caller-owned client cnx
     * outlives its adapter and MUST be unbound on destroy. */
    if (conn->cnx) {
        pq_rx_unbind_all(conn, conn->cnx);
        pq_unbind_cnx(conn->cnx);
    }
    pq_rx_free_all(conn);
    moq_transport_bridge_destroy(conn->bridge);
    pq_endpoint_cleanup(&conn->endpoint_ctx);
    moq_alloc_t alloc = conn->alloc;
    alloc.free(conn, sizeof(moq_pq_conn_t), alloc.ctx);
}

moq_session_t *moq_pq_conn_session(moq_pq_conn_t *conn)
{
    return conn ? conn->session : NULL;
}

void *moq_pq_conn_user_ctx(const moq_pq_conn_t *conn)
{
    return conn ? conn->user_ctx : NULL;
}

void moq_pq_conn_set_user_ctx(moq_pq_conn_t *conn, void *user_ctx)
{
    if (conn) conn->user_ctx = user_ctx;
}

bool moq_pq_conn_is_fatal(const moq_pq_conn_t *conn)
{
    return conn ? moq_transport_bridge_is_fatal(conn->bridge) : false;
}

uint64_t moq_pq_conn_fatal_code(const moq_pq_conn_t *conn)
{
    return conn ? moq_transport_bridge_fatal_code(conn->bridge) : 0;
}

bool moq_pq_conn_is_closed(const moq_pq_conn_t *conn)
{
    return conn ? moq_transport_bridge_is_closed(conn->bridge) : false;
}

uint64_t moq_pq_conn_close_code(const moq_pq_conn_t *conn)
{
    return conn ? moq_transport_bridge_close_code(conn->bridge) : 0;
}

/* -- Test accessors ------------------------------------------------- */

size_t moq_pq_conn_active_stream_count(const moq_pq_conn_t *c)
{
    return c ? moq_transport_bridge_stream_count(c->bridge) : 0;
}

size_t moq_pq_conn_tombstone_count(const moq_pq_conn_t *c)
{
    return c ? moq_transport_bridge_tombstone_count(c->bridge) : 0;
}

void moq_pq_conn_get_send_stats(const moq_pq_conn_t *c,
                                moq_pq_send_stats_t *out)
{
    if (!out) return;
    if (!c) { memset(out, 0, sizeof(*out)); return; }
    pq_endpoint_get_stats(&c->endpoint_ctx, out);
}

/* -- Connection ownership -------------------------------------------- *
 *
 * picoquic's lifetime policy is asymmetric: picoquic_prepare_next_packet_ex
 * DELETES a server picoquic_cnx_t once it reaches PICOQUIC_ERROR_DISCONNECTED,
 * while a client cnx is retained for the application. So for a server
 * connection there is exactly one moment at which this adapter can still touch
 * the pointer: inside the terminal callback, whose `cnx` argument is valid
 * because picoquic_connection_disconnect() invokes the callback BEFORE
 * picoquic_delete_cnx() frees anything (quicctx.c).
 *
 * Releasing here -- unbinding while live, then dropping every copy of the
 * pointer -- is what makes the later prune safe. It is deliberately NOT
 * derived from bridge/session terminal state: moq_pq_conn_is_closed() answers
 * "the MoQ session is closed", which is a different fact and is true on paths
 * where the cnx is still very much alive.
 */
static void pq_release_cnx(moq_pq_conn_t *c, picoquic_cnx_t *cnx)
{
    if (!c || !c->cnx) return;          /* idempotent */
    pq_rx_unbind_all(c, cnx);
    pq_unbind_cnx(cnx);
    c->cnx = NULL;
    c->endpoint_ctx.cnx = NULL;         /* every endpoint op dereferences this */
}

bool moq_pq_conn_cnx_released(const moq_pq_conn_t *conn)
{
    /* A NULL conn holds no cnx, so it is trivially released. */
    return !conn || conn->cnx == NULL;
}

uint64_t moq_pq_conn_event_count(const moq_pq_conn_t *conn)
{
    return conn ? conn->events : 0;
}

bool moq_pq_conn_outbound_pending(const moq_pq_conn_t *conn)
{
    return conn && conn->bridge &&
           moq_transport_bridge_has_outbound_pending(conn->bridge);
}

uint64_t moq_pq_conn_event_token(const moq_pq_conn_t *conn)
{
    return conn && conn->bridge
               ? moq_transport_bridge_event_progress_token(conn->bridge) : 0;
}

bool moq_pq_conn_has_events(const moq_pq_conn_t *conn)
{
    return conn && conn->bridge && moq_transport_bridge_has_events(conn->bridge);
}

bool moq_pq_conn_terminal_observed(const moq_pq_conn_t *conn)
{
    bool observed = false;
    if (!conn || !conn->bridge) return false;
    (void)moq_transport_bridge_terminal_facts(conn->bridge, &observed);
    return observed;
}

void moq_pq_conn_release_transport(moq_pq_conn_t *conn)
{
    if (conn && conn->cnx) pq_release_cnx(conn, conn->cnx);
}

/* -- Inbound: picoquic callback → bridge ---------------------------- */

/* Call before picoquic builds packets; a refusal is fatal. */
static void pq_apply_priorities(moq_pq_conn_t *c, uint64_t now)
{
    if (moq_transport_bridge_is_terminal(c->bridge)) return;
    if (pq_endpoint_apply_priorities(&c->endpoint_ctx) != 0)
        moq_transport_bridge_on_transport_error(c->bridge, 0x1, now);
}

int moq_pq_callback(picoquic_cnx_t *cnx,
                      uint64_t stream_id,
                      uint8_t *bytes, size_t length,
                      picoquic_call_back_event_t event,
                      void *callback_ctx,
                      void *stream_ctx)
{
    moq_pq_conn_t *c = (moq_pq_conn_t *)callback_ctx;
    if (!c) return 0;

    /* Pull send: picoquic is ready to put bytes on the wire for `stream_id`.
     * `bytes` is the provide context, `length` the largest buffer available.
     * Serviced even while terminal so picoquic always gets a buffer response
     * (the queue is drained/empty by then, so it reneges). */
    if (event == picoquic_callback_prepare_to_send) {
        /* The resulting re-rank waits for the next service: changing stream
         * priorities inside prepare_to_send loses frames (a FIN never
         * reached the peer). */
        if (pq_endpoint_on_prepare_to_send(&c->endpoint_ctx, stream_id,
                                           bytes, length) && c->bridge)
            moq_transport_bridge_on_stream_drained(c->bridge, stream_id);
        if (c->after_callback)
            c->after_callback(c, c->user_ctx);
        return 0;
    }

    c->events++;

    /* Does picoquic hand the cnx back on THIS callback? Decided before the
     * terminal short-circuit below: a bridge that is already terminal (a local
     * close, a service fatal) would otherwise skip the release entirely and
     * leave every copy of the pointer dangling.
     *
     * picoquic_callback_close arrives with cnx_state already
     * picoquic_state_disconnected (picoquic_connection_disconnect sets it),
     * so for a server that is the deletion point.
     *
     * picoquic_callback_application_close is NOT: frames.c puts a connection
     * that is at or past picoquic_state_client_ready_start into
     * picoquic_state_closing_received and delivers the callback with the cnx
     * STILL LIVE -- its own picoquic_callback_close follows later. Only the
     * handshake-state branch, which sets picoquic_state_disconnected, is a
     * release point. Discriminating on the callback KIND alone would unbind a
     * live connection and leave picoquic calling into freed adapter memory. */
    bool release_cnx = false;
    if (event == picoquic_callback_close) {
        release_cnx = !picoquic_is_client(cnx);
    } else if (event == picoquic_callback_application_close) {
        release_cnx = !picoquic_is_client(cnx) &&
                      picoquic_get_cnx_state(cnx) ==
                          picoquic_state_disconnected;
    }

    /* Reliable resets whose prefix an earlier prepare_to_send handed over.
     * A stream that cannot be ended at all fails the transport with the
     * local failure code the bridge uses for a reset refused on the spot; an
     * already terminal bridge keeps its cause. The time is read here, while
     * the connection is still bound. */
    if (pq_endpoint_flush_resets(&c->endpoint_ctx) != 0)
        moq_transport_bridge_on_transport_error(c->bridge, 0x1, pq_now_us(cnx));

    if (moq_transport_bridge_is_terminal(c->bridge)) {
        /* No processing on a terminal adapter, but the hook contract is
         * state-independent: it fires on ALL callback exits. */
        if (release_cnx)
            pq_release_cnx(c, cnx);
        if (c->after_callback)
            c->after_callback(c, c->user_ctx);
        return 0;
    }
    uint64_t now = pq_now_us(cnx);

    switch (event) {
    case picoquic_callback_stream_data:
    case picoquic_callback_stream_fin: {
        bool fin = (event == picoquic_callback_stream_fin);
        bool is_bidi = PICOQUIC_IS_BIDIR_STREAM_ID(stream_id);

        if (is_bidi) {
            /* Control routing is profile-dependent. Bidi-control profiles
             * (draft-16) carry control on the FIRST client-initiated
             * bidirectional stream (MoQT §6.1: "The first stream opened is a
             * client-initiated bidirectional control stream ... which begins
             * with CLIENT_SETUP" -- identified by position, not a fixed QUIC
             * stream ID). We latch that stream on first sight and route it to
             * on_peer_control_bytes in both directions; every other bidi
             * stream is a request stream. This matches stream 0 for a peer
             * that opens control first (the common case) while also accepting
             * peers that reserve stream 0 and carry control on a higher bidi
             * stream (e.g. Apple's Network.framework). Uni-control-pair
             * profiles (draft-18) classify control among unidirectional
             * streams, so every bidi stream is a request stream. */
            bool uni_control = moq_transport_bridge_uses_uni_control(c->bridge);
            if (!uni_control && c->control_bidi_id == UINT64_MAX &&
                PICOQUIC_IS_CLIENT_STREAM_ID(stream_id)) {
                c->control_bidi_id = stream_id;
            }
            bool is_control = !uni_control &&
                stream_id == c->control_bidi_id;

            if (is_control) {
                /* The d16 bidi control stream gets the SAME per-stream receive
                 * flow control as every other stream (independent control: a
                 * blocked media stream never pauses control, and a blocked
                 * control stream pauses ONLY itself). Its routing kind is
                 * preserved through pause/replay. */
                if (pq_rx_on_data(c, stream_id, PQ_RX_CONTROL,
                                  bytes, length, fin, now) != 0)
                    break;      /* fatal already signalled; fall to the epilogue */
                break;
            }
        }
        /* Data-carrying stream (uni data, or a peer request bidi). Byte-level
         * receive backpressure lives here: a uni-control-pair control stream
         * (draft-18) rides the uni path -- the bridge classifies it internally,
         * and its per-stream window keeps it isolated from any blocked media
         * stream. */
        if (pq_rx_on_data(c, stream_id, is_bidi ? PQ_RX_BIDI : PQ_RX_UNI,
                          bytes, length, fin, now) != 0)
            break;      /* fatal already signalled; fall to the epilogue */
        break;
    }

    case picoquic_callback_stream_reset: {
        uint64_t error_code = picoquic_get_remote_stream_error(
            cnx, stream_id);
        /* Abandon any retained/paused receive state: the stream is gone. A
         * stopped half owed its end has it now, so its mark goes too. */
        pq_rx_stream_t *rst = pq_rx_find(c, stream_id);
        if (rst != NULL && rst->release_watch)
            picoquic_unlink_app_stream_ctx(cnx, stream_id);
        pq_rx_drop(c, stream_id);
        moq_transport_bridge_on_peer_stream_reset(
            c->bridge, stream_id, error_code, now);
        break;
    }

    case picoquic_callback_stop_sending: {
#if defined(PICOQUIC_STREAM_TERMINAL_CONTRACT_VERSION) && PICOQUIC_STREAM_TERMINAL_CONTRACT_VERSION >= 1
        uint64_t error_code;
        if (picoquic_get_remote_stop_error(cnx, stream_id, &error_code) != 0)
            return -1;
#else
        uint64_t error_code = picoquic_get_remote_stream_error(
            cnx, stream_id);
#endif
        moq_transport_bridge_on_peer_stop_sending(
            c->bridge, stream_id, error_code, now);
        break;
    }

#if defined(PICOQUIC_STREAM_TERMINAL_CONTRACT_VERSION) && PICOQUIC_STREAM_TERMINAL_CONTRACT_VERSION >= 1
    case picoquic_callback_stream_send_committed:
        moq_transport_bridge_on_local_stream_committed(c->bridge, stream_id, now);
        break;
#endif

    case picoquic_callback_stream_released:
        if (stream_ctx == (void *)c)
            pq_rx_on_release(c, cnx, stream_id, now);
        break;

    case picoquic_callback_datagram:
        moq_transport_bridge_on_peer_datagram(
            c->bridge, bytes, length, now);
        break;

    case picoquic_callback_close:
        moq_transport_bridge_on_transport_close(c->bridge, 0, now);
        break;

    case picoquic_callback_application_close: {
        uint64_t app_err = picoquic_get_application_error(cnx);
        moq_transport_bridge_on_transport_close(c->bridge, app_err, now);
        break;
    }

    default:
        break;
    }
    pq_apply_priorities(c, now);

    /* After the bridge has been told, so on_transport_close ran with a live
     * endpoint, and before the hook, so the hook observes the final state. */
    if (release_cnx)
        pq_release_cnx(c, cnx);

    if (c->after_callback)
        c->after_callback(c, c->user_ctx);
    return 0;
}

/* -- Service -------------------------------------------------------- */

int moq_pq_service(moq_pq_conn_t *conn, uint64_t now_us)
{
    if (!conn) return -1;   /* no connection: no hook to fire */

    moq_result_t rc;
    if (moq_transport_bridge_is_fatal(conn->bridge)) {
        /* Already-terminal exits still run the common epilogue: the hook
         * contract is state-independent ("fires on all paths including
         * fatal"), for service exactly as for the picoquic callback. */
        rc = MOQ_ERR_INTERNAL;
    } else if (moq_transport_bridge_is_closed(conn->bridge)) {
        rc = MOQ_OK;
    } else if (pq_endpoint_flush_resets(&conn->endpoint_ctx) != 0) {
        /* A deferred reset that cannot end its stream: fail the transport,
         * as for a reset refused on the spot, and do no further work. */
        moq_transport_bridge_on_transport_error(conn->bridge, 0x1, now_us);
        rc = MOQ_ERR_INTERNAL;
    } else {
        rc = moq_transport_bridge_service(conn->bridge, now_us);

        /* Retained bridge work may have just cleared: replay any bytes buffered
         * while a stream was paused and advance the receive window for streams
         * whose pending state is gone. Skipped once terminal (no window to
         * manage). */
        if (rc >= 0 && !moq_transport_bridge_is_terminal(conn->bridge)) {
            pq_rx_after_service(conn, now_us);
            pq_apply_priorities(conn, now_us);
            /* These steps can themselves go fatal (rejected grant, failed
             * replay or priority); success-after-fatal must never be
             * reported. */
            if (moq_transport_bridge_is_fatal(conn->bridge))
                rc = MOQ_ERR_INTERNAL;
        }
    }

    if (conn->after_callback)
        conn->after_callback(conn, conn->user_ctx);

    return rc < 0 ? -1 : 0;
}
