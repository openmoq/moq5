/*
 * picoquic_endpoint.c — Thin endpoint binding for picoquic.
 *
 * Implements moq_transport_endpoint_ops_t by forwarding to picoquic
 * API calls. Used by the bridge-based picoquic adapter.
 *
 * MoQ stream data uses picoquic's pull ("just in time") API: write() and
 * write_payload() copy/retain the bytes into the adapter-owned send queue and
 * mark the stream active; picoquic later asks for them via
 * picoquic_callback_prepare_to_send, serviced by pq_endpoint_on_prepare_to_send.
 * write returns WOULD_BLOCK when the queue's byte cap, one for the whole
 * connection, is reached (MOQ_TRANSPORT_CAP_SHARED_ADMISSION), so the bridge
 * retains and retries, and offers no other stream's bytes meanwhile; or when
 * the stream holds its share of the cap (MOQ_TRANSPORT_CAP_STREAM_SHARE), or
 * the FETCH responses and fills it marks paced hold theirs, so the bridge
 * holds back that stream alone.
 * reset_stream and stop_sending return codes are checked — non-zero maps to
 * ERROR (the bridge treats this as fatal).
 *
 * Reliable reset: reset_stream_at keeps a prefix of the stream with
 * RESET_STREAM_AT when both sides advertised the reset_stream_at transport
 * parameter. picoquic accepts a reliable size only up to the bytes it has
 * already sent, so a prefix still in the send queue is kept (the rest of the
 * queue is dropped) and the frame is issued once picoquic has pulled it.
 */

#include "picoquic_endpoint.h"
#include <stddef.h>

#if !defined(PICOQUIC_CLOSE_REASON_COPIED) || PICOQUIC_CLOSE_REASON_COPIED != 1
#error picoquic_must_copy_close_reasons_apply_libmoq_picoquic_patch_0005
#endif
#if !defined(PICOQUIC_TERMINAL_STREAM_ALREADY_CLOSED) || PICOQUIC_TERMINAL_STREAM_ALREADY_CLOSED != 1
#error picoquic_must_classify_terminal_stream_ops_apply_libmoq_picoquic_patch_0008
#endif

/* PICOQUIC_ERROR_DATAGRAM_TOO_LONG is defined in picoquic.h */
#ifndef PICOQUIC_ERROR_DATAGRAM_TOO_LONG
#define PICOQUIC_ERROR_DATAGRAM_TOO_LONG 0x43b
#endif

/* An opened stream exists at the provider before its first write: the ID is
 * reserved below picoquic's creation boundary, so the next open gets a fresh
 * ID and a reset before any write finds the stream. The stream sends nothing
 * until it is written or reset. */
static moq_transport_result_t pq_open(pq_endpoint_ctx_t *ep, int is_unidir,
                                      uint64_t *out_id)
{
    if (!ep->cnx) return MOQ_TRANSPORT_ERROR;   /* cnx released; see the header */
    uint64_t sid = picoquic_get_next_local_stream_id(ep->cnx, is_unidir);
    if (picoquic_set_app_stream_ctx(ep->cnx, sid, NULL) != 0 ||
        moq_pq_send_queue_opened(ep->queue, sid) != 0)
        return MOQ_TRANSPORT_ERROR;
#if defined(PICOQUIC_STREAM_TERMINAL_CONTRACT_VERSION) && PICOQUIC_STREAM_TERMINAL_CONTRACT_VERSION >= 1
    if (is_unidir && picoquic_enable_stream_send_commit(ep->cnx, sid) != 0)
        return MOQ_TRANSPORT_ERROR;
#endif
    *out_id = sid;
    return MOQ_TRANSPORT_OK;
}

static moq_transport_result_t pq_open_uni(void *ctx, uint64_t *out_id)
{
    return pq_open((pq_endpoint_ctx_t *)ctx, 1, out_id);
}

static moq_transport_result_t pq_open_bidi(void *ctx, uint64_t *out_id)
{
    return pq_open((pq_endpoint_ctx_t *)ctx, 0, out_id);
}

static int pq_apply_priority(void *ctx, uint64_t sid, uint8_t priority)
{
    pq_endpoint_ctx_t *ep = ctx;
    return ep->cnx ? picoquic_set_stream_priority(ep->cnx, sid, priority) : -1;
}

static moq_transport_result_t pq_priority(void *ctx, uint64_t sid, uint32_t key)
{
    pq_endpoint_ctx_t *ep = ctx;
    return moq_pq_send_queue_set_key(ep->queue, sid, key) == 0
        ? MOQ_TRANSPORT_OK : MOQ_TRANSPORT_ERROR;
}

static moq_transport_result_t pq_paced(void *ctx, uint64_t sid)
{
    pq_endpoint_ctx_t *ep = ctx;
    return moq_pq_send_queue_set_paced(ep->queue, sid) == 0
        ? MOQ_TRANSPORT_OK : MOQ_TRANSPORT_ERROR;
}

int pq_endpoint_apply_priorities(pq_endpoint_ctx_t *ep_ctx)
{
    if (!ep_ctx->cnx) return 0;
    return moq_pq_send_queue_apply_priorities(ep_ctx->queue,
                                              pq_apply_priority, ep_ctx);
}

/* picoquic clears a stream's application context on a reset and on an
 * active mark; the attaching adapter restores what it keeps there. */
static int pq_rebind(pq_endpoint_ctx_t *ep, uint64_t stream_id)
{
    return ep->rx_rebind ? ep->rx_rebind(ep->rx_owner, stream_id) : 0;
}

/* Map a queue push result to the bridge write contract. */
static moq_transport_result_t pq_push_result(pq_endpoint_ctx_t *ep,
                                              uint64_t stream_id, int r)
{
    if (!ep->cnx) return MOQ_TRANSPORT_ERROR;    /* cnx released */
    if (r < 0) return MOQ_TRANSPORT_ERROR;       /* allocation failure: fatal */
    if (r == 0) return MOQ_TRANSPORT_WOULD_BLOCK; /* connection queue cap */
    /* Bytes are queued; picoquic must poll the stream to pull them. A failure
     * to mark it active means they would never be sent -- treat as fatal. */
    if (picoquic_mark_active_stream(ep->cnx, stream_id, 1, NULL) != 0 ||
        pq_rebind(ep, stream_id) != 0)
        return MOQ_TRANSPORT_ERROR;
    return MOQ_TRANSPORT_OK;
}

static moq_transport_result_t pq_write(void *ctx, uint64_t stream_id,
                                        const uint8_t *data, size_t len,
                                        bool fin)
{
    pq_endpoint_ctx_t *ep = (pq_endpoint_ctx_t *)ctx;
    return pq_push_result(ep, stream_id,
        moq_pq_send_queue_push_copy(ep->queue, stream_id, data, len, fin));
}

/* The queue's cap is the shared budget. A released connection answers false:
 * the write itself reports that. */
static bool pq_budget_spent(void *ctx)
{
    pq_endpoint_ctx_t *ep = (pq_endpoint_ctx_t *)ctx;
    return ep->cnx && moq_pq_send_queue_budget_full(ep->queue);
}

static moq_transport_result_t pq_write_payload(void *ctx, uint64_t stream_id,
                                                moq_rcbuf_t *buf, bool fin)
{
    pq_endpoint_ctx_t *ep = (pq_endpoint_ctx_t *)ctx;
    return pq_push_result(ep, stream_id,
        moq_pq_send_queue_push_rcbuf(ep->queue, stream_id, buf, fin));
}

/* The outcome of a reset picoquic was asked for: 0 when it took the reset,
 * PICOQUIC_ERROR_STREAM_ALREADY_CLOSED when the stream's sending part has
 * already ended -- every byte and the FIN acknowledged, or the stream opened
 * and since retired (PICOQUIC_TERMINAL_STREAM_ALREADY_CLOSED) -- or any other
 * refusal, including a stream never opened or one this endpoint cannot send
 * on.
 * Only an accepted reset touches the stream: its queued bytes are abandoned
 * and its active mark cleared, so no prepare_to_send lands for it, and the
 * attaching adapter restores the context picoquic cleared. A terminal
 * sending part gets no frame, and nothing about it changes. */
static int pq_after_reset(pq_endpoint_ctx_t *ep, uint64_t sid, int rc)
{
    if (rc == PICOQUIC_ERROR_STREAM_ALREADY_CLOSED) return 0;
    if (rc != 0) return rc;
    moq_pq_send_queue_drop(ep->queue, sid);
    (void)picoquic_mark_active_stream(ep->cnx, sid, 0, NULL);
    return pq_rebind(ep, sid);
}

/* Idempotent (the bridge contract): a stream whose sending part has already
 * ended needs no reset, and the call is a no-op. The classification is
 * picoquic's, made before anything could create the stream. */
static moq_transport_result_t pq_reset(void *ctx, uint64_t stream_id,
                                        uint64_t error_code)
{
    pq_endpoint_ctx_t *ep = (pq_endpoint_ctx_t *)ctx;
    if (!ep->cnx) return MOQ_TRANSPORT_ERROR;
    int rc = picoquic_reset_stream(ep->cnx, stream_id, error_code);
    return pq_after_reset(ep, stream_id, rc) == 0
        ? MOQ_TRANSPORT_OK : MOQ_TRANSPORT_ERROR;
}

/* Both endpoints advertised reset_stream_at (picoquic latches the same
 * conjunction when it parses the peer's transport parameters). */
static bool pq_reset_at_negotiated(picoquic_cnx_t *cnx)
{
    const picoquic_tp_t *local = picoquic_get_transport_parameters(cnx, 1);
    const picoquic_tp_t *remote = picoquic_get_transport_parameters(cnx, 0);
    return local && remote && local->is_reset_stream_at_enabled &&
           remote->is_reset_stream_at_enabled;
}

/* The reliable prefix has been sent: reset with it. Should picoquic refuse,
 * the stream still ends, with a plain RESET_STREAM. */
static int pq_issue_reset_at(pq_endpoint_ctx_t *ep, uint64_t sid,
                             uint64_t error_code, uint64_t reliable_size)
{
    int rc = picoquic_reset_stream_at(ep->cnx, sid, error_code, reliable_size);
    if (rc == 0)
        ep->reliable_resets++;
    else if (rc != PICOQUIC_ERROR_STREAM_ALREADY_CLOSED)
        rc = picoquic_reset_stream(ep->cnx, sid, error_code);
    return pq_after_reset(ep, sid, rc);
}

static moq_transport_result_t pq_reset_at(void *ctx, uint64_t stream_id,
                                           uint64_t error_code,
                                           uint64_t reliable_size)
{
    pq_endpoint_ctx_t *ep = (pq_endpoint_ctx_t *)ctx;
    if (!ep->cnx) return MOQ_TRANSPORT_ERROR;
    if (!pq_reset_at_negotiated(ep->cnx)) return MOQ_TRANSPORT_DROPPED;
    /* Keep only what is still owed of the reliable prefix; once the queue
     * holds nothing for the stream, picoquic has sent at least that much. */
    if (moq_pq_send_queue_truncate(ep->queue, stream_id, reliable_size) == 0)
        return pq_issue_reset_at(ep, stream_id, error_code, reliable_size) == 0
            ? MOQ_TRANSPORT_OK : MOQ_TRANSPORT_ERROR;
    if (ep->deferred_count == ep->deferred_cap) {
        size_t ncap = ep->deferred_cap ? ep->deferred_cap * 2 : 4;
        pq_deferred_reset_t *n = (pq_deferred_reset_t *)ep->alloc.realloc(
            ep->deferred, ep->deferred_cap * sizeof(*n), ncap * sizeof(*n),
            ep->alloc.ctx);
        if (!n) return MOQ_TRANSPORT_ERROR;
        ep->deferred = n;
        ep->deferred_cap = ncap;
    }
    ep->deferred[ep->deferred_count++] = (pq_deferred_reset_t){
        .sid = stream_id, .error_code = error_code,
        .reliable_size = reliable_size };
    return MOQ_TRANSPORT_OK;
}

int pq_endpoint_flush_resets(pq_endpoint_ctx_t *ep)
{
    if (!ep || !ep->cnx) return 0;
    int failed = 0;
    size_t w = 0;
    for (size_t r = 0; r < ep->deferred_count; r++) {
        pq_deferred_reset_t d = ep->deferred[r];
        if (moq_pq_send_queue_has_data(ep->queue, d.sid)) {
            ep->deferred[w++] = d;
            continue;
        }
        if (pq_issue_reset_at(ep, d.sid, d.error_code, d.reliable_size) != 0)
            failed = 1;
    }
    ep->deferred_count = w;
    return failed ? -1 : 0;
}

bool pq_endpoint_on_prepare_to_send(pq_endpoint_ctx_t *ep,
                                    uint64_t stream_id,
                                    void *provide_ctx, size_t max)
{
    ep->prepare_count++;
    size_t nb = 0; bool is_fin = false, still = false;
    if (!moq_pq_send_queue_plan(ep->queue, stream_id, max,
                                &nb, &is_fin, &still)) {
        /* Nothing queued: renege so picoquic can fill the packet otherwise. */
        (void)picoquic_provide_stream_data_buffer(provide_ctx, 0, 0, 0);
        return false;
    }
    uint8_t *dst = picoquic_provide_stream_data_buffer(
        provide_ctx, nb, is_fin ? 1 : 0, still ? 1 : 0);
    if (!dst) return false;
    moq_pq_send_queue_commit(ep->queue, stream_id, dst, nb);
    ep->provided_bytes += nb;
    return !still;
}

void pq_endpoint_get_stats(const pq_endpoint_ctx_t *ep,
                           moq_pq_send_stats_t *out)
{
    if (!out) return;
    out->prepare_count = ep ? ep->prepare_count : 0;
    out->provided_bytes = ep ? ep->provided_bytes : 0;
    out->queue_high_water = ep ? moq_pq_send_queue_high_water(ep->queue) : 0;
    out->queue_would_block = ep ? moq_pq_send_queue_would_block_count(ep->queue) : 0;
}

static moq_transport_result_t pq_stop_sending(void *ctx, uint64_t stream_id,
                                               uint64_t error_code)
{
    pq_endpoint_ctx_t *ep = (pq_endpoint_ctx_t *)ctx;
    if (!ep->cnx) return MOQ_TRANSPORT_ERROR;
    /* The adapter's own record shows the receive half already terminal at
     * the transport (every byte and the FIN delivered): STOP_SENDING has
     * nothing left to stop, and picoquic may already have released the
     * stream, so its refusal would not be a failure of this cancellation.
     * The adapter discarded what it held; the stop is complete with no
     * frame. Only that positive fact skips the provider call; otherwise the
     * provider must distinguish a terminal no-op from a genuine refusal. */
    if (ep->rx_terminal_discard &&
        ep->rx_terminal_discard(ep->rx_owner, stream_id))
        return MOQ_TRANSPORT_OK;
    /* Idempotent as a reset is: picoquic answers a receiving part already
     * terminal -- reset by the peer, read to its final size, or retired with
     * the stream -- before changing anything. No frame/watch is due; notify
     * only that receive fact so held adapter input can be discarded.
     * Any other refusal stays an ERROR. */
    int rc = picoquic_stop_sending(ep->cnx, stream_id, error_code);
    if (rc == PICOQUIC_ERROR_STREAM_ALREADY_CLOSED) {
        if (ep->rx_stop_terminal) ep->rx_stop_terminal(ep->rx_owner, stream_id);
        return MOQ_TRANSPORT_OK;
    }
    if (rc != 0) return MOQ_TRANSPORT_ERROR;
    if (ep->rx_stopped && ep->rx_stopped(ep->rx_owner, stream_id) != 0)
        return MOQ_TRANSPORT_ERROR;
    return MOQ_TRANSPORT_OK;
}

/*
 * The negotiated max datagram frame size the PEER will accept, i.e. the
 * largest datagram we may send. Zero means the peer did not negotiate QUIC
 * DATAGRAM (no transport parameter), so this connection has no datagram
 * capability -- the honest per-connection answer regardless of the static
 * CAP_DATAGRAM advertisement.
 */
static size_t pq_max_datagram_size(void *ctx)
{
    pq_endpoint_ctx_t *ep = (pq_endpoint_ctx_t *)ctx;
    if (!ep->cnx) return 0;             /* cnx released: no capacity */
    picoquic_tp_t const *remote =
        picoquic_get_transport_parameters(ep->cnx, 0 /* remote */);
    if (!remote) return 0;
    return (size_t)remote->max_datagram_frame_size;
}

static moq_transport_result_t pq_send_datagram(void *ctx,
                                                const uint8_t *data,
                                                size_t len)
{
    pq_endpoint_ctx_t *ep = (pq_endpoint_ctx_t *)ctx;
    if (!ep->cnx) return MOQ_TRANSPORT_DROPPED;  /* cnx released */

    /* Honesty gate: picoquic only enforces the negotiated limit for datagrams
     * above its "cautious length", so a small datagram queued on a connection
     * where the peer never negotiated DATAGRAM would sit in the queue and
     * never be sent. Refuse it deterministically instead of silently dropping
     * it later: report DROPPED when there is no negotiated capacity, TOO_LARGE
     * when the datagram exceeds the negotiated frame size. */
    picoquic_tp_t const *remote =
        picoquic_get_transport_parameters(ep->cnx, 0 /* remote */);
    if (!remote || remote->max_datagram_frame_size == 0)
        return MOQ_TRANSPORT_DROPPED;
    if (len > remote->max_datagram_frame_size)
        return MOQ_TRANSPORT_TOO_LARGE;

    int rc = picoquic_queue_datagram_frame(ep->cnx, len, data);
    if (rc == 0) return MOQ_TRANSPORT_OK;
    if (rc == PICOQUIC_ERROR_DATAGRAM_TOO_LONG)
        return MOQ_TRANSPORT_TOO_LARGE;
    return MOQ_TRANSPORT_DROPPED;
}

/*
 * picoquic_close_ex accepts a reason string. We forward the reason
 * if provided, bounded here to 255 bytes. The qualified picoquic provider
 * copies the string before returning (patch 0005).
 */
static moq_transport_result_t pq_close(void *ctx, uint64_t code,
                                        const uint8_t *reason,
                                        size_t reason_len)
{
    pq_endpoint_ctx_t *ep = (pq_endpoint_ctx_t *)ctx;
    /* A released cnx no longer exists, so the close it asked for is already
     * satisfied. Reporting an error here would fatalize a bridge that is only
     * tidying up after a connection picoquic already reclaimed. */
    if (!ep->cnx) return MOQ_TRANSPORT_OK;
    int rc;
    if (reason && reason_len > 0) {
        char buf[256];
        size_t copy = reason_len < sizeof(buf) - 1 ? reason_len : sizeof(buf) - 1;
        for (size_t i = 0; i < copy; i++) buf[i] = (char)reason[i];
        buf[copy] = '\0';
        rc = picoquic_close_ex(ep->cnx, code, buf);
    } else {
        rc = picoquic_close(ep->cnx, code);
    }
    return rc == 0 ? MOQ_TRANSPORT_OK : MOQ_TRANSPORT_ERROR;
}

int pq_endpoint_init(moq_transport_endpoint_ops_t *ops,
                     pq_endpoint_ctx_t *ep_ctx,
                     picoquic_cnx_t *cnx,
                     const moq_alloc_t *alloc,
                     uint64_t queue_cap)
{
    ep_ctx->cnx = cnx;
    ep_ctx->alloc = *alloc;
    ep_ctx->deferred = NULL;
    ep_ctx->deferred_count = ep_ctx->deferred_cap = 0;
    ep_ctx->reliable_resets = 0;
    ep_ctx->rx_terminal_discard = NULL;
    ep_ctx->rx_stop_terminal = NULL;
    ep_ctx->rx_stopped = NULL;
    ep_ctx->rx_rebind = NULL;
    ep_ctx->rx_owner = NULL;
    ep_ctx->queue = moq_pq_send_queue_create(alloc, queue_cap);
    if (!ep_ctx->queue) return -1;

    *ops = (moq_transport_endpoint_ops_t){
        .struct_size     = sizeof(moq_transport_endpoint_ops_t),
        .capabilities    = MOQ_TRANSPORT_CAP_DATAGRAM |
                           MOQ_TRANSPORT_CAP_WRITE_PAYLOAD |
                           MOQ_TRANSPORT_CAP_HOLD_INPUT |
                           MOQ_TRANSPORT_CAP_RELIABLE_RESET |
                           MOQ_TRANSPORT_CAP_STREAM_DRAINED |
                           MOQ_TRANSPORT_CAP_SHARED_ADMISSION |
                           MOQ_TRANSPORT_CAP_STREAM_SHARE,
        .open_uni        = pq_open_uni,
        .open_bidi       = pq_open_bidi,
        .write           = pq_write,
        .write_payload   = pq_write_payload,
        .reset_stream    = pq_reset,
        .stop_sending    = pq_stop_sending,
        .send_datagram   = pq_send_datagram,
        .max_datagram_size = pq_max_datagram_size,
        .close_transport = pq_close,
        .set_stream_priority = pq_priority,
        .reset_stream_at = pq_reset_at,
        .budget_spent    = pq_budget_spent,
        .set_stream_paced = pq_paced,
    };
#if defined(PICOQUIC_STREAM_TERMINAL_CONTRACT_VERSION) && PICOQUIC_STREAM_TERMINAL_CONTRACT_VERSION >= 1
    ops->capabilities |= MOQ_TRANSPORT_CAP_COMMIT_REPORT;
#endif
    return 0;
}

void pq_endpoint_cleanup(pq_endpoint_ctx_t *ep_ctx)
{
    if (!ep_ctx) return;
    moq_pq_send_queue_destroy(ep_ctx->queue);
    ep_ctx->queue = NULL;
    if (ep_ctx->deferred)
        ep_ctx->alloc.free(ep_ctx->deferred,
                           ep_ctx->deferred_cap * sizeof(*ep_ctx->deferred),
                           ep_ctx->alloc.ctx);
    ep_ctx->deferred = NULL;
    ep_ctx->deferred_count = ep_ctx->deferred_cap = 0;
}
