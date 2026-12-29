#ifndef MOQ_PICO_WT_ADAPTER_H
#define MOQ_PICO_WT_ADAPTER_H

/*
 * Picoquic WebTransport adapter — internal header.
 *
 * Defines the private moq_pico_wt_conn struct layout. The public,
 * opaque API lives in <moq/pico_wt.h>; this header is for the adapter
 * implementation and white-box tests that need internal fields
 * (bridge, stream counters, classification state).
 *
 * Not installed. Experimental, build-tree only.
 */

#include <moq/pico_wt.h>
#include <moq/transport_bridge.h>
#include "pico_wt_endpoint.h"

/*
 * Routing kind for an inbound WT data stream, preserved across pause/replay so
 * retained bytes re-enter the bridge through the same handler they would have
 * used when they arrived (a paused draft-16 control bidi replays through the
 * control path, not the bidi path).
 */
typedef enum pw_rx_kind {
    PW_RX_UNI = 0,
    PW_RX_BIDI = 1,
    PW_RX_CONTROL = 2
} pw_rx_kind_t;

/*
 * Per-stream inbound receive state.
 *
 * The WT callback hands us borrowed bytes and will not redeliver them, and the
 * session can refuse them (WOULD_BLOCK) when its event queue is full. So the
 * adapter owns this stream's QUIC receive window (picoquic_set_app_flow_control)
 * and keeps it at most `budget` bytes ahead of what the session has taken:
 * while the stream has retained work the window is NOT advanced, so the peer
 * stalls once it exhausts the frozen window. Bytes already inside that window
 * are retained here and replayed in order.
 *
 * `delivered` tracks picoquic's consumed_offset, which counts bytes handed from
 * the transport INTO the callback -- it is incremented before the callback runs
 * (picoquic/picoquic/frames.c) -- so it is NOT a measure of application
 * progress. Anchoring credit on it alone would replenish the window from
 * transport-to-callback delivery and let blocked session input grow without
 * bound. The retained-work gate is what prevents that: because no grant issues
 * while the stream still owes the bridge work, an advance can only follow the
 * session draining that work, and therefore corresponds to session catch-up.
 */
typedef struct pw_rx_stream {
    uint64_t stream_id;
    uint8_t *buf;          /* bytes retained while paused, awaiting replay */
    size_t   buf_off;     /* first byte still owed; the ones before are replayed */
    size_t   buf_len;     /* bytes still owed, from buf_off */
    size_t   buf_cap;
    uint64_t delivered;    /* callback-delivered bytes == consumed_offset;
                            * NOT application progress (see above) */
    uint64_t blocked;      /* bytes of the chunk the session last refused */
    uint64_t budget;       /* window headroom kept ahead of session intake */
    uint64_t granted;      /* absolute window last advertised */
    uint8_t  kind;         /* pw_rx_kind_t */
    /* Bridge-managed parser bytes, accepted separately from held input. */
    moq_transport_uni_prefix_t uni_prefix;
    bool     app_fc;       /* this adapter owns the stream's window */
    bool     rx_complete;  /* the transport already delivered every byte and
                            * the FIN (and may have retired the stream): no
                            * window to take or advance */
    bool     paused;       /* has retained/blocked work; must not feed bridge */
    bool     buf_fin;      /* a peer FIN follows the retained bytes */
    bool     fin_blocked;  /* the FIN rode the chunk that blocked */
    /* Receive admission (MOQ_TRANSPORT_CAP_HOLD_INPUT): the bridge refused a
     * chunk of a stream the session could not admit yet. The adapter owes
     * exactly that chunk: it sits at the front of `buf` (held_len bytes,
     * held_fin its FIN flag); later bytes and a later FIN queue behind it in
     * order, and nothing is bridge-owned (`blocked` stays 0) until the
     * redelivery is accepted. */
    bool     held_input;
    bool     held_fin;
    size_t   held_len;
    bool     admission_stopped; /* discard until a real receive terminal/release */
    /* h3zero released the stream while retained work was still owed to the
     * bridge: its terminal follows that work (pw_rx_after_service). */
    bool     released;
    bool     active;
} pw_rx_stream_t;

struct moq_pico_wt_conn {
    moq_session_t              *session;
    picoquic_cnx_t             *cnx;
    moq_alloc_t                 alloc;

    moq_transport_bridge_t     *bridge;
    moq_transport_endpoint_ops_t endpoint_ops;
    pico_wt_endpoint_ctx_t       endpoint_ctx;

    h3zero_callback_ctx_t      *h3_ctx;
    h3zero_stream_ctx_t        *control_stream_ctx;
    uint64_t                    control_stream_id;

    /* Accumulator for inbound WT capsules on the control stream
     * (CLOSE_WEBTRANSPORT_SESSION). Released in destroy. */
    picowt_capsule_t            inbound_capsule;

    /* MoQ control stream classification (perspective-aware) */
    moq_perspective_t           perspective;
    bool                        first_peer_wt_bidi_seen;
    bool                        prefix_registered;
    uint64_t                    moq_control_stream_id;

    void                       *user_ctx;

    /* Stream tracking (internal, for conformance/test use). */
    size_t                      opened_bidi_count;
    uint64_t                    last_opened_bidi_id;
    size_t                      opened_uni_count;
    uint64_t                    last_opened_uni_id;

    /* Inbound stop_sending tracking (internal, test-visible). */
    size_t                      stop_sending_count;
    uint64_t                    last_stop_sending_stream_id;

    /* Whole-stream terminals reported from h3zero's stream release
     * (internal, test-visible). */
    size_t                      stream_terminal_count;

    /* Inbound receive-flow-control state, one entry per tracked WT data
     * stream. Grown on demand; slots are reused after a stream retires. */
    pw_rx_stream_t             *rx;
    size_t                      rx_count;
    size_t                      rx_cap;
    /* A nested FIN service owes a fresh full sweep, never recursive replay. */
    bool                        rx_sweep_active;
    bool                        rx_resweep_owed;

    /* Set only while a host feeds a stream the transport already completed
     * (pico_wt_conn_rx_replay_complete_begin/_end). */
    bool                        rx_replay_complete;
    uint64_t                    rx_replay_complete_sid;

    /* The peer-unidirectional stream credit (initial_max_streams_uni)
     * this endpoint's transport parameters carried when the adapter attached,
     * after picowt's own adjustment (picowt_set_transport_parameters raises
     * it to at least 63). A later picoquic_set_transport_parameters on the
     * connection is outside the attach contract (see <moq/pico_wt.h>), and a
     * change of this value found by a receive sweep fails the connection
     * closed. */
    uint64_t                    tp_max_streams_uni;
};

/*
 * Adapter-private fatal code recorded on the bridge when the adapter cannot
 * honour an inbound condition at all: an allocation failure while retaining
 * bytes, or an inability to establish or advance the owned receive window.
 * Session backpressure is NOT such a condition -- a stream that refuses bytes
 * is paused and its credit withheld, never torn down.
 *
 * Deliberately distinct from the shared bridge's codes so diagnostics and
 * tests can identify this exact adapter-initiated teardown: the bridge uses
 * 0x1 for generic internal fatals (NOMEM, session errors, ...) and 0x3 for the
 * "bytes arrived on a stream with pending inbound" contract violation, so we
 * use 0x10. The peer still sees picoquic's PICOQUIC_TRANSPORT_INTERNAL_ERROR,
 * raised when the callback returns -1.
 */
#define PICO_WT_INBOUND_FATAL_CODE 0x10

/* Bracket the feeding of a peer stream whose every byte, and its FIN, the
 * transport delivered before this adapter existed, so the transport may
 * already have retired it: the stream's receive state, created on first
 * sight, is recorded complete, with no receive window to take or advance.
 * Failing to create that state is the adapter's ordinary inbound failure.
 *
 * Inline over the private layout, like pico_wt_conn_on_quic_lost: the managed
 * facade is a separate library from this adapter, and the adapter exports
 * only its public API. */
static inline void pico_wt_conn_rx_replay_complete_begin(moq_pico_wt_conn_t *c,
                                                         uint64_t sid)
{
    if (!c) return;
    c->rx_replay_complete = true;
    c->rx_replay_complete_sid = sid;
}

static inline void pico_wt_conn_rx_replay_complete_end(moq_pico_wt_conn_t *c)
{
    if (c) c->rx_replay_complete = false;
}

/* Whether the QUIC connection ended in order: no transport error on either
 * side (idle timeout, stateless reset and local failures are transport
 * errors), and no application error on either side other than H3_NO_ERROR
 * (0x100). Anything else -- including this side closing with an application
 * error -- is an abrupt loss. */
static inline bool pico_wt_quic_close_is_orderly(picoquic_cnx_t *cnx)
{
    if (!cnx) return false;
    uint64_t local = 0, remote = 0, local_app = 0, remote_app = 0;
    picoquic_get_close_reasons(cnx, &local, &remote, &local_app, &remote_app);
    return local == 0 && remote == 0 &&
           (local_app == 0 || local_app == H3ZERO_NO_ERROR) &&
           (remote_app == 0 || remote_app == H3ZERO_NO_ERROR);
}

/* The QUIC connection carrying the session is gone (the managed facade sees it
 * disconnected, or h3zero drops the session with it). A close capsule or a
 * clean CONNECT FIN would already have closed the bridge, and that code
 * stands. Otherwise the outcome follows how the connection ended: the peer's
 * orderly close ends the session cleanly with code 0, while an abrupt loss is
 * a transport-origin failure with no MoQ code, reported with the adapter's
 * generic code.
 *
 * WebTransport does not list a connection close among the session's
 * terminals; treating an orderly close as a clean end is this adapter's
 * reading of "no session terminal, and the connection ended without error".
 * It matters most on the server side, where h3zero delivers a close capsule
 * (and its FIN) to the adapter but passes a bare zero-length FIN on the
 * CONNECT stream to no callback. */
#if defined(MOQ_PICO_WT_TEST_QUIC_LOST)
/* Test observer (a test build that compiles the adapter and the facade
 * together): every report of a lost connection, and whether the session had
 * already ended when it came. */
extern void (*pw_test_quic_lost_observer)(moq_pico_wt_conn_t *c,
                                          bool was_terminal);
#endif

static inline void pico_wt_conn_on_quic_lost(moq_pico_wt_conn_t *c,
                                             picoquic_cnx_t *cnx, uint64_t now)
{
#if defined(MOQ_PICO_WT_TEST_QUIC_LOST)
    if (pw_test_quic_lost_observer && c)
        pw_test_quic_lost_observer(c, moq_transport_bridge_is_terminal(c->bridge));
#endif
    if (!c || moq_transport_bridge_is_terminal(c->bridge)) return;
    if (pico_wt_quic_close_is_orderly(cnx))
        moq_transport_bridge_on_transport_close(c->bridge, 0, now);
    else
        moq_transport_bridge_on_transport_error(c->bridge, 0x1, now);
}

#endif /* MOQ_PICO_WT_ADAPTER_H */
