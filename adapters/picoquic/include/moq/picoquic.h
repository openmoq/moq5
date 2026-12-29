#ifndef MOQ_PICOQUIC_H
#define MOQ_PICOQUIC_H

/*
 * Stability: pre-1.0, transport-specific adapter API. Mature enough for
 * integration pilots, but may change before 1.0.
 *
 * moq-adapter-picoquic: bridges moq-core sessions to a real QUIC
 * transport via picoquic.
 *
 * The adapter translates session actions (SEND_CONTROL, SEND_DATA,
 * SEND_DATAGRAM, RESET_DATA, STOP_DATA, CLOSE_SESSION) into picoquic
 * stream/datagram operations, and routes inbound stream bytes, resets,
 * stops, and datagrams into the corresponding session input functions.
 *
 * Receive backpressure: every inbound stream (data, request bidi, AND control)
 * is placed under picoquic application-controlled flow control, so a stalled
 * application (the session returning MOQ_ERR_WOULD_BLOCK) becomes real
 * per-stream QUIC backpressure -- the adapter withholds MAX_STREAM_DATA until
 * service() drains the stall, stopping the peer's sender at the advertised
 * window instead of letting the receive window run away. It is strictly
 * per-stream and independent: a blocked media stream never pauses control or
 * another stream, and a blocked control stream pauses only itself. Credit is
 * granted in budget/2 batches anchored to application progress, which bounds
 * the ADAPTER-INDUCED connection-wide MAX_DATA increments to <= 2x progress
 * (picoquic couples stream grants to connection MAX_DATA in
 * picoquic_open_flow_control). picoquic's own automatic MAX_DATA growth is
 * independent and NOT bounded by the adapter; total connection arrest is
 * derivative -- it holds because delivery (which anchors the automatic
 * advance) stops once the frozen stream windows are exhausted. See the block
 * comment in moq_picoquic.c for the exact accounting, the retained-byte
 * replay contract, and the derivative connection-arrest argument.
 *
 * Receive admission: the adapter declares MOQ_TRANSPORT_CAP_HOLD_INPUT. When
 * the session has no free receive entry for a NEW peer data stream, the
 * bridge refuses that stream's chunk (MOQ_ERR_INPUT_NOT_CONSUMED) instead of
 * letting the session STOP it unparsed or discard it; the adapter keeps
 * exactly that chunk (bytes and FIN) in the stream's retention buffer under
 * the same window budget, freezes the stream's credit, queues later bytes
 * and a later FIN behind it in order, and redelivers it from service() once
 * the session can admit a stream again -- refused again (another stream took
 * the entry first) it is kept as is, losslessly. Retention memory failure or
 * a window overrun is reported through the existing transport-error path,
 * never as a silent acceptance.
 *
 * Retained memory. The unconditional bound is what the adapter actually
 * allocates: the sum of the retention-buffer capacities of the live receive
 * entries (each capacity never exceeds that stream's budget, and a buffer is
 * released when its stream retires or its bytes are replayed) plus the
 * receive table itself (grown by doubling, slots reused but never returned
 * until the connection is destroyed, so its high-water capacity is
 * retained) plus per-entry metadata. Bytes the session retained under its
 * own WOULD_BLOCK are session memory, and bytes picoquic holds before the
 * callback are the provider's; neither is counted here. A tighter maximum
 * follows from the caller's own configuration, per category: peer
 * unidirectional streams are bounded by the window this endpoint advertised
 * for them (initial_max_stream_data_uni) times the number of such streams
 * picoquic lets the peer keep open at once (initial_max_streams_uni
 * governs concurrency, not lifetime: picoquic re-credits a stream as each
 * one completes); peer-initiated bidirectional streams likewise by
 * initial_max_stream_data_bidi_remote and initial_max_streams_bidi;
 * locally initiated bidirectional streams (request streams, whose receive
 * half this adapter also tracks) by initial_max_stream_data_bidi_local times
 * however many such streams the PEER's MAX_STREAMS allows this endpoint to
 * open, which is not under this endpoint's control. All of these are
 * caller-configured values (picoquic's defaults, or what the threaded helper
 * or the application stamped through picoquic_set_default_tp_value); there
 * is no fixed attach-wide constant under arbitrary caller settings.
 *
 * Caller contract: do NOT enable picoquic_set_max_data_control (nonzero) on a
 * quic context whose connections are attached to this adapter. In its nonzero
 * mode picoquic_open_flow_control (the credit mechanism this adapter depends
 * on) still grants stream windows but stops raising the connection window,
 * which then stays at the caller's limit, and the conflict is not detectable
 * through picoquic's public API.
 *
 * Transport parameters are fixed at attach. Attach (moq_pq_conn_create) only
 * once the connection's local transport parameters are final -- for a client,
 * after any picoquic_set_transport_parameters; for a server, as picoquic
 * created the connection from the context defaults -- and never call
 * picoquic_set_transport_parameters on an attached connection: it replaces
 * the local parameters wholesale and restarts picoquic's per-connection
 * stream limits while the streams it already counted stay counted, under
 * this adapter's receive accounting. Create refuses a connection whose
 * local transport parameters cannot be read, before taking anything. The
 * adapter samples initial_max_streams_uni at attach and fails the
 * connection closed (the transport-error path) when a service pass finds it
 * changed or unreadable. That check sees only a change of that one value;
 * it does not see other parameters or the stream-credit history before
 * attach, so attaching to a connection that has already carried peer streams
 * is not supported.
 *
 * One moq_pq_conn_t per MoQ session/QUIC connection. The adapter does
 * not own the picoquic context or connection — those are created and
 * driven by the application's event loop.
 *
 * Thread safety: none. All calls must be serialized on the same thread
 * that drives picoquic (the callback thread).
 *
 * Reliable resets: when both endpoints advertise the reset_stream_at
 * transport parameter (picoquic_set_default_tp_value(quic,
 * picoquic_tp_reset_stream_at, 1) before the connection is created; the
 * threaded facade sets it), a data stream reset keeps its stream header
 * with RESET_STREAM_AT; otherwise it is a plain RESET_STREAM. A reset whose
 * header picoquic has not sent yet is completed by a later moq_pq_service()
 * or picoquic callback, once picoquic has taken the header.
 *
 * Transport binding: a session whose wire profile requires one
 * (moq_session_binding_requirements() != 0, e.g. draft-22) must be bound by
 * the attaching caller with moq_session_bind_transport() before
 * moq_session_start(): kind MOQ_BINDING_RAW_QUIC, the handshake-complete
 * fact once the connection is ready, QUIC DATAGRAM support from the local
 * and remote transport parameters (picoquic_get_transport_parameters(cnx,
 * 1 / 0)->max_datagram_frame_size: receive follows the local one, send the
 * peer's), and the connection target -- the client's authority and
 * path/query, the server's accept_uri policy. A profile without
 * requirements (draft-16, draft-18) accepts the same binding optionally,
 * with no facts needed: a client connecting to a moqt URI binds its target
 * before moq_session_start() so its setup names it. The adapter never binds
 * or starts the session; the threaded facade in <moq/picoquic_threaded.h>
 * does.
 */

#include <moq/session.h>
#include <picoquic.h>

/* Draft-16 ALPN for picoquic connection setup. */
#define MOQ_PQ_ALPN_DRAFT16  "moqt-16"
#define MOQ_PQ_ALPN_DEFAULT  MOQ_PQ_ALPN_DRAFT16

#ifdef __cplusplus
extern "C" {
#endif

typedef struct moq_pq_conn moq_pq_conn_t;

typedef struct moq_pq_conn_cfg {
    uint32_t         struct_size;
    moq_session_t   *session;
    picoquic_cnx_t  *cnx;
    const moq_alloc_t *alloc;
    void            *user_ctx;  /* opaque application context; default NULL */
    /*
     * Optional hook invoked after moq_pq_callback() and moq_pq_service()
     * complete. Receives the adapter connection and user_ctx. Intended
     * for signaling (e.g. waking a blocked thread) without requiring
     * an application callback wrapper around the picoquic callback.
     *
     * Non-reentrant: do not call moq_pq_*, moq_session_*, or
     * moq_pq_conn_destroy from inside the hook. The adapter reads
     * internal state after the hook returns. Signal-only.
     *
     * Not invoked from arbitrary internal helpers — only from the two
     * documented adapter entry points. Fires on all paths including
     * fatal. May be NULL (default).
     */
    void (*after_callback)(moq_pq_conn_t *conn, void *user_ctx);
    /*
     * Appended (read only when struct_size covers it): the most outbound
     * stream bytes the adapter queues for picoquic; the bridge holds the
     * rest, in priority order, up to 1 MiB in total (at least 128 KiB in
     * the bridge). 0 = 128 KiB.
     */
    uint64_t send_queue_cap_bytes;
} moq_pq_conn_cfg_t;

/*
 * Initialize a config to defaults.
 *
 * ABI note: this pointer-only form cannot know the caller's storage size, so
 * it clears and stamps ONLY the frozen v0 prefix (the fields up to but not
 * including user_ctx). That keeps it safe for a binary compiled against ANY
 * version of this header calling ANY version of the library -- it never writes
 * past the caller's object. Appended fields (user_ctx, after_callback) are left
 * untouched and are NOT enabled (struct_size stays at the v0 size, so
 * moq_pq_conn_create ignores them).
 *
 * To use the appended fields, initialize with moq_pq_conn_cfg_init_sized(),
 * passing sizeof(*cfg) from your compilation unit; that clears the full struct
 * you allocated and stamps the matching size.
 */
void moq_pq_conn_cfg_init(moq_pq_conn_cfg_t *cfg);

/*
 * Size-aware initializer. Clears min(cfg_size, sizeof(*cfg)) bytes and stamps
 * struct_size to that size, where cfg_size is sizeof(*cfg) in the CALLER's
 * compilation unit. This is the ABI-safe way for a current caller to enable
 * the appended fields, and the recommended form for new code:
 *
 *     moq_pq_conn_cfg_t cfg;
 *     moq_pq_conn_cfg_init_sized(&cfg, sizeof(cfg));
 *     cfg.user_ctx = ...;
 */
void moq_pq_conn_cfg_init_sized(moq_pq_conn_cfg_t *cfg, size_t cfg_size);

/*
 * Create an adapter connection binding a moq_session to a picoquic
 * connection. The session and cnx must already exist and be in a
 * usable state (ESTABLISHED or handshaking).
 *
 * The adapter registers itself as the picoquic stream/datagram
 * callback context. The application must call moq_pq_service()
 * after each picoquic event loop iteration to pump session actions
 * into the QUIC connection.
 *
 * QUIC DATAGRAM (attach mode): this adapter routes datagrams but does NOT
 * configure the caller-owned cnx. To send/receive datagrams the application
 * must enable negotiation on its own picoquic context BEFORE the handshake --
 * e.g. picoquic_set_default_tp_value(quic, picoquic_tp_max_datagram_frame_size,
 * size) on the quic, or set the per-cnx local transport parameter. Without
 * negotiation the peer's max is 0 and datagram sends are dropped non-fatally
 * (reported via the endpoint's max_datagram_size / send_datagram). The managed
 * moq_pq_threaded helper enables this by default; raw attach callers do not get
 * it for free.
 */
int moq_pq_conn_create(const moq_pq_conn_cfg_t *cfg,
                         moq_pq_conn_t **out);

/*
 * Destroy an adapter connection. The cnx stays the caller's. If it is still
 * live, the adapter first unbinds itself: it clears the cnx's app wake time
 * (picoquic_set_app_wake_time(cnx, 0)) and callback, so picoquic never calls
 * into the freed adapter or exits its packet loop on a stale timer. The cnx
 * then has no application callback, and stream data the peer sends later
 * closes it with INTERNAL_ERROR. A caller that keeps the connection installs
 * its own callback (picoquic_set_callback) and re-arms any app wake time it
 * needs before picoquic processes another event; otherwise it closes or
 * deletes the connection itself.
 */
void moq_pq_conn_destroy(moq_pq_conn_t *conn);

/*
 * Get the underlying moq_session for direct facade/API use.
 */
moq_session_t *moq_pq_conn_session(moq_pq_conn_t *conn);

/*
 * Opaque application context stored on the adapter connection.
 *
 * Intended pattern: the application wraps the picoquic callback to
 * add side effects, and recovers its own state from the adapter via
 * moq_pq_conn_user_ctx() without maintaining an external map from
 * picoquic connection to app state.
 *
 * Set at creation via moq_pq_conn_cfg_t.user_ctx, or at any time
 * via moq_pq_conn_set_user_ctx(). The adapter never reads or
 * modifies user_ctx itself.
 */
void *moq_pq_conn_user_ctx(const moq_pq_conn_t *conn);
void  moq_pq_conn_set_user_ctx(moq_pq_conn_t *conn, void *user_ctx);

/*
 * Query whether the adapter has entered a terminal fatal state.
 *
 * The adapter goes fatal when a non-recoverable error occurs during
 * moq_pq_callback() or moq_pq_service() — e.g. pre-retention
 * WOULD_BLOCK or a session protocol violation. After this point the
 * adapter will not process further events.
 *
 * App event loops use this to decide when to tear down the
 * connection and log the error. It is not a recovery mechanism:
 * once fatal, the adapter and its session are done.
 */
bool     moq_pq_conn_is_fatal(const moq_pq_conn_t *conn);
uint64_t moq_pq_conn_fatal_code(const moq_pq_conn_t *conn);

/*
 * Query whether the adapter reached terminal non-fatal close.
 *
 * is_closed() means the session or peer initiated a transport close.
 * close_code distinguishes the reason:
 *   - 0:      normal close (GOAWAY drain, clean shutdown)
 *   - nonzero: peer/session close with application error code
 *
 * After is_closed(), moq_pq_service() returns 0 and no further
 * processing occurs. This is distinct from is_fatal(), which
 * indicates an adapter or bridge internal failure.
 */
bool     moq_pq_conn_is_closed(const moq_pq_conn_t *conn);
uint64_t moq_pq_conn_close_code(const moq_pq_conn_t *conn);

/*
 * Pump session actions and retry pending inbound work.
 *
 * 1. Drains session actions into the picoquic connection.
 * 2. Retries any inbound operations that returned WOULD_BLOCK:
 *    - Control bytes: via moq_session_process_pending
 *    - Data/bidi bytes: empty retry (session retained input)
 *    - Deferred FIN: delivered after pending data retry succeeds
 *    - STOP_SENDING: retries with stored error code
 * 3. Drains any new actions produced by retries.
 *
 * Pre-retention WOULD_BLOCK (session did not create stream state)
 * is treated as fatal — the session has exhausted both stream
 * slots and action queue capacity.
 *
 * Datagrams that hit WOULD_BLOCK are silently dropped (lossy).
 * Returns 0 on success, negative on fatal error.
 */
int moq_pq_service(moq_pq_conn_t *conn, uint64_t now_us);

/*
 * Picoquic stream data callback. Install this as the connection's
 * callback function. The callback context must be the moq_pq_conn_t*.
 *
 * Usage:
 *   picoquic_set_callback(cnx, moq_pq_callback, adapter_conn);
 */
int moq_pq_callback(picoquic_cnx_t *cnx,
                      uint64_t stream_id,
                      uint8_t *bytes, size_t length,
                      picoquic_call_back_event_t event,
                      void *callback_ctx,
                      void *stream_ctx);

#ifdef __cplusplus
}
#endif

#endif /* MOQ_PICOQUIC_H */
