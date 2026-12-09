#ifndef MOQ_PICO_WT_H
#define MOQ_PICO_WT_H

/*
 * moq-adapter-pico-wt: bridges moq-core sessions to WebTransport over
 * picoquic's HTTP/3 (h3zero) + WebTransport (picowt) stack.
 *
 * Attach mode: the caller owns the picoquic connection, the h3zero
 * callback context, and the WebTransport control stream. The adapter
 * is created AFTER the WT session is established (CONNECT accepted on
 * both sides). On creation it rebinds the h3zero stream prefix so all
 * WT data streams and datagrams route through this adapter's callback.
 *
 * One moq_pico_wt_conn_t per MoQ session / WT session. The adapter
 * does not own the session, picoquic connection, or h3zero context —
 * those are created and driven by the application's event loop.
 *
 * Certificate policy is NOT this adapter's concern: the QUIC/TLS
 * handshake (and any certificate verification / SNI) is completed by the
 * caller's connection before the WT session is established and the
 * adapter is attached. For a managed alternative that owns the handshake
 * and offers a verifier hook, see <moq/pico_wt_managed.h> and
 * <moq/picoquic_verify.h>.
 *
 * Depends on picoquic built with BUILD_HTTP=ON (provides
 * pico_webtransport.h / h3zero_common.h and the picohttp-core
 * library). No moxygen / proxygen dependency.
 *
 * Thread safety: none. All calls must be serialized on the same
 * thread that drives picoquic (the callback thread).
 *
 * Transport binding: a session whose wire profile requires one
 * (moq_session_binding_requirements() != 0, e.g. draft-22) must be bound
 * by the attaching caller with moq_session_bind_transport() before
 * moq_session_start(): kind MOQ_BINDING_WEBTRANSPORT_H3, the
 * handshake-complete fact (the WT session is established), QUIC DATAGRAM
 * support from both sides' transport parameters with sending additionally
 * requiring the peer's HTTP/3 datagram SETTING (h3_ctx->settings.h3_datagram),
 * and the connection target -- the authority and path/query the CONNECT
 * named, on both sides. A profile without requirements (draft-16, draft-18)
 * accepts the same binding optionally; bound, its server refuses a target a
 * client names inside WebTransport. The adapter never binds or starts the
 * session; the managed facade in <moq/pico_wt_managed.h> does.
 *
 * EXPERIMENTAL: installed as component adapter-pico-wt. Consume via
 * CMake (find_package(libmoq5 COMPONENTS adapter-pico-wt)) or pkg-config
 * (libmoq5-pico-wt). The connection handle is opaque; the struct layout
 * behind moq_pico_wt_conn_t lives in pico_wt_adapter.h, which is
 * internal and NOT installed.
 */

#include <moq/export.h>
#include <moq/session.h>
#include <pico_webtransport.h>
#include <h3zero_common.h>

#include <stdbool.h>
#include <stddef.h>
#include <stdint.h>

#ifdef __cplusplus
extern "C" {
#endif

/* Opaque adapter connection. The full struct is private. */
typedef struct moq_pico_wt_conn moq_pico_wt_conn_t;

typedef struct moq_pico_wt_conn_cfg {
    uint32_t               struct_size;
    moq_session_t         *session;   /* NOT owned */
    picoquic_cnx_t        *cnx;       /* NOT owned */
    h3zero_callback_ctx_t *h3_ctx;    /* NOT owned */
    h3zero_stream_ctx_t   *ctrl_ctx;  /* NOT owned (WT control stream) */
    const moq_alloc_t     *alloc;     /* requires alloc + realloc + free */
    void                  *user_ctx;  /* opaque application context */
} moq_pico_wt_conn_cfg_t;

/*
 * Initialize a config to defaults.
 *
 * ABI note: this pointer-only form cannot know the caller's storage size, so
 * it clears and stamps ONLY the frozen v0 prefix (the fields up to but not
 * including user_ctx). That keeps it safe for a binary compiled against ANY
 * version of this header calling ANY version of the library -- it never writes
 * past the caller's object. The appended user_ctx field is left untouched and
 * is NOT enabled (struct_size stays at the v0 size, so moq_pico_wt_conn_create
 * ignores it).
 *
 * To use user_ctx, initialize with moq_pico_wt_conn_cfg_init_sized(), passing
 * sizeof(*cfg) from your compilation unit; that clears the full struct you
 * allocated and stamps the matching size.
 */
MOQ_API void moq_pico_wt_conn_cfg_init(moq_pico_wt_conn_cfg_t *cfg);

/*
 * Size-aware initializer. Clears min(cfg_size, sizeof(*cfg)) bytes and stamps
 * struct_size to that size, where cfg_size is sizeof(*cfg) in the CALLER's
 * compilation unit. The ABI-safe way for a current caller to enable user_ctx,
 * and the recommended form for new code:
 *
 *     moq_pico_wt_conn_cfg_t cfg;
 *     moq_pico_wt_conn_cfg_init_sized(&cfg, sizeof(cfg));
 *     cfg.user_ctx = ...;
 */
MOQ_API void moq_pico_wt_conn_cfg_init_sized(moq_pico_wt_conn_cfg_t *cfg,
                                             size_t cfg_size);

/*
 * Create an adapter connection binding a moq_session to an
 * established WebTransport session. Returns 0 on success, -1 on
 * failure. On success *out owns no caller resources; destroy it with
 * moq_pico_wt_conn_destroy.
 */
MOQ_API int moq_pico_wt_conn_create(const moq_pico_wt_conn_cfg_t *cfg,
                                     moq_pico_wt_conn_t **out);

MOQ_API void moq_pico_wt_conn_destroy(moq_pico_wt_conn_t *conn);

/* Underlying moq_session for direct facade/API use (not owned). */
MOQ_API moq_session_t *moq_pico_wt_conn_session(moq_pico_wt_conn_t *conn);

/* True if the session/transport hit an unrecoverable error. */
MOQ_API bool moq_pico_wt_conn_is_fatal(const moq_pico_wt_conn_t *conn);

/* True if the session closed cleanly (e.g. GOAWAY drain). */
MOQ_API bool moq_pico_wt_conn_is_closed(const moq_pico_wt_conn_t *conn);

/* Clean-close code (e.g. MOQ_CLOSE_GOAWAY_TIMEOUT); 0 if not closed
 * or conn is NULL. */
MOQ_API uint64_t moq_pico_wt_conn_close_code(const moq_pico_wt_conn_t *conn);

/* Surface a QUIC CONNECTION_CLOSE into the bridge as a clean close. */
MOQ_API void moq_pico_wt_conn_notify_transport_closed(
    moq_pico_wt_conn_t *conn, uint64_t code, uint64_t now_us);

/*
 * Pump session actions into the WT connection. Call after each
 * picoquic event-loop iteration. Returns 0 on success, -1 on fatal.
 *
 * ALSO CALL THIS AFTER DRAINING EVENTS FROM THE SESSION. Inbound bytes the
 * session could not accept are retained and re-driven from this call. While a
 * stream is paused the peer is flow-control blocked, so no packet arrives to
 * drive it for you: an application that polls events but never services again
 * can leave a paused stream stalled indefinitely.
 *
 * Receive backpressure
 * --------------------
 * This adapter owns the QUIC receive window of each WebTransport data stream
 * (picoquic_set_app_flow_control) and keeps it at most one stream budget ahead
 * of what the session has taken. While a stream still has retained work, credit
 * is WITHHELD, so a slow application slows the peer rather than growing memory
 * without bound or terminating the connection. Bytes already inside the
 * advertised window are retained (bounded by that window) and replayed in
 * order. A small session event queue therefore changes only how many service
 * passes a workload takes, never its outcome.
 *
 * Connection-level bounding is DERIVATIVE, not directly controlled: picoquic's
 * automatic connection MAX_DATA advance is anchored on delivery, so freezing
 * every stream stops delivery and thereby stops the connection-level advance.
 *
 * Receive admission: the adapter declares MOQ_TRANSPORT_CAP_HOLD_INPUT. When
 * the session has no free receive entry for a NEW peer data stream, the
 * bridge refuses that stream's chunk (MOQ_ERR_INPUT_NOT_CONSUMED) instead of
 * letting the session STOP it unparsed or discard it; the adapter keeps
 * exactly that chunk (bytes and FIN) in the stream's retention buffer under
 * the same window budget, withholds the stream's credit, queues later bytes
 * and a later FIN behind it in order, and redelivers it from the service
 * sweep once the session can admit a stream again -- refused again (another
 * stream took the entry first) it is kept as is, losslessly. Retention
 * memory failure or a window overrun is reported through the adapter's
 * existing transport-error path (PICO_WT_INBOUND_FATAL_CODE), never as a
 * silent acceptance.
 *
 * Retained memory. The unconditional bound is what the adapter actually
 * allocates: the sum of the retention-buffer capacities of the live receive
 * entries (each never exceeding that stream's budget; released when the
 * stream retires or the bytes are replayed) plus the receive table (grown by
 * doubling, slots reused but not returned before the connection is
 * destroyed, so its high-water capacity is retained) plus per-entry
 * metadata. Bytes the session retained under its own WOULD_BLOCK are session
 * memory, and bytes picoquic/h3zero hold before the callback are the
 * provider's; neither is counted here. The budget is the QUIC stream window,
 * which WebTransport framing shares, so retained WT payload per stream is at
 * most that window. A tighter maximum follows from the caller's own
 * configuration, per category: peer unidirectional WT streams are bounded by
 * initial_max_stream_data_uni times the number of such streams picoquic lets
 * the peer keep open at once (initial_max_streams_uni governs
 * concurrency, not lifetime: picoquic re-credits a stream as each completes);
 * peer-initiated bidirectional streams by initial_max_stream_data_bidi_remote
 * and initial_max_streams_bidi; locally initiated bidirectional streams
 * (request streams, whose receive half this adapter also tracks) by
 * initial_max_stream_data_bidi_local times however many such streams the
 * PEER's MAX_STREAMS allows this endpoint to open, which is not under this
 * endpoint's control. These are caller-configured values (picoquic's
 * defaults, or what the managed facade or the application stamped); there
 * is no fixed attach-wide constant under arbitrary caller settings.
 *
 * Caller configuration
 * --------------------
 * picoquic_set_max_data_control() MUST NOT be enabled on a picoquic context
 * carrying MoQ connections. It is a QUIC-context-wide switch, and while it is
 * set picoquic_open_flow_control() grants stream windows but no longer raises
 * the connection window, which stays at the caller's limit. This adapter
 * never raises the connection window itself, so its streams would stall
 * permanently once that limit is reached.
 *
 * picoquic exposes no getter for that setting, so THIS ADAPTER MAKES NO
 * RUNTIME-DETECTION PROMISE: a nonzero max_data_control is invalid caller
 * configuration, not a condition that will be reported.
 *
 * Transport parameters are fixed at attach. Attach (moq_pico_wt_conn_create)
 * only once the connection's local transport parameters are final, including
 * picowt's own adjustment (picowt_set_transport_parameters, which
 * picowt_prepare_client_cnx also applies) -- the managed facade attaches
 * after the WebTransport CONNECT is answered. Never call
 * picoquic_set_transport_parameters on an attached connection: it replaces
 * the local parameters wholesale and restarts picoquic's per-connection
 * stream limits while the streams it already counted stay counted, under
 * this adapter's receive accounting. Create refuses a connection whose
 * local transport parameters cannot be read, before taking anything. The
 * adapter samples initial_max_streams_uni at attach and fails the
 * connection closed (the adapter's inbound failure) when a receive sweep
 * finds it changed or unreadable. That check sees only a change of that one
 * value; it does not see other parameters or the stream-credit history
 * before attach, so attaching to a connection that has already carried peer
 * streams is not supported.
 */
MOQ_API int moq_pico_wt_service(moq_pico_wt_conn_t *conn, uint64_t now_us);

/*
 * picohttp_post_data_cb_fn callback for the WT session. The adapter
 * installs this on the WT control stream prefix at create time; it is
 * declared here so applications that wrap the picoquic callback can
 * forward to it.
 */
MOQ_API int moq_pico_wt_callback(picoquic_cnx_t *cnx,
                                 uint8_t *bytes, size_t length,
                                 picohttp_call_back_event_t event,
                                 h3zero_stream_ctx_t *stream_ctx,
                                 void *path_app_ctx);

#ifdef __cplusplus
}
#endif

#endif /* MOQ_PICO_WT_H */
