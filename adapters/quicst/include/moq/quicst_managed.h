#ifndef MOQ_QUICST_MANAGED_H
#define MOQ_QUICST_MANAGED_H

/*
 * Stability: pre-1.0, transport-specific adapter API. May change
 * before 1.0.
 *
 * moq_quicst_managed: raw MoQ over QUIC on quicst, the lightweight
 * sans-I/O QUIC engine (https://github.com/mondain/quicst), reached through
 * its C API (quicst.h). The facade owns the quicst endpoint and UDP socket,
 * the MoQ session and the transport bridge, and runs one network thread.
 *
 * Shape: the same contract as moq_mvfst_managed_t for a CLIENT.
 *   - create() resolves the host, starts the QUIC connection and the
 *     network thread. The MoQ session exists from create() (exact version,
 *     one ALPN) and starts at the QUIC handshake's completion.
 *   - on_pump runs on the network thread, between bridge service passes,
 *     and is the only context that may touch the session. Return 0 to
 *     continue, nonzero for clean shutdown. It must not call stop().
 *   - wake() and wait() are safe from any thread. wake() is coalesced.
 *   - is_fatal/fatal_code/is_closed/close_code and negotiated_version are
 *     safe from any thread.
 *   - stop() shuts the connection down and joins the thread; destroy()
 *     after stop() frees everything.
 *
 * Server: a moq_quicst_listener_t owns one quicst endpoint, one UDP socket and
 * one network thread for every connection it accepts. It is polled, with no
 * callbacks: the application calls moq_quicst_listener_accept() (or waits
 * with moq_quicst_listener_wait()) and gets a moq_quicst_managed_t per
 * connection whose MoQ handshake finished. An accepted connection behaves
 * like the client facade above: on_pump (shared by all connections of the
 * listener, told which one by its first argument) is the only context that
 * may touch its session, and it first runs after accept(). stop()/destroy()
 * of an accepted connection closes it and returns once the listener has let
 * go of it. Destroy every accepted connection before the listener.
 *
 * Scope: raw QUIC, client and server; WebTransport, client only. Streams, datagrams,
 * stream priorities (MOQT 7.2 order), reliable reset (RESET_STREAM_AT, when
 * the peer offers it) and commit reports are carried. Outbound flush
 * observation is not offered (poll_flush reports MOQ_ERR_UNSUPPORTED, like
 * the mvfst facade).
 *
 * Packaging: CMake component adapter-quicst-managed, default OFF
 * (MOQ_BUILD_QUICST_MANAGED), needs a quicst checkout with its C library
 * built (MOQ_QUICST_ROOT).
 */

#include <moq/connection_target.h>
#include <moq/session.h>
#include <moq/types.h>

#include <stdbool.h>
#include <stdint.h>

#ifdef __cplusplus
extern "C" {
#endif

typedef struct moq_quicst_managed moq_quicst_managed_t;

/* Runs on the network thread. Return 0 to continue, nonzero for clean shutdown. */
typedef int (*moq_quicst_pump_fn)(moq_quicst_managed_t *m, uint64_t now_us,
                                  void *user);

typedef struct moq_quicst_managed_cfg {
    uint32_t struct_size;
    const moq_alloc_t *alloc;          /* required; copied */
    moq_perspective_t perspective;     /* MOQ_PERSPECTIVE_CLIENT only */
    const char *host;                  /* required: remote (name or address) */
    uint16_t port;
    const char *sni;                   /* TLS server name; NULL = host */
    const char *ca_file;               /* PEM trust anchors; NULL = system roots */
    bool insecure_skip_verify;
    moq_version_t version;             /* exact; 0 = draft-16 */
    const moq_connection_target_t *target; /* copied; NULL = none */
    bool send_request_capacity;
    uint32_t initial_request_capacity;
    uint32_t keep_alive_interval_ms;   /* 0 = off */
    uint32_t idle_timeout_ms;          /* QUIC idle timeout; 0 = default */
    moq_quicst_pump_fn on_pump;        /* required */
    void *user_ctx;
    /* Earliest application deadline in CLOCK_MONOTONIC microseconds, or
     * UINT64_MAX for none; pure and non-blocking. Owners that change what it
     * would return must wake(). */
    uint64_t (*app_deadline_us)(void *ctx);
    void *app_deadline_ctx;
    /* WebTransport (over HTTP/3; quicst speaks drafts 16 and 17 as a client). The connection
     * offers ALPN h3 and asks for a session; the MoQ version is the one the server picks from
     * wt_protocols, so moq_quicst_managed_session() is NULL until it has answered. A refusal,
     * or a missing, unknown or un-offered choice, is terminal and fatal. */
    bool webtransport;
    const char *wt_path;               /* NULL = "/moq" */
    const char *wt_origin;             /* NULL = none */
    const char *wt_protocols;          /* comma separated, most wanted first; NULL = no offer,
                                        * `version` is used */
} moq_quicst_managed_cfg_t;

MOQ_API void moq_quicst_managed_cfg_init(moq_quicst_managed_cfg_t *cfg);

MOQ_API moq_result_t moq_quicst_managed_create(
    const moq_quicst_managed_cfg_t *cfg, moq_quicst_managed_t **out);
MOQ_API moq_result_t moq_quicst_managed_stop(moq_quicst_managed_t *m);
MOQ_API void moq_quicst_managed_destroy(moq_quicst_managed_t *m);

/* The client session; valid only inside on_pump on the network thread. */
MOQ_API moq_session_t *moq_quicst_managed_session(moq_quicst_managed_t *m);

MOQ_API moq_result_t moq_quicst_managed_wake(moq_quicst_managed_t *m);
/* MOQ_OK activity, MOQ_DONE timeout, MOQ_ERR_CLOSED after stop or terminal. */
MOQ_API moq_result_t moq_quicst_managed_wait(moq_quicst_managed_t *m,
                                             uint64_t timeout_us);

/* Whether every byte, FIN and reset the session accepted has been delivered to the peer's
 * transport (acknowledged), so the application may close without cutting anything off.
 * Never blocks, allocates or touches the connection: it reads a snapshot the network thread
 * refreshes after every pass (acks arrive and wake that thread; use wait()/wake() to be told).
 * MOQ_OK: no local obligation remains (session output, bridge backlog, unsent or unacknowledged
 * stream bytes, FINs and resets). The connection stays up; this promises nothing about later
 * writes, peer consumption, or datagrams (unreliable, not counted).
 * MOQ_DONE: work remains, or the connection is not established yet.
 * MOQ_ERR_CLOSED: stop requested or terminal. MOQ_ERR_WRONG_STATE: called from on_pump.
 * MOQ_ERR_INVAL: NULL. Works for client and accepted server connections. */
MOQ_API moq_result_t moq_quicst_managed_poll_flush(const moq_quicst_managed_t *m);

MOQ_API bool moq_quicst_managed_is_fatal(const moq_quicst_managed_t *m);
MOQ_API uint64_t moq_quicst_managed_fatal_code(const moq_quicst_managed_t *m);
MOQ_API bool moq_quicst_managed_is_closed(const moq_quicst_managed_t *m);
MOQ_API uint64_t moq_quicst_managed_close_code(const moq_quicst_managed_t *m);
/* 0 until the MoQ session is established, then the session's version. */
MOQ_API moq_version_t moq_quicst_managed_negotiated_version(
    const moq_quicst_managed_t *m);
/* The local UDP port, once bound. */
MOQ_API uint16_t moq_quicst_managed_local_port(const moq_quicst_managed_t *m);

/* ---- server ---- */

typedef struct moq_quicst_listener moq_quicst_listener_t;

typedef struct moq_quicst_listener_cfg {
    uint32_t struct_size;
    const moq_alloc_t *alloc;          /* required; copied */
    const char *bind_host;             /* NULL = 0.0.0.0 */
    uint16_t port;                     /* 0 = ephemeral; see moq_quicst_listener_port() */
    const char *cert_file;             /* required: PEM chain */
    const char *key_file;              /* required: PEM key */
    /* MoQ versions to offer as ALPNs, 1..8, no duplicates; none = draft-16. The ALPN the
     * client picks decides the version of that connection's session. */
    const moq_version_t *versions;
    size_t version_count;
    bool retry;                        /* demand a Retry round trip (address validation) */
    bool send_request_capacity;
    uint32_t initial_request_capacity;
    uint32_t keep_alive_interval_ms;   /* 0 = off */
    uint32_t idle_timeout_ms;          /* QUIC idle timeout; 0 = default */
    moq_quicst_pump_fn on_pump;        /* required; runs per accepted connection */
    void *user_ctx;
    uint64_t (*app_deadline_us)(void *ctx);  /* as for the client; all connections */
    void *app_deadline_ctx;
    /* Worker group (Linux): when worker_count > 1 this listener is member worker_index of
     * worker_count listeners sharing one UDP port, steered by connection ID so a connection stays
     * on its listener even when the client changes address. Create the listeners one after
     * another with worker_index 0, 1, ... and the same concrete port (member 0 may use port 0 if
     * the others then pass the port it got from moq_quicst_listener_port()). 0 or 1 = a lone
     * listener. Not part of struct sizes older than this field. */
    uint32_t worker_index;
    uint32_t worker_count;
} moq_quicst_listener_cfg_t;

MOQ_API void moq_quicst_listener_cfg_init(moq_quicst_listener_cfg_t *cfg);
MOQ_API moq_result_t moq_quicst_listener_create(
    const moq_quicst_listener_cfg_t *cfg, moq_quicst_listener_t **out);
/* MOQ_OK and *out set; MOQ_DONE when none is waiting; MOQ_ERR_CLOSED once stopped. */
MOQ_API moq_result_t moq_quicst_listener_accept(moq_quicst_listener_t *l,
                                                moq_quicst_managed_t **out);
/* MOQ_OK when a connection may be waiting, MOQ_DONE on timeout, MOQ_ERR_CLOSED after stop. */
MOQ_API moq_result_t moq_quicst_listener_wait(moq_quicst_listener_t *l,
                                              uint64_t timeout_us);
MOQ_API moq_result_t moq_quicst_listener_stop(moq_quicst_listener_t *l);
/* MOQ_ERR_WRONG_STATE (the listener is stopped but kept) while accepted connections remain. */
MOQ_API moq_result_t moq_quicst_listener_destroy(moq_quicst_listener_t *l);
MOQ_API uint16_t moq_quicst_listener_port(const moq_quicst_listener_t *l);

#ifdef __cplusplus
}
#endif

#endif /* MOQ_QUICST_MANAGED_H */
