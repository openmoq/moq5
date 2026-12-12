#ifndef MOQ_PICOQUIC_THREADED_H
#define MOQ_PICOQUIC_THREADED_H

/*
 * Stability: pre-1.0, transport-specific adapter API. Mature enough for
 * integration pilots, but may change before 1.0.
 *
 * moq-adapter-picoquic-threaded: optional helper that wraps picoquic's
 * network-thread API with MoQ session/adapter lifecycle management.
 *
 * Threading model:
 *   The helper spawns one picoquic network thread. All moq_session_*,
 *   moq_pq_*, moq_pub_*, and moq_sub_* calls must happen exclusively
 *   on that thread, inside the on_lane_pump callback. The app thread
 *   communicates via application-level queues and uses wake/wait for
 *   cross-thread signaling.
 *
 * Callback rules:
 *   on_lane_pump:     runs on network thread. May call any session/adapter/
 *                facade API. Return 0 to continue, nonzero to stop.
 *   on_activity: runs on network thread after each pump cycle.
 *                Signal-only — must NOT call mutation APIs.
 *   Neither callback may call moq_pq_threaded_stop.
 *
 * Client mode:
 *   _create builds picoquic context, client connection, MoQ session,
 *   and adapter, then starts the network thread. TLS handshake
 *   completes asynchronously. With no ALPN offer list (legacy single-
 *   version draft-16), _session() and _conn() are non-NULL immediately
 *   after _create returns. With cfg.alpn_list set, session creation is
 *   DEFERRED until the handshake negotiates a version: _session() and
 *   _conn() return NULL until then (a failed negotiation is terminal
 *   fatal and they stay NULL). See the alpn_list field below.
 *
 * Server mode:
 *   _create builds picoquic context and starts listening. A per-connection
 *   session and adapter are created lazily on the network thread as each client
 *   connects, up to cfg.max_connections (default 1024); a connection past the
 *   cap is rejected. on_lane_pump runs whether or not a connection exists;
 *   with none, lane iteration is empty and the legacy _session()/_conn()
 *   return NULL. Iterate connections with
 *   moq_pq_threaded_lane_next_conn() (per-connection API below); the legacy
 *   _session()/_conn() return the FIRST live connection for single-connection
 *   convenience.
 *
 * Build: requires MOQ_BUILD_PQ_THREADED=ON and
 *   MOQ_BUILD_ADAPTER_PICOQUIC=ON.
 *
 * Packaging (cold consumers): installed as CMake component
 *   adapter-picoquic-threaded —
 *     find_package(libmoq5 COMPONENTS adapter-picoquic-threaded)
 *     target_link_libraries(app PRIVATE moq::adapter-picoquic-threaded)
 *   That component transitively provides moq::adapter-picoquic, which
 *   carries the certificate-verifier helper (<moq/picoquic_verify.h>).
 *   There is no standalone .pc for this adapter; pkg-config consumers
 *   use the single `libmoq` package (it links the threaded + base
 *   picoquic adapters and the verifier helper):
 *     pkg-config --cflags --libs libmoq5
 *
 * Certificate policy: a CLIENT verifies the peer certificate by default
 *   (fail-closed -- _create fails if the configured backend verifier cannot
 *   be installed). OpenSSL builds use system trust by default; mbedTLS-only
 *   embedded builds require an explicit CA file. See insecure_skip_verify /
 *   configure_quic below and <moq/picoquic_verify.h>.
 *
 * See adapters/picoquic/THREADING_DESIGN.md for the full design.
 */

#include <moq/picoquic.h>
#include <moq/connection_target.h>

#ifdef __cplusplus
extern "C" {
#endif

typedef struct moq_pq_threaded moq_pq_threaded_t;

/* A lane is an exclusive access window over a set of the facade's
 * connections, served by one network thread. A facade has one lane, or, for
 * a SERVER with cfg.lane_count > 1, a lane group: lane_count lanes on the
 * one listener port, each with its own picoquic context, thread and
 * connections. A connection is owned by one lane for its whole life; the
 * group routes every datagram to its owner by connection ID whatever socket
 * the kernel delivered it to, so a connection survives the peer's NAT
 * rebinding and migration without changing lane. The lane shape matches the
 * msquic and mvfst managed adapters. */
typedef struct moq_pq_threaded_lane moq_pq_threaded_lane_t;

/* The most lanes a group may have. */
#define MOQ_PQ_THREADED_MAX_LANES 64u

/* -- Configuration ------------------------------------------------ */

typedef struct moq_pq_threaded_cfg {
    uint32_t           struct_size;
    const moq_alloc_t *alloc;          /* required; must have alloc + realloc + free */

    /* TLS — server requires both; client may omit. */
    const char        *cert_path;
    const char        *key_path;

    /* Network */
    moq_perspective_t  perspective;    /* CLIENT or SERVER; required */
    const char        *host;           /* client: remote host; required.
                                          Always the remote DIAL target. It is
                                          also the TLS SNI and the verified
                                          server name ONLY when the appended
                                          `sni` field is absent; an explicit
                                          `sni` overrides it (see `sni`), so a
                                          caller can dial an address while
                                          verifying a DNS name. When it is the
                                          verified name it must match the peer
                                          certificate. */
    int                port;           /* 1..65535; required */

    /* Session tuning (zero/false = default).
     * initial_request_capacity is inert unless send_request_capacity
     * is true. */
    bool               send_request_capacity;
    uint64_t           initial_request_capacity;   /* default 64 */
    uint32_t           max_actions;                /* default 64 */
    uint32_t           max_events;                 /* default 16 */
    uint32_t           max_data_streams;            /* default 64 */
    uint32_t           max_subscriptions;           /* default 64 */
    uint32_t           send_buffer_size;            /* default 4096 */
    uint32_t           recv_buffer_size;            /* default 4096 */

    /* TLS verification (client). Default false is fail-closed: a client
     * installs the configured backend certificate verifier
     * (moq_picoquic_set_cert_verifier(), <moq/picoquic_verify.h>) BEFORE
     * configure_quic and FAILS _create if it cannot install it, so a client
     * never connects unauthenticated. OpenSSL builds can use system trust with
     * no CA file; mbedTLS-only builds require the appended ca_file field. If
     * true, calls picoquic_set_null_verifier instead (accepts any cert) — demos
     * and tests only. To replace the default policy, install your own verifier
     * from configure_quic, which runs after the default and transactionally
     * replaces it. Server perspective verifies no client certificate. */
    bool               insecure_skip_verify;

    /* Optional: called during _create after picoquic_create but
     * before any connections or the network thread starts.  The app
     * may configure TLS settings, certificate verification, token
     * stores, or any other picoquic_quic_t options.  For a client it runs
     * AFTER the default backend verifier is installed when one is available;
     * installing your own verifier here (e.g. moq_picoquic_set_cert_verifier()
     * with a private CA, <moq/picoquic_verify.h>) transactionally replaces the
     * default.
     * Return 0 to continue, nonzero to abort _create. */
    int              (*configure_quic)(picoquic_quic_t *quic, void *ctx);
    void              *configure_quic_ctx;

    /* Lane pump callback (required).  Called on the network thread inside
     * the lane's exclusive access window, between moq_pq_service calls.
     * The app ticks its facade, publishes objects, polls received objects,
     * and processes queued work here.  It services ALL of the lane's
     * connections in one pass — iterate them with
     * moq_pq_threaded_lane_next_conn().  All session/adapter/facade calls
     * are safe.
     *
     * In server mode on_lane_pump runs once per loop iteration -- after
     * receiving, after sending, on a wake, and when app_deadline_us is due --
     * with or without accepted connections (with none, iteration is empty);
     * when a connection turns terminal in the post-pump service pass,
     * ONE extra sequential invocation runs in the same iteration so the
     * dead connection is observable before it is pruned (the terminal-
     * conn observation window; see moq_pq_threaded_lane_next_conn). Never
     * re-entered.
     *
     * Return 0 to continue.  Nonzero requests clean loop termination
     * (pump_exit state — _wait returns MOQ_ERR_CLOSED, _is_fatal
     * returns false). */
    int              (*on_lane_pump)(moq_pq_threaded_t *t,
                                     moq_pq_threaded_lane_t *lane,
                                     uint64_t now_us, void *user);
    void              *on_lane_pump_ctx;

    /* Optional: called on network thread after each pump cycle.
     * Signal-only — do NOT call session/adapter/facade APIs.
     * May be NULL. */
    void             (*on_activity)(moq_pq_threaded_t *t, void *ctx);
    void              *on_activity_ctx;

    /* Appended (struct_size append-only ABI) — version negotiation.
     *
     * sni: TLS server name (SNI + the name a cert verifier checks).
     * NULL = use `host` (the previous behavior). Lets a caller connect by
     * address while verifying a hostname.
     *
     * alpn_list/alpn_count: the MoQ-over-QUIC ALPN offer list
     * ("moqt-18", "moqt-16", ...), in PREFERENCE ORDER (the client's order
     * decides when the peer supports several). Strings are copied.
     *
     * When alpn_count > 0:
     *   CLIENT — the connection offers the whole list and the MoQ session
     *   is created only once the handshake has negotiated an ALPN, with
     *   moq_session_cfg_t.version set to match (guide §13 readback);
     *   _session() returns NULL until then, and on_lane_pump may run before the
     *   session exists. A negotiated ALPN that is unknown or outside the
     *   offered set fails the connection before any SETUP byte is parsed
     *   (is_fatal()). SERVER — entry 0 is the default ALPN and a selector
     *   picks the first CLIENT-offered entry this list contains; the
     *   accepted session's version follows the negotiated ALPN.
     * When alpn_count == 0: the legacy single draft-16 ALPN and (client)
     * the eager at-create session, unchanged. */
    const char        *sni;
    const char *const *alpn_list;
    size_t             alpn_count;

    /* Appended (struct_size append-only ABI) — session close tuning.
     *
     * goaway_timeout_us: GOAWAY drain timeout in microseconds, forwarded to
     * moq_session_cfg_t.goaway_timeout_us. After moq_session_goaway() the
     * session drains for this long, then force-closes the transport (a clean
     * CONNECTION_CLOSE the peer observes promptly). 0 = disabled (drain
     * forever) — the previous behavior. Mirrors the knob the pico_wt and mvfst
     * managed facades already expose. */
    uint64_t           goaway_timeout_us;

    /* Appended (struct_size append-only ABI) — server connection cap.
     *
     * max_connections: SERVER mode only. The maximum number of simultaneous
     * accepted client connections; a new connection past the cap is rejected
     * at the transport (picoquic closes it). 0 = the library default (1024),
     * mirroring the mvfst managed server. Inert in client mode. */
    uint32_t           max_connections;

    /* Appended (struct_size append-only ABI) — QUIC idle timeout.
     *
     * idle_timeout_ms: QUIC idle timeout in milliseconds. 0 = library
     * default (picoquic's default, currently about 30,000 ms). Bounds how
     * long a peer that vanished WITHOUT a CONNECTION_CLOSE can remain
     * before picoquic reaps the connection and the adapter surfaces
     * MOQ_EVENT_SESSION_CLOSED (see the terminal-conn observation window
     * at moq_pq_threaded_lane_next_conn). Defense-in-depth for crashed/vanished
     * peers only -- graceful clients should still close at the
     * MoQ/session/transport level. Shorter values trade faster dead-peer
     * cleanup against killing legitimately quiet connections; keepalive is
     * a separate concern and not implied. Applied to the QUIC context
     * default before any connection exists; a configure_quic override runs
     * AFTER it and may change it. */
    uint32_t           idle_timeout_ms;

    /* Appended (struct_size append-only ABI) — lane count.
     *
     * 0 or 1 = one lane on one network thread. A SERVER with 2 ..
     * MOQ_PQ_THREADED_MAX_LANES creates a lane group (see the lane
     * typedef): lane_count contexts and threads on the listener port.
     * A client's value > 1, or a server's beyond the maximum, fails
     * create() with MOQ_ERR_UNSUPPORTED or MOQ_ERR_INVAL.
     * Windows does not implement server lane groups: a valid server count
     * 2..MAX returns MOQ_ERR_UNSUPPORTED, with NULL output and no acquired
     * resources. Clients and servers with 0/1 retain their one-lane behavior.
     *
     * At more than one lane: on_lane_pump and on_activity run on each
     * lane's thread, concurrently, with the shared context (key by
     * moq_pq_threaded_lane_index); configure_quic runs once per lane's
     * context on the creating thread, before any lane starts;
     * max_connections is the group's total; app_deadline_us is folded by
     * every lane (so it must be thread-safe) and app_lane_deadline_us by
     * its lane only; a nonzero pump return or a lane's fatal error stops
     * the whole group. The facade-level moq_pq_threaded_session, _conn and
     * _negotiated_version return NULL / 0 for a group: a connection and its
     * version are reached inside its lane's pump. Every per-connection call
     * is valid only on the owning lane's thread, inside its pump. */
    uint32_t           lane_count;

    /* Appended (struct_size append-only ABI, read as ONE block through
     * app_deadline_ctx). Optional application service-deadline query: returns
     * the app's earliest pending time-based deadline (µs, this facade's clock),
     * or UINT64_MAX for none. Read before every wait of the packet loop (and
     * after each pump), so a purely time-based service deadline (e.g. a
     * periodic catalog refresh) wakes an otherwise-idle managed loop, a server
     * with no connection included. MUST be pure/non-blocking
     * and MUST NOT re-enter the facade. NULL = none. The fold happens only
     * during a pump, so when application state changes the value this query
     * would return, the owner MUST issue a facade/lane wake (moq_pq_threaded_wake
     * / moq_pq_threaded_lane_wake) so the next pump recomputes the next-wake
     * time; an idle loop will not observe the new deadline on its own. Set via
     * moq_pq_threaded_cfg_init_sized. */
    uint64_t         (*app_deadline_us)(void *ctx);
    void              *app_deadline_ctx;

    /* Appended (struct_size append-only ABI). QUIC keepalive interval in
     * MILLISECONDS for every connection this facade owns. 0 = disabled (no
     * keepalive; the default). A nonzero value calls picoquic_enable_keep_alive
     * on each connection right after it is created (the client connection, and
     * every accepted server connection), so an otherwise-quiet connection --
     * e.g. a publisher with no subscriber yet -- keeps sending QUIC PING traffic
     * and is not reaped by a peer/relay idle timeout.
     *
     * The idle-related knobs are distinct:
     *   - idle_timeout_ms  = how long WE wait before reaping a vanished peer
     *                        (our context idle bound; cannot override a peer's
     *                        shorter idle timeout);
     *   - app_deadline_us  = wake the loop for a service/app deadline (e.g. a
     *                        catalog refresh), demand-gated app scheduling;
     *   - keep_alive_interval_ms = send QUIC keepalive traffic on an otherwise
     *                        quiet connection so the transport is not dropped.
     * Keepalive is NOT a substitute for MoQ/session deadlines. Set via
     * moq_pq_threaded_cfg_init_sized. */
    uint32_t           keep_alive_interval_ms;

    /* Appended (struct_size append-only ABI) — client CA bundle path.
     *
     * ca_file: CLIENT mode only. NULL = backend default roots when the selected
     * TLS backend has an implicit trust store. Non-NULL = PEM bundle to use as
     * trust anchors, installed before configure_quic. mbedTLS-only embedded
     * builds have no implicit system store through this facade, so a verified
     * client must provide this field or _create fails closed. The path is borrowed
     * for the duration of _create only. Inert when insecure_skip_verify=true and
     * inert in server mode. */
    const char        *ca_file;

    /* Reserved: covers the tail padding the layout that ended at ca_file
     * leaves on targets that align pointers to four bytes and uint64_t to
     * eight, so setup_auth_tokens lands at or past that old sizeof. Never
     * read. */
    uint32_t           _reserved_setup_auth;
    /* Appended: authorization tokens each session presents in its SETUP
     * (moq_session_cfg_t.setup_auth_tokens: sent by value, at most 16, each
     * value at most 65535 bytes). Copied during _create; a session refuses
     * invalid tokens when it is created. The SETUP carrying them must fit the
     * session send arena (send_buffer_size, default 4096; the send-arena rule
     * on moq_session_cfg_t.setup_auth_tokens), else MOQ_ERR_INVAL at
     * _create. Read only when struct_size covers
     * setup_auth_token_count. Set via moq_pq_threaded_cfg_init_sized. */
    const moq_auth_token_t *setup_auth_tokens;
    size_t             setup_auth_token_count;

    /* Appended (struct_size append-only ABI) — connection target.
     *
     * target: the URI identity this facade binds each session with when the
     * negotiated wire profile requires a transport binding (see
     * <moq/connection_target.h>; draft-22 does, draft-16/18 do not). The
     * facade supplies the transport facts itself -- the session is created
     * only once the handshake has completed, and QUIC DATAGRAM support is
     * read from both sides' transport parameters -- and copies the target's
     * fields and bytes during _create (accept_uri_ctx is borrowed until
     * _destroy). CLIENT: the authority and path/query the connection
     * dereferences, sent as the SETUP's AUTHORITY and PATH; NULL derives
     * them from `host`, `port` and an empty path. SERVER: the URI policy
     * consulted for each client's SETUP; NULL serves every authority and
     * path. A malformed target is MOQ_ERR_INVAL at _create. The SETUP
     * carrying the target and any setup_auth_tokens must fit the session
     * send arena together. Set via moq_pq_threaded_cfg_init_sized. */
    const moq_connection_target_t *target;

    /* Reserved: covers the tail padding the layout that ended at `target`
     * leaves on targets that align pointers to four bytes and uint64_t to
     * eight, so retain_terminal_until_ack lands at or past that old sizeof.
     * Never read. */
    uint32_t           _reserved_retain;
    /* Appended (struct_size append-only ABI) — terminal retention.
     * SERVER mode only: true on a client fails _create with MOQ_ERR_INVAL.
     * false (the default): a terminal connection leaves iteration as described
     * at moq_pq_threaded_lane_next_conn, and its session is destroyed then.
     * true: a terminal connection -- closed by the peer, by the transport, by
     * a service or bridge failure, or by moq_pq_threaded_conn_close -- stays
     * in iteration, its MoQ session valid and closed, until the application
     * acknowledges it with moq_picoquic_threaded_conn_ack_terminal; see there.
     * The QUIC connection itself is closed and released exactly as with
     * false; only this facade's record and the MoQ session are kept. Read
     * only when struct_size covers it. Set via moq_pq_threaded_cfg_init_sized. */
    bool               retain_terminal_until_ack;

    /* Appended (struct_size append-only ABI) — object delivery, forwarded to
     * moq_session_cfg_t.streaming_objects for every session this facade
     * creates: true delivers objects as MOQ_EVENT_OBJECT_CHUNK as their bytes
     * arrive, false (the default) as whole MOQ_EVENT_OBJECT_RECEIVED. */
    bool               streaming_objects;

    /* Appended (struct_size append-only ABI) — UDP socket buffer size for
     * the facade's sockets, applied to both send and receive buffers
     * (picoquic's socket_buffer_size). 0 = the operating-system default.
     * At most INT32_MAX (what the socket option carries); a larger value
     * fails _create with MOQ_ERR_INVAL. The operating system may grant less
     * than it is asked for. */
    uint32_t           socket_buffer_bytes;

    /* Appended (struct_size append-only ABI) — SERVER listening address.
     * NULL (the default) listens on every local address. Otherwise an
     * AF_INET or AF_INET6 address (its port ignored; `port` applies) that the
     * facade's sockets bind to and send from, and no socket is opened for the
     * other family. Copied during _create. A client ignores it. */
    const struct sockaddr *bind_address;

    /* Appended (ONE ABI block, read only when struct_size covers THROUGH
     * app_lane_deadline_ctx). A per-lane application deadline query, with
     * the app_deadline_us contract: the earliest pending time-based deadline
     * of lane `lane_index` (µs, this facade's clock) or UINT64_MAX, pure and
     * non-blocking, folded into that lane's wait after every pump; a
     * changed deadline is announced with a lane wake. A lane pumps for an
     * instant once. With one lane it is queried with lane_index 0. NULL =
     * none. Set via moq_pq_threaded_cfg_init_sized. */
    uint64_t         (*app_lane_deadline_us)(void *ctx, uint32_t lane_index);
    void              *app_lane_deadline_ctx;
    /* Appended: every connection's moq_pq_conn_cfg_t send_queue_cap_bytes
     * (see <moq/picoquic.h>). 0 = default. Set via
     * moq_pq_threaded_cfg_init_sized. */
    uint64_t           send_queue_cap_bytes;
    /* Appended: forwarded to every session this facade creates as
     * moq_session_cfg_t.done_wait_timeout_us, the bound on how long a
     * terminal PUBLISH_DONE waits for its data streams (floored by the
     * negotiated delivery timeouts unless done_wait_exact). 0 = the library
     * default (30 s). Set via
     * moq_pq_threaded_cfg_init_sized. */
    uint64_t           done_wait_timeout_us;
    /* Appended: forwarded as moq_session_cfg_t.done_wait_exact together with
     * a non-zero done_wait_timeout_us, so the wait is used as given, without
     * the delivery-timeout floor; it may then be shorter than the negotiated
     * delivery timeouts (draft 22 Section 9.9, MAY discard earlier), at the
     * cost of the tail of data streams still in flight. Ignored when
     * done_wait_timeout_us is 0.
     * Set via moq_pq_threaded_cfg_init_sized. */
    bool               done_wait_exact;
} moq_pq_threaded_cfg_t;

/* Pointer-only initializer. Clears and stamps ONLY the frozen prefix that
 * existed before goaway_timeout_us was appended (it cannot know the caller's
 * storage size, so it must not write the full current sizeof -- that would
 * overflow an old caller's smaller struct). Fields appended after the prefix
 * (currently goaway_timeout_us, max_connections, idle_timeout_ms,
 * lane_count, app_deadline_us/ctx, keep_alive_interval_ms, ca_file and
 * target)
 * default to disabled/zero (max_connections 0 = the 1024 default,
 * idle_timeout_ms 0 = the picoquic default, lane_count 0 = single lane,
 * keep_alive_interval_ms 0 = keepalive disabled); sni/alpn_* predate the prefix
 * boundary and stay enabled. To use appended fields, or to get the full
 * current struct, use moq_pq_threaded_cfg_init_sized(). */
void moq_pq_threaded_cfg_init(moq_pq_threaded_cfg_t *cfg);

/* Size-aware initializer. Clears and stamps min(cfg_size, sizeof current
 * struct): an older caller passes its smaller sizeof (prefix init), a newer
 * caller's extra trailing fields are left to its own initializer. Pass
 * sizeof(moq_pq_threaded_cfg_t) to initialize the full current struct with all
 * appended fields enabled. No-op if cfg is NULL or cfg_size is too small to
 * hold struct_size. */
void moq_pq_threaded_cfg_init_sized(moq_pq_threaded_cfg_t *cfg, size_t cfg_size);

/* -- Lifecycle ---------------------------------------------------- */

/*
 * Create picoquic context and start the network thread.
 *
 * CLIENT: creates connection, session, adapter immediately. Returns
 * once the thread is running. TLS handshake completes asynchronously.
 *
 * SERVER: creates picoquic context and starts listening on cfg->port.
 * Session/adapter created lazily on first inbound connection.
 * _session() and _conn() return NULL until then.
 *
 * On failure, no thread is running; _stop / _destroy are not needed.
 * Returns MOQ_ERR_NOMEM on allocation failure, MOQ_ERR_INVAL on bad
 * config, MOQ_ERR_INTERNAL on picoquic/thread setup failure.
 * Server lane groups require a supported platform (including SO_REUSEPORT).
 * On Windows, valid server lane_count 2..MAX returns MOQ_ERR_UNSUPPORTED
 * before allocation, Winsock startup, sockets or threads; *out is NULL.
 */
moq_result_t moq_pq_threaded_create(const moq_pq_threaded_cfg_t *cfg,
                                     moq_pq_threaded_t **out);

/*
 * Stop the network thread and join it.
 *
 * If a connection is still open, stop() asks the network thread to send a
 * best-effort QUIC CONNECTION_CLOSE with application code 0 and gives the
 * packet loop a bounded flush window before joining. A peer that is still
 * reachable should therefore observe a prompt clean close instead of waiting
 * for idle timeout. This is a transport-level close, not MoQ GOAWAY.
 *
 * Idempotent: second call returns MOQ_OK (or MOQ_ERR_CLOSED if fatal),
 * also across threads: a call that finds another stop in progress waits
 * for it to finish first.
 * MUST NOT be called from on_lane_pump or on_activity; returns
 * MOQ_ERR_WRONG_STATE if detected.
 *
 * After return, no more callbacks will fire. The caller must then
 * destroy its facade (if any) and call _destroy().
 */
moq_result_t moq_pq_threaded_stop(moq_pq_threaded_t *t);

/*
 * Destroy adapter, session, picoquic context, and wrapper.
 * Must be called after _stop(). The caller must destroy its own
 * facade before calling _destroy().
 */
void moq_pq_threaded_destroy(moq_pq_threaded_t *t);

/* -- Accessors ---------------------------------------------------- */

/*
 * Returns the MoQ session, or NULL if server mode and no connection
 * has been accepted yet.  Thread-safe (reads under mutex).
 * The returned pointer is owned by the helper — do not destroy it.
 *
 * LEGACY / single-connection convenience: in server mode this returns the
 * FIRST live connection's session. A multi-connection server MUST iterate with
 * moq_pq_threaded_lane_next_conn() + moq_pq_threaded_conn_session() instead. In
 * client mode this is the client session (unchanged).
 */
moq_session_t *moq_pq_threaded_session(moq_pq_threaded_t *t);

/*
 * Returns the adapter connection, or NULL if server mode and no
 * connection has been accepted yet.  Thread-safe.
 *
 * LEGACY / single-connection convenience: server mode returns the FIRST live
 * connection's adapter object; multi-connection servers use moq_pq_threaded_lane_next_conn().
 */
moq_pq_conn_t *moq_pq_threaded_conn(moq_pq_threaded_t *t);

typedef struct moq_pq_threaded_conn moq_pq_threaded_conn_t;

/* -- Lanes ---------------------------------------------------------- */

/* Number of lanes: 1, or cfg.lane_count for a lane group. */
uint32_t moq_pq_threaded_lane_count(const moq_pq_threaded_t *t);

/* The lane at `index` (0 .. lane_count-1), or NULL if out of range. The
 * returned pointer is stable for the facade's lifetime. */
moq_pq_threaded_lane_t *moq_pq_threaded_lane(
    moq_pq_threaded_t *t, uint32_t index);

/* The lane's index. */
uint32_t moq_pq_threaded_lane_index(const moq_pq_threaded_lane_t *lane);

/* The lane that owns this connection. Valid inside on_lane_pump. */
moq_pq_threaded_lane_t *moq_pq_threaded_conn_lane(
    moq_pq_threaded_conn_t *conn);

/* Ask the adapter to run this lane's pump. Safe from any thread;
 * coalesced. moq_pq_threaded_wake() wakes every lane. */
moq_result_t moq_pq_threaded_lane_wake(moq_pq_threaded_lane_t *lane);

/* A lane group's per-lane routing counters. Each field is a saturating
 * count written by the lane itself, except the drops, which the lane that
 * dropped a datagram destined here adds. A read is exact per field, not a
 * snapshot across fields. Valid from create until destroy, from any
 * thread. A facade with one lane has no routing plane: MOQ_ERR_UNSUPPORTED. */
typedef struct moq_picoquic_threaded_lane_stats {
    uint32_t struct_size;          /* set by the library: bytes written */
    uint32_t reserved0;            /* written 0 */
    uint64_t datagrams_received;   /* read from this lane's sockets */
    uint64_t forwarded_out;        /* routed by this lane to another, enqueued */
    uint64_t forwarded_in;         /* injected on this lane from its inbox */
    uint64_t inbox_full_drops;     /* destined here; inbox full */
    uint64_t inbox_closed_drops;   /* destined here; admission closed */
    uint64_t inbox_discarded;      /* left in this lane's inbox at its exit */
    uint64_t oversize_drops;       /* received here; larger than advertised */
    uint64_t reset_fanout_out;     /* candidates this lane offered to others */
    uint64_t reset_fanout_in;      /* candidates compared here with this lane's tokens */
    uint64_t reset_fanout_skipped; /* candidates not offered: budget */
    uint64_t detection_drops;      /* destined here; detection ring full or closed */
    uint64_t detection_discarded;  /* left in this lane's detection ring at its exit */
    uint64_t budget_rearms;        /* turns that ended with work remaining */
} moq_picoquic_threaded_lane_stats_t;

/* The frozen v0 floor of the record: out_size below it is MOQ_ERR_INVAL. */
#define MOQ_PICOQUIC_THREADED_LANE_STATS_V0_SIZE \
    (offsetof(moq_picoquic_threaded_lane_stats_t, budget_rearms) + sizeof(uint64_t))

/* Write min(out_size, the library's record) bytes of `lane`'s counters into
 * `out`, stamping struct_size with the bytes written; a longer caller record
 * keeps its tail untouched. The caller need not initialise `out`. */
MOQ_API moq_result_t moq_picoquic_threaded_lane_get_stats(
    const moq_pq_threaded_lane_t *lane,
    moq_picoquic_threaded_lane_stats_t *out, size_t out_size);

/* -- Per-connection API (server multi-connection) ------------------- *
 * Mirrors the shared managed per-connection model. A moq_pq_threaded_conn_t
 * is an opaque handle to one accepted server connection. All per-connection
 * calls are valid ONLY inside on_lane_pump (the pump window on the network
 * thread), for a handle observed in the current live
 * moq_pq_threaded_lane_next_conn() iteration. */

/*
 * Iterate the connections owned by this lane. Pass prev=NULL to start;
 * returns NULL when done. ONLY valid inside this lane's on_lane_pump (returns
 * NULL otherwise) — the pump sees ALL of the lane's connections in one pass.
 *
 * Handle stability: a moq_pq_threaded_conn_t* is stable while the connection
 * remains active (heap-owned; unaffected by the internal list growing). Once a
 * handle no longer appears in iteration it is stale and must not be used.
 *
 * Terminal-connection lifecycle contract: a connection that becomes terminal
 * because the PEER/transport closed or a service/bridge failure occurred
 * REMAINS in iteration until an on_lane_pump has run with it present -- so the
 * app can poll MOQ_EVENT_SESSION_CLOSED (and any other final events) from
 * its session before the adapter prunes and destroys them. When such a
 * death arises in the adapter's post-pump service pass, the adapter runs
 * ONE extra sequential on_lane_pump in the same packet-loop iteration (the
 * pump is never re-entered) and prunes only after it returns; the connection
 * never survives into a later loop iteration. App-requested closes
 * (moq_pq_threaded_conn_close) disappear after the current on_lane_pump, as
 * before -- the app initiated those.
 * With cfg.retain_terminal_until_ack, every terminal connection instead stays
 * in iteration until it is acknowledged (moq_picoquic_threaded_conn_ack_terminal).
 */
moq_pq_threaded_conn_t *moq_pq_threaded_lane_next_conn(
    moq_pq_threaded_lane_t *lane, moq_pq_threaded_conn_t *prev);

/*
 * The MoQ session for a server connection (NULL if the handle is invalid).
 * Valid only inside on_lane_pump for a live handle. Owned by the helper.
 */
moq_session_t *moq_pq_threaded_conn_session(
    moq_pq_threaded_conn_t *conn);

/*
 * Close a single server connection. May be called inside on_lane_pump. The
 * close is deferred until after on_lane_pump returns, so lane iteration stays
 * valid; the connection then disappears from iteration. Returns MOQ_OK, or
 * MOQ_ERR_INVAL for a NULL handle (or a call outside the pump window).
 */
moq_result_t moq_pq_threaded_conn_close(
    moq_pq_threaded_conn_t *conn, uint64_t error_code);

/*
 * Opaque per-connection application slot; the facade never reads it, and
 * never frees what it points to. NULL until set. Valid only inside
 * on_lane_pump for a handle in the current iteration: outside it, set is a
 * no-op and get returns NULL. Connection and session POINTER VALUES are not
 * identities across a connection and its successor (a reclaimed record's
 * memory may be reused), so per-connection state belongs here, not in maps
 * keyed by address.
 */
MOQ_API void moq_picoquic_threaded_conn_set_user(moq_pq_threaded_conn_t *conn,
                                                 void *user);
MOQ_API void *moq_picoquic_threaded_conn_user(const moq_pq_threaded_conn_t *conn);

/*
 * SERVER, with cfg.retain_terminal_until_ack: tell the facade this terminal
 * connection may be reclaimed. Before that, the connection stays in iteration
 * with its session valid, and keeps counting toward cfg.max_connections.
 *
 * WHEN IT MAY BE CALLED. Only inside on_lane_pump, for a handle in the
 * current iteration, once the connection is terminal AND its
 * MOQ_EVENT_SESSION_CLOSED has been transferred to the application by a poll
 * of its session; a queued-but-unpolled event is not enough. The pump that
 * acknowledges need not be the one that polled.
 *
 * RESULTS.
 *   MOQ_OK               accepted; also for a repeated call on the same handle
 *                        within the callback.
 *   MOQ_ERR_INVAL        conn == NULL.
 *   MOQ_ERR_WRONG_STATE  outside on_lane_pump; retention not enabled (or a
 *                        client facade); the connection is not terminal; or
 *                        its SESSION_CLOSED has not been polled yet.
 *
 * HANDLE LIFETIME. After MOQ_OK the record and its session are reclaimed once
 * the current on_lane_pump returns, never during it: the current iteration
 * stays valid, and the handle must not be kept past the callback.
 *
 * IF IT IS NEVER CALLED. A terminal connection is never reclaimed because
 * time passed; once retained connections reach cfg.max_connections, new
 * connections are refused. A connection that failed before its MoQ session
 * existed (an unmappable ALPN, a session or adapter that could not be
 * created) was never accepted: it has no record, counts toward nothing and
 * needs no acknowledgment. moq_pq_threaded_stop()/destroy() reclaim every
 * record without acknowledgment.
 */
MOQ_API moq_result_t moq_picoquic_threaded_conn_ack_terminal(
    moq_pq_threaded_conn_t *conn);

/*
 * Number of server connections in iteration: live, and with
 * cfg.retain_terminal_until_ack also terminal ones not yet acknowledged.
 * Safe from any thread.
 */
size_t moq_pq_threaded_conn_count(const moq_pq_threaded_t *t);

/* Fatal state.  Thread-safe.  In client mode, a transport disconnect
 * before the MoQ session reaches MOQ_SESS_ESTABLISHED (cert rejection,
 * connection refused, dead peer) latches fatal: is_fatal() becomes true,
 * fatal_code() is 0 for transport/handshake-level failures (otherwise the
 * bridge fatal code), and _wait() returns MOQ_ERR_CLOSED in bounded time.
 * So a failed cert verification is observable via is_fatal(). */
bool     moq_pq_threaded_is_fatal(const moq_pq_threaded_t *t);
uint64_t moq_pq_threaded_fatal_code(const moq_pq_threaded_t *t);
/* The QUIC transport error captured when a CLIENT connection fails before
 * MoQ SETUP completes: the local error when nonzero, otherwise the peer's
 * transport error. A CRYPTO_ERROR = 0x100|alert identifies a TLS failure;
 * application-close codes are not returned here. Zero means no transport
 * error was recorded, not necessarily success. The service endpoint
 * classifies it into a transport-agnostic terminal reason. Thread-safe. */
uint64_t moq_pq_threaded_terminal_error(const moq_pq_threaded_t *t);

/* Graceful-drain probe (backs moq_endpoint_drain). 1 = local stream flush done
 * (no queued/ready stream data or unsent FIN; NOT a packet-ACK check), 0 = still
 * draining, -2 = called on the network thread. App-thread call. */
int      moq_pq_threaded_drain_state(moq_pq_threaded_t *t);

/* The negotiated MoQ version: 0 until known (deferred-offer client before
 * the handshake completes / server before a connection is accepted), then
 * the version the session was created with. Thread-safe. */
moq_version_t moq_pq_threaded_negotiated_version(const moq_pq_threaded_t *t);

/* -- Cross-thread signaling --------------------------------------- */

/*
 * Wake the network thread so it runs on_lane_pump.
 *
 * Use when the app thread has queued work that on_lane_pump should process.
 * Safe from any thread.  Coalesced: multiple calls before the thread
 * processes them collapse into one callback.
 *
 * Returns MOQ_OK on success (including coalesced).
 * Returns MOQ_ERR_CLOSED if stopped, fatal, or pump_exit.
 * Returns MOQ_ERR_INTERNAL on pipe/event failure.
 */
moq_result_t moq_pq_threaded_wake(moq_pq_threaded_t *t);

/*
 * Block until activity or timeout.
 *
 * Returns MOQ_OK if activity occurred (on_lane_pump ran).
 * Returns MOQ_DONE if timeout elapsed with no activity.
 * Returns MOQ_ERR_CLOSED if stopped, fatal, or pump_exit.
 *
 * Uses a coalesced activity flag: if activity occurred before _wait,
 * returns MOQ_OK immediately.  No wakeups are lost: activity returns every
 * wait blocked at the time, not just one.
 *
 * timeout_us == 0: non-blocking check.
 * timeout_us == UINT64_MAX: indefinite wait.
 */
moq_result_t moq_pq_threaded_wait(moq_pq_threaded_t *t,
                                    uint64_t timeout_us);

#ifdef __cplusplus
}
#endif

#endif /* MOQ_PICOQUIC_THREADED_H */
