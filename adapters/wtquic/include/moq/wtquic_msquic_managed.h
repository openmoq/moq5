#ifndef MOQ_WTQUIC_MSQUIC_MANAGED_H
#define MOQ_WTQUIC_MSQUIC_MANAGED_H

/*
 * Stability: pre-1.0, transport-specific adapter API. May change
 * before 1.0.
 *
 * moq_wtquic_msquic_managed: owns the wtquic-over-MsQuic lifecycle
 * (environment, listener/client, per-connection MoQ session + attach
 * adapter) behind a small C facade. It is the wtquic sibling of
 * moq_msquic_managed (the raw-MsQuic managed adapter): same lane model
 * and lifecycle surface, but built on wtquic's public WebTransport
 * session API and its managed-domain contract (a caller-owned guard,
 * paired server admission, and a transport-quiescence hook) rather than
 * a raw QuicSocket.
 *
 * Like raw-MsQuic, MsQuic owns its worker threads, so there is no facade
 * network thread. Transport events run on MsQuic's serialized
 * per-connection worker; the facade supplies each connection's lane
 * mutex as wtquic's serialization-domain guard (wtq_guard_t), so a
 * worker callback and an app-driven pump on the same lane exclude each
 * other. A small per-lane doorbell thread delivers wake() and MoQ
 * session deadlines; it never dispatches transport events.
 *
 * Threading model — LANE OWNERSHIP (app-visible contract): the facade
 * exposes `lane_count` lanes, each an independent lock domain with its
 * own doorbell. Every connection is assigned to exactly one lane (server:
 * at accept, cfg.choose_lane or round-robin; client: lane 0) and stays on
 * that lane for its whole life. A lane's `on_lane_pump` is the EXCLUSIVE
 * access window for every session on that lane: moq_session_* /
 * moq_wtquic_conn_* calls on a lane's connections are legal ONLY inside
 * that lane's pump. A pump owns and services MANY connections in one pass
 * (iterate with moq_wtquic_msquic_lane_next_conn). Pumps for DIFFERENT
 * lanes may run concurrently; MsQuic worker callbacks feed+service their
 * connection under that connection's lane guard, so distinct lanes never
 * contend.
 *
 * Applications must not share non-thread-safe session or rcbuf ownership
 * across lanes; moq_rcbuf refcounts are non-atomic (single-lane
 * confinement is a hard requirement).
 *
 * Callback rules:
 *   choose_lane:  server accept placement; returns the lane index that
 *                 owns a new connection. Runs with NO session access;
 *                 must not touch sessions. Optional (NULL = round-robin).
 *                 An out-of-range return REFUSES the connection.
 *   on_lane_pump: may call moq_session_* / moq_wtquic_conn_* on the
 *                 lane's connections, the facade accessors, and
 *                 lane_wake(). Return 0 to continue, nonzero for clean
 *                 termination of the whole facade.
 *   on_activity:  signal-only (wake a blocked thread); must NOT call
 *                 mutation APIs. May be NULL.
 *   From inside on_lane_pump/on_activity, the BLOCKING teardown calls
 *   stop()/join()/wait() are refused with MOQ_ERR_WRONG_STATE (they would
 *   wait on the very lane the callback holds). stop_begin() is NOT blocking
 *   — it only latches teardown and signals the coordinator — so it is legal
 *   from ANY thread INCLUDING a pump/activity callback. The terminal
 *   accessors and lane_wake() detect the callback context and are safe from
 *   EITHER callback. The per-connection accessors, by contrast, are legal
 *   ONLY inside the owning lane's on_lane_pump — never from on_activity — see
 *   HANDLE CONFINEMENT below.
 *
 * Version: DEFERRED multi-version. Unlike raw-MsQuic's single MoQ ALPN,
 * this facade offers a list of WebTransport subprotocols (cfg.wt_protocols,
 * preference order — default draft-18 then draft-16) and the peer selects
 * one during the WT handshake. The per-connection MoQ session is therefore
 * created LAZILY at the negotiated version when establishment completes;
 * moq_wtquic_msquic_managed_negotiated_version reports 0 until then.
 *
 * Client mode: create() opens the environment and starts the connect
 * holding the lane guard, so the returned session handle is published
 * before any callback runs. Server mode: create() starts the listener
 * (port 0 = ephemeral, a port no IPv4 socket holds so that IPv4 and IPv6
 * clients both reach the dual-stack listener; _port() reports the bound
 * port). Each accepted connection is admitted (facade child reserved on a
 * lane, enforcing cfg.max_connections) BEFORE any wtquic session exists; its
 * MoQ session is created lazily on establishment.
 *
 * Teardown: a teardown COORDINATOR is created at create(), so initiating
 * teardown never fails and never blocks. stop_begin() only latches the
 * facade stop state and signals that coordinator, which runs the ordered
 * shutdown off the caller's thread: refuse new work; stop the listener and
 * JOIN the per-lane doorbell workers (so only the coordinator pumps from here
 * on); quiesce connections; run the transport barrier (env_close, NO lane guard
 * held); one explicit coordinator-owned post-barrier pump per lane so the app
 * sees each connection's final events; then guarded reap. join()/on_stopped
 * observe completion. stop() = stop_begin() + join() (blocking composition
 * for CLI/service hosts); destroy() after completion frees everything.
 */

#include <stddef.h>

#include <moq/wtquic.h>
#include <moq/connection_target.h>

#ifdef __cplusplus
extern "C" {
#endif

typedef struct moq_wtquic_msquic_managed moq_wtquic_msquic_managed_t;
/* A lane: an independent lock domain owning a set of connections. */
typedef struct moq_wtquic_msquic_managed_lane moq_wtquic_msquic_managed_lane_t;
/* An accepted connection (server) or the single client connection. */
typedef struct moq_wtquic_msquic_managed_conn moq_wtquic_msquic_managed_conn_t;

/* Information available at server accept, for lane placement. Sparse for
 * now (only struct_size); peer address / negotiated subprotocol land
 * later behind struct_size without breaking choose_lane. */
typedef struct moq_wtquic_msquic_accept_info {
    uint32_t struct_size;
} moq_wtquic_msquic_accept_info_t;

/* Server accept placement: return the lane index (0..lane_count-1) that
 * owns a newly accepted connection. Runs with NO session access; must not
 * touch sessions. Optional — NULL uses round-robin. An out-of-range return
 * REFUSES the connection (no silent clamp). */
typedef uint32_t (*moq_wtquic_msquic_choose_lane_fn)(
    moq_wtquic_msquic_managed_t *m,
    const moq_wtquic_msquic_accept_info_t *info, void *user);

/* A lane's exclusive access window. Iterate the lane's connections with
 * moq_wtquic_msquic_lane_next_conn and drive their sessions here. Return 0
 * to continue, nonzero for clean termination of the whole facade. */
typedef int (*moq_wtquic_msquic_lane_pump_fn)(
    moq_wtquic_msquic_managed_t *m, moq_wtquic_msquic_managed_lane_t *lane,
    uint64_t now_us, void *user);

typedef void (*moq_wtquic_msquic_activity_fn)(
    moq_wtquic_msquic_managed_t *m, void *ctx);

/* The maximum number of entries cfg.wt_protocols may offer. A larger
 * wt_protocol_count is rejected by create() with MOQ_ERR_INVAL. */
#define MOQ_WTQUIC_MSQUIC_MANAGED_MAX_WT_PROTOCOLS 8u

/* The alignment the config aggregate already carries, expressed through the
 * widest member kinds it holds rather than an assumed width: an appended
 * field marked with it can never begin inside the previous struct's trailing
 * padding. Portable to C11 and C++11. */
typedef union moq_wtquic_msquic_cfg_tail_align {
    uint64_t u64;
    void *ptr;
    size_t sz;
    void (*fn)(void *);
} moq_wtquic_msquic_cfg_tail_align_t;
#if defined(__cplusplus)
#  define MOQ_WTQUIC_MSQUIC_CFG_TAIL_ALIGNAS \
      alignas(moq_wtquic_msquic_cfg_tail_align_t)
#else
#  define MOQ_WTQUIC_MSQUIC_CFG_TAIL_ALIGNAS \
      _Alignas(moq_wtquic_msquic_cfg_tail_align_t)
#endif

/*
 * OWNERSHIP: every pointer in this struct — host/cert_path/key_path/wt_path,
 * the wt_protocols array AND each protocol string it points at, and alloc —
 * is BORROWED for the duration of the create() call only. create() copies
 * whatever it retains, so the caller may free or reuse all of it as soon as
 * create() returns.
 */
typedef struct moq_wtquic_msquic_managed_cfg {
    uint32_t struct_size;
    const moq_alloc_t *alloc;      /* required; must be thread-safe */
    moq_perspective_t perspective; /* required: CLIENT or SERVER */
    const char *host;              /* client: remote + SNI (required);
                                      server: bind address
                                      (default 0.0.0.0) */
    uint16_t port;                 /* client: remote (required);
                                      server: listen, 0 = ephemeral
                                      (see Server mode above) */
    const char *cert_path;         /* server: required */
    const char *key_path;          /* server: required */
    bool insecure_skip_verify;     /* client: skip cert validation */
    uint32_t idle_timeout_ms;      /* QUIC transport idle; 0 = default */
    const char *wt_path;           /* WebTransport request path
                                      (default "/moq") */
    /* WebTransport subprotocols offered, in preference order. NULL/0 =
     * the facade default (draft-18 then draft-16). The peer selects one;
     * the MoQ session is created at the matching version.
     * SERVER: the supported list. The client's offer is matched in the
     * client's order; no overlap refuses the CONNECT (HTTP 400). A client
     * that sends no offer gets draft-16, with no WT-Protocol in the
     * response, when the list names moqt-16; when it does not, that
     * CONNECT is refused the same way and no session is created. At most
     * MOQ_WTQUIC_MSQUIC_MANAGED_MAX_WT_PROTOCOLS entries: a larger count, or a
     * nonzero count with a NULL array, fails create() with MOQ_ERR_INVAL. */
    const char *const *wt_protocols;
    size_t wt_protocol_count;
    moq_wtquic_msquic_lane_pump_fn on_lane_pump; /* required */
    void *on_lane_pump_user;
    moq_wtquic_msquic_activity_fn on_activity;   /* optional, signal-only */
    void *on_activity_ctx;
    /* Actor-host teardown: fires once, on the stopping thread, after the
     * facade has fully torn down (mirrors join() completing). Invoking
     * on_stopped is the coordinator's LAST facade access — NO implementation
     * code reads or writes `m` after the call returns — so destroy() is legal
     * (and expected) directly inside the callback with no use-after-free. When
     * set, no other thread may join()/destroy() concurrently; call destroy()
     * from or after on_stopped. NULL = blocking (join) composition only. */
    void (*on_stopped)(void *ctx);
    void *on_stopped_ctx;
    /* session tuning (forwarded to each per-connection moq_session_cfg_t) */
    bool send_request_capacity;
    uint32_t initial_request_capacity; /* 0 = session default */
    uint32_t max_events;               /* 0 = session default */
    uint32_t max_actions;              /* 0 = session default */
    /* appended (enabled by struct_size): server connection cap
     * (facade-wide, across all lanes). 0 = 1. Ignored for clients. */
    uint32_t max_connections;
    /* appended: lane count. 0 = 1. Each lane is an independent lock domain +
     * doorbell. Clients always use exactly one lane. On a server the count is
     * capped to max_connections (no more lanes than connections it will
     * accept); otherwise the requested count is honored as-is (there is no
     * hidden cap — an amount too large to allocate fails create() cleanly). */
    uint32_t lane_count;
    moq_wtquic_msquic_choose_lane_fn choose_lane; /* NULL = round-robin */
    void *choose_lane_user;
    /* appended: receive-side rendering knob, forwarded to
     * moq_session_cfg_t.streaming_objects. false (default) = whole-object
     * OBJECT_RECEIVED; true = OBJECT_CHUNK slices. */
    bool streaming_objects;
    /* appended: MoQ SESSION idle timeout, forwarded to
     * moq_session_cfg_t.idle_timeout_us (0 = disabled). Distinct from
     * idle_timeout_ms (the QUIC transport idle). */
    uint64_t session_idle_timeout_us;
    /* appended: the WebTransport-over-HTTP/3 wire profile this facade speaks on
     * BOTH paths -- the client extended CONNECT and the server listener.
     * Exactly ONE profile is configured; the facade never advertises a set
     * and never auto-negotiates:
     *   0 = MOQ_WTQUIC_MSQUIC_WT_PROFILE_CURRENT (default; ":protocol =
     *       webtransport-h3", the current WebTransport-H3 draft), and
     *   1 = MOQ_WTQUIC_MSQUIC_WT_PROFILE_D13_14_COMPAT (":protocol =
     *       webtransport" + the drafts-13/14 max-sessions signal, what
     *       proxygen/moxygen/moqx and the picoquic h3zero family speak), and
     *   2 = MOQ_WTQUIC_MSQUIC_WT_PROFILE_D02_RFC9297_COMPAT (":protocol =
     *       webtransport" + the draft-02 request marker and RFC 9297
     *       quarter-stream-ID datagrams).
     * Maps 1:1 onto wtq_webtransport_profile_t; an out-of-range value is
     * rejected by create(). */
    uint32_t webtransport_profile;

    /* appended: optional application service-deadline query — ONE ABI block,
     * read only when struct_size covers THROUGH app_deadline_ctx (the callback
     * and its context are honored together or not at all). Returns the app's
     * earliest pending time-based deadline in this facade's clock domain
     * (CLOCK_MONOTONIC µs), or UINT64_MAX for none. Each lane pump folds it with
     * the min session deadline it publishes, so a purely time-based deadline
     * (e.g. a periodic catalog refresh) wakes an otherwise-idle lane. MUST be
     * pure/non-blocking and MUST NOT re-enter the facade. NULL = none. The fold
     * happens only while a pump recomputes the lane deadline, so when
     * application state changes the value this query would return, the owner
     * MUST issue a facade/lane wake (moq_wtquic_msquic_managed_wake /
     * moq_wtquic_msquic_lane_wake) so the next pump recomputes the deadline; an
     * idle lane will not observe the new deadline on its own.
     *
     * Every lane folds this one value, whichever lane's state it describes.
     * An application whose deadlines belong to particular lanes should use
     * app_lane_deadline_us below instead, so a lane waits only for its own.
     *
     * A lane pumps for an application deadline once: an instant at or before
     * the pump that recomputes the deadline has been served by that pump and
     * is not published again. Returning a later instant (or waking the lane)
     * asks for another pump; a query that keeps answering an instant already
     * served leaves the lane waiting rather than pumping without pause. Set
     * via moq_wtquic_msquic_managed_cfg_init_sized. */
    uint64_t (*app_deadline_us)(void *ctx);
    void *app_deadline_ctx;

    /* appended: the HTTP Origin contract. Each field is gated on ITS OWN
     * complete fit, except the allowlist pointer and count, which are ONE
     * block read together or not at all. A partial field is absent, never a
     * partially copied value. Both are BORROWED for the create() call: the
     * facade copies whatever it retains.
     *
     * The block starts at the aggregate's OWN alignment, so it begins at or
     * beyond the previous full sizeof rather than inside that struct's
     * trailing padding. Without this, a target whose last old member ends
     * before the padded size (ARM ILP32: last member ends at 132, sizeof is
     * 136) would let an old full-size caller expose its padding bytes as a
     * complete Origin pointer. The alignment comes from the widest member
     * kinds the struct already holds, never from an assumed pointer width,
     * and the struct is never packed.
     *
     * CLIENT only. The serialized Origin sent on the extended CONNECT. NULL
     * = none. Otherwise a nonempty NUL-terminated string of at most
     * MOQ_WTQUIC_MSQUIC_MANAGED_MAX_ORIGIN_BYTES bytes excluding the NUL,
     * copied unchanged -- never normalized, and never invented from the
     * destination authority, SNI or the WebTransport path. The provider
     * validates its serialized-origin grammar, and the whole generated
     * CONNECT must still fit the provider's field-section budget: meeting
     * this length limit alone does not guarantee that. D02_RFC9297_COMPAT
     * requires one. A server passing a non-NULL origin is refused. */
    MOQ_WTQUIC_MSQUIC_CFG_TAIL_ALIGNAS const char *origin;

    /* SERVER only. One of moq_wtquic_msquic_origin_policy_t, stored as a
     * uint32_t so the ABI does not depend on an enum's size. UNSET keeps the
     * existing CURRENT/D13 behavior; advertising D02_RFC9297_COMPAT with
     * UNSET is refused by create(). ANY non-UNSET policy applies to EVERY
     * request on the path, including CURRENT and D13, and requires one
     * present, valid, single serialized Origin. This is Origin
     * authorization: it is not TLS and not application authentication. A
     * client passing a non-UNSET policy is refused. */
    uint32_t origin_policy;

    /* SERVER, ALLOWLIST only: the exact byte strings admitted, compared
     * case-sensitively with no normalization, wildcard, suffix or same-site
     * interpretation; `null` is admitted only as an explicit entry.
     * ALLOWLIST requires 1..MOQ_WTQUIC_MSQUIC_MANAGED_MAX_ORIGINS non-NULL,
     * non-duplicate entries of at most
     * MOQ_WTQUIC_MSQUIC_MANAGED_MAX_ORIGIN_BYTES bytes each excluding the
     * NUL, whose copied size including every NUL is at most
     * MOQ_WTQUIC_MSQUIC_MANAGED_ORIGIN_COPY_BUDGET. Every other policy
     * requires exactly NULL and 0. A complete ALLOWLIST policy whose list is
     * absent or partial is invalid -- it never downgrades to another
     * policy. */
    const char *const *allowed_origins;
    size_t allowed_origin_count;

    /* appended -- connection target (struct_size append-only ABI).
     *
     * target: the URI identity this facade binds the session with when the
     * negotiated wire profile requires a transport binding (see
     * <moq/connection_target.h>; draft-22 does, draft-16/18 do not). The
     * facade supplies the transport facts itself -- the session is created
     * once the WebTransport session is up, this side's QUIC DATAGRAM support
     * is its own provider tuning and the peer's is what the transport
     * reports -- and copies the target's fields and bytes during create()
     * (accept_uri_ctx is borrowed until destroy(); a policy is never consulted
     * over WebTransport). CLIENT: the authority and path/query the CONNECT
     * dereferences and the session binds -- complete, with no policy; NULL
     * derives them from `host`, `port` and `wt_path`. The CONNECT's
     * :authority is this authority as spelled, or "host:port" when derived
     * (`host` stays the TLS server name); its :path is the target path/query
     * as spelled, with "/" in front of an empty or query-only one (RFC 9114
     * Section 4.3.1). A `wt_path` set alongside a target must equal that
     * projection; a conflict, an identity above the binding's bound
     * (authority plus path/query over 65535 bytes) or one embedding a NUL is
     * MOQ_ERR_INVAL at create(), before any transport effect.
     * SERVER: ignored -- each accepted session is bound with the :authority
     * and :path the client's CONNECT named. A malformed target is
     * MOQ_ERR_INVAL at create(). Honored only when struct_size covers the
     * field; set via moq_wtquic_msquic_managed_cfg_init_sized. */
    const moq_connection_target_t *target;

    /* appended: per-lane application service-deadline query -- ONE ABI block,
     * read only when struct_size covers THROUGH app_lane_deadline_ctx (the
     * callback and its context are honored together or not at all). Like the
     * Origin block, it starts at the aggregate's own alignment, so it never
     * lies in the trailing padding of the layout before it. The same contract
     * as app_deadline_us above, asked for one lane: `lane_index`
     * (0..lane_count-1) names the lane whose pump is recomputing its
     * deadline, and the answer is that lane's earliest pending time-based
     * deadline (CLOCK_MONOTONIC us), or UINT64_MAX for none. A lane folds
     * only the answer for its own index, so one lane's due deadline never
     * wakes another. The served-once rule above applies per lane. Called at
     * the end of that lane's pump, concurrently with other lanes' pumps: MUST
     * be pure/non-blocking and MUST NOT re-enter the facade. When both
     * queries are set, each lane folds both. NULL = none. Set via
     * moq_wtquic_msquic_managed_cfg_init_sized. */
    MOQ_WTQUIC_MSQUIC_CFG_TAIL_ALIGNAS
    uint64_t (*app_lane_deadline_us)(void *ctx, uint32_t lane_index);
    void *app_lane_deadline_ctx;

    /* appended: WebTransport stream resources -- ONE ABI block, read only
     * when struct_size covers THROUGH peer_bidi_streams (all three fields
     * are honored together or not at all). Like the blocks above, it starts
     * at the aggregate's own alignment. Applies to every connection of this
     * facade, client or server. Every field defaults with 0.
     *
     * max_local_streams: the provider's local WebTransport reservations per
     * connection -- locally opened uni and bidi streams together, including
     * pending starts and retained terminal handles. Forwarded unchanged to
     * wtquic's client/listener max_local_streams; 0 = the provider default
     * (16), otherwise 1..1024. At the limit a local open waits (the
     * adapter's WOULD_BLOCK) without a native open.
     *
     * peer_uni_streams / peer_bidi_streams: the native QUIC stream credit
     * granted to the peer (wtquic tuning peer_unidi/bidi_stream_count). The
     * uni credit covers HTTP/3's three critical streams plus the peer's
     * WebTransport uni streams; the bidi credit covers the CONNECT stream
     * (server) plus its WebTransport bidi streams. 0 = the provider default
     * (8 uni, 7 bidi). The resolved credits must be at least 3 uni and 1
     * bidi and at most 1024 together.
     *
     * The provider backs every peer credit and every local reservation
     * independently, so a peer stream never waits for storage a local stream
     * holds, nor a local open for storage a peer stream holds. The attach adapter sizes its stream table from the
     * provider's queried api_capacity (credits plus max_local_streams; 31 by
     * default, at most 2048), allocated once per connection at about 64 KiB
     * per entry -- in addition to, not counted in, the provider's own 64 MiB
     * stream-capacity ceiling. Values outside these bounds fail create() with
     * MOQ_ERR_INVAL before any transport effect. Set via
     * moq_wtquic_msquic_managed_cfg_init_sized. */
    MOQ_WTQUIC_MSQUIC_CFG_TAIL_ALIGNAS uint32_t max_local_streams;
    uint32_t peer_uni_streams;
    uint32_t peer_bidi_streams;

    /* appended: QUIC keepalive. Like the blocks above, it starts at the
     * aggregate's own alignment. Applies to every connection this facade
     * owns -- the client connection and each accepted server connection --
     * and is forwarded to wtquic's environment keep_alive_interval_ms: a QUIC
     * PING once a connection has been idle this many milliseconds. Every
     * value is accepted.
     *
     *   covered -- struct_size includes the whole field: the value is passed
     *     on as set, so 0 explicitly DISABLES keepalive. 0 is what
     *     moq_wtquic_msquic_managed_cfg_init_sized writes.
     *   absent or partial -- no keepalive is configured, so MsQuic's own
     *     setting applies (normally disabled), as before this field existed.
     *
     * An interval at or above the connection's effective idle timeout never
     * fires. Transport keepalive only; it implies no MoQ or session
     * deadline. */
    MOQ_WTQUIC_MSQUIC_CFG_TAIL_ALIGNAS uint32_t keep_alive_interval_ms;
} moq_wtquic_msquic_managed_cfg_t;

/* How a server path authorizes the client's serialized Origin. Facade-owned:
 * the values mirror the provider's modes, but no provider type appears in
 * this header. */
typedef enum moq_wtquic_msquic_origin_policy {
    /* no Origin authorization; the existing CURRENT/D13 behavior */
    MOQ_WTQUIC_MSQUIC_ORIGIN_POLICY_UNSET = 0,
    /* any valid tuple origin; the opaque "null" is rejected */
    MOQ_WTQUIC_MSQUIC_ORIGIN_POLICY_ALLOW_ANY_NON_OPAQUE = 1,
    /* only an exact byte match against allowed_origins */
    MOQ_WTQUIC_MSQUIC_ORIGIN_POLICY_ALLOWLIST = 2,
    /* any valid tuple origin, and the opaque "null" as well */
    MOQ_WTQUIC_MSQUIC_ORIGIN_POLICY_ALLOW_ANY_INCLUDING_NULL = 3
} moq_wtquic_msquic_origin_policy_t;

/* Origin limits. The entry limit excludes the NUL; the copy budget includes
 * every NUL. A larger count, a longer entry, or a total past the budget fails
 * create() with MOQ_ERR_INVAL. */
#define MOQ_WTQUIC_MSQUIC_MANAGED_MAX_ORIGINS 8u
#define MOQ_WTQUIC_MSQUIC_MANAGED_MAX_ORIGIN_BYTES 320u
#define MOQ_WTQUIC_MSQUIC_MANAGED_ORIGIN_COPY_BUDGET 512u

/* The wire profile carried by moq_wtquic_msquic_managed_cfg_t.webtransport_profile
 * (values mirror wtq_webtransport_profile_t). */
typedef enum moq_wtquic_msquic_wt_profile {
    MOQ_WTQUIC_MSQUIC_WT_PROFILE_CURRENT = 0,       /* :protocol = webtransport-h3 */
    MOQ_WTQUIC_MSQUIC_WT_PROFILE_D13_14_COMPAT = 1, /* :protocol = webtransport */
    /*
     * The draft-02 + RFC 9297 dialect.
     *
     * Stated as what this profile EMITS, not as what a peer selects: the
     * extended CONNECT carries the bare "webtransport" token plus the
     * draft-02 request marker, the local WebTransport signal is the draft-02
     * one, and datagrams use RFC 9297 quarter-stream IDs. It is neither the
     * full historical draft-02 datagram machinery nor draft-07, and it
     * carries no browser promise. Which profile a given peer ends up on is
     * that peer's selection and is NOT asserted here.
     */
    MOQ_WTQUIC_MSQUIC_WT_PROFILE_D02_RFC9297_COMPAT = 2
} moq_wtquic_msquic_wt_profile_t;

/* Frozen v0 config floor: the smallest cfg struct_size create() accepts. The
 * required prefix runs through on_activity_ctx; every field past it is optional
 * and gated field-by-field. This floor never moves, so an old caller passing
 * the v0 size keeps working against a newer library. Single source of truth —
 * create() and the ABI tests both use it. */
#define MOQ_WTQUIC_MSQUIC_MANAGED_CFG_V0_SIZE                            \
    (offsetof(moq_wtquic_msquic_managed_cfg_t, on_activity_ctx) +        \
     sizeof(((moq_wtquic_msquic_managed_cfg_t *)0)->on_activity_ctx))

MOQ_API void moq_wtquic_msquic_managed_cfg_init_sized(
    moq_wtquic_msquic_managed_cfg_t *cfg, size_t size);

MOQ_API moq_result_t moq_wtquic_msquic_managed_create(
    const moq_wtquic_msquic_managed_cfg_t *cfg,
    moq_wtquic_msquic_managed_t **out);

/* -- Teardown ------------------------------------------------------- */

/* Latch teardown and signal the coordinator (created at create()), which
 * runs the ordered shutdown off this thread. NONBLOCKING and legal from ANY
 * thread INCLUDING a pump/activity callback — it never touches a lane guard
 * or waits. Initiation cannot fail: returns true if THIS call started the
 * teardown, false if teardown was already in progress (idempotent) — there
 * is no error return. With cfg.on_stopped set, completion is delivered
 * there; otherwise observe it with join(). */
MOQ_API bool moq_wtquic_msquic_managed_stop_begin(
    moq_wtquic_msquic_managed_t *m);

/* Block until a stop_begin()-initiated teardown has fully completed.
 * MOQ_OK on completion, MOQ_ERR_WRONG_STATE from inside a callback or when
 * cfg.on_stopped owns completion. */
MOQ_API moq_result_t moq_wtquic_msquic_managed_join(
    moq_wtquic_msquic_managed_t *m);

/* Blocking composition (stop_begin + join) for CLI/service hosts.
 * Refused with MOQ_ERR_WRONG_STATE from inside a callback. Idempotent. */
MOQ_API moq_result_t moq_wtquic_msquic_managed_stop(
    moq_wtquic_msquic_managed_t *m);

/* After stop()/join()/on_stopped. */
MOQ_API void moq_wtquic_msquic_managed_destroy(
    moq_wtquic_msquic_managed_t *m);

/* CLIENT ONLY: the single client connection's session, valid ONLY inside
 * on_lane_pump. NULL before establishment and ALWAYS NULL on a server. */
MOQ_API moq_session_t *moq_wtquic_msquic_managed_session(
    moq_wtquic_msquic_managed_t *m);
/* CLIENT ONLY: the single client connection's attach adapter (pump-only). */
MOQ_API moq_wtquic_conn_t *moq_wtquic_msquic_managed_adapter(
    moq_wtquic_msquic_managed_t *m);

/* -- Lanes ---------------------------------------------------------- */

MOQ_API uint32_t moq_wtquic_msquic_managed_lane_count(
    const moq_wtquic_msquic_managed_t *m);
MOQ_API moq_wtquic_msquic_managed_lane_t *moq_wtquic_msquic_managed_lane(
    moq_wtquic_msquic_managed_t *m, uint32_t index);
MOQ_API uint32_t moq_wtquic_msquic_lane_index(
    const moq_wtquic_msquic_managed_lane_t *lane);

/* Iterate the connections OWNED BY THIS LANE: prev = NULL starts, returns
 * NULL past the end. ONLY valid inside THIS lane's on_lane_pump. A
 * connection whose transport reached its terminal remains iterable for the
 * pump pass that delivers its final events, then is reaped. */
MOQ_API moq_wtquic_msquic_managed_conn_t *moq_wtquic_msquic_lane_next_conn(
    moq_wtquic_msquic_managed_lane_t *lane,
    moq_wtquic_msquic_managed_conn_t *prev);

/* Schedule on_lane_pump on the lane's doorbell. Safe from any thread,
 * including inside a lane pump (same-lane arms without re-entry — never
 * reentrant). Does not grant session access outside the callback.
 * Stop-race contract:
 *   - MOQ_ERR_CLOSED once facade teardown (stop_begin) has been observed; an
 *     individual connection reaching its terminal does NOT close the lane, so
 *     this is defined solely by facade/lane teardown, not connection state;
 *   - MOQ_OK with no concurrent teardown guarantees a later coalesced pump;
 *   - an MOQ_OK racing stop_begin() may be ABSORBED by teardown (no pump);
 *   - nothing runs after on_stopped/join has completed. */
MOQ_API moq_result_t moq_wtquic_msquic_lane_wake(
    moq_wtquic_msquic_managed_lane_t *lane);

/* Per-lane doorbell statistics: monotonic counters over the lane's
 * wake -> pump -> service path since create. The getter fills at most the
 * out_size prefix the caller passes and zeroes the caller's remainder; the
 * caller sizes the read with the out_size argument, not this field, which the
 * getter treats as output (it stamps it with the bytes written). See
 * moq_msquic_lane_stats for the cycle rules this mirrors. */
typedef struct moq_wtquic_msquic_lane_stats {
    uint32_t struct_size;          /* OUTPUT: stamped by the call with bytes written */
    uint64_t wakes_same_lane;      /* arm from inside THIS lane's own pump */
    uint64_t wakes_cross_lane;     /* arm from a DIFFERENT lane's pump */
    uint64_t wakes_external;       /* arm from an external thread / transport */
    uint64_t wakes_coalesced;      /* arm folded into an unconsumed prior arm */
    uint64_t pump_sweeps;          /* total pump passes */
    uint64_t deadline_sweeps;      /* pump passes triggered by a session deadline */
    uint64_t idle_cap_wakes;       /* ALWAYS 0: this worker has no idle-cap (max
                                    * time between pumps) wake mechanism */
    uint64_t wake_to_pump_max_us;  /* arm -> pump latency (arm-driven pumps only) */
    uint64_t wake_to_pump_total_us;
    uint64_t wake_to_pump_samples;
    uint64_t service_passes;       /* per-connection adapter service invocations */
    uint64_t flush_sends;          /* ALWAYS 0: moq_wtquic_conn_service reports no
                                    * per-flush wire counts; would need bridge
                                    * instrumentation to populate */
    uint64_t flush_bytes;          /* ALWAYS 0: see flush_sends */
} moq_wtquic_msquic_lane_stats_t;

/* Frozen v0 layout floor: the smallest out_size the getter accepts. This floor
 * never moves — a frozen v0 layout mirror plus per-field offset asserts in the
 * implementation pin it, so a counter added or reordered before flush_bytes is a
 * build break, not a silent floor shift. A new counter is appended AFTER
 * flush_bytes; old callers passing the v0 size keep working. */
#define MOQ_WTQUIC_MSQUIC_LANE_STATS_V0_SIZE \
    (offsetof(moq_wtquic_msquic_lane_stats_t, flush_bytes) + sizeof(uint64_t))

/* Snapshot one lane's stats into *out (sized-copy by out_size, stamping
 * out->struct_size with the bytes written). The read is taken under the lane's
 * leaf doorbell lock — the same lock every counter write holds — so the
 * snapshot is always internally consistent and cannot invert against the lane
 * guard, whether the caller is this lane's own callback (on_lane_pump / a
 * transport-event guard on this lane) or an external/coordinator thread. Only
 * one caller context is REFUSED: a DIFFERENT lane's callback on this thread
 * gets MOQ_ERR_WRONG_STATE (mirrors moq_wtquic_msquic_lane_wake — read from
 * your own lane or an external thread instead).
 * out_size, not out->struct_size, sizes the copy; struct_size is output only.
 * Returns MOQ_OK, or MOQ_ERR_INVAL for a NULL lane/out or an out_size below
 * MOQ_WTQUIC_MSQUIC_LANE_STATS_V0_SIZE. Counters are monotonic from create;
 * take deltas by subtraction. Valid until destroy(). */
MOQ_API moq_result_t moq_wtquic_msquic_lane_get_stats(
    moq_wtquic_msquic_managed_lane_t *lane,
    moq_wtquic_msquic_lane_stats_t *out, size_t out_size);

/* -- Connections ---------------------------------------------------- */

/*
 * HANDLE CONFINEMENT (normative): the ONLY source of a
 * moq_wtquic_msquic_managed_conn_t handle is moq_wtquic_msquic_lane_next_conn
 * — client code obtains its single connection through it as well (the
 * managed_conn_* functions consume a handle, they do not hand one out). Such
 * a handle is valid ONLY during the owning lane's
 * on_lane_pump in which it was obtained, and EVERY moq_wtquic_msquic_managed_
 * conn_* function below (including managed_conn_close) may be called ONLY from
 * inside that lane's pump.
 *
 * The convenience pointers reached through a conn — its moq_session_t
 * (conn_session / managed_session) and its moq_wtquic_conn_t attach adapter
 * (conn_adapter / managed_adapter) — are likewise BORROWED and pump-confined:
 * they are valid only for that same pump and must not be retained. Note
 * managed_adapter() returns the attach adapter (a moq_wtquic_conn_t), NOT a
 * managed-connection handle.
 *
 * WHEN A TERMINAL CONNECTION IS RECLAIMED depends on whether it ever had a MoQ
 * session:
 *   - a SESSION-BACKED server child stays linked and iterable -- possibly
 *     across many later pumps -- until the application observes its
 *     MOQ_EVENT_SESSION_CLOSED and then acknowledges it from an owning pump
 *     callback (moq_wtquic_msquic_managed_conn_ack_terminal). Reclamation may
 *     happen as soon as that acknowledging callback returns;
 *   - a PRE-SESSION child (negotiation or setup failed before any session was
 *     created) has no terminal event to observe and nothing to acknowledge; it
 *     is reclaimed once its transport is terminal and quiesced.
 * Either way its memory may then be reused: DO NOT retain a conn handle, its
 * session, or its adapter across pumps, and never touch a connection from
 * another lane's pump or an external thread. Acknowledgment does not change
 * that -- the handles stay borrowed and pump-confined in every case. Per-connection
 * state that must outlive the connection belongs elsewhere (keyed by your own
 * id, not the handle address). The facade-level observations that ARE safe
 * from any thread are called out individually below (conn_count, drain, port,
 * wake/wait, and the terminal accessors).
 */

MOQ_API moq_session_t *moq_wtquic_msquic_managed_conn_session(
    moq_wtquic_msquic_managed_conn_t *conn);
MOQ_API moq_wtquic_conn_t *moq_wtquic_msquic_managed_conn_adapter(
    moq_wtquic_msquic_managed_conn_t *conn);
MOQ_API moq_wtquic_msquic_managed_lane_t *moq_wtquic_msquic_managed_conn_lane(
    moq_wtquic_msquic_managed_conn_t *conn);

/* The MoQ version negotiated for THIS connection (0 before its WT handshake
 * selects a subprotocol and the MoQ session is created). Pump-window-only,
 * like every conn accessor. This is the correct per-connection version on a
 * server, where the facade-wide accessor returns 0. */
MOQ_API moq_version_t moq_wtquic_msquic_managed_conn_negotiated_version(
    moq_wtquic_msquic_managed_conn_t *conn);

/* Opaque per-connection application slot (the facade never reads it).
 * Session/connection POINTER VALUES are not stable identities across a
 * connection's life and its successor's — per-connection app state belongs
 * here, not in address-keyed maps. */
MOQ_API void moq_wtquic_msquic_managed_conn_set_user(
    moq_wtquic_msquic_managed_conn_t *conn, void *user);
MOQ_API void *moq_wtquic_msquic_managed_conn_user(
    const moq_wtquic_msquic_managed_conn_t *conn);

/*
 * Acknowledge a terminal SERVER child, so it may be reclaimed.
 *
 * THE ASSERTION. By calling this the application asserts that its terminal
 * processing for this connection is COMPLETE, that the child no longer needs to
 * remain iterable, and that it will not use the borrowed conn/session/adapter
 * handles after the acknowledging callback returns. Independently owned
 * application state and any moq_rcbuf_t the application retained are
 * UNAFFECTED: nothing reference-counted is released by this call, and the
 * handles above are borrowed views owned by the facade, not possessions. The
 * assertion is not mechanically verifiable — the library records that it was
 * made.
 *
 * WHEN IT MAY BE CALLED. Only from the owning lane's on_lane_pump, and only for
 * a connection that callback was presented. The terminal event must ALREADY
 * have been transferred to the application by a poll of this connection's
 * session (MOQ_EVENT_SESSION_CLOSED): a queued-but-unpolled terminal is not
 * enough, and neither is a completed transport shutdown. Because observation is
 * a durable session fact rather than a queue read, the acknowledging callback
 * need NOT be the one that polled — a later pump is fine.
 *
 * RESULTS.
 *   MOQ_OK               accepted; also returned for a duplicate call while the
 *                        handle is still valid in the current callback.
 *   MOQ_ERR_INVAL        conn == NULL.
 *   MOQ_ERR_WRONG_STATE  the single client connection (it is not reaped
 *                        per-child); a different lane's callback; outside any
 *                        callback; or the terminal has not been observed yet.
 *
 * HANDLE LIFETIME. The handle is valid only for the current callback. After a
 * successful acknowledgment the connection may be reclaimed as soon as that
 * callback returns — do not retain the pointer. A stale or released handle is
 * invalid input: no rejection is promised and none is attempted.
 *
 * IF IT IS NEVER CALLED. A SESSION-BACKED terminal server child stays linked,
 * iterable and counted against cfg.max_connections. It is never reclaimed
 * because time passed, so once the reserve is exhausted new accepts are
 * refused. A child whose negotiation or setup failed BEFORE any MoQ session was
 * created is different: it has no terminal event to observe and nothing to
 * acknowledge, and is reclaimed on native terminal plus quiescence alone. Forced
 * facade teardown (stop()/destroy()) may still reclaim it without
 * acknowledgment, behind the documented callback/pump exclusion barrier; that
 * is the forced path, not the normal one.
 */
MOQ_API moq_result_t moq_wtquic_msquic_managed_conn_ack_terminal(
    moq_wtquic_msquic_managed_conn_t *conn);

/* Shut one connection's transport down (async, orderly); code is the
 * application close code. uint32_t — the WebTransport/wtquic close code is
 * 32-bit (wtq_session_close), so exposing the exact width avoids a silent
 * truncation this fire-and-forget call could not report. Its final events
 * arrive on a later pump. */
MOQ_API void moq_wtquic_msquic_managed_conn_close(
    moq_wtquic_msquic_managed_conn_t *conn, uint32_t code);

/* Live connections (safe from any thread). */
MOQ_API size_t moq_wtquic_msquic_managed_conn_count(
    const moq_wtquic_msquic_managed_t *m);

/* Graceful drain: refuse new connections; existing ones run to their own
 * conclusion. Safe from any thread, idempotent. */
MOQ_API void moq_wtquic_msquic_managed_drain(
    moq_wtquic_msquic_managed_t *m);

/* Server: the bound listen port (after create). */
MOQ_API uint16_t moq_wtquic_msquic_managed_port(
    const moq_wtquic_msquic_managed_t *m);

/* Coalesced cross-thread signaling: wake() schedules a pump on EVERY lane.
 * Safe from any thread including a callback; never reentrant. Same stop-race
 * contract as moq_wtquic_msquic_lane_wake: MOQ_ERR_CLOSED once facade teardown
 * (stop_begin) has been observed — never from an individual connection's
 * terminal; MOQ_OK with no concurrent teardown guarantees a later coalesced
 * pump; an MOQ_OK racing stop_begin() may be absorbed; nothing runs after
 * on_stopped/join. wait() blocks until activity (MOQ_OK), timeout
 * (MOQ_DONE; 0 = poll, UINT64_MAX = indefinite), or a terminal state
 * (MOQ_ERR_CLOSED); it is refused from inside a callback (MOQ_ERR_WRONG_STATE). */
MOQ_API moq_result_t moq_wtquic_msquic_managed_wake(
    moq_wtquic_msquic_managed_t *m);
MOQ_API moq_result_t moq_wtquic_msquic_managed_wait(
    moq_wtquic_msquic_managed_t *m, uint64_t timeout_us);

/* CLIENT ONLY: nonblocking observation of currently required reliable output.
 * Safe on application threads; destroy must be externally serialized. Under
 * one successful try-entry to the actual managed lane, holds client/session
 * lifetime and observes core, bridge, attach and WT output obligations. Does
 * not allocate, pump, dispatch callbacks, advance the provider or wait behind
 * a hook. Datagrams, receive-only work and future application answers are not
 * reliable-output obligations.
 *
 * MOQ_OK means all covered byte/FIN obligations and retained ownership satisfy
 * WT's completion contract. Its conservative acknowledgment mode can wait
 * longer than local departure; success does not prove peer consumption.
 * Explicitly accepted send cancellation or lawful peer STOP may supersede an
 * ordinary WT stream's remaining output, but borrows, deferred submissions and
 * abort-completion ownership must settle first. An in-flight cancellation
 * decision stays pending; refused/partially failed cancellation cannot grant
 * success. Receive-only abort cannot settle sends. This is not delivery of
 * canceled bytes, FIN or RESET and does not earn a stream commit. Unexpected,
 * earlier, other-stream or critical CONNECT/H3/QPACK output loss remains sticky
 * MOQ_ERR_INTERNAL; intentional cancellation cannot clear it.
 *
 * Refusal precedence: MOQ_ERR_INVAL for NULL; MOQ_ERR_UNSUPPORTED for server
 * mode; MOQ_ERR_WRONG_STATE from this instance's managed hooks. Otherwise
 * actual stop/terminal wins as MOQ_ERR_CLOSED. MOQ_DONE means pending output,
 * an unestablished client or lane contention; unavailable provider capability
 * returns MOQ_ERR_UNSUPPORTED. MOQ_ERR_INTERNAL is an unsuccessful flush, not
 * a fabricated terminal state. */
MOQ_API moq_result_t moq_wtquic_msquic_managed_poll_flush(
    const moq_wtquic_msquic_managed_t *managed);

/* Terminal observation — CLIENT convenience (the single connection). On a
 * SERVER these are NOT a per-connection correctness API (poll SESSION_CLOSED
 * in the lane pump). Safe from any thread. Fatal wins over closed. */
MOQ_API bool moq_wtquic_msquic_managed_is_fatal(
    const moq_wtquic_msquic_managed_t *m);
MOQ_API uint64_t moq_wtquic_msquic_managed_fatal_code(
    const moq_wtquic_msquic_managed_t *m);
MOQ_API bool moq_wtquic_msquic_managed_is_closed(
    const moq_wtquic_msquic_managed_t *m);
MOQ_API uint64_t moq_wtquic_msquic_managed_close_code(
    const moq_wtquic_msquic_managed_t *m);

/* CLIENT ONLY: the negotiated MoQ version of the single client connection.
 * DEFERRED — 0 until the WT handshake selects a subprotocol and the MoQ
 * session is created. ALWAYS 0 on a SERVER: a multi-version, concurrent
 * server has no stable facade-wide negotiated version, so query each
 * connection with moq_wtquic_msquic_managed_conn_negotiated_version inside
 * its lane pump instead. Safe from any thread. */
MOQ_API moq_version_t moq_wtquic_msquic_managed_negotiated_version(
    const moq_wtquic_msquic_managed_t *m);

#ifdef __cplusplus
}
#endif

#endif /* MOQ_WTQUIC_MSQUIC_MANAGED_H */
