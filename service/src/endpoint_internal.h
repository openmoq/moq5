#ifndef MOQ_SERVICE_ENDPOINT_INTERNAL_H
#define MOQ_SERVICE_ENDPOINT_INTERNAL_H

/*
 * Service-tier internals. NOT installed, NOT public API; white-box tests
 * compile against this via the moq-service-test-internals target.
 */

#include <moq/endpoint.h>
#include <moq/url.h>
#include "endpoint_uri.h"
#include "../../core/src/spi/core_spi.h"

/* The largest version-offer set: every version this build supports. */
#define MOQ_ENDPOINT_MAX_VERSIONS 8

/* The allocator every session and adapter of this endpoint was given: the
 * endpoint's own copy of its configured allocator, which the endpoint
 * contract requires to be thread-safe. */
const moq_alloc_t *moq_endpoint_internal_alloc(const moq_endpoint_t *ep);

/*
 * The pure result of configuration resolution: everything connect needs,
 * derived with no I/O. Byte fields BORROW from the caller's cfg (url bytes)
 * or from static storage ("/moq"); the resolved struct is only valid while
 * the cfg it was resolved from is.
 */
typedef struct moq_endpoint_resolved {
    moq_transport_protocol_t protocol;   /* never AUTO after resolve */
    moq_transport_backend_t  backend;    /* never AUTO after resolve */
    moq_url_t   url;                     /* parsed; spans borrow cfg->url */
    moq_bytes_t sni;                     /* cfg->sni, or url host */
    moq_bytes_t wt_path;                 /* WEBTRANSPORT only (else empty).
                                            LEGACY: cfg->wt_path, or url path,
                                            or "/moq". STANDARD: the raw
                                            path/query; connect projects an
                                            empty path to "/" */
    moq_bytes_t wt_query;                /* LEGACY WEBTRANSPORT only: URL query
                                            including "?", unless wt_path was
                                            explicitly supplied */
    moq_version_policy_t policy;
    moq_version_t versions[MOQ_ENDPOINT_MAX_VERSIONS];
    size_t        version_count;
    /* WebTransport wire profile (moq_wt_profile_t), range-validated and
     * struct_size-gated at resolve; MOQ_WT_PROFILE_CURRENT when the cfg
     * predates the field. Consumed only by WebTransport backends that honor a
     * dialect choice (wtquic-msquic). */
    uint32_t      wt_profile;
    /* Transport-handshake bound in microseconds, struct_size-gated at resolve;
     * 0 (the backend default) when the cfg predates the field. Consumed only by
     * the picoquic backends -- resolve rejects a non-zero value on any backend
     * that cannot apply it. */
    uint64_t      handshake_timeout_us;
    /* QUIC idle timeout in ms, struct_size-gated at resolve; 0 (the backend
     * default) when the cfg predates the field. Consumed only by the raw-QUIC
     * picoquic adapter -- resolve rejects a non-zero value anywhere else. */
    uint32_t      idle_timeout_ms;
    /* Session terminal-wait bound in microseconds, struct_size-gated at
     * resolve; 0 (the library default) when the cfg predates the field.
     * Consumed only by the raw-QUIC picoquic adapter -- resolve rejects a
     * non-zero value anywhere else. */
    uint64_t      done_wait_timeout_us;
    bool          done_wait_exact;   /* struct_size-gated; only with a non-zero wait */
    /* 0 = no TLS group preference. Nonzero only for a complete selected cfg
     * pair on a capable picoquic provider; availability checked at create. */
    uint16_t      preferred_tls_group;
    /* SETUP authorization tokens, struct_size-gated and validated at resolve;
     * BORROWED from the cfg. Only the picoquic backend carries them. */
    const moq_auth_token_t *setup_auth_tokens;
    size_t        setup_auth_token_count;
    /* Application certificate trust, struct_size-gated at resolve as one pair
     * (see moq_endpoint_cfg_t): both NULL when the cfg predates the callback
     * or supplies none; the caller's fn/ctx only when the pair is fully
     * covered, no other trust authority is configured, and the selected
     * backend and provider can honour it. */
    moq_tls_certificate_verify_fn verify_certificate;
    void                         *verify_certificate_ctx;
    /* URI mode, struct_size-gated at resolve; LEGACY when the cfg predates it. */
    uint32_t      uri_mode;
    /* STANDARD only: the parsed MOQT URI (spans borrow cfg->url). */
    moq_endpoint_uri_t uri;
    /* The connection target a natively carried session names in SETUP:
     * authority and path/query spans borrow cfg->url; target_present is
     * MOQ_BINDING_TARGET_COMPLETE when both components follow RFC 3986 with a
     * nonempty host and 0 when the URL yields no target. LEGACY WebTransport
     * keeps it only when its effective resource (wt_path + wt_query) is
     * admitted too, and connect binds that resource as the path/query, so
     * the session names what the CONNECT dereferences. Carries the server
     * URI policy fields from the cfg (shape only; servers are reserved). */
    moq_connection_target_t target;
    /* The version an AUTO offer places first (the cfg's, else the library
     * default, unless that default is one the backend cannot carry); 0 when
     * the offer is not AUTO. */
    moq_version_t preferred_version;
} moq_endpoint_resolved_t;

/*
 * Resolve + validate an endpoint configuration (pure; no I/O, no allocation).
 *
 *  - MOQ_ERR_INVAL: malformed cfg (NULL/undersized struct, empty or
 *    unparsable URL, out-of-range enum, malformed version offer).
 *  - MOQ_ERR_UNSUPPORTED: well-formed but not servable by this build
 *    (server perspective, mvfst/proxygen backend, a version whose profile
 *    is not compiled in).
 */
moq_result_t moq_endpoint_resolve_cfg(const moq_endpoint_cfg_t *cfg,
                                      moq_endpoint_resolved_t *out);

/* True if this build's core can create a session for `v`. */
bool moq_endpoint_version_supported(moq_version_t v);

/* -- Internal pump hooks (attachment seam, design SS5.5) ------------- *
 *
 * Attached media services register a pump hook; the endpoint runs every
 * registered hook on its network thread each pump cycle, after the post()
 * task drain. This is an INTERNAL interface -- there is no public endpoint
 * hook API.
 *
 * Contract:
 *  - Hooks run on the network thread WITH THE ENDPOINT MUTEX HELD (that is
 *    what makes detach race-free), so a hook MUST NOT call public
 *    moq_endpoint_* APIs -- it may use `session` directly (it is on the
 *    session's thread) and its own state.
 *  - `session` may be NULL while the connection has not produced one yet
 *    (deferred version negotiation); hooks must tolerate it.
 *  - Bounded work per cycle (SS5.5) is the hook author's obligation.
 *  - Attach fails MOQ_ERR_WRONG_STATE after stop, or when the kind's
 *    single slot is taken (v0: at most one receiver + one sender).
 *  - Detach is idempotent for a ctx that is not attached. Each successful
 *    attach increments the endpoint attachment count (gating stop());
 *    detach decrements it.
 */
typedef enum moq_endpoint_hook_kind {
    MOQ_ENDPOINT_HOOK_RECEIVER = 0,
    MOQ_ENDPOINT_HOOK_SENDER   = 1,
    MOQ_ENDPOINT_HOOK_KIND_COUNT
} moq_endpoint_hook_kind_t;

typedef void (*moq_endpoint_hook_fn)(moq_endpoint_t *ep,
                                     moq_session_t *session,
                                     uint64_t now_us, void *ctx);

/* A hook's operations, copied BY VALUE into the endpoint at attach.
 *   pump             — required; the per-cycle hook (today's moq_endpoint_hook_fn).
 *   next_deadline_us — optional; returns the hook's earliest pending time-based
 *                      service deadline in the endpoint clock domain (µs), or
 *                      UINT64_MAX for "none". It is queried OUTSIDE the pump's
 *                      exclusive window to compute the managed loop's next wake,
 *                      so it MUST be a pure, non-blocking read of state the hook
 *                      already cached during its pump: it MUST NOT re-enter the
 *                      endpoint, the session, the adapter, or the publisher/
 *                      receiver facade. NULL = the hook has no time-based
 *                      deadline.
 *   has_pending_output — optional; true while the hook owes outbound work its
 *                      pump has not yet handed to the session (end-of-track
 *                      markers, objects for a subscribed track, an unfinished
 *                      write, an owed reset). Queried right after the hook's
 *                      pump, inside the same pump cycle and under ep->mu, so
 *                      moq_endpoint_drain() succeeds only once every hook is
 *                      quiet as well as the transport. It may read the session
 *                      facade (it runs where pump does) but must not block or
 *                      re-enter the endpoint. NULL = the hook owes no output.
 *   reads_events     — optional; true while this hook's facade is the reader of
 *                      the session's events, offering each to the other hooks
 *                      through moq_endpoint_route_event_locked (a media receiver
 *                      once its subscriber exists and while it is not fatal).
 *                      Queried by the other hooks during their pump, under
 *                      ep->mu; it takes only the hook's own lock.
 *   take_event       — optional; offered an event another hook's facade polled.
 *                      TAKEN when this hook's facade owns it (a media sender's
 *                      publisher). Runs inside the reader's tick, on the
 *                      network thread under ep->mu; the event's borrowed fields
 *                      are valid for the call only.
 * A sender and a receiver on one endpoint share one session and so one queue
 * of events: one facade reads it, and the other takes its own events from the
 * reader and only flushes its own work. */
typedef struct moq_endpoint_hook_ops {
    moq_endpoint_hook_fn pump;
    uint64_t (*next_deadline_us)(void *ctx);
    bool (*has_pending_output)(void *ctx);
    bool (*reads_events)(void *ctx);
    moq_core_internal_route_t (*take_event)(void *ctx, const moq_event_t *event,
                                            uint64_t now_us);
} moq_endpoint_hook_ops_t;

moq_result_t moq_endpoint_attach_hook(moq_endpoint_t *ep,
                                      moq_endpoint_hook_kind_t kind,
                                      const moq_endpoint_hook_ops_t *ops,
                                      void *ctx);

/* The endpoint's aggregate application-deadline callback (ctx = the endpoint):
 * min over attached hooks of ops.next_deadline_us(hook_ctx), UINT64_MAX if none.
 * Handed to every DEADLINE-DRIVEN managed adapter as its app_deadline callback so
 * a purely time-based service deadline (e.g. the media_sender periodic catalog
 * refresh) wakes an otherwise-idle managed loop. Runs on the managed context,
 * takes ep->mu then each hook's own lock (the ep->mu -> s->mu order), and calls
 * only the pure cached hook reads above. */
uint64_t moq_endpoint_app_deadline_us(void *ctx);
void moq_endpoint_detach_hook(moq_endpoint_t *ep,
                              moq_endpoint_hook_kind_t kind, void *ctx);

/* From inside a hook's pump (ep->mu held, network thread). Whether another
 * attached hook reads the session's events (its reads_events), so `self`
 * must not poll them itself. */
bool moq_endpoint_peer_reads_events_locked(moq_endpoint_t *ep,
                                           moq_endpoint_hook_kind_t self);
/* From inside the reading hook's tick (ep->mu held, network thread): offer an
 * event to every other attached hook's take_event; TAKEN when one owns it. */
moq_core_internal_route_t moq_endpoint_route_event_locked(
    moq_endpoint_t *ep, moq_endpoint_hook_kind_t self, const moq_event_t *event,
    uint64_t now_us);

#ifdef MOQ_SERVICE_HAVE_WTQUIC_NETWORK_MANAGED
#include <wtquic/types.h>
/* Pure terminal classification for the wtquic-Network backend (exposed
 * for white-box tests via moq-service-test-internals; hidden visibility,
 * never installed). `have_record` says `rec` holds a captured wtquic
 * transport-error record: TRUST provenance -> TLS_CERTIFICATE, TLS ->
 * TLS, any other non-NONE domain -> TRANSPORT, each preserving the raw
 * native_code bits as the detail; otherwise the generic fallback
 * (PROTOCOL for a nonzero fatal code, CLEAN, TRANSPORT/0, NONE). */
void moq_endpoint_classify_wtquic_network(bool fatal, uint64_t fatal_code,
                                 bool clean_closed, bool have_record,
                                 const wtq_transport_error_t *rec,
                                 moq_endpoint_terminal_reason_t *reason,
                                 uint64_t *detail);
#endif

/* The sticky interrupt latch, for attached services' non-blocking polls
 * (the design's poll contract returns MOQ_ERR_INTERRUPTED while latched). */
bool moq_endpoint_interrupted_internal(const moq_endpoint_t *ep);

/* A sender accepted the end of a track or of its broadcast: the next drain to
 * find it flushed gives the peer time to read it before reporting success.
 * Any thread; takes no lock. */
void moq_endpoint_note_end(moq_endpoint_t *ep);

/* The endpoint is closed and its attached services have been given all the
 * session held: a reader whose queue is empty after this returned true has
 * read everything. Takes ep->mu: call it without a service mutex held. */
bool moq_endpoint_reads_over(moq_endpoint_t *ep);

/* moq_endpoint_wait() for a reader: on a closed transport it waits on, inside
 * the same timeout, until reads are over and only then returns MOQ_ERR_CLOSED. */
moq_result_t moq_endpoint_wait_reads(moq_endpoint_t *ep, uint64_t timeout_us);

/* "Endpoint closed" check that does NOT take ep->mu, for a thread that holds a
 * service mutex (the hook lock order is ep->mu -> service-mu, so a service-mu
 * holder MUST NOT take ep->mu via the public moq_endpoint_is_closed/state APIs).
 * Mirrors that determination without ep->mu (a facade accessor it consults may
 * take its own non-endpoint lock). Safe to call from any thread. */
bool moq_endpoint_is_closed_internal(const moq_endpoint_t *ep);

/* Record the session-wide GOAWAY's New Session URI for
 * moq_endpoint_get_goaway_uri(). Called from a pump hook (ep->mu held), as a
 * facade reports the GOAWAY; the bytes are copied. */
void moq_endpoint_note_goaway_locked(moq_endpoint_t *ep, moq_bytes_t new_session_uri);

/* The versions this endpoint offers, preference order: at most `cap` written,
 * the full count returned. Fixed at create; any thread. */
size_t moq_endpoint_offered_versions_internal(const moq_endpoint_t *ep,
                                              moq_version_t *out, size_t cap);

bool moq_endpoint_is_fatal_internal(const moq_endpoint_t *ep);
uint64_t moq_endpoint_fatal_code_internal(const moq_endpoint_t *ep);

/* Internal retryable post: like moq_endpoint_post(), but a task that returns
 * MOQ_ERR_WOULD_BLOCK is REQUEUED (the same node, no re-allocation) to run again
 * on a later pump cycle instead of being freed -- allocation-free retry for work
 * that can hit transient session-queue backpressure (media receiver subscriber
 * teardown). All other returns free the node after one run, and the terminal
 * drain still runs the task exactly once with session == NULL (never requeued),
 * so the task MUST complete and release its ctx on the closed marker. This is
 * NOT the public post() contract (which is one-shot, return value ignored); it
 * stays internal precisely so public callers keep exactly-once semantics. */
moq_result_t moq_endpoint_post_retryable(moq_endpoint_t *ep,
                                         moq_endpoint_task_fn fn, void *ctx);

/* A task node reserved ahead of time, so that posting it later cannot fail
 * for want of memory: for work that must run on the managed context and is
 * posted from a path that cannot report failure (media receiver teardown).
 *
 *   reserve:  allocates the node from the endpoint's allocator; NULL on
 *             allocation failure. Nothing is queued.
 *   post:     queues fn/ctx on the reserved node, retryable exactly as
 *             moq_endpoint_post_retryable, without allocating. It is refused
 *             (MOQ_ERR_CLOSED) only once stop() has quiesced the managed
 *             context; the caller then keeps the node and ctx. An endpoint
 *             that is terminal but not yet stopped accepts it: the task runs
 *             on a later pump cycle or in stop()'s terminal drain, never on
 *             the caller. On MOQ_OK the node belongs to the endpoint, which
 *             frees it once the task completes.
 *   release:  frees a node that was never posted, or whose post was refused. */
typedef struct ep_task moq_endpoint_task_slot_t;
moq_endpoint_task_slot_t *moq_endpoint_internal_reserve_task(moq_endpoint_t *ep);
moq_result_t moq_endpoint_internal_post_reserved(moq_endpoint_t *ep,
                                                 moq_endpoint_task_slot_t *slot,
                                                 moq_endpoint_task_fn fn, void *ctx);
void moq_endpoint_internal_release_task(moq_endpoint_t *ep,
                                        moq_endpoint_task_slot_t *slot);

/* moq_endpoint_wake() is PUBLIC (declared in <moq/endpoint.h>, included above):
 * the non-allocating pump nudge attached services use to schedule
 * reconciliation of already-recorded state (record state, then wake, so the
 * public command stays atomic with no fallible allocation). Semantics
 * unchanged by the export. */

#endif /* MOQ_SERVICE_ENDPOINT_INTERNAL_H */
