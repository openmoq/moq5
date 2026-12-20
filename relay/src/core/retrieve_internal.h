#ifndef MOQR_RETRIEVE_INTERNAL_H
#define MOQR_RETRIEVE_INTERNAL_H

#include <moq/relay/relay.h>
#include "cluster_internal.h"

/*
 * Same-build internal interface between relay-core and the relay runtime.
 * Never installed and not an SDK API: the runtime and the core it calls come
 * from the same build. Owner-thread only, like every core call. Values only;
 * the owner is an ordinary generation-checked moqr_fetch_t.
 *
 * A standalone FETCH that this relay may complete from upstream is admitted
 * once by moqr_core_internal_retrieve_open. The returned owner holds one slot
 * of the core's FETCH pool (counted against max_fetches exactly like
 * moqr_core_fetch_open) for the whole request, keeps the track pinned against
 * age eviction like any open FETCH, and is released with
 * moqr_core_fetch_close. Its admitted range and the track generation it was
 * admitted against never change.
 *
 * The owner is also the request's only cache reader: the caller positions
 * its view with moqr_core_internal_retrieve_view and reads it with
 * moqr_core_fetch_peek / moqr_core_fetch_commit. A view reports every
 * Location it does not serve (report_gaps, report_unknown and
 * report_pending are always on), including Locations below the retention
 * horizon, which a view reports as unknown instead of failing TOO_OLD: the
 * caller retrieves them upstream.
 */
typedef struct moqr_core_retrieve_plan {
    /* The admission decision and the FETCH_OK fields, exactly as
     * moqr_core_fetch_open reports them. */
    moqr_fetch_plan_t wire;
    /* ACCEPT: the admitted track and the generation it was admitted
     * against: its leading established source's -- the source whose
     * upstream answers the retrieval, valid while that source is live --
     * or, with none, the track's newest generation, valid while it holds. */
    moqr_track_t track;
    uint64_t     track_gen;
    /* ACCEPT: the resolved range, both ends inclusive; an end_object of
     * UINT64_MAX is the whole end group. */
    uint64_t     start_group, start_object;
    uint64_t     end_group, end_object;
    /* REJECT only: nonzero when another shard of this relay owns the track
     * (this core holds no copy of it, or holds a copy that shard feeds). It is
     * the cookie of that shard's binding here; the request is that shard's to
     * answer, and the error code is the one a request this relay cannot route
     * gets. */
    uint64_t     remote_cookie;
    /* The cookie of the binding this relay retrieves the track from (its
     * upstream, else the publisher of its namespace), or 0 when there is
     * none here. Set on ACCEPT, and with needs_origin. */
    uint64_t     origin_cookie;
    /* REJECT only, from moqr_core_internal_retrieve_open_asking: this relay
     * cannot state the End Location itself -- it does not follow the track
     * (or never held it) and the range reaches past what it holds. The part it does not hold, both ends inclusive (an
     * end_object of UINT64_MAX is the whole end group), is to be fetched
     * from origin_cookie's connection, and the request admitted with
     * moqr_core_internal_retrieve_open_origin once that FETCH_OK states the
     * End (draft-16 9.17; draft-16 8.4, draft-18 9.4, draft-22 7.4). */
    bool         needs_origin;
    uint64_t     tail_start_group, tail_start_object;
    uint64_t     tail_end_group, tail_end_object;
} moqr_core_retrieve_plan_t;

/*
 * Admit a standalone FETCH for retrieval. The request is resolved and
 * checked as moqr_core_fetch_open does (range form against this core's
 * Largest Object, DOES_NOT_EXIST, INVALID_RANGE for no Largest Object, a
 * start past it or an empty range), with three differences: DESCENDING
 * group order is accepted; a range this core's log does not hold (evicted
 * or never retained) is accepted rather than refused; and a track another
 * shard owns is refused with remote_cookie set. An ACCEPT plan's owner view
 * starts at the admitted start and covers the admitted range.
 * Returns MOQR_OK with a plan (REJECT allocates nothing), MOQR_ERR_INVAL,
 * MOQR_ERR_UNSUPPORTED for an unknown group order, MOQR_ERR_STALE_HANDLE for
 * a dead binding, or MOQR_ERR_CAPACITY when the FETCH pool is exhausted.
 */
MOQR_CORE_API moqr_result_t moqr_core_internal_retrieve_open(
    moqr_core_t *core, moqr_binding_t binding, const moqr_fetch_req_t *req,
    uint64_t now_us, moqr_fetch_t *owner, moqr_core_retrieve_plan_t *plan);

/*
 * moqr_core_internal_retrieve_open for a caller that can ask the track's
 * origin itself: instead of bounding the range by a Largest Object this core
 * no longer follows (its upstream lingered out), or refusing a track it never
 * held whose namespace a connection here publishes, it answers REJECT with
 * needs_origin. Only for an absolute range, and never for a track another
 * shard owns.
 */
MOQR_CORE_API moqr_result_t moqr_core_internal_retrieve_open_asking(
    moqr_core_t *core, moqr_binding_t binding, const moqr_fetch_req_t *req,
    uint64_t now_us, moqr_fetch_t *owner, moqr_core_retrieve_plan_t *plan);

/*
 * Admit a request moqr_core_internal_retrieve_open_asking answered with
 * needs_origin, now that the origin's FETCH_OK stated its End Location
 * (raw wire: last + 1, or 0 for the whole group) and End Of Track. The range
 * is the request's, ending there rather than at this core's Largest Object.
 * A track this core does not hold is created for it, with nothing cached,
 * and freed like any other once unused. Returns as
 * moqr_core_internal_retrieve_open does; an End before the start is refused
 * INVALID_RANGE.
 */
MOQR_CORE_API moqr_result_t moqr_core_internal_retrieve_open_origin(
    moqr_core_t *core, moqr_binding_t binding, const moqr_fetch_req_t *req,
    uint64_t end_group, uint64_t end_object, bool end_of_track,
    uint64_t now_us, moqr_fetch_t *owner, moqr_core_retrieve_plan_t *plan);

/* Whether a retrieval owner still reads the source it was admitted against:
 * the same source generation, or a later one from the same origin connection
 * (the upstream lingering out, or subscribed again there). Pure. */
MOQR_CORE_API bool moqr_core_internal_retrieve_current(moqr_core_t *core,
                                                      moqr_fetch_t owner);

/* Same admission with original source generation and requester identity pinned
 * across a shard mailbox. Never admits cached data from another publisher. */
MOQR_CORE_API moqr_result_t moqr_core_internal_retrieve_open_cluster(
    moqr_core_t *core, moqr_binding_t binding, const moqr_fetch_req_t *req,
    moqr_cluster_advertisement_id_t source,
    uint64_t requester_hop_id, uint64_t requester_correlation_id,
    uint64_t now_us, moqr_fetch_t *owner, moqr_core_retrieve_plan_t *plan);

/*
 * Move the owner's view to [start .. end] (inclusive, end_object UINT64_MAX
 * for the whole end group), which must lie inside the admitted range. Drops
 * whatever the previous view had peeked (its pin and its reported run) and
 * nothing else: the admission and its slot stay. MOQR_ERR_INVAL for a view
 * outside the admitted range or an inverted one; MOQR_ERR_STALE_HANDLE when
 * the owner is not live, is not a retrieval owner, or what it was admitted
 * against has gone (see moqr_core_retrieve_plan_t.track_gen).
 */
MOQR_CORE_API moqr_result_t moqr_core_internal_retrieve_view(
    moqr_core_t *core, moqr_fetch_t owner, uint64_t start_group,
    uint64_t start_object, uint64_t end_group, uint64_t end_object);

/*
 * The track an open FETCH (moqr_core_fetch_open) or retrieval owner reads,
 * and that track's generation as moqr_core_sub_track gives it (its leading
 * source's), so the runtime can state the track's properties in the answer.
 * MOQR_ERR_STALE_HANDLE when the fetch is not live or its track is no longer
 * the one it was opened on. Pure: no mutation, no intents.
 */
MOQR_CORE_API moqr_result_t moqr_core_internal_fetch_track(
    const moqr_core_t *core, moqr_fetch_t fetch, moqr_track_t *track,
    uint64_t *track_gen);

/*
 * The outstanding record delivery's per-record marks, which the public
 * record view does not carry: the upstream subgroup header's PROPERTIES
 * form, and whether the record is not known to be the next object of the
 * stream its list continues (an earlier object of the subgroup was refused
 * at ingest or expired from cache; draft-22 §11.3.2). WRONG_STATE when the
 * binding has no outstanding record delivery (none, or a notice). Pure.
 */
MOQR_CORE_API moqr_result_t moqr_core_internal_delivery_flags(
    const moqr_core_t *core, moqr_binding_t binding,
    bool *subgroup_properties, bool *follows_gap, moqr_reset_desc_t *gap_reset,
    uint32_t *list);

/* Reconcile only this owner's locally ended outgoing subgroup, including a
 * STALLED or paused head with no outstanding delivery. `list` is the stable
 * position captured from delivery_flags when that stream opened; it also
 * identifies its begun ledger after group eviction. Consume at most budget
 * records (OPEN heads included), with DISCARDED accounting. An unrelated
 * held delivery and all shared log data remain untouched. `more` requests
 * another bounded pass; `retired` proves authoritative eviction or that the
 * exact subscription owner is gone. A seal alone never retires the numeric
 * key. No notice is acked. STALE_HANDLE for a gone binding/owner/track (only
 * the gone owner also sets retired), INVAL for a foreign binding or bad
 * position, WRONG_STATE for an absent key above the eviction horizon,
 * CAPACITY for unavailable cursor storage. Outputs are borrowed for the call.
 */
MOQR_CORE_API moqr_result_t moqr_core_internal_discard_subgroup(
    moqr_core_t *core, moqr_binding_t binding, moqr_sub_t sub,
    uint64_t group, uint64_t subgroup, uint32_t list, uint32_t budget,
    uint64_t now_us, bool *retired, bool *more);

/* Under demonstrated binder-slot pressure only, omit records that cannot
 * acquire a downstream stream. The synchronous predicate is pure and must
 * not reenter the core; its pointers are borrowed for the call. Notices and
 * evict resets remain eligible, and the original ranking applies among all
 * eligible work, including records already owning a binder slot. Existing
 * held work is preserved. Ordinary next_delivery is unchanged. */
typedef bool (*moqr_core_delivery_eligible_fn)(void *ctx, uint64_t sub_cookie,
                                               const moqr_record_view_t *rec);
MOQR_CORE_API moqr_result_t moqr_core_internal_next_eligible(
    moqr_core_t *core, moqr_binding_t binding, uint64_t now_us,
    moqr_delivery_t *out, moqr_core_delivery_eligible_fn eligible, void *ctx);

/* End every held rendezvous SUBSCRIBE whose deadline has passed at `now_us`
 * with TIMEOUT (one queued now, or owed until the intent ring takes it). The
 * binding calls it before it consumes a pump's events, so a source arriving
 * at or after a deadline never resumes that subscription. */
MOQR_CORE_API moqr_result_t moqr_core_internal_rendezvous_expire(moqr_core_t *core,
                                                                 uint64_t now_us);

/* True only for the same retained track after an ordinary release of the
 * source set `old_source_gen` belonged to, before any new source opens.
 * Permits queued old OPEN cleanup after idle linger, while refusing
 * active/pending replacement generations, a source refused before it was
 * answered, and replaced track handles. */
MOQR_CORE_API bool moqr_core_internal_source_idle(const moqr_core_t *core,
    moqr_track_t track, uint64_t old_source_gen);

/* True while `source_gen` names a live source of the track -- one whose
 * UPSTREAM_SUBSCRIBE is unanswered or answered OK, or an accepted PUBLISH.
 * A track can hold several sources, each with its own generation, so this
 * is the test a source's own objects and terminals apply, where
 * moqr_core_track_current_generation names only the newest. Pure; false for
 * a NULL core or a dead or replaced handle. */
MOQR_CORE_API bool moqr_core_internal_source_live(const moqr_core_t *core,
    moqr_track_t track, uint64_t source_gen);

/* True while `source_gen` names a live source of the track that leads or
 * would lead once established: no established source precedes it (the
 * sources are ordered longest namespace first, a PUBLISH ahead of them).
 * Its SUBSCRIBE_OK's track properties are then the track's; a source behind
 * an established one leaves them alone. Pure; false for a NULL core, a dead
 * or replaced handle, or a source that is not live. */
MOQR_CORE_API bool moqr_core_internal_source_leads(const moqr_core_t *core,
    moqr_track_t track, uint64_t source_gen);

/* True while an ACCEPT_SUB queued for `sub` may still be sent: the
 * subscription is accepted, and its track is ACTIVE with an Established
 * source whose terminal has not begun (moqr_core_internal_source_ending) and
 * whose session is not closing (moqr_core_binding_close has begun) -- or the
 * subscription drains a source that finished (moqr_core_source_finish), which
 * still owes it the objects it admitted and then its terminal, and has not
 * failed (moqr_core_internal_source_abort, moqr_core_internal_sub_fail). No
 * SUBSCRIBE_OK goes out before an Established upstream subscription, so a
 * binding refuses an ACCEPT_SUB this denies instead of sending it -- whether
 * it is fresh, executed during a retry's drain, or retried from the
 * binding's ordered output -- and a shard owner refuses a staged one before
 * pushing it. An acceptance already sent is not affected. Pure; false for a
 * NULL core or a stale handle. */
MOQR_CORE_API bool moqr_core_internal_ack_current(const moqr_core_t *core,
                                                  moqr_sub_t sub);

/* A terminal that ends the subscribers of the Established source
 * `source_gen` names at once has begun, before the core takes it (a call
 * that may return MOQR_ERR_WOULD_BLOCK and be retried after a drain of the
 * intent ring): from now on the source authorizes no ACCEPT_SUB. A finish
 * (moqr_core_source_finish) is not such a terminal and does not latch. With `whole_track`, every live source of the
 * track (a malformed track ends them all). A no-op when the named source is
 * not Established -- the core refuses its terminal -- and for a stale handle
 * or generation; idempotent. It changes nothing else: delivery, terminals and
 * their cleanup stay the caller's. */
MOQR_CORE_API void moqr_core_internal_source_ending(moqr_core_t *core,
                                                    moqr_track_t track,
                                                    uint64_t source_gen,
                                                    bool whole_track);

/* The track is malformed, found through the established source `track_gen`
 * names: every downstream subscriber is terminated with `status` at once
 * and every source ends -- the named one by its owner, which cancels it,
 * every other live one by an UPSTREAM_UNSUBSCRIBE. Reserve-before-mutate:
 * MOQR_ERR_WOULD_BLOCK with no state change when the intent ring cannot take
 * one intent per subscriber and per other live source -- except when even an
 * empty ring could not: then the subscribers are terminated first and
 * MOQR_ERR_WOULD_BLOCK asks for the retry that ends the sources. MOQR_OK,
 * MOQR_ERR_INVAL, MOQR_ERR_STALE_HANDLE (no such live source) or
 * MOQR_ERR_WRONG_STATE (the source has had no answer yet). */
MOQR_CORE_API moqr_result_t moqr_core_internal_source_malformed(
    moqr_core_t *core, moqr_track_t track, uint64_t track_gen,
    moqr_pd_desc_t status, uint64_t now_us);

/* The immediate end of a malformed track for when
 * moqr_core_internal_source_malformed cannot queue its terminals
 * (MOQR_ERR_WOULD_BLOCK that a drain did not clear): every subscription of
 * the track is retired with `status` by its binding's next delivery scan,
 * before anything else is delivered for it, and the named source is
 * released now, together with every other live source of the track. It
 * queues no intent and is never refused for room, so the caller cancels
 * those other sources' upstreams itself. MOQR_OK, MOQR_ERR_INVAL,
 * MOQR_ERR_STALE_HANDLE (no such live source) or MOQR_ERR_WRONG_STATE (the
 * source has had no answer yet). */
MOQR_CORE_API moqr_result_t moqr_core_internal_source_abort(
    moqr_core_t *core, moqr_track_t track, uint64_t track_gen,
    moqr_pd_desc_t status);

/* End one ACTIVE subscription alone with `status` (moqr_core_internal_
 * source_abort's per-subscription form): its binding's next delivery scan
 * retires it with a SUB_DONE before delivering anything else for it, and
 * keeps it marked while the intent ring is full. MOQR_OK,
 * MOQR_ERR_INVAL, MOQR_ERR_STALE_HANDLE or MOQR_ERR_WRONG_STATE (not
 * ACTIVE). */
MOQR_CORE_API moqr_result_t moqr_core_internal_sub_fail(moqr_core_t *core,
                                                       moqr_sub_t sub,
                                                       moqr_pd_desc_t status);

/* Hold one free subscription slot for a later moqr_core_subscribe made with
 * req->reserved, so that no other request takes it meanwhile: the binding
 * reserves before it offers a discovered track on the wire, and subscribes
 * after. MOQR_ERR_CAPACITY when none is free. Each successful reservation is
 * consumed by such a subscribe or returned with
 * moqr_core_internal_sub_release_reserve. */
MOQR_CORE_API moqr_result_t moqr_core_internal_sub_reserve(moqr_core_t *core);
MOQR_CORE_API void moqr_core_internal_sub_release_reserve(moqr_core_t *core);

/* An object for `track`'s (group_id, subgroup_id) was not retained (its
 * ingest was refused): see moqr_log_note_gap. Downstream, the subgroup's
 * next record continues on a new stream, and the subgroup ends in a reset
 * rather than a FIN (draft-22 §7.4: a relay "MUST NOT reorder or drop
 * objects received on a multi-object stream"; §11.3.2). MOQR_OK / MOQR_DONE
 * as the log answers; MOQR_ERR_STALE_HANDLE on a dead track. */
MOQR_CORE_API moqr_result_t moqr_core_internal_note_gap(moqr_core_t *core, moqr_track_t track,
                                               uint64_t group_id,
                                               uint64_t subgroup_id);

/* How an object refused by ingest relates to the record already retained at
 * its Location (see moqr_log_duplicate). */
#define MOQR_LOG_DUP_NONE      0u  /* nothing retained at that Location to
                                    * compare with                           */
#define MOQR_LOG_DUP_IDENTICAL 1u  /* same Delivery Mode, Subgroup ID,
                                    * Priority, status and payload bytes     */
#define MOQR_LOG_DUP_DIFFERS   2u  /* any of those differs: "An endpoint that
                                    * receives a duplicate Object with a
                                    * different Delivery Mode, Subgroup ID,
                                    * Priority or Payload MUST treat the track
                                    * as Malformed"                          */
#define MOQR_LOG_DUP_UPDATE    3u  /* a permitted update of the retained
                                    * object, existing to not existing, or an
                                    * Object after its non-existence was
                                    * recorded, which is not cached         */
#define MOQR_LOG_DUP_PENDING   4u  /* a streamed copy whose metadata and
                                    * declared length match: its payload is
                                    * compared chunk by chunk                */
#define MOQR_LOG_DUP_UNVERIFIED 5u /* a whole copy equal in metadata, length
                                    * and every byte retained so far, against
                                    * a record still arriving: the rest is
                                    * not retained to compare, and the copy
                                    * is ignored (§7.1 lets a relay ignore a
                                    * later copy)                            */
MOQR_CORE_API uint32_t moqr_core_internal_duplicate(moqr_core_t *core, moqr_track_t track,
                                           const moqr_log_append_desc_t *desc);

/* The ingest source (`conn`, `src`, as the caller names it) that wrote the
 * subgroup's newest record at (group, subgroup, object) -- a streamed record
 * it opened or a whole Object it delivered -- and whether a source is
 * another one than an OPEN record's: its chunks are a copy's, never the
 * record's (see moqr_log_set_opener, moqr_log_open_by_other). And whether a
 * source wrote any record of a subgroup, or none is named: a subgroup's
 * reset from a source that sent only copies of it ends none of it (see
 * moqr_log_subgroup_written_by). */
MOQR_CORE_API moqr_result_t moqr_core_internal_set_opener(
    moqr_core_t *core, moqr_track_t track, uint64_t group_id, uint64_t subgroup_id,
    uint64_t object_id, uint32_t conn, uint64_t src);
MOQR_CORE_API bool moqr_core_internal_open_by_other(
    moqr_core_t *core, moqr_track_t track, uint64_t group_id, uint64_t subgroup_id,
    uint64_t object_id, uint32_t conn, uint64_t src);
MOQR_CORE_API bool moqr_core_internal_subgroup_written_by(
    moqr_core_t *core, moqr_track_t track, uint64_t group_id, uint64_t subgroup_id,
    uint32_t conn, uint64_t src);

/* A streamed copy's bytes against the retained payload (see
 * moqr_log_duplicate_range). */
#define MOQR_LOG_RANGE_EQUAL   0u
#define MOQR_LOG_RANGE_DIFFERS 1u  /* other bytes, or past the payload's end  */
#define MOQR_LOG_RANGE_UNKNOWN 2u  /* not retained (yet) to compare with      */
MOQR_CORE_API uint32_t moqr_core_internal_duplicate_range(
    moqr_core_t *core, moqr_track_t track, uint64_t group_id,
    uint64_t subgroup_id, uint64_t object_id, uint64_t offset,
    const uint8_t *data, size_t len);

/* The MAX_CACHE_DURATION Track Property (draft-22 §10.3, draft-18 §12.3,
 * draft-16 §11.1.1) of `track`'s source, in milliseconds, or none. "If
 * present, the relay MUST NOT start forwarding any individual Object received
 * through this subscription or fetch after the specified number of
 * milliseconds has elapsed since the beginning of the Object was received."
 * Delivery does not start an Object whose time has passed: a subscription
 * skips it (the subgroup's next record then starts a new downstream stream,
 * and a stream that lost its tail this way ends in a reset) and a FETCH
 * served from the log omits it. MOQR_ERR_STALE_HANDLE on a dead track. */
MOQR_CORE_API moqr_result_t moqr_core_internal_set_max_cache_duration(moqr_core_t *core,
                                                             moqr_track_t track,
                                                             bool has_duration,
                                                             uint64_t duration_ms);

#endif
