/*
 * moq_pq_send_queue.h -- adapter-owned outbound queue for picoquic pull sending.
 *
 * The picoquic endpoints send MoQ stream data with picoquic's "just in time"
 * (pull) API: the endpoint keeps the bytes in this queue, marks the stream
 * active, and copies them into picoquic's packet buffer from the
 * picoquic_callback_prepare_to_send callback, only when the transport is ready
 * to put them on the wire.
 *
 * The queue owns what it holds:
 *   - copied chunks   (borrowed bridge bytes: control/header/small literals),
 *   - rcbuf chunks    (payload writes; the rcbuf is retained until drained),
 *   - a FIN flag on the final chunk (a zero-length chunk carries a bare FIN).
 * All are released exactly once on drain, drop, or destroy.
 *
 * An aggregate cap bounds retained payload bytes plus one unit per standalone
 * zero-byte FIN marker. Adding FIN to an existing chunk needs no unit. As a
 * low-water mark, a
 * push is refused once the backlog has reached the cap, so the bridge
 * retries; below it a push is accepted whole, so the backlog overshoots the
 * cap by at most one write and a large object is never passed over by
 * smaller ones. Priority ranking never adds an admission limit: excess
 * distinct keys share the least urgent native level rather than preventing
 * a ready stream from starting behind peers that still hold bytes.
 *
 * One stream holds at most a quarter of the cap, and never less than
 * MOQ_PQ_SEND_QUEUE_STREAM_MIN: a push adding bytes to a stream that already
 * holds that many is refused while the budget may still have room, so a
 * stream the transport cannot send (its peer gives it no flow-control credit)
 * never holds the budget every other stream needs. As for the aggregate, a
 * stream's first write goes in whole whatever its size. A cap of four times
 * the minimum or less leaves each stream the whole budget.
 *
 * Streams marked paced (FETCH responses and fills, whose receivers set their
 * pace) hold at most half the cap together, and one of them a quarter of
 * that half, neither less than MOQ_PQ_SEND_QUEUE_STREAM_MIN: a push adding
 * bytes to a paced stream is refused once it holds its share or they hold
 * their half. However many of them their peers stop reading, the other half
 * stays for live data and control, and three of them leave room for the
 * others. These limits too are low-water marks.
 *
 * Transport-agnostic (no picoquic dependency): the endpoint owns the picoquic
 * glue (mark_active_stream / provide_stream_data_buffer). Single-threaded:
 * confined to the network thread like the rest of the adapter.
 */
#ifndef MOQ_PQ_SEND_QUEUE_H
#define MOQ_PQ_SEND_QUEUE_H

#include <moq/rcbuf.h>
#include <moq/types.h>
#include <stdbool.h>
#include <stddef.h>
#include <stdint.h>

#ifdef __cplusplus
extern "C" {
#endif

/* Small so that little data is committed to the transport out of priority
 * order or out of reach of a delivery timeout (the bridge holds the rest);
 * large enough to keep a fast link busy between services. */
#define MOQ_PQ_SEND_QUEUE_CAP_DEFAULT ((uint64_t)(128u * 1024u))
/* The least one stream's share of the cap can be: a few writes of a typical
 * media object. */
#define MOQ_PQ_SEND_QUEUE_STREAM_MIN ((uint64_t)(16u * 1024u))

typedef struct moq_pq_send_queue moq_pq_send_queue_t;

/* Record that `sid` was just opened. Its first accepted push makes it eligible
 * for priority ranking. Returns 0, or -1 on allocation failure. */
#if defined(__GNUC__) || defined(__clang__)
__attribute__((visibility("hidden")))
#endif
int moq_pq_send_queue_opened(moq_pq_send_queue_t *q, uint64_t sid);

/* Record the bridge priority key of `sid` (lower first, zero is control
 * traffic); takes effect at the next moq_pq_send_queue_apply_priorities.
 * Returns 0, or -1 on allocation failure. */
#if defined(__GNUC__) || defined(__clang__)
__attribute__((visibility("hidden")))
#endif
int moq_pq_send_queue_set_key(moq_pq_send_queue_t *q, uint64_t sid,
                              uint32_t key);

/* Mark `sid` paced: its bytes count towards the limit paced streams share.
 * The mark lasts while the queue holds a record of the stream, as the key
 * does. Returns 0, or -1 on allocation failure. */
#if defined(__GNUC__) || defined(__clang__)
__attribute__((visibility("hidden")))
#endif
int moq_pq_send_queue_set_paced(moq_pq_send_queue_t *q, uint64_t sid);

/* Rank the recorded keys once and apply each changed transport priority.
 * Equal keys round-robin. Data ranks start at level 2; keys with 126 or more
 * distinct better keys share the last level (254), without reversing order.
 * Control traffic uses level 0. The callback must return zero on success.
 * Returns 0, or -1 on callback or allocation failure. */
#if defined(__GNUC__) || defined(__clang__)
__attribute__((visibility("hidden")))
#endif
int moq_pq_send_queue_apply_priorities(moq_pq_send_queue_t *q,
    int (*apply)(void *, uint64_t, uint8_t), void *ctx);

/* moq_pq_send_queue_set_key, then moq_pq_send_queue_apply_priorities. */
#if defined(__GNUC__) || defined(__clang__)
__attribute__((visibility("hidden")))
#endif
int moq_pq_send_queue_priority(moq_pq_send_queue_t *q, uint64_t sid,
    uint32_t key, int (*apply)(void *, uint64_t, uint8_t), void *ctx);

/* Create with an aggregate backlog cap (0 -> MOQ_PQ_SEND_QUEUE_CAP_DEFAULT, also
 * overridable by the internal env var MOQ_PQ_STREAM_QUEUE_BYTES). Returns NULL
 * on allocation failure. */
moq_pq_send_queue_t *moq_pq_send_queue_create(const moq_alloc_t *alloc,
                                              uint64_t cap);

/* Release every queued chunk (decref rcbufs, free copied buffers) and the
 * queue itself. */
void moq_pq_send_queue_destroy(moq_pq_send_queue_t *q);

/* Append a copy of `data[0..len)` to stream `sid`. `fin` marks it as the
 * stream's final chunk. Returns 1 if accepted, 0 if the aggregate cap, the
 * stream's share or the paced streams' limit is reached (the caller returns
 * WOULD_BLOCK; moq_pq_send_queue_budget_full tells the cap from the others),
 * -1 on allocation failure. */
int moq_pq_send_queue_push_copy(moq_pq_send_queue_t *q, uint64_t sid,
                                const uint8_t *data, size_t len, bool fin);

/* Append a retained reference to `buf` (increfs on accept) to stream `sid`.
 * Returns 1 accepted, 0 cap-full, -1 on allocation failure. On non-accept the
 * caller keeps ownership of its own reference (this did not incref). */
int moq_pq_send_queue_push_rcbuf(moq_pq_send_queue_t *q, uint64_t sid,
                                 moq_rcbuf_t *buf, bool fin);

/* True if `sid` has undrained bytes or a pending FIN. */
bool moq_pq_send_queue_has_data(moq_pq_send_queue_t *q, uint64_t sid);

/* Plan the next provide for `sid` given picoquic's max buffer `max`. Sets
 * *nbytes (<= max) to copy now, *is_fin true iff this send delivers the stream
 * FIN, *still_active true iff bytes or a FIN remain after this send. Returns
 * true if the stream has anything to provide, false if nothing is queued (the
 * caller should renege with provide(0,0,0)). Does not mutate. */
bool moq_pq_send_queue_plan(moq_pq_send_queue_t *q, uint64_t sid, size_t max,
                            size_t *nbytes, bool *is_fin, bool *still_active);

/* Copy exactly `nbytes` (as returned by the matching plan) into `dst`,
 * advancing and popping chunks and releasing each as it is fully consumed. */
void moq_pq_send_queue_commit(moq_pq_send_queue_t *q, uint64_t sid,
                              uint8_t *dst, size_t nbytes);

/* Drop all queued bytes/FIN for `sid` (reset/stop/close), releasing chunks. */
void moq_pq_send_queue_drop(moq_pq_send_queue_t *q, uint64_t sid);

/* A reset that must still deliver the first `reliable` bytes of `sid`
 * (counted from the stream's first pushed byte): keep only the part of that
 * prefix not yet provided, drop and release everything after it and the
 * FIN. "Provided" counts every byte handed to the provider so far, whether or
 * not a FIN has been pushed behind them; it does not mean acknowledged.
 * Returns the bytes still queued for `sid`; 0 means the prefix has been
 * provided in full and the stream's queue is dropped, like _drop. */
uint64_t moq_pq_send_queue_truncate(moq_pq_send_queue_t *q, uint64_t sid,
                                    uint64_t reliable);

/* True when the aggregate cap is reached, so push_copy and push_rcbuf refuse
 * every push adding bytes (a bare FIN may still collapse onto a queued
 * chunk). Changes nothing. */
#if defined(__GNUC__) || defined(__clang__)
__attribute__((visibility("hidden")))
#endif
bool moq_pq_send_queue_budget_full(const moq_pq_send_queue_t *q);

/* Aggregate bytes currently buffered across all streams (test/telemetry). */
uint64_t moq_pq_send_queue_queued_bytes(const moq_pq_send_queue_t *q);

/* Telemetry: peak payload bytes, and pushes refused for hitting the combined
 * byte/standalone-FIN cap or a stream's share. queued_bytes/high_water
 * exclude marker charges. */
uint64_t moq_pq_send_queue_high_water(const moq_pq_send_queue_t *q);
uint64_t moq_pq_send_queue_would_block_count(const moq_pq_send_queue_t *q);

#ifdef __cplusplus
}
#endif

#endif /* MOQ_PQ_SEND_QUEUE_H */
