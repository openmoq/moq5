#ifndef MOQR_BIND_FETCH_INTERNAL_H
#define MOQR_BIND_FETCH_INTERNAL_H

#include "bind_internal.h"

#if defined(__GNUC__) || defined(__clang__)
#pragma GCC visibility push(hidden)
#endif

void
bind_fetch_mark_used(b_conn_t *cn, b_fetch_t *bf);

int
retrieve_loc_cmp(moqr_retrieve_location_t a, moqr_retrieve_location_t z);

moqr_retrieve_location_t
retrieve_loc(uint64_t group, uint64_t object);

moqr_retrieve_location_t
retrieve_inclusive_end(uint64_t group, uint64_t raw_object);

bool
retrieve_fwd_current(moqr_bind_t *b, const b_fwd_t *t);

/* Whether the relay itself holds a retrieval collector's upstream FETCH
 * (items its subscriber has not taken, or a closed receive window), so its
 * wait budget is paused; retrieve_fwd_expire keeps that account and ends it
 * TIMED_OUT once the budget is spent. */
bool
retrieve_fwd_held(const b_fwd_t *t);

void
retrieve_fwd_expire(b_fwd_t *t, uint64_t now_us);

moqr_result_t
retrieve_copy_object(moqr_bind_t *b, b_fwd_t *t, b_fwd_item_t *it,
                     const moq_fetch_object_event_t *o);

/* Receive flow control of a private retrieval collector: set its upstream
 * FETCH's receive limits to what it has taken in plus the room it has (its
 * window); account an item that arrived within it; and reuse the slots of
 * items already consumed. Only between pumps' event drains (what it has taken
 * in then counts every item the session surfaced) and only for
 * FW_CONSUMER_FILL. */
void
retrieve_fwd_window(moqr_bind_t *b, b_fwd_t *t, b_conn_t *ucn, uint64_t now_us);

void
retrieve_fwd_received(b_fwd_t *t, const moq_rcbuf_t *payload,
                      const moq_rcbuf_t *properties);

void
retrieve_fwd_compact(b_fwd_t *t);

void
bind_standalone_abort(moqr_bind_t *b, const b_conn_t *cn, b_fetch_t *bf,
                      moqr_reset_cause_t cause);

/* Cancel the upstream FETCH a standalone FETCH sent for its End, if it has
 * not been handed to the request's cursor yet. */
void
bind_standalone_probe_release(moqr_bind_t *b, b_fetch_t *bf);

void
bind_standalone_request(moqr_bind_t *b, b_conn_t *cn,
                        const moq_fetch_request_event_t *fq,
                        const moqr_fetch_req_t *freq,
                        const moq_fetch_request_options_t *fo,
                        const moqr_track_t *join_track, uint64_t now_us);

bool
bind_standalone_cancelled(moqr_bind_t *b, b_conn_t *cn, moq_fetch_t fetch);

const moq_fetch_request_options_t *
bind_fetch_options(const moq_event_t *ev);

void
bind_fetch_range(const moq_fetch_request_options_t *fo, moqr_fetch_req_t *freq);

void
bind_fetch_pump(moqr_bind_t *b, b_conn_t *cn, uint64_t now_us);
#if defined(__GNUC__) || defined(__clang__)
#pragma GCC visibility pop
#endif

#endif /* MOQR_BIND_FETCH_INTERNAL_H */
