#ifndef MOQR_RELAY_TRACKS_INTERNAL_H
#define MOQR_RELAY_TRACKS_INTERNAL_H

#include "relay_internal.h"

#if defined(__GNUC__) || defined(__clang__)
#pragma GCC visibility push(hidden)
#endif

bool
ns_view_ok(moqr_ns_t ns, size_t min_count);

bool
ftn_view_ok(moqr_ns_t ns, moq_bytes_t name);

r_track_t *
track_resolve(moqr_core_t *c, moqr_track_t h, uint32_t *out_slot);

uint64_t
key_view_hash(moqr_ns_t ns, moq_bytes_t name);

bool
key_view_eq(const r_key_t *k, moqr_ns_t ns, moq_bytes_t name);

uint32_t
trie_find_child(const moqr_core_t *c, uint32_t node, moq_bytes_t part);

moqr_result_t
trie_child_get_or_create(moqr_core_t *c, uint32_t node, moq_bytes_t part,
                         uint32_t *out);

void
track_src_pool_init(moqr_core_t *c);

uint32_t
track_src_spare(const moqr_core_t *c);

uint32_t
track_src_add(moqr_core_t *c, r_track_t *t, r_track_source_t kind,
              r_src_state_t state, uint32_t binding, uint32_t binding_gen,
              uint32_t ann_node);

void
track_src_free_all(moqr_core_t *c, r_track_t *t);

r_src_t *
track_src_open(moqr_core_t *c, r_track_t *t, r_track_source_t kind,
               uint32_t binding, uint32_t binding_gen, uint32_t ann_node);

r_src_t *
track_src_lead(const moqr_core_t *c, const r_track_t *t);

r_src_t *
track_src_find(const moqr_core_t *c, const r_track_t *t, uint64_t source_gen);

bool
track_src_other(const moqr_core_t *c, const r_track_t *t, const r_src_t *skip,
                bool established);

bool
track_src_drop(moqr_core_t *c, r_track_t *t, r_src_t *r);

uint32_t
track_src_live_count(const moqr_core_t *c, const r_track_t *t);

void
track_src_unsubscribe(moqr_core_t *c, uint32_t slot, const r_src_t *r);

r_src_t *
track_src_provenance(const moqr_core_t *c, const r_track_t *t);

uint64_t
track_src_gen(const moqr_core_t *c, const r_track_t *t);

bool
track_gen_current(const moqr_core_t *c, const r_track_t *t, uint64_t gen);

uint32_t
track_fanout_nodes(const moqr_core_t *c, moqr_ns_t ns, uint32_t excl_bslot,
                   uint32_t excl_bgen, uint32_t *nodes);

const r_src_t *
track_open_pull_set(moqr_core_t *c, uint32_t tslot, const uint32_t *nodes,
                    uint32_t n, uint32_t trace_kind, uint32_t trace_who);

r_track_source_t
track_src_kind(const moqr_core_t *c, const r_track_t *t);

void
track_src_release(moqr_core_t *c, r_track_t *t);

uint32_t
trie_reclaimable_count(const moqr_core_t *c);

uint32_t
trie_walk(const moqr_core_t *c, moqr_ns_t ns);

uint32_t
trie_longest_announce(const moqr_core_t *c, moqr_ns_t ns);

uint32_t
node_depth(const moqr_core_t *c, uint32_t node);

bool
prefix_matches_node(const moqr_core_t *c, const r_ns_sub_t *nsub,
                    uint32_t node);

uint32_t
track_lookup(const moqr_core_t *c, moqr_ns_t ns, moq_bytes_t name,
             uint64_t *hash_out);

void
track_free_slot(moqr_core_t *c, uint32_t slot);

void
track_touch(moqr_core_t *c, uint32_t slot);

bool
track_reclaimable(const moqr_core_t *c, uint32_t slot);

void
track_reclaim(moqr_core_t *c, uint32_t slot, uint32_t reason);

moqr_result_t
track_make_log(moqr_core_t *c, uint32_t slot, moqr_log_t **out);

void
fetch_retire(moqr_core_t *c, r_fetch_t *f);

void
track_fetch_invalidate(moqr_core_t *c, uint32_t track_slot,
                       uint32_t track_gen);

void
track_replace_retained_generation(moqr_core_t *c, uint32_t slot,
                                  moqr_log_t *new_log);

uint32_t
track_free_slot_find(const moqr_core_t *c);

moqr_result_t
r_room_check(const moqr_core_t *c, bool need_slot, uint32_t need_nodes,
             uint64_t need_bytes, uint32_t keep, moqr_refuse_reason_t *reason);

moqr_result_t
r_make_room(moqr_core_t *c, bool need_slot, uint32_t need_nodes,
            uint64_t need_bytes, uint32_t *keep_node);

moqr_result_t
track_create(moqr_core_t *c, moqr_ns_t ns, moq_bytes_t name, uint64_t hash,
             uint32_t *out_slot);

void
track_install(moqr_core_t *c, uint32_t slot, r_key_t key, uint64_t hash,
              moqr_log_t *log);

moqr_track_t
track_handle(const moqr_core_t *c, uint32_t slot);

moqr_sub_t
sub_handle(const moqr_core_t *c, uint32_t slot);
#if defined(__GNUC__) || defined(__clang__)
#pragma GCC visibility pop
#endif

#endif /* MOQR_RELAY_TRACKS_INTERNAL_H */
