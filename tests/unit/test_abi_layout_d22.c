/*
 * Layout pins for the public structs the draft-22 surface extended.
 *
 * Each extended struct is pinned at the boundary of the layout it extends:
 * the last field that layout had, by name, and its sizeof -- the size a
 * caller built against it passes as struct_size. Every appended field is
 * pinned to start at or past that sizeof. A field that started inside it
 * would sit in that caller's tail padding, which the caller is free to leave
 * unset, and struct_size would claim to cover it. PUBLISH_REQUEST keeps its
 * original layout and reserved bytes; new initial parameters use a separate
 * observing query.
 *
 * The pins hold on every data model: compiled here for the host, and
 * freestanding by scripts/check_ilp32_headers.sh for two ILP32 targets, one
 * that aligns uint64_t to 4 inside a struct and one that aligns it to 8.
 * Headers of the other tiers are pinned when their include directories are
 * reachable; the adapters whose headers need a transport SDK pin their
 * configs in their own tests.
 */
#include <moq/moq.h>
#include <moq/subscriber.h>
#include <moq/publisher.h>
#include <moq/transport_bridge.h>
#include <moq/control_d18.h>
#include "publisher_old_layout.h"
#include "cfg_init_frozen_layout.h"

#if defined(__has_include)
#  if __has_include(<moq/loc.h>)
#    include <moq/loc.h>
#    define ABI_HAVE_LOC 1
#  endif
#  if __has_include(<moq/endpoint.h>)
#    include <moq/endpoint.h>
#    define ABI_HAVE_ENDPOINT 1
#  endif
#  if __has_include(<moq/media_receiver.h>) && __has_include(<moq/media_object.h>) && \
      __has_include(<moq/msf.h>) && __has_include(<moq/cmaf.h>) && __has_include(<moq/loc.h>)
#    include <moq/media_receiver.h>
#    define ABI_HAVE_MEDIA_RECEIVER 1
#  endif
#  if __has_include(<moq/media_sender.h>) && __has_include(<moq/endpoint.h>) && \
      __has_include(<moq/media_object.h>) && __has_include(<moq/msf.h>)
#    include <moq/media_sender.h>
#    define ABI_HAVE_MEDIA_SENDER 1
#  endif
#  if __has_include(<moq/sim.h>)
#    include <moq/sim.h>
#    define ABI_HAVE_SIM 1
#  endif
#  if __has_include(<moq/relay/moqr_bind.h>)
#    include <moq/relay/moqr_bind.h>
#    include <moq/relay/moqr_shards.h>
#    define ABI_HAVE_RELAY 1
#  endif
#  if __has_include(<moq/mvfst.h>)
#    include <moq/mvfst.h>
#    define ABI_HAVE_MVFST 1
#  endif
#  if __has_include(<moq/proxygen_wt_managed.h>)
#    include <moq/proxygen_wt_managed.h>
#    define ABI_HAVE_PROXYGEN 1
#  endif
#endif

/* -- Data model ------------------------------------------------------- */

/* The alignment uint64_t receives inside a struct: 8 on LP64 and on ARM
 * ILP32, 4 on i386 ILP32. With the pointer width it selects the expected
 * value of each pin. */
typedef struct abi_u64_probe { char c; uint64_t v; } abi_u64_probe_t;
#define ABI_U64_ALIGN offsetof(abi_u64_probe_t, v)
#define ABI_PICK(lp64, ilp32_a4, ilp32_a8) \
    (sizeof(void *) == 8 ? (size_t)(lp64) \
     : ABI_U64_ALIGN == 4 ? (size_t)(ilp32_a4) : (size_t)(ilp32_a8))

_Static_assert(sizeof(void *) == 8 || sizeof(void *) == 4, "pointer width");
_Static_assert(sizeof(void *) == 4 || ABI_U64_ALIGN == 8,
               "64-bit pointers come with 8-aligned uint64_t");

/* Do not round the old extent up to the NEW uint64 alignment. */
typedef struct abi_namespace_legacy {
    uint32_t struct_size;
    moq_namespace_t track_namespace;
    const moq_auth_token_t *auth_tokens;
    size_t auth_token_count;
} abi_namespace_legacy_t;
_Static_assert(sizeof(abi_namespace_legacy_t) == ABI_PICK(40, 20, 20), "historical namespace extent");
_Static_assert(_Alignof(abi_namespace_legacy_t) == sizeof(void *), "historical namespace alignment");
_Static_assert(MOQ_PUBLISH_NAMESPACE_CFG_LEGACY_SIZE == sizeof(abi_namespace_legacy_t), "legacy initializer floor");
_Static_assert(offsetof(moq_publish_namespace_cfg_t, cluster) == ABI_PICK(40, 20, 24), "new tail may add alignment padding");

typedef struct abi_namespace_update_legacy {
    uint32_t struct_size, flags;
    moq_namespace_t track_namespace_prefix;
    bool forward;
    uint8_t reserved[7];
    const moq_auth_token_t *auth_tokens;
    size_t auth_token_count;
} abi_namespace_update_legacy_t;
_Static_assert(sizeof(abi_namespace_update_legacy_t) == ABI_PICK(48, 32, 32), "old update extent");
_Static_assert(_Alignof(abi_namespace_update_legacy_t) == sizeof(void *), "old update alignment");
_Static_assert(MOQ_NAMESPACE_UPDATE_CFG_V0_SIZE == sizeof(abi_namespace_update_legacy_t), "update floor");

/* -- Pin vocabulary ----------------------------------------------------- */

#define ABI_FIELD_END(T, f) (offsetof(T, f) + sizeof(((T *)0)->f))
/* The sizeof of the layout that ends at `last`: its end rounded up to the
 * struct's alignment, which the PIN_THROUGH alignment pin holds fixed. */
#define ABI_SIZEOF_THROUGH(T, last) \
    ((ABI_FIELD_END(T, last) + _Alignof(T) - 1) / _Alignof(T) * _Alignof(T))

/* The extended layout: it ends at `last`, has this sizeof and alignment. */
#define PIN_THROUGH(T, last, sz64, sz32a4, sz32a8, al64, al32a4, al32a8)      \
    _Static_assert(ABI_SIZEOF_THROUGH(T, last) == ABI_PICK(sz64, sz32a4, sz32a8), \
                   #T ": sizeof through " #last);                            \
    _Static_assert(_Alignof(T) == ABI_PICK(al64, al32a4, al32a8),            \
                   #T ": alignment")

/* An appended field starts at or past the sizeof through `last`. */
#define PIN_AFTER(T, last, f)                                                \
    _Static_assert(offsetof(T, f) >= ABI_SIZEOF_THROUGH(T, last),            \
                   #T "." #f ": starts past the sizeof through " #last)

/* An appended field's exact offset. */
#define PIN_AT(T, f, o64, o32a4, o32a8)                                      \
    _Static_assert(offsetof(T, f) == ABI_PICK(o64, o32a4, o32a8),            \
                   #T "." #f ": offset")

/* The current sizeof. */
#define PIN_SIZE(T, s64, s32a4, s32a8)                                       \
    _Static_assert(sizeof(T) == ABI_PICK(s64, s32a4, s32a8), #T ": sizeof")

/* An event detail fits the event's fixed detail reserve. */
#define PIN_DETAIL(T)                                                        \
    _Static_assert(sizeof(T) <= MOQ_EVENT_DETAIL_MAX, #T ": fits the event")

/* -- Session configuration --------------------------------------------- */

PIN_AT(moq_track_delivery_timeouts_cfg_t, struct_size, 0, 0, 0);
PIN_AT(moq_track_delivery_timeouts_cfg_t, has_object_delivery_timeout, 4, 4, 4);
PIN_AT(moq_track_delivery_timeouts_cfg_t, object_delivery_timeout_ms, 8, 8, 8);
PIN_AT(moq_track_delivery_timeouts_cfg_t, has_subgroup_delivery_timeout, 16, 16, 16);
PIN_AT(moq_track_delivery_timeouts_cfg_t, subgroup_delivery_timeout_ms, 24, 20, 24);
PIN_SIZE(moq_track_delivery_timeouts_cfg_t, 32, 28, 32);
_Static_assert(MOQ_TRACK_DELIVERY_TIMEOUTS_CFG_V0_SIZE == ABI_PICK(32, 28, 32),
               "timeout builder frozen v0 extent");

/* The baseline perspective enum saves four bytes on i386 with short enums;
 * the 8-byte-aligned models absorb that change before initial capacity. */
#define ABI_SESSION_ENUM_SHIFT (sizeof(moq_perspective_t) < 4 ? 4 : 0)
PIN_THROUGH(moq_session_cfg_t, max_namespace_suffixes_per_subscription,
            160, 144 - ABI_SESSION_ENUM_SHIFT, 152, 8, 4, 8);
PIN_AFTER(moq_session_cfg_t, max_namespace_suffixes_per_subscription,
          setup_auth_tokens);
PIN_THROUGH(moq_session_cfg_t, setup_auth_token_count,
            176, 156 - ABI_SESSION_ENUM_SHIFT, 160, 8, 4, 8);
PIN_AFTER(moq_session_cfg_t, setup_auth_token_count, max_fills);
PIN_AFTER(moq_session_cfg_t, setup_auth_token_count, defer_subscription_updates);
PIN_AFTER(moq_session_cfg_t, setup_auth_token_count, defer_fetch_ranges);

PIN_THROUGH(moq_subscribe_cfg_t, new_group_request, 120, 80, 80, 8, 4, 8);
PIN_AFTER(moq_subscribe_cfg_t, new_group_request, location);
PIN_AFTER(moq_subscribe_cfg_t, new_group_request, fill);

PIN_THROUGH(moq_subscription_update_cfg_t, end_group, 88, 72, 80, 8, 4, 8);
PIN_AFTER(moq_subscription_update_cfg_t, end_group, location);
PIN_AFTER(moq_subscription_update_cfg_t, end_group, fill);
PIN_AFTER(moq_subscription_update_cfg_t, end_group, delivery_timeout_flags);
PIN_AFTER(moq_subscription_update_cfg_t, end_group, object_delivery_timeout_ms);
PIN_AFTER(moq_subscription_update_cfg_t, end_group, subgroup_delivery_timeout_ms);

PIN_THROUGH(moq_publication_update_cfg_t, new_group_request, 56, 44, 48, 8, 4, 8);
PIN_AFTER(moq_publication_update_cfg_t, new_group_request, location);
PIN_AFTER(moq_publication_update_cfg_t, new_group_request, fill);
PIN_AFTER(moq_publication_update_cfg_t, new_group_request, delivery_timeout_flags);
PIN_AFTER(moq_publication_update_cfg_t, new_group_request, subgroup_delivery_timeout_ms);

PIN_THROUGH(moq_fetch_cfg_t, joining_pub, 120, 92, 96, 8, 4, 8);
PIN_AFTER(moq_fetch_cfg_t, joining_pub, location);
PIN_AFTER(moq_fetch_cfg_t, joining_pub, has_fill_timeout);
PIN_AFTER(moq_fetch_cfg_t, joining_pub, fill_timeout_ms);

/* -- Facades ------------------------------------------------------------ */

PIN_THROUGH(moq_sub_cfg_t, on_update_ok, 112, 72, 80, 8, 4, 8);
PIN_AFTER(moq_sub_cfg_t, on_update_ok, max_fills);
PIN_AFTER(moq_sub_cfg_t, on_update_ok, max_fill_items);

PIN_THROUGH(moq_sub_track_cfg_t, auth_token_count, 64, 36, 36, 8, 4, 4);
PIN_AFTER(moq_sub_track_cfg_t, auth_token_count, location);
PIN_AFTER(moq_sub_track_cfg_t, auth_token_count, fill);
PIN_THROUGH(moq_sub_track_cfg_t, fill, 80, 44, 44, 8, 4, 4);
PIN_AFTER(moq_sub_track_cfg_t, fill, rendezvous_timeout_ms);
PIN_AFTER(moq_sub_track_cfg_t, subgroup_delivery_timeout_ms, forward);

/* The subscriber's delivery timeouts on an accepted PUBLISH start past the
 * layout that ends at the expiry pair. */
PIN_AFTER(moq_accept_publish_cfg_t, has_expires, delivery_timeout_flags);
PIN_AFTER(moq_accept_publish_cfg_t, has_expires, subgroup_delivery_timeout_ms);

/* SUBSCRIBE_TRACKS options and the rendezvous wait extend these layouts. */
PIN_THROUGH(moq_subscribe_cfg_t, subgroup_delivery_timeout_ms, 160, 112, 112, 8, 4, 8);
PIN_AFTER(moq_subscribe_cfg_t, subgroup_delivery_timeout_ms, has_rendezvous_timeout);
PIN_AFTER(moq_subscribe_cfg_t, subgroup_delivery_timeout_ms, rendezvous_timeout_ms);
PIN_THROUGH(moq_subscription_admission_options_t, subgroup_delivery_timeout_ms,
            72, 72, 72, 8, 4, 8);
PIN_AFTER(moq_subscription_admission_options_t, subgroup_delivery_timeout_ms,
          rendezvous_timeout_ms);
PIN_THROUGH(moq_subscribe_tracks_cfg_t, auth_token_count, 48, 24, 24, 8, 4, 4);
PIN_AFTER(moq_subscribe_tracks_cfg_t, auth_token_count, options_flags);
PIN_AFTER(moq_subscribe_tracks_cfg_t, auth_token_count, group_order);
PIN_AFTER(moq_subscribe_tracks_cfg_t, auth_token_count, include_properties);
PIN_THROUGH(moq_subscribe_tracks_request_event_t, token_count, 48, 32, 32, 8, 4, 8);
PIN_AFTER(moq_subscribe_tracks_request_event_t, token_count, options);

PIN_THROUGH(moq_sub_update_cfg_t, end_group, 56, 52, 56, 8, 4, 8);
PIN_AFTER(moq_sub_update_cfg_t, end_group, fill);

/* The baseline accept_mode enum shrinks under -fshort-enums, moving its first
 * callback pointer by one pointer slot on all three supported data models. */
#define ABI_PUB_ENUM_SHIFT (sizeof(moq_pub_accept_mode_t) < 4 ? sizeof(void *) : 0)
PIN_THROUGH(test_pub_cfg_callbacks_t, callbacks, 128 - ABI_PUB_ENUM_SHIFT,
            68 - ABI_PUB_ENUM_SHIFT, 68 - ABI_PUB_ENUM_SHIFT, 8, 4, 4);
_Static_assert(_Alignof(moq_pub_cfg_t) == ABI_PICK(8, 4, 8), "current publisher alignment");
_Static_assert(offsetof(moq_pub_cfg_t, max_fills) >= sizeof(test_pub_cfg_callbacks_t),
               "max_fills follows the complete callbacks-prefix allocation");
_Static_assert(offsetof(moq_pub_cfg_t, on_subscribe_v1) >= sizeof(test_pub_cfg_pre_v1_t),
               "V1 follows the complete pre-V1 allocation, including padding");
_Static_assert(offsetof(moq_pub_cfg_t, max_fill_snapshot_bytes) >= sizeof(test_pub_cfg_v1_t),
               "fill budget follows the complete V1 allocation");
#define PIN_PUB_OLD_FIELD(f) \
    _Static_assert(offsetof(moq_pub_cfg_t, f) == offsetof(test_pub_cfg_v1_t, f), \
                   "publisher old offset " #f); \
    _Static_assert(sizeof(((moq_pub_cfg_t *)0)->f) == sizeof(((test_pub_cfg_v1_t *)0)->f), \
                   "publisher old width " #f)
PIN_PUB_OLD_FIELD(struct_size);
PIN_PUB_OLD_FIELD(accept_mode);
PIN_PUB_OLD_FIELD(default_publisher_priority);
PIN_PUB_OLD_FIELD(on_subscribe);
PIN_PUB_OLD_FIELD(on_subscribe_ctx);
PIN_PUB_OLD_FIELD(callbacks);
PIN_PUB_OLD_FIELD(max_fills);
PIN_PUB_OLD_FIELD(on_subscribe_v1);
PIN_PUB_OLD_FIELD(on_subscribe_v1_ctx);
#undef PIN_PUB_OLD_FIELD
#define PIN_PUB_OLD_CALLBACK(f) \
    _Static_assert(offsetof(moq_pub_callbacks_t, f) == offsetof(test_pub_old_callbacks_t, f), \
                   "publisher old callback offset " #f); \
    _Static_assert(sizeof(((moq_pub_callbacks_t *)0)->f) == \
                   sizeof(((test_pub_old_callbacks_t *)0)->f), "publisher callback width " #f)
PIN_PUB_OLD_CALLBACK(struct_size);
PIN_PUB_OLD_CALLBACK(ctx);
PIN_PUB_OLD_CALLBACK(on_subscriber_joined);
PIN_PUB_OLD_CALLBACK(on_subscriber_left);
PIN_PUB_OLD_CALLBACK(on_draining);
PIN_PUB_OLD_CALLBACK(on_closed);
PIN_PUB_OLD_CALLBACK(on_subscriber_updated);
PIN_PUB_OLD_CALLBACK(on_publish_ok);
PIN_PUB_OLD_CALLBACK(on_publish_error);
PIN_PUB_OLD_CALLBACK(on_publish_forward_changed);
PIN_PUB_OLD_CALLBACK(on_publish_finished);
PIN_PUB_OLD_CALLBACK(on_namespace_terminal);
#undef PIN_PUB_OLD_CALLBACK

/* A snapshot the library writes min(out_size, current) bytes of. */
PIN_THROUGH(moq_sub_stats_t, closed, 192, 184, 192, 8, 4, 8);
PIN_AFTER(moq_sub_stats_t, closed, fill_objects);
PIN_AFTER(moq_sub_stats_t, closed, fill_items_queued);

/* -- Events -------------------------------------------------------------- */

/* The event itself never grows: a fixed prefix and a fixed detail reserve,
 * so a caller's element size is the same on every revision. */
_Static_assert(offsetof(moq_event_t, u) == 16, "event prefix");
_Static_assert(sizeof(((moq_event_t *)0)->u) == MOQ_EVENT_DETAIL_MAX,
               "event detail reserve");
_Static_assert(MOQ_EVENT_DETAIL_MAX == 128, "event detail reserve size");
_Static_assert(sizeof(moq_event_t) == 144, "event size");

PIN_THROUGH(moq_namespace_done_event_t, ann, 8, 8, 8, 8, 4, 8);

PIN_THROUGH(moq_namespace_cancelled_event_t, reason, 32, 24, 24, 8, 4, 8);

PIN_THROUGH(moq_unsubscribed_event_t, sub, 8, 8, 8, 8, 4, 8);
PIN_AFTER(moq_unsubscribed_event_t, sub, cause);
PIN_AFTER(moq_unsubscribed_event_t, sub, stream_error_code);

PIN_THROUGH(moq_subscribe_updated_event_t, end_group, 96, 80, 88, 8, 4, 8);
PIN_AFTER(moq_subscribe_updated_event_t, end_group, options);
PIN_THROUGH(moq_subscribe_updated_event_t, options, 104, 84, 96, 8, 4, 8);
PIN_AFTER(moq_subscribe_updated_event_t, options, answer_owed);
PIN_AFTER(moq_subscribe_updated_event_t, end_group, fill_requested);
PIN_AFTER(moq_subscribe_updated_event_t, end_group, update_count);
PIN_AFTER(moq_subscribe_updated_event_t, end_group, update_request_id);

PIN_THROUGH(moq_publish_updated_event_t, end_group, 96, 80, 88, 8, 4, 8);
PIN_AFTER(moq_publish_updated_event_t, end_group, options);
PIN_THROUGH(moq_publish_updated_event_t, options, 104, 84, 96, 8, 4, 8);
PIN_AFTER(moq_publish_updated_event_t, options, answer_owed);
PIN_AFTER(moq_publish_updated_event_t, end_group, answer_owed);
PIN_AFTER(moq_publish_updated_event_t, end_group, fill_requested);
PIN_AFTER(moq_publish_updated_event_t, end_group, update_count);
PIN_AFTER(moq_publish_updated_event_t, end_group, update_request_id);

PIN_THROUGH(moq_fetch_cancelled_event_t, fetch, 8, 8, 8, 8, 4, 8);
PIN_AFTER(moq_fetch_cancelled_event_t, fetch, cause);
PIN_AFTER(moq_fetch_cancelled_event_t, fetch, stream_error_code);

PIN_THROUGH(moq_fetch_reset_event_t, _pad, 24, 24, 24, 8, 4, 8);
PIN_AFTER(moq_fetch_reset_event_t, _pad, cause);

PIN_THROUGH(moq_publish_finished_event_t, reason, 40, 32, 32, 8, 4, 8);
PIN_AFTER(moq_publish_finished_event_t, reason, cause);
PIN_AFTER(moq_publish_finished_event_t, reason, stream_error_code);

PIN_THROUGH(moq_publish_unsubscribed_event_t, pub, 8, 8, 8, 8, 4, 8);
PIN_AFTER(moq_publish_unsubscribed_event_t, pub, cause);
PIN_AFTER(moq_publish_unsubscribed_event_t, pub, stream_error_code);

PIN_THROUGH(moq_subscribe_tracks_cancelled_event_t, handle, 8, 8, 8, 8, 4, 8);
PIN_AFTER(moq_subscribe_tracks_cancelled_event_t, handle, cause);
PIN_AFTER(moq_subscribe_tracks_cancelled_event_t, handle, stream_error_code);

/* PUBLISH_REQUEST's seven explicit padding bytes remain reserved. */
_Static_assert(offsetof(moq_publish_request_event_t, _pad) ==
               ABI_FIELD_END(moq_publish_request_event_t, forward),
               "publish request padding starts immediately after forward");
_Static_assert(sizeof(((moq_publish_request_event_t *)0)->_pad) == 7,
               "publish request keeps all seven reserved bytes");
_Static_assert(ABI_FIELD_END(moq_publish_request_event_t, _pad) ==
               ABI_FIELD_END(moq_publish_request_event_t, forward) + 7,
               "publish request padding window keeps its end");
_Static_assert(offsetof(moq_publish_request_event_t, tokens) ==
               ABI_PICK(56, 40, 40), "publish request tokens unmoved");
PIN_SIZE(moq_publish_request_event_t, 128, 88, 96);

/* REDIRECT names two more request kinds through the same 8-byte handle. */
PIN_SIZE(moq_request_redirect_event_t, 104, 64, 72);
_Static_assert(sizeof(((moq_request_redirect_event_t *)0)->handle) == 8,
               "redirect handle stays one handle wide");

PIN_DETAIL(moq_namespace_done_event_t);
PIN_DETAIL(moq_namespace_cancelled_event_t);
PIN_DETAIL(moq_unsubscribed_event_t);
PIN_DETAIL(moq_subscribe_updated_event_t);
PIN_DETAIL(moq_publish_updated_event_t);
PIN_DETAIL(moq_fetch_cancelled_event_t);
PIN_DETAIL(moq_fetch_reset_event_t);
PIN_DETAIL(moq_publish_finished_event_t);
PIN_DETAIL(moq_publish_unsubscribed_event_t);
PIN_DETAIL(moq_subscribe_tracks_cancelled_event_t);
PIN_DETAIL(moq_publish_request_event_t);
PIN_DETAIL(moq_request_redirect_event_t);
PIN_DETAIL(moq_track_status_terminated_event_t);
PIN_DETAIL(moq_namespace_terminated_event_t);
PIN_DETAIL(moq_ns_subscription_terminated_event_t);
PIN_DETAIL(moq_publish_state_event_t);
PIN_DETAIL(moq_fill_created_event_t);
PIN_DETAIL(moq_fill_request_event_t);
PIN_DETAIL(moq_fill_object_event_t);
PIN_DETAIL(moq_fill_gap_event_t);
PIN_DETAIL(moq_fill_terminal_event_t);
PIN_DETAIL(moq_fetch_request_event_t);
PIN_DETAIL(moq_subscribe_tracks_request_event_t);
PIN_DETAIL(moq_namespace_update_request_event_t);
PIN_DETAIL(moq_ns_sub_update_request_event_t);
PIN_DETAIL(moq_subscribe_tracks_update_request_event_t);
PIN_DETAIL(moq_namespace_update_result_event_t);
PIN_DETAIL(moq_ns_sub_update_result_event_t);
PIN_DETAIL(moq_subscribe_tracks_update_result_event_t);
PIN_DETAIL(moq_outgoing_subgroup_terminated_event_t);
PIN_SIZE(moq_outgoing_subgroup_terminated_event_t, 64, 64, 64);
PIN_AT(moq_outgoing_subgroup_terminated_event_t, subgroup, 0, 0, 0);
PIN_AT(moq_outgoing_subgroup_terminated_event_t, sub, 8, 8, 8);
PIN_AT(moq_outgoing_subgroup_terminated_event_t, pub, 16, 16, 16);
PIN_AT(moq_outgoing_subgroup_terminated_event_t, group_id, 24, 24, 24);
PIN_AT(moq_outgoing_subgroup_terminated_event_t, subgroup_id, 32, 32, 32);
PIN_AT(moq_outgoing_subgroup_terminated_event_t, stream_ref, 40, 40, 40);
PIN_AT(moq_outgoing_subgroup_terminated_event_t, error_code, 48, 48, 48);
PIN_AT(moq_outgoing_subgroup_terminated_event_t, cause, 56, 56, 56);
PIN_AT(moq_outgoing_subgroup_terminated_event_t, _reserved, 60, 60, 60);
_Static_assert(sizeof(moq_outgoing_subgroup_terminal_cause_t) == 4,
               "outgoing subgroup terminal cause width");
_Static_assert(MOQ_OUTGOING_SUBGROUP_TERMINAL_NONE == 0u &&
               MOQ_OUTGOING_SUBGROUP_TERMINAL_PEER_STOP_SENDING == 1u &&
               MOQ_OUTGOING_SUBGROUP_TERMINAL_DELIVERY_TIMEOUT == 2u,
               "outgoing subgroup terminal cause values");
_Static_assert(MOQ_OUTGOING_SUBGROUP_TERMINATED_EVENT_V0_SIZE == 64,
               "outgoing subgroup terminal frozen prefix");

PIN_THROUGH(moq_publish_state_event_t, largest_object, 40, 36, 40, 8, 4, 8);
PIN_AFTER(moq_publish_state_event_t, largest_object, location);
PIN_AT(moq_publish_state_event_t, location, 40, 36, 40);
PIN_SIZE(moq_publish_state_event_t, 48, 40, 48);

/* FETCH_REQUEST grew a borrowed pointer past joining_pub; the record it
 * points to is written by the library and carries its own struct_size. */
PIN_THROUGH(moq_fetch_request_event_t, joining_pub, 120, 92, 96, 8, 4, 8);
PIN_AFTER(moq_fetch_request_event_t, joining_pub, options);
PIN_AT(moq_fetch_request_options_t, flags, 4, 4, 4);
PIN_AT(moq_fetch_request_options_t, location, 8, 8, 8);
PIN_AT(moq_fetch_request_options_t, fill_timeout_ms, 56, 56, 56);
PIN_AT(moq_fetch_request_options_t, range_unresolved, 64, 64, 64);
PIN_SIZE(moq_fetch_request_options_t, 72, 72, 72);
_Static_assert(MOQ_FETCH_REQUEST_OPTIONS_V0_SIZE == 64, "FETCH options v0 floor");

/* Each fill event's frozen prefix covers the whole record through its last
 * field and never exceeds the struct: a producer's detail_size (the full
 * sizeof) always satisfies a consumer that requires the prefix. */
#define PIN_FILL_PREFIX(T, last, V0)                                         \
    _Static_assert(ABI_FIELD_END(T, last) <= (V0) && (V0) <= sizeof(T),      \
                   #T ": frozen prefix through " #last " within the struct")
PIN_FILL_PREFIX(moq_fill_created_event_t, initiating_request_id,
                MOQ_FILL_CREATED_EVENT_V0_SIZE);
PIN_FILL_PREFIX(moq_fill_request_event_t, has_fill_timeout,
                MOQ_FILL_REQUEST_EVENT_V0_SIZE);
PIN_FILL_PREFIX(moq_fill_object_event_t, properties,
                MOQ_FILL_OBJECT_EVENT_V0_SIZE);
PIN_FILL_PREFIX(moq_fill_gap_event_t, kind, MOQ_FILL_GAP_EVENT_V0_SIZE);
PIN_FILL_PREFIX(moq_fill_terminal_event_t, error_code,
                MOQ_FILL_TERMINAL_EVENT_V0_SIZE);

/* -- LOC ------------------------------------------------------------------ */

#ifdef ABI_HAVE_LOC
PIN_THROUGH(moq_loc_headers_t, video_config, 64, 52, 56, 8, 4, 8);
_Static_assert(MOQ_LOC_HEADERS_V0_SIZE ==
               ABI_FIELD_END(moq_loc_headers_t, video_config),
               "LOC headers v0 size ends at video_config");
_Static_assert(MOQ_LOC_HEADERS_V0_SIZE == sizeof(moq_loc_headers_t),
               "legacy LOC is a complete frozen record, not an appended prefix");
PIN_THROUGH(moq_loc_metadata_t, audio_config, 64, 48, 48, 8, 4, 8);
_Static_assert(MOQ_LOC_METADATA_V0_SIZE == sizeof(moq_loc_metadata_t),
               "lossless LOC v0 covers both complete borrowed config spans");
_Static_assert(sizeof(((moq_loc_metadata_t *)0)->present) == 4 &&
               sizeof(((moq_loc_metadata_t *)0)->marking) == 4 &&
               sizeof(((moq_loc_metadata_t *)0)->reserved) == 2,
               "lossless LOC masks and raw payload fields have fixed widths");
#endif

/* -- Service endpoint ----------------------------------------------------- */

#ifdef ABI_HAVE_ENDPOINT
/* Short baseline transport enums save one ILP32 word; the final uint64_t
 * alignment adds another word on ARM. LP64 pointer padding absorbs both. */
#define ABI_ENDPOINT_ENUM_SHIFT (sizeof(moq_transport_protocol_t) < 4 ? 4 : 0)
PIN_THROUGH(moq_endpoint_cfg_t, handshake_timeout_us, 144,
            84 - ABI_ENDPOINT_ENUM_SHIFT, 88 - 2 * ABI_ENDPOINT_ENUM_SHIFT, 8, 4, 8);
PIN_AFTER(moq_endpoint_cfg_t, handshake_timeout_us, setup_auth_tokens);
PIN_THROUGH(moq_endpoint_cfg_t, verify_certificate_ctx, 176,
            100 - ABI_ENDPOINT_ENUM_SHIFT, 104 - 2 * ABI_ENDPOINT_ENUM_SHIFT, 8, 4, 8);
PIN_AFTER(moq_endpoint_cfg_t, verify_certificate_ctx, uri_mode);
PIN_AFTER(moq_endpoint_cfg_t, verify_certificate_ctx, preferred_version);
PIN_AFTER(moq_endpoint_cfg_t, verify_certificate_ctx, accept_uri);
PIN_AFTER(moq_endpoint_cfg_t, verify_certificate_ctx, accept_uri_ctx);
PIN_THROUGH(moq_endpoint_cfg_t, accept_uri_ctx, 200,
            116 - ABI_ENDPOINT_ENUM_SHIFT, 120 - 2 * ABI_ENDPOINT_ENUM_SHIFT, 8, 4, 8);
PIN_AFTER(moq_endpoint_cfg_t, accept_uri_ctx, send_queue_cap_bytes);
PIN_THROUGH(moq_endpoint_cfg_t, send_queue_cap_bytes, 208,
            124 - ABI_ENDPOINT_ENUM_SHIFT, 128 - 2 * ABI_ENDPOINT_ENUM_SHIFT, 8, 4, 8);
PIN_AFTER(moq_endpoint_cfg_t, send_queue_cap_bytes, idle_timeout_ms);
PIN_AFTER(moq_endpoint_cfg_t, idle_timeout_ms, done_wait_timeout_us);
PIN_THROUGH(moq_endpoint_cfg_t, done_wait_timeout_us, 224,
            136 - ABI_ENDPOINT_ENUM_SHIFT, 144 - 2 * ABI_ENDPOINT_ENUM_SHIFT, 8, 4, 8);
PIN_AFTER(moq_endpoint_cfg_t, done_wait_timeout_us, done_wait_exact);
PIN_THROUGH(moq_endpoint_cfg_t, done_wait_exact, 232,
            140 - ABI_ENDPOINT_ENUM_SHIFT, 152 - 2 * ABI_ENDPOINT_ENUM_SHIFT, 8, 4, 8);
PIN_AFTER(moq_endpoint_cfg_t, done_wait_exact, has_preferred_tls_group);
PIN_AFTER(moq_endpoint_cfg_t, done_wait_exact, preferred_tls_group);
#endif

/* -- Simulator ------------------------------------------------------------- */

#ifdef ABI_HAVE_SIM
PIN_THROUGH(moq_simpair_cfg_t, server_max_open_subgroups, 168, 136, 152, 8, 4, 8);
PIN_AFTER(moq_simpair_cfg_t, server_max_open_subgroups,
          server_defer_subscription_updates);
PIN_AFTER(moq_simpair_cfg_t, server_max_open_subgroups,
          client_defer_subscription_updates);
PIN_AFTER(moq_simpair_cfg_t, server_max_open_subgroups,
          client_max_data_streams);
/* The receive-pool field starts past the sizeof of the layout that ended at
 * client_defer_subscription_updates (its tail padding holds the reserved
 * slot, never read). */
PIN_AFTER(moq_simpair_cfg_t, client_defer_subscription_updates,
          client_max_data_streams);
#endif

/* -- Relay ------------------------------------------------------------------ */

#ifdef ABI_HAVE_RELAY
_Static_assert(sizeof(moqr_cluster_cfg_t) == MOQR_CLUSTER_CFG_V0_SIZE, "cluster cfg floor");
_Static_assert(sizeof(moqr_cluster_info_t) == MOQR_CLUSTER_INFO_V0_SIZE, "cluster info floor");
_Static_assert(sizeof(moqr_cluster_peer_cfg_t) == MOQR_CLUSTER_PEER_CFG_V0_SIZE, "cluster peer floor");
_Static_assert(sizeof(moqr_bind_cluster_peer_cfg_t) == MOQR_BIND_CLUSTER_PEER_CFG_V0_SIZE, "bind peer floor");
_Static_assert(sizeof(moqr_core_capacity_t) == MOQR_CORE_CAPACITY_V0_SIZE, "core capacity floor");
_Static_assert(sizeof(moqr_bind_capacity_t) == MOQR_BIND_CAPACITY_V0_SIZE, "bind capacity floor");
_Static_assert(sizeof(moqr_cluster_advertisement_id_t) == 16, "comparison ID uses full owner and serial");
_Static_assert(sizeof(moqr_delivery_outcome_t) == 4,
               "relay delivery outcome width");
_Static_assert(MOQR_DELIVERY_DISCARDED == 7u,
               "relay intentional discard outcome value");
PIN_THROUGH(moqr_bind_cfg_t, fetch_forward_bytes, 88, 64, 64, 8, 4, 8);
PIN_AFTER(moqr_bind_cfg_t, fetch_forward_bytes, fill_timeout_default_ms);
PIN_AFTER(moqr_bind_cfg_t, fetch_forward_bytes, fill_timeout_max_ms);

PIN_THROUGH(moqr_subscribe_req_t, forward, 96, 68, 80, 8, 4, 8);
PIN_AFTER(moqr_subscribe_req_t, forward, range_end_holds);

PIN_THROUGH(moqr_fetch_req_t, cookie, 88, 68, 72, 8, 4, 8);
PIN_AFTER(moqr_fetch_req_t, cookie, report_gaps);

/* No struct_size: the appended field is reached only through the _sized
 * entry points, which take the caller's sizeof. */
PIN_THROUGH(moqr_park_req_t, sub_group_order, 112, 80, 88, 8, 4, 8);
PIN_AFTER(moqr_park_req_t, sub_group_order, sub_forward_off);
PIN_AFTER(moqr_fetch_req_t, report_unknown, relative_start);
PIN_AFTER(moqr_fetch_req_t, report_unknown, range_form);
PIN_AFTER(moqr_fetch_req_t, report_unknown, report_pending);

/* The subgroup PROPERTIES form joins the append descriptor at or past its
 * previous sizeof (the extent through first_object), and the properties
 * codec past the sizeof that carried subgroup_properties. The record view,
 * a caller-sized output with no size field, carries the codec beside the
 * properties it describes: a layout change its readers rebuild for. */
PIN_THROUGH(moqr_log_append_desc_t, first_object, 88, 64, 80, 8, 4, 8);
PIN_AFTER(moqr_log_append_desc_t, first_object, subgroup_properties);
PIN_AT(moqr_log_append_desc_t, subgroup_properties, 88, 68, 80);
PIN_AFTER(moqr_log_append_desc_t, subgroup_properties, properties_codec);
PIN_AT(moqr_log_append_desc_t, properties_codec, 96, 76, 88);
PIN_SIZE(moqr_log_append_desc_t, 104, 80, 96);
PIN_AT(moqr_record_view_t, properties_codec, 64, 56, 56);
PIN_SIZE(moqr_record_view_t, 104, 88, 96);
#endif

/* -- Adapters without a transport SDK in their public header -------------- */

#ifdef ABI_HAVE_MVFST
PIN_THROUGH(moq_mvfst_managed_cfg_t, app_deadline_ctx, 192, 120, 128, 8, 4, 8);
PIN_AFTER(moq_mvfst_managed_cfg_t, app_deadline_ctx, target);
#endif

#ifdef ABI_HAVE_PROXYGEN
PIN_THROUGH(moq_proxygen_wt_managed_cfg_t, goaway_timeout_us, 136, 76, 80, 8, 4, 8);
PIN_AFTER(moq_proxygen_wt_managed_cfg_t, goaway_timeout_us, target);
#endif

/* -- Exact positions of the appended fields ------------------------------- */

/* The reserved slots fill the tail padding the extended layout left where
 * its last field ends short of the struct's alignment; they are never read,
 * so the first readable appended field lands at or past the old sizeof. */
/* The SETUP token block follows the slot covering the tail padding after
 * max_namespace_suffixes_per_subscription; it starts at or past that
 * layout's sizeof (160/144/152). */
PIN_AT(moq_session_cfg_t, _reserved_setup_auth, 156, 144 - ABI_SESSION_ENUM_SHIFT, 148);
PIN_AT(moq_session_cfg_t, setup_auth_tokens, 160, 148 - ABI_SESSION_ENUM_SHIFT, 152);
PIN_AT(moq_session_cfg_t, setup_auth_token_count, 168, 152 - ABI_SESSION_ENUM_SHIFT, 156);
/* The fill pool and the deferral switches follow the token block, at its
 * sizeof (176/156/160); the block ends on the struct's alignment, so no
 * reserved slot is needed. */
PIN_AT(moq_session_cfg_t, max_fills, 176, 156 - ABI_SESSION_ENUM_SHIFT, 160);
PIN_AT(moq_session_cfg_t, defer_subscription_updates, 180, 160 - ABI_SESSION_ENUM_SHIFT, 164);
PIN_AT(moq_session_cfg_t, defer_fetch_ranges, 181, 161 - ABI_SESSION_ENUM_SHIFT, 165);
PIN_THROUGH(moq_session_cfg_t, defer_fetch_ranges,
            184, 164 - ABI_SESSION_ENUM_SHIFT, 168, 8, 4, 8);
PIN_AFTER(moq_session_cfg_t, defer_fetch_ranges, cluster_hop_id);
PIN_AFTER(moq_session_cfg_t, defer_fetch_ranges, cluster_enabled);
PIN_AFTER(moq_session_cfg_t, defer_fetch_ranges, cluster_relay_cost);
PIN_THROUGH(moq_session_cfg_t, cluster_relay_cost,
            208, 184 - ABI_SESSION_ENUM_SHIFT, 192, 8, 4, 8);
PIN_AFTER(moq_session_cfg_t, cluster_relay_cost, done_wait_exact);
/* done_wait_exact starts at the previous sizeof. */
PIN_AT(moq_session_cfg_t, done_wait_exact, 208, 184 - ABI_SESSION_ENUM_SHIFT, 192);
PIN_SIZE(moq_session_cfg_t, 216, 188 - ABI_SESSION_ENUM_SHIFT, 200);
/* GOAWAY Timeout: at the previous sizeof (16/8/8). */
PIN_AT(moq_goaway_event_t, has_timeout, 16, 8, 8);
PIN_AT(moq_goaway_event_t, timeout_ms, 24, 16, 16);
PIN_SIZE(moq_goaway_event_t, 32, 24, 24);
PIN_AT(moq_subscribe_cfg_t, location, 120, 80, 80);
PIN_AT(moq_subscribe_cfg_t, fill, 128, 84, 84);
PIN_THROUGH(moq_subscribe_cfg_t, fill, 136, 88, 88, 8, 4, 8);
PIN_AT(moq_subscribe_cfg_t, delivery_timeout_flags, 136, 88, 88);
PIN_AT(moq_subscribe_cfg_t, reserved, 140, 92, 92);
PIN_AT(moq_subscribe_cfg_t, object_delivery_timeout_ms, 144, 96, 96);
PIN_AT(moq_subscribe_cfg_t, subgroup_delivery_timeout_ms, 152, 104, 104);
PIN_AT(moq_subscribe_cfg_t, has_rendezvous_timeout, 160, 112, 112);
PIN_AT(moq_subscribe_cfg_t, rendezvous_timeout_ms, 168, 116, 120);
PIN_THROUGH(moq_subscribe_cfg_t, rendezvous_timeout_ms, 176, 124, 128, 8, 4, 8);
PIN_AFTER(moq_subscribe_cfg_t, rendezvous_timeout_ms, has_include_properties);
PIN_AT(moq_subscribe_cfg_t, has_include_properties, 176, 124, 128);
PIN_AT(moq_subscribe_cfg_t, include_properties, 177, 125, 129);
PIN_SIZE(moq_subscribe_cfg_t, 184, 128, 136);
PIN_AT(moq_subscribe_request_event_t, options, 120, 92, 96);
_Static_assert(MOQ_SUBSCRIPTION_ADMISSION_OPTIONS_V0_SIZE == 72,
               "admission options v0 floor");
PIN_AT(moq_subscription_admission_options_t, rendezvous_timeout_ms, 72, 72, 72);
PIN_SIZE(moq_subscription_admission_options_t, 80, 80, 80);
PIN_AT(moq_subscription_admission_options_t, location, 8, 8, 8);
PIN_AT(moq_subscription_admission_options_t, object_delivery_timeout_ms, 56, 56, 56);
PIN_AT(moq_subscription_admission_options_t, subgroup_delivery_timeout_ms, 64, 64, 64);
PIN_AT(moq_subscription_update_cfg_t, location, 88, 72, 80);
PIN_AT(moq_subscription_update_cfg_t, fill, 96, 76, 84);
PIN_AT(moq_subscription_update_cfg_t, delivery_timeout_flags, 104, 80, 88);
PIN_AT(moq_subscription_update_cfg_t, reserved, 108, 84, 92);
PIN_AT(moq_subscription_update_cfg_t, object_delivery_timeout_ms, 112, 88, 96);
PIN_AT(moq_subscription_update_cfg_t, subgroup_delivery_timeout_ms, 120, 96, 104);
PIN_SIZE(moq_subscription_update_cfg_t, 128, 104, 112);
PIN_AT(moq_subscription_update_options_t, initiating_request_id, 8, 8, 8);
PIN_AT(moq_subscription_update_options_t, location, 16, 16, 16);
PIN_AT(moq_subscription_update_options_t, object_delivery_timeout_ms, 64, 64, 64);
PIN_AT(moq_subscription_update_options_t, subgroup_delivery_timeout_ms, 72, 72, 72);
PIN_AT(moq_subscription_update_options_t, resolution, 80, 80, 80);
PIN_SIZE(moq_subscription_update_options_t, 160, 160, 160);
PIN_AT(moq_update_resolution_t, update_request_id, 8, 8, 8);
PIN_AT(moq_update_resolution_t, largest_group, 16, 16, 16);
PIN_AT(moq_update_resolution_t, largest_object, 24, 24, 24);
PIN_AT(moq_update_resolution_t, location, 32, 32, 32);
PIN_SIZE(moq_update_resolution_t, 80, 80, 80);
PIN_AT(moq_publication_update_cfg_t, location, 56, 44, 48);
PIN_AT(moq_publication_update_cfg_t, fill, 64, 48, 52);
PIN_AT(moq_publication_update_cfg_t, delivery_timeout_flags, 72, 52, 56);
PIN_AT(moq_publication_update_cfg_t, reserved, 76, 56, 60);
PIN_AT(moq_publication_update_cfg_t, object_delivery_timeout_ms, 80, 60, 64);
PIN_AT(moq_publication_update_cfg_t, subgroup_delivery_timeout_ms, 88, 68, 72);
PIN_SIZE(moq_publication_update_cfg_t, 96, 76, 80);
PIN_AT(moq_sub_cfg_t, _reserved_group_ends, 112, 72, 76);
PIN_AT(moq_sub_cfg_t, surface_group_ends, 116, 76, 80);
/* The fill limits start at the complete sizeof through surface_group_ends
 * (120/80/88), not in its tail padding. */
PIN_THROUGH(moq_sub_cfg_t, surface_group_ends, 120, 80, 88, 8, 4, 8);
PIN_AFTER(moq_sub_cfg_t, surface_group_ends, max_fills);
PIN_AT(moq_sub_cfg_t, max_fills, 120, 80, 88);
PIN_AT(moq_sub_cfg_t, max_fill_items, 124, 84, 92);
/* The stream-terminal block starts at the complete sizeof through
 * max_fill_items (128/88/96), which has no tail padding. */
PIN_THROUGH(moq_sub_cfg_t, max_fill_items, 128, 88, 96, 8, 4, 8);
PIN_AFTER(moq_sub_cfg_t, max_fill_items, max_stream_terminals);
PIN_AT(moq_sub_cfg_t, max_stream_terminals, 128, 88, 96);
PIN_AT(moq_sub_cfg_t, surface_stream_terminals, 132, 92, 100);
PIN_SIZE(moq_sub_cfg_t, 136, 96, 104);
PIN_AT(moq_sub_stream_terminal_t, track, 8, 8, 8);
PIN_AT(moq_sub_stream_terminal_t, group_id, 16, 12, 16);
PIN_AT(moq_sub_stream_terminal_t, subgroup_id, 24, 20, 24);
PIN_AT(moq_sub_stream_terminal_t, error_code, 32, 28, 32);
PIN_AT(moq_sub_stream_terminal_t, has_last_object, 40, 36, 40);
PIN_AT(moq_sub_stream_terminal_t, has_cut_object, 41, 37, 41);
PIN_AT(moq_sub_stream_terminal_t, last_object_id, 48, 44, 48);
PIN_AT(moq_sub_stream_terminal_t, cut_object_id, 56, 52, 56);
PIN_SIZE(moq_sub_stream_terminal_t, 64, 60, 64);
PIN_AT(moq_sub_track_cfg_t, location, 64, 36, 36);
PIN_AT(moq_sub_track_cfg_t, fill, 72, 40, 40);
PIN_AT(moq_sub_track_cfg_t, rendezvous_timeout_ms, 80, 44, 44);
/* The delivery-timeout pointers start at the previous sizeof (88/48/48)
 * and keep the struct's alignment. */
PIN_AT(moq_sub_track_cfg_t, object_delivery_timeout_ms, 88, 48, 48);
PIN_AT(moq_sub_track_cfg_t, subgroup_delivery_timeout_ms, 96, 52, 52);
/* The initial Forward State pointer starts at the previous sizeof. */
PIN_AT(moq_sub_track_cfg_t, forward, 104, 56, 56);
PIN_SIZE(moq_sub_track_cfg_t, 112, 60, 60);
PIN_AT(moq_subscribe_tracks_cfg_t, options_flags, 48, 24, 24);
PIN_AT(moq_subscribe_tracks_cfg_t, group_order, 52, 28, 28);
PIN_AT(moq_subscribe_tracks_cfg_t, include_properties, 56, 32, 32);
PIN_SIZE(moq_subscribe_tracks_cfg_t, 64, 36, 36);
PIN_AT(moq_subscribe_tracks_request_event_t, options, 48, 32, 32);
PIN_SIZE(moq_subscribe_tracks_request_event_t, 56, 36, 40);
_Static_assert(MOQ_SUBSCRIBE_TRACKS_OPTIONS_V0_SIZE ==
               sizeof(moq_subscribe_tracks_options_t),
               "SUBSCRIBE_TRACKS options v0 is the whole record");
PIN_SIZE(moq_subscribe_tracks_options_t, 16, 16, 16);

/* Namespace updates: new records, each v0 the whole layout. */
_Static_assert(MOQ_NAMESPACE_UPDATE_RECORD_V0_SIZE ==
               offsetof(moq_namespace_update_record_t, cluster), "update record v0");
_Static_assert(MOQ_NAMESPACE_UPDATE_CFG_V0_SIZE ==
               offsetof(moq_namespace_update_cfg_t, cluster), "update cfg v0");
PIN_AT(moq_namespace_update_record_t, update_request_id, 8, 8, 8);
PIN_AT(moq_namespace_update_record_t, track_namespace_prefix, 16, 16, 16);
PIN_AT(moq_namespace_update_record_t, forward, 32, 24, 24);
PIN_AT(moq_namespace_update_record_t, tokens, 40, 32, 32);
PIN_AT(moq_namespace_update_record_t, token_count, 48, 36, 36);
PIN_THROUGH(moq_namespace_update_record_t, token_count, 56, 40, 40, 8, 4, 8);
PIN_AFTER(moq_namespace_update_record_t, token_count, cluster);
PIN_SIZE(moq_namespace_update_record_t, 88, 60, 64);
PIN_AT(moq_namespace_update_cfg_t, track_namespace_prefix, 8, 8, 8);
PIN_AT(moq_namespace_update_cfg_t, forward, 24, 16, 16);
PIN_AT(moq_namespace_update_cfg_t, auth_tokens, 32, 24, 24);
PIN_AT(moq_namespace_update_cfg_t, auth_token_count, 40, 28, 28);
PIN_THROUGH(moq_namespace_update_cfg_t, auth_token_count, 48, 32, 32, 8, 4, 8);
PIN_AFTER(moq_namespace_update_cfg_t, auth_token_count, cluster);
PIN_SIZE(moq_namespace_update_cfg_t, 80, 52, 56);
PIN_AT(moq_namespace_update_request_event_t, update_request_id, 8, 8, 8);
PIN_AT(moq_namespace_update_request_event_t, update, 16, 16, 16);
PIN_SIZE(moq_namespace_update_request_event_t, 24, 20, 24);
PIN_SIZE(moq_ns_sub_update_request_event_t, 24, 20, 24);
PIN_SIZE(moq_subscribe_tracks_update_request_event_t, 24, 20, 24);
PIN_AT(moq_namespace_update_result_event_t, update_request_id, 8, 8, 8);
PIN_AT(moq_namespace_update_result_event_t, outcome, 16, 16, 16);
PIN_AT(moq_namespace_update_result_event_t, local_role, 20, 20, 20);
PIN_AT(moq_namespace_update_result_event_t, error_code, 24, 24, 24);
PIN_AT(moq_namespace_update_result_event_t, reason, 32, 32, 32);
PIN_AT(moq_namespace_update_result_event_t, has_expires, 48, 40, 40);
PIN_AT(moq_namespace_update_result_event_t, expires_ms, 56, 48, 48);
PIN_THROUGH(moq_namespace_update_result_event_t, expires_ms, 64, 56, 56, 8, 4, 8);
PIN_AFTER(moq_namespace_update_result_event_t, expires_ms, cluster);
PIN_SIZE(moq_namespace_update_result_event_t, 96, 76, 80);
PIN_SIZE(moq_ns_sub_update_result_event_t, 64, 56, 56);
PIN_SIZE(moq_subscribe_tracks_update_result_event_t, 64, 56, 56);
PIN_AT(moq_sub_update_cfg_t, fill, 56, 52, 56);
/* The never-read slot covers the eight-aligned old tail padding; the first
 * readable appended field sits at or past the previous sizeof (64/56/64). */
PIN_AT(moq_sub_update_cfg_t, _reserved_location, 64, 56, 60);
PIN_AT(moq_sub_update_cfg_t, location, 72, 60, 64);
PIN_AT(moq_sub_update_cfg_t, delivery_timeout_flags, 80, 64, 72);
PIN_AT(moq_sub_update_cfg_t, subgroup_delivery_timeout_ms, 96, 80, 88);
PIN_THROUGH(moq_sub_update_cfg_t, subgroup_delivery_timeout_ms, 104, 88, 96, 8, 4, 8);
PIN_AFTER(moq_sub_update_cfg_t, subgroup_delivery_timeout_ms, auth_tokens);
PIN_AT(moq_sub_update_cfg_t, auth_tokens, 104, 88, 96);
PIN_AT(moq_sub_update_cfg_t, auth_token_count, 112, 92, 100);
PIN_SIZE(moq_sub_update_cfg_t, 120, 96, 104);
PIN_SIZE(moq_fetch_update_cfg_t, 24, 16, 16);
PIN_SIZE(moq_filter_window_t, 40, 40, 40);
PIN_AT(moq_pub_cfg_t, max_fills, 128 - ABI_PUB_ENUM_SHIFT,
        68 - ABI_PUB_ENUM_SHIFT, 68 - ABI_PUB_ENUM_SHIFT);
PIN_AT(moq_pub_cfg_t, on_subscribe_v1, 136 - ABI_PUB_ENUM_SHIFT,
        72 - ABI_PUB_ENUM_SHIFT, 72 - ABI_PUB_ENUM_SHIFT);
PIN_AT(moq_pub_cfg_t, on_subscribe_v1_ctx, 144 - ABI_PUB_ENUM_SHIFT,
        76 - ABI_PUB_ENUM_SHIFT, 76 - ABI_PUB_ENUM_SHIFT);
PIN_AT(moq_pub_cfg_t, max_fill_snapshot_bytes, 152 - ABI_PUB_ENUM_SHIFT,
        80 - ABI_PUB_ENUM_SHIFT, 80);
PIN_AT(moq_pub_cfg_t, on_fill_request, 160 - ABI_PUB_ENUM_SHIFT,
        88 - ABI_PUB_ENUM_SHIFT, 88);
PIN_AT(moq_pub_cfg_t, on_fill_request_ctx, 168 - ABI_PUB_ENUM_SHIFT,
        92 - ABI_PUB_ENUM_SHIFT, 92);
PIN_AT(moq_pub_cfg_t, on_fill_terminal, 176 - ABI_PUB_ENUM_SHIFT,
        96 - ABI_PUB_ENUM_SHIFT, 96);
PIN_AT(moq_pub_cfg_t, on_fill_terminal_ctx, 184 - ABI_PUB_ENUM_SHIFT,
        100 - ABI_PUB_ENUM_SHIFT, 100);
PIN_THROUGH(moq_pub_cfg_t, on_fill_terminal_ctx, 192 - ABI_PUB_ENUM_SHIFT,
            104 - ABI_PUB_ENUM_SHIFT, 104, 8, 4, 8);
PIN_AFTER(moq_pub_cfg_t, on_fill_terminal_ctx, on_new_group_request);
PIN_AT(moq_pub_cfg_t, on_new_group_request, 192 - ABI_PUB_ENUM_SHIFT,
        104 - ABI_PUB_ENUM_SHIFT, 104);
PIN_AT(moq_pub_cfg_t, on_new_group_request_ctx, 200 - ABI_PUB_ENUM_SHIFT,
        108 - ABI_PUB_ENUM_SHIFT, 108);
/* on_goaway starts at the previous sizeof (208/112/112). */
PIN_AT(moq_pub_cfg_t, on_goaway, 208 - ABI_PUB_ENUM_SHIFT,
        112 - ABI_PUB_ENUM_SHIFT, 112);
PIN_SIZE(moq_pub_cfg_t, 216 - ABI_PUB_ENUM_SHIFT,
          116 - ABI_PUB_ENUM_SHIFT, 120);
PIN_AT(moq_pub_subscribe_info_v1_t, struct_size, 0, 0, 0);
PIN_AT(moq_pub_subscribe_info_v1_t, options, 128, 92, 96);
PIN_SIZE(moq_pub_subscribe_info_v1_t, 136, 96, 104);
PIN_AT(moq_sub_stats_t, fill_objects, 192, 184, 192);
PIN_AT(moq_sub_stats_t, fill_items_queued, 224, 216, 224);
PIN_AT(moq_sub_stats_t, malformed_tracks, 232, 224, 232);
PIN_SIZE(moq_sub_stats_t, 240, 232, 240);

/* Prior Group/Object ID Gaps and the subgroup PROPERTIES form on object
 * events, the gaps on the object write cfg: every new field starts at or
 * past the original sizeof (the fill event and the cfg through a never-read
 * reserved word where that sizeof ends in tail padding). */
PIN_AFTER(moq_object_received_event_t, properties, has_prior_group_gap);
PIN_AT(moq_object_received_event_t, has_prior_group_gap, 64, 56, 56);
PIN_AT(moq_object_received_event_t, subgroup_properties, 66, 58, 58);
PIN_AT(moq_object_received_event_t, prior_object_gap, 80, 72, 72);
PIN_SIZE(moq_object_received_event_t, 88, 80, 80);
PIN_DETAIL(moq_object_received_event_t);
/* The chunk event's terminal enum changes its sizeof under short enums, so
 * its tail is pinned relative to the sizeof through error_code. */
PIN_AFTER(moq_object_chunk_event_t, error_code, has_prior_group_gap);
_Static_assert(offsetof(moq_object_chunk_event_t, has_prior_group_gap) ==
               ABI_SIZEOF_THROUGH(moq_object_chunk_event_t, error_code),
               "moq_object_chunk_event_t.has_prior_group_gap: at the old sizeof");
_Static_assert(offsetof(moq_object_chunk_event_t, subgroup_properties) ==
               offsetof(moq_object_chunk_event_t, has_prior_group_gap) + 2,
               "moq_object_chunk_event_t.subgroup_properties: offset");
_Static_assert(offsetof(moq_object_chunk_event_t, prior_object_gap) ==
               offsetof(moq_object_chunk_event_t, prior_group_gap) + 8,
               "moq_object_chunk_event_t.prior_object_gap: offset");
_Static_assert(sizeof(moq_object_chunk_event_t) ==
               offsetof(moq_object_chunk_event_t, prior_object_gap) + 8,
               "moq_object_chunk_event_t: sizeof");
PIN_DETAIL(moq_object_chunk_event_t);
PIN_AFTER(moq_fetch_object_event_t, properties, has_prior_group_gap);
PIN_AT(moq_fetch_object_event_t, has_prior_group_gap, 56, 48, 48);
PIN_AT(moq_fetch_object_event_t, prior_object_gap, 72, 64, 64);
PIN_SIZE(moq_fetch_object_event_t, 80, 72, 72);
PIN_AFTER(moq_fill_object_event_t, properties, has_prior_group_gap);
PIN_AT(moq_fill_object_event_t, has_prior_group_gap, 84, 72, 72);
PIN_AT(moq_fill_object_event_t, prior_object_gap, 96, 84, 88);
PIN_SIZE(moq_fill_object_event_t, 104, 92, 96);
PIN_AFTER(moq_object_cfg_t, properties, has_prior_group_gap);
PIN_AT(moq_object_cfg_t, has_prior_group_gap, 36, 24, 28);
PIN_AT(moq_object_cfg_t, prior_group_gap, 40, 28, 32);
PIN_AT(moq_object_cfg_t, prior_object_gap, 48, 36, 40);
PIN_SIZE(moq_object_cfg_t, 56, 44, 48);

PIN_SIZE(moq_namespace_done_event_t, 8, 8, 8);
PIN_SIZE(moq_namespace_cancelled_event_t, 32, 24, 24);
#define PIN_TYPED_TERMINAL(T, h) \
    PIN_AT(T, h, 0, 0, 0); \
    PIN_AT(T, cause, 8, 8, 8); \
    PIN_AT(T, local_role, 12, 12, 12); \
    PIN_AT(T, stream_error_code, 16, 16, 16); \
    PIN_SIZE(T, 24, 24, 24)
PIN_TYPED_TERMINAL(moq_track_status_terminated_event_t, handle);
PIN_TYPED_TERMINAL(moq_namespace_terminated_event_t, ann);
PIN_TYPED_TERMINAL(moq_ns_subscription_terminated_event_t, handle);
_Static_assert(MOQ_REQUEST_TERMINAL_NONE == 0 &&
               MOQ_REQUEST_TERMINAL_PEER_RESET_STREAM == 1 &&
               MOQ_REQUEST_TERMINAL_PEER_STOP_SENDING == 2 &&
               MOQ_REQUEST_TERMINAL_MISSING_RESPONSE == 3 &&
               MOQ_REQUEST_TERMINAL_TRUNCATED_RESPONSE == 4 &&
               MOQ_REQUEST_TERMINAL_PEER_FIN_COMPLETE == 5,
               "request terminal cause values preserve the frozen domain");
#undef PIN_TYPED_TERMINAL
_Static_assert(MOQ_EVENT_TRACK_STATUS_TERMINATED == 51 && MOQ_EVENT_FILL_CREATED == 52 &&
               MOQ_EVENT_FILL_REQUEST == 53 && MOQ_EVENT_FILL_OBJECT == 54 &&
               MOQ_EVENT_FILL_GAP == 55 && MOQ_EVENT_FILL_TERMINAL == 56 &&
               MOQ_EVENT_NAMESPACE_TERMINATED == 57 && MOQ_EVENT_PUBLISH_STATE == 58 &&
               MOQ_EVENT_NAMESPACE_SUBSCRIPTION_TERMINATED == 59, "typed event registry");
PIN_AT(moq_unsubscribed_event_t, cause, 8, 8, 8);
PIN_AT(moq_unsubscribed_event_t, stream_error_code, 16, 16, 16);
PIN_SIZE(moq_unsubscribed_event_t, 24, 24, 24);
PIN_AT(moq_subscribe_updated_event_t, options, 96, 80, 88);
PIN_AT(moq_subscribe_updated_event_t, answer_owed, 104, 84, 96);
PIN_AT(moq_subscribe_updated_event_t, fill_requested, 105, 85, 97);
PIN_AT(moq_subscribe_updated_event_t, update_count, 108, 88, 100);
PIN_AT(moq_subscribe_updated_event_t, update_request_id, 112, 92, 104);
PIN_SIZE(moq_subscribe_updated_event_t, 120, 100, 112);
PIN_AT(moq_publish_updated_event_t, options, 96, 80, 88);
PIN_AT(moq_publish_updated_event_t, answer_owed, 104, 84, 96);
PIN_AT(moq_publish_updated_event_t, fill_requested, 105, 85, 97);
PIN_AT(moq_publish_updated_event_t, update_count, 108, 88, 100);
PIN_AT(moq_publish_updated_event_t, update_request_id, 112, 92, 104);
PIN_SIZE(moq_publish_updated_event_t, 120, 100, 112);
PIN_AT(moq_fetch_cancelled_event_t, cause, 8, 8, 8);
PIN_AT(moq_fetch_cancelled_event_t, stream_error_code, 16, 16, 16);
PIN_SIZE(moq_fetch_cancelled_event_t, 24, 24, 24);
PIN_AT(moq_fetch_reset_event_t, cause, 24, 24, 24);
PIN_SIZE(moq_fetch_reset_event_t, 32, 32, 32);
PIN_AT(moq_publish_finished_event_t, cause, 40, 32, 32);
PIN_AT(moq_publish_finished_event_t, stream_error_code, 48, 40, 40);
PIN_SIZE(moq_publish_finished_event_t, 56, 48, 48);
PIN_AT(moq_publish_unsubscribed_event_t, cause, 8, 8, 8);
PIN_AT(moq_publish_unsubscribed_event_t, stream_error_code, 16, 16, 16);
PIN_SIZE(moq_publish_unsubscribed_event_t, 24, 24, 24);
PIN_AT(moq_subscribe_tracks_cancelled_event_t, cause, 8, 8, 8);
PIN_AT(moq_subscribe_tracks_cancelled_event_t, stream_error_code, 16, 16, 16);
PIN_SIZE(moq_subscribe_tracks_cancelled_event_t, 24, 24, 24);

#ifdef ABI_HAVE_LOC
PIN_AT(moq_loc_headers_t, timestamp, 8, 8, 8);
PIN_AT(moq_loc_headers_t, timescale, 24, 20, 24);
PIN_AT(moq_loc_headers_t, video_config, 48, 44, 48);
PIN_SIZE(moq_loc_headers_t, 64, 52, 56);
PIN_AT(moq_loc_metadata_t, struct_size, 0, 0, 0);
PIN_AT(moq_loc_metadata_t, present, 4, 4, 4);
PIN_AT(moq_loc_metadata_t, timestamp, 8, 8, 8);
PIN_AT(moq_loc_metadata_t, timescale, 16, 16, 16);
PIN_AT(moq_loc_metadata_t, marking_len, 24, 24, 24);
PIN_AT(moq_loc_metadata_t, marking, 25, 25, 25);
PIN_AT(moq_loc_metadata_t, audio_level, 29, 29, 29);
PIN_AT(moq_loc_metadata_t, reserved, 30, 30, 30);
PIN_AT(moq_loc_metadata_t, video_config, 32, 32, 32);
PIN_AT(moq_loc_metadata_t, audio_config, 48, 40, 40);
PIN_SIZE(moq_loc_metadata_t, 64, 48, 48);
PIN_AT(moq_loc_ext_t, struct_size, 0, 0, 0);
PIN_AT(moq_loc_ext_t, present, 4, 4, 4);
PIN_AT(moq_loc_ext_t, codec_string, 8, 8, 8);
PIN_SIZE(moq_loc_ext_t, 24, 16, 16);
_Static_assert(MOQ_LOC_EXT_V0_SIZE == ABI_PICK(24, 16, 16), "extension v0 extent");
#endif
#ifdef ABI_HAVE_ENDPOINT
/* The SETUP token pair and the certificate callback pair start at the
 * sizeof through handshake_timeout_us. */
PIN_AT(moq_endpoint_cfg_t, setup_auth_tokens, 144,
       84 - ABI_ENDPOINT_ENUM_SHIFT, 88 - 2 * ABI_ENDPOINT_ENUM_SHIFT);
PIN_AT(moq_endpoint_cfg_t, setup_auth_token_count, 152,
       88 - ABI_ENDPOINT_ENUM_SHIFT, 92 - 2 * ABI_ENDPOINT_ENUM_SHIFT);
PIN_AT(moq_endpoint_cfg_t, verify_certificate, 160,
       92 - ABI_ENDPOINT_ENUM_SHIFT, 96 - 2 * ABI_ENDPOINT_ENUM_SHIFT);
PIN_AT(moq_endpoint_cfg_t, verify_certificate_ctx, 168,
       96 - ABI_ENDPOINT_ENUM_SHIFT, 100 - 2 * ABI_ENDPOINT_ENUM_SHIFT);
/* The URI fields start at the sizeof through verify_certificate_ctx. */
PIN_AT(moq_endpoint_cfg_t, uri_mode, 176,
       100 - ABI_ENDPOINT_ENUM_SHIFT, 104 - 2 * ABI_ENDPOINT_ENUM_SHIFT);
PIN_AT(moq_endpoint_cfg_t, preferred_version, 180,
       104 - ABI_ENDPOINT_ENUM_SHIFT, 108 - 2 * ABI_ENDPOINT_ENUM_SHIFT);
PIN_AT(moq_endpoint_cfg_t, accept_uri, 184,
       108 - ABI_ENDPOINT_ENUM_SHIFT, 112 - 2 * ABI_ENDPOINT_ENUM_SHIFT);
PIN_AT(moq_endpoint_cfg_t, accept_uri_ctx, 192,
       112 - ABI_ENDPOINT_ENUM_SHIFT, 116 - 2 * ABI_ENDPOINT_ENUM_SHIFT);
/* The adapter queue bound starts at the sizeof through accept_uri_ctx. */
PIN_AT(moq_endpoint_cfg_t, send_queue_cap_bytes, 200,
       116 - ABI_ENDPOINT_ENUM_SHIFT, 120 - 2 * ABI_ENDPOINT_ENUM_SHIFT);
/* The QUIC idle timeout starts at the sizeof through send_queue_cap_bytes;
 * the final uint64_t alignment pads it on LP64 and 32-bit ARM. */
PIN_AT(moq_endpoint_cfg_t, idle_timeout_ms, 208,
       124 - ABI_ENDPOINT_ENUM_SHIFT, 128 - 2 * ABI_ENDPOINT_ENUM_SHIFT);
/* The session terminal wait follows idle_timeout_ms, padded to the uint64_t
 * alignment of the target. */
PIN_AT(moq_endpoint_cfg_t, done_wait_timeout_us, 216,
       128 - ABI_ENDPOINT_ENUM_SHIFT, 136 - 2 * ABI_ENDPOINT_ENUM_SHIFT);
/* done_wait_exact starts at the sizeof through done_wait_timeout_us. */
PIN_AT(moq_endpoint_cfg_t, done_wait_exact, 224,
       136 - ABI_ENDPOINT_ENUM_SHIFT, 144 - 2 * ABI_ENDPOINT_ENUM_SHIFT);
/* The reserved slot covers the tail padding after done_wait_exact, so the TLS
 * group pair starts at the sizeof through done_wait_exact on LP64 and 32-bit
 * ARM, and four bytes past it on i386. */
PIN_AT(moq_endpoint_cfg_t, _reserved_tls_group, 225,
       137 - ABI_ENDPOINT_ENUM_SHIFT, 145 - 2 * ABI_ENDPOINT_ENUM_SHIFT);
PIN_AT(moq_endpoint_cfg_t, has_preferred_tls_group, 232,
       144 - ABI_ENDPOINT_ENUM_SHIFT, 152 - 2 * ABI_ENDPOINT_ENUM_SHIFT);
PIN_AT(moq_endpoint_cfg_t, preferred_tls_group, 234,
       146 - ABI_ENDPOINT_ENUM_SHIFT, 154 - 2 * ABI_ENDPOINT_ENUM_SHIFT);
PIN_SIZE(moq_endpoint_cfg_t, 240,
         148 - ABI_ENDPOINT_ENUM_SHIFT, 160 - 2 * ABI_ENDPOINT_ENUM_SHIFT);
#endif

#ifdef ABI_HAVE_MEDIA_RECEIVER
/* The v0 event ends after config_generation; the UPDATE_OK block follows
 * the reserved spacer: at the old sizeof on LP64, past it on 32-bit. */
PIN_AT(moq_media_track_event_t, desc, 16, 12, 12);
PIN_AT(moq_media_track_event_t, config_generation, 24, 16, 16);
PIN_AT(moq_media_track_event_t, _reserved_track_ev, 28, 20, 20);
PIN_AT(moq_media_track_event_t, has_largest, 32, 24, 24);
PIN_AT(moq_media_track_event_t, largest_group, 40, 28, 32);
PIN_THROUGH(moq_media_track_event_t, _reserved_local_failure, 104, 84, 96, 8, 4, 8);
PIN_AFTER(moq_media_track_event_t, _reserved_local_failure, initiating_request_id);
PIN_AT(moq_media_track_event_t, initiating_request_id, 104, 84, 96);
PIN_AT(moq_media_track_event_t, fill_reason, 112, 92, 104);
PIN_AT(moq_media_track_event_t, fill_error_domain, 116, 96, 108);
PIN_AT(moq_media_track_event_t, fill_error_code, 120, 100, 112);
PIN_THROUGH(moq_media_track_event_t, fill_error_code, 128, 108, 120, 8, 4, 8);
PIN_AFTER(moq_media_track_event_t, fill_error_code, delivery_origin);
PIN_AT(moq_media_track_event_t, delivery_origin, 128, 108, 120);
PIN_AT(moq_media_track_event_t, _reserved_delivery, 132, 112, 124);
PIN_AT(moq_media_track_event_t, delivery_initiating_request_id, 136, 116, 128);
PIN_THROUGH(moq_media_track_event_t, delivery_initiating_request_id,
            144, 124, 136, 8, 4, 8);
PIN_AFTER(moq_media_track_event_t, delivery_initiating_request_id,
          fill_unreported_loss_causes);
PIN_AT(moq_media_track_event_t, fill_unreported_loss_causes, 144, 124, 136);
PIN_AT(moq_media_track_event_t, _reserved_fill_loss, 148, 128, 140);
PIN_AT(moq_media_track_event_t, fill_unreported_loss_group, 152, 132, 144);
PIN_AT(moq_media_track_event_t, fill_unreported_loss_object, 160, 140, 152);
PIN_THROUGH(moq_media_track_event_t, fill_unreported_loss_object,
            168, 148, 160, 8, 4, 8);
PIN_AFTER(moq_media_track_event_t, fill_unreported_loss_object, has_done_status);
PIN_AT(moq_media_track_event_t, has_done_status, 168, 148, 160);
PIN_AT(moq_media_track_event_t, done_status, 176, 156, 168);
/* The replacement block starts at the complete sizeof through done_status,
 * which ends with no tail padding. */
PIN_THROUGH(moq_media_track_event_t, done_status, 184, 164, 176, 8, 4, 8);
PIN_AFTER(moq_media_track_event_t, done_status, replaces);
PIN_AT(moq_media_track_event_t, replaces, 184, 164, 176);
PIN_AT(moq_media_track_event_t, replaced_by, 192, 168, 180);
PIN_SIZE(moq_media_track_event_t, 200, 172, 184);
#endif
#ifdef ABI_HAVE_SIM
PIN_AT(moq_simpair_cfg_t, server_defer_subscription_updates, 168, 136, 152);
PIN_AT(moq_simpair_cfg_t, client_defer_subscription_updates, 169, 137, 153);
PIN_AT(moq_simpair_cfg_t, _reserved_cfg_tail, 172, 140, 156);
PIN_AT(moq_simpair_cfg_t, client_max_data_streams, 176, 144, 160);
PIN_THROUGH(moq_simpair_cfg_t, client_max_data_streams, 184, 148, 168, 8, 4, 8);
PIN_AFTER(moq_simpair_cfg_t, client_max_data_streams, client_cluster_hop_id);
PIN_SIZE(moq_simpair_cfg_t, 224, 184, 208);
#endif
#ifdef ABI_HAVE_RELAY
PIN_AT(moqr_bind_cfg_t, fill_timeout_default_ms, 88, 64, 64);
PIN_AT(moqr_bind_cfg_t, fill_timeout_max_ms, 96, 72, 72);
PIN_SIZE(moqr_bind_cfg_t, 104, 80, 80);
/* max_sources, the last member, lands in the tail padding on the data
 * models whose uint64_t aligns to 8; on i686 it grows the struct by 4. */
PIN_AT(moqr_core_relay_cfg_t, max_sources, 164, 132, 140);
PIN_SIZE(moqr_core_relay_cfg_t, 168, 136, 144);
/* The resolved limits: fourteen 32-bit counts, then the 64-bit fetch pin
 * budget, which matches the per-track log budget's width. */
PIN_AT(moqr_core_limits_t, max_sources, 52, 52, 52);
PIN_AT(moqr_core_limits_t, fetch_pin_bytes, 56, 56, 56);
PIN_SIZE(moqr_core_limits_t, 64, 64, 64);
PIN_AT(moqr_shards_cfg_t, struct_size, 0, 0, 0);
PIN_AT(moqr_shards_cfg_t, alloc, 8, 4, 4);
PIN_AT(moqr_shards_cfg_t, shards, 16, 8, 8);
PIN_AT(moqr_shards_cfg_t, trace_ring_records, 20, 12, 12);
PIN_AT(moqr_shards_cfg_t, placement, 24, 16, 16);
PIN_AT(moqr_shards_cfg_t, permute_seed, 32, 20, 24);
/* The core and binding templates, borrowed by pointer. */
PIN_AT(moqr_shards_cfg_t, core_cfg, 40, 28, 32);
PIN_AT(moqr_shards_cfg_t, bind_cfg, 48, 32, 36);
PIN_AT(moqr_shards_cfg_t, mailbox_entries, 56, 36, 40);
PIN_AT(moqr_shards_cfg_t, journal_entries, 60, 40, 44);
PIN_AT(moqr_shards_cfg_t, pending_demand_entries, 64, 44, 48);
PIN_AT(moqr_shards_cfg_t, live_visibility, 68, 48, 52);
PIN_AT(moqr_shards_cfg_t, demand_channel_entries, 72, 52, 56);
PIN_AT(moqr_shards_cfg_t, admit_remote_demand, 76, 56, 60);
PIN_AT(moqr_shards_cfg_t, demand_channel_bytes, 80, 60, 64);
PIN_AT(moqr_shards_cfg_t, pump_turn_messages, 88, 68, 72);
PIN_AT(moqr_shards_cfg_t, pump_turn_bytes, 96, 72, 80);
PIN_AT(moqr_shards_cfg_t, pump_subgroup_slots, 104, 80, 88);
PIN_AT(moqr_shards_cfg_t, cluster_enabled, 108, 84, 92);
PIN_AT(moqr_shards_cfg_t, cluster_hop_id, 112, 88, 96);
PIN_AT(moqr_shards_cfg_t, max_cluster_routes, 120, 96, 104);
PIN_AT(moqr_shards_cfg_t, max_cluster_hops, 124, 100, 108);
PIN_THROUGH(moqr_shards_cfg_t, max_cluster_hops, 128, 104, 112, 8, 4, 8);
PIN_SIZE(moqr_shards_cfg_t, 128, 104, 112);
PIN_AT(moqr_subscribe_req_t, _reserved_range_end_holds, 92, 68, 76);
PIN_AT(moqr_subscribe_req_t, range_end_holds, 96, 72, 80);
PIN_THROUGH(moqr_subscribe_req_t, range_end_holds, 104, 76, 88, 8, 4, 8);
PIN_AFTER(moqr_subscribe_req_t, range_end_holds, location);
PIN_AT(moqr_subscribe_req_t, _reserved_location, 100, 76, 84);
PIN_AT(moqr_subscribe_req_t, location, 104, 80, 88);
/* The rendezvous pair starts past the layout through location (its tail
 * padding included), deadline first. */
PIN_AT(moqr_subscribe_req_t, rendezvous_deadline_us, 112, 84, 96);
PIN_AT(moqr_subscribe_req_t, rendezvous, 120, 92, 104);
PIN_SIZE(moqr_subscribe_req_t, 128, 96, 112);
PIN_AT(moqr_fetch_req_t, report_gaps, 88, 68, 72);
PIN_AT(moqr_fetch_req_t, report_unknown, 89, 69, 73);
/* The range form starts past the layout through report_unknown, so no field
 * of it sits in that layout's tail padding. */
PIN_AT(moqr_fetch_req_t, relative_start, 96, 72, 80);
PIN_AT(moqr_fetch_req_t, range_form, 104, 80, 88);
PIN_AT(moqr_fetch_req_t, report_pending, 108, 84, 92);
PIN_SIZE(moqr_fetch_req_t, 112, 88, 96);
PIN_AT(moqr_park_req_t, sub_forward_off, 112, 80, 88);
PIN_AT(moqr_park_req_t, sub_rendezvous_deadline_us, 120, 84, 96);
PIN_AT(moqr_park_req_t, sub_rendezvous, 128, 92, 104);
PIN_SIZE(moqr_park_req_t, 136, 96, 112);
PIN_AT(moqr_tracks_req_t, struct_size, 0, 0, 0);
PIN_AT(moqr_tracks_req_t, prefix, 8, 4, 4);
PIN_AT(moqr_tracks_req_t, cookie, 24, 12, 16);
PIN_AT(moqr_tracks_req_t, forward, 32, 20, 24);
PIN_AT(moqr_tracks_req_t, include_properties, 33, 21, 25);
PIN_AT(moqr_tracks_req_t, group_order, 36, 24, 28);
PIN_AT(moqr_tracks_req_t, held, 40, 28, 32);
PIN_SIZE(moqr_tracks_req_t, 48, 32, 40);
PIN_AT(moqr_discovery_t, struct_size, 0, 0, 0);
PIN_AT(moqr_discovery_t, cookie, 8, 4, 8);
PIN_AT(moqr_discovery_t, ns_parts, 48, 36, 40);
PIN_AT(moqr_discovery_t, name, 560, 292, 296);
PIN_AT(moqr_discovery_t, group_order, 584, 308, 312);
PIN_AT(moqr_discovery_t, largest_object, 600, 324, 328);
PIN_AT(moqr_discovery_t, authorized, 608, 332, 336);
PIN_AT(moqr_discovery_t, input_gen, 612, 336, 340);
PIN_SIZE(moqr_discovery_t, 616, 340, 344);
_Static_assert(MOQR_DISCOVERY_V0_SIZE == ABI_PICK(608, 332, 336),
               "MOQR_DISCOVERY_V0_SIZE: frozen");
#endif
#ifdef ABI_HAVE_MVFST
PIN_AT(moq_mvfst_managed_cfg_t, _reserved_target, 192, 120, 124);
PIN_AT(moq_mvfst_managed_cfg_t, target, 200, 124, 128);
PIN_AT(moq_mvfst_managed_cfg_t, _reserved_keep_alive, 208, 128, 132);
PIN_AT(moq_mvfst_managed_cfg_t, keep_alive_interval_ms, 212, 132, 136);
PIN_SIZE(moq_mvfst_managed_cfg_t, 216, 136, 144);
#endif
#ifdef ABI_HAVE_PROXYGEN
PIN_AT(moq_proxygen_wt_managed_cfg_t, target, 136, 76, 80);
PIN_AT(moq_proxygen_wt_managed_cfg_t, _reserved_keep_alive, 144, 80, 84);
PIN_AT(moq_proxygen_wt_managed_cfg_t, keep_alive_interval_ms, 148, 84, 88);
PIN_SIZE(moq_proxygen_wt_managed_cfg_t, 152, 88, 96);
#endif

/* -- New structs with a frozen v0 layout -------------------------------- *
 * A consuming call measures a caller's struct_size against these, so they
 * never change; an appended field starts at or past them. */

#define PIN_V0(V0, s64, s32a4, s32a8)                                         \
    _Static_assert((V0) == ABI_PICK(s64, s32a4, s32a8), #V0 ": frozen")
PIN_V0(MOQ_PUBLISH_STATE_CFG_V0_SIZE, 16, 12, 12);
PIN_V0(MOQ_ACCEPT_SUBSCRIPTION_UPDATE_CFG_V0_SIZE, 16, 12, 16);
PIN_V0(MOQ_REJECT_SUBSCRIPTION_UPDATE_CFG_V0_SIZE, 40, 28, 32);
PIN_V0(MOQ_LOCATION_FILTER_CFG_V0_SIZE, 48, 48, 48);
/* The sized draft-18 SETUP options codec record (tooling tier): struct_size
 * leads and v0 is frozen through `authority`. Both codec calls measure the
 * caller's allocation against MOQ_D18_SETUP_OPTS_V0_SIZE. */
PIN_AT(moq_d18_setup_opts_t, struct_size, 0, 0, 0);
PIN_AT(moq_d18_setup_opts_t, has_path, 4, 4, 4);
PIN_AT(moq_d18_setup_opts_t, max_auth_token_cache_size, 8, 8, 8);
PIN_AT(moq_d18_setup_opts_t, auth_token_count, 16, 16, 16);
PIN_AT(moq_d18_setup_opts_t, auth_tokens, 24, 20, 24);
PIN_AT(moq_d18_setup_opts_t, path, 664, 468, 536);
PIN_AT(moq_d18_setup_opts_t, authority, 680, 476, 544);
PIN_SIZE(moq_d18_setup_opts_t, 696, 484, 552);
PIN_V0(MOQ_D18_SETUP_OPTS_V0_SIZE, 696, 484, 552);
PIN_AT(moq_publish_state_cfg_t, filter, 8, 8, 8);
PIN_AT(moq_sub_fill_item_t, struct_size, 0, 0, 0);
PIN_AT(moq_sub_fill_item_t, kind, 4, 4, 4);
PIN_AT(moq_sub_fill_item_t, request, 8, 8, 8);
PIN_AT(moq_sub_fill_item_t, track, 16, 16, 16);
PIN_AT(moq_sub_fill_item_t, initiating_request_id, 24, 20, 24);
PIN_AT(moq_sub_fill_item_t, u, 32, 28, 32);
PIN_AT(moq_sub_fill_item_t, u.object.payload, 64, 56, 60);
PIN_AT(moq_sub_fill_item_t, u.object.properties, 72, 60, 64);
PIN_SIZE(moq_sub_fill_item_t, 80, 64, 72);
PIN_V0(MOQ_SUB_FILL_ITEM_V0_SIZE, 80, 64, 72);
PIN_AT(moq_sub_local_failure_t, struct_size, 0, 0, 0);
PIN_AT(moq_sub_local_failure_t, owner_kind, 4, 4, 4);
PIN_AT(moq_sub_local_failure_t, local_result, 8, 8, 8);
PIN_AT(moq_sub_local_failure_t, reserved, 12, 12, 12);
PIN_AT(moq_sub_local_failure_t, track, 16, 16, 16);
PIN_AT(moq_sub_local_failure_t, fetch, 24, 20, 20);
PIN_AT(moq_sub_local_failure_t, fill, 32, 24, 24);
PIN_AT(moq_sub_local_failure_t, initiating_request_id, 40, 32, 32);
PIN_SIZE(moq_sub_local_failure_t, 48, 40, 40);
PIN_V0(MOQ_SUB_LOCAL_FAILURE_V0_SIZE, 48, 40, 40);
_Static_assert(sizeof(((moq_sub_local_failure_t *)0)->owner_kind) == 4,
               "local failure kind is enum-mode independent");
_Static_assert(sizeof(((moq_sub_local_failure_t *)0)->local_result) == 4,
               "local result has signed 32-bit storage");
/* A fetch request's FETCH_OK result: v0 is the whole record. */
PIN_AT(moq_sub_fetch_result_t, struct_size, 0, 0, 0);
PIN_AT(moq_sub_fetch_result_t, flags, 4, 4, 4);
PIN_AT(moq_sub_fetch_result_t, track_properties, 8, 8, 8);
PIN_SIZE(moq_sub_fetch_result_t, 24, 16, 16);
PIN_V0(MOQ_SUB_FETCH_RESULT_V0_SIZE, 24, 16, 16);
_Static_assert(_Alignof(moq_sub_fetch_result_t) == sizeof(void *),
               "fetch result alignment");

/* -- INCLUDE_PROPERTIES and TRACK_STATUS_OK Track Properties ------------ *
 * Each request config gains the INCLUDE_PROPERTIES pair after its previous
 * last field; the TRACK_STATUS answer gains its Track Properties after
 * expires_ms. None of them starts inside the layout it extends. */
PIN_THROUGH(moq_fetch_cfg_t, fill_timeout_ms, 144, 108, 112, 8, 4, 8);
PIN_AFTER(moq_fetch_cfg_t, fill_timeout_ms, has_include_properties);
PIN_AT(moq_fetch_cfg_t, has_include_properties, 144, 108, 112);
PIN_AT(moq_fetch_cfg_t, include_properties, 145, 109, 113);
PIN_SIZE(moq_fetch_cfg_t, 152, 112, 120);
PIN_THROUGH(moq_track_status_cfg_t, auth_token_count, 56, 28, 28, 8, 4, 4);
PIN_AFTER(moq_track_status_cfg_t, auth_token_count, has_include_properties);
PIN_AT(moq_track_status_cfg_t, has_include_properties, 56, 28, 28);
PIN_AT(moq_track_status_cfg_t, include_properties, 57, 29, 29);
PIN_SIZE(moq_track_status_cfg_t, 64, 32, 32);
PIN_THROUGH(moq_accept_track_status_cfg_t, expires_ms, 40, 36, 40, 8, 4, 8);
PIN_AFTER(moq_accept_track_status_cfg_t, expires_ms, track_properties);
PIN_AT(moq_accept_track_status_cfg_t, track_properties, 40, 36, 40);
PIN_SIZE(moq_accept_track_status_cfg_t, 56, 44, 48);

/* The publisher track's Track Properties and DYNAMIC_GROUPS follow a
 * never-read reservation past the layout that ends at monotonic_groups; the
 * new-group callback pair follows the fill callbacks. */
PIN_THROUGH(moq_pub_track_cfg_t, monotonic_groups, 72, 44, 48, 8, 4, 8);
PIN_AFTER(moq_pub_track_cfg_t, monotonic_groups, track_properties);
PIN_AT(moq_pub_track_cfg_t, track_properties, 72, 48, 48);
PIN_AT(moq_pub_track_cfg_t, dynamic_groups, 88, 56, 56);
PIN_THROUGH(moq_pub_track_cfg_t, dynamic_groups, 96, 60, 64, 8, 4, 8);
PIN_AFTER(moq_pub_track_cfg_t, dynamic_groups, namespace_auth_tokens);
PIN_AT(moq_pub_track_cfg_t, namespace_auth_tokens, 96, 60, 64);
PIN_AT(moq_pub_track_cfg_t, namespace_auth_token_count, 104, 64, 68);
PIN_THROUGH(moq_pub_track_cfg_t, namespace_auth_token_count, 112, 68, 72, 8, 4, 8);
PIN_AFTER(moq_pub_track_cfg_t, namespace_auth_token_count, group_order);
PIN_AT(moq_pub_track_cfg_t, group_order, 112, 68, 72);
PIN_SIZE(moq_pub_track_cfg_t, 120, 72, 80);
PIN_THROUGH(moq_sub_joining_fetch_cfg_t, subscriber_priority, 40, 28, 32, 8, 4, 8);
PIN_AFTER(moq_sub_joining_fetch_cfg_t, subscriber_priority, auth_tokens);
PIN_AT(moq_sub_joining_fetch_cfg_t, auth_tokens, 40, 28, 32);
PIN_AT(moq_sub_joining_fetch_cfg_t, auth_token_count, 48, 32, 36);
PIN_SIZE(moq_sub_joining_fetch_cfg_t, 56, 36, 40);
PIN_V0(MOQ_SUB_JOINING_FETCH_CFG_V0_SIZE, 40, 28, 32);
PIN_AT(moq_pub_new_group_request_info_t, requested_group, 8, 8, 8);
PIN_AT(moq_pub_new_group_request_info_t, current_group, 16, 16, 16);
PIN_SIZE(moq_pub_new_group_request_info_t, 24, 24, 24);

#ifdef ABI_HAVE_MEDIA_RECEIVER
PIN_AFTER(moq_media_receiver_stats_t, catalog_complete, tracks_malformed);
/* The catalog-revision block starts at the complete sizeof through
 * tracks_malformed, which ends with no tail padding. */
PIN_AFTER(moq_media_receiver_stats_t, tracks_malformed, catalog_revision);
_Static_assert(offsetof(moq_media_receiver_stats_t, catalog_revision) ==
               ABI_SIZEOF_THROUGH(moq_media_receiver_stats_t, tracks_malformed),
               "moq_media_receiver_stats_t: catalog_revision at the old sizeof");
_Static_assert(offsetof(moq_media_receiver_stats_t, objects_decompressed) ==
               offsetof(moq_media_receiver_stats_t, catalog_revision) + 8,
               "moq_media_receiver_stats_t: reserved slot after catalog_revision");
/* The LOCMAF counters start at the complete sizeof through
 * loc_order_forced and end the record. */
_Static_assert(offsetof(moq_media_receiver_stats_t, locmaf_objects_rebuilt) ==
               offsetof(moq_media_receiver_stats_t, loc_order_forced) + 8,
               "moq_media_receiver_stats_t: LOCMAF block at the old sizeof");
_Static_assert(MOQ_MEDIA_RECEIVER_STATS_SIZE_THROUGH_LOCMAF ==
               offsetof(moq_media_receiver_stats_t, locmaf_objects_rebuilt) + 6 * 8,
               "moq_media_receiver_stats_t: six LOCMAF counters");
_Static_assert(sizeof(moq_media_receiver_stats_t) ==
               MOQ_MEDIA_RECEIVER_STATS_SIZE_THROUGH_LOCMAF,
               "moq_media_receiver_stats_t: ends at locmaf_resets");
/* The receiver companion starts at the complete sizeof through the MPEG2TS
 * block (104 LP64, 72 i386, 80 ARM; i386 short enums shift it by 4), never
 * in that layout's tail padding. */
#define ABI_RECEIVER_ENUM_SHIFT (sizeof(moq_media_time_mode_t) < 4 ? 4 : 0)
PIN_THROUGH(moq_media_receiver_cfg_t, mpeg2ts_join_psi,
            104, 72 - ABI_RECEIVER_ENUM_SHIFT, 80, 8, 4, 8);
PIN_AFTER(moq_media_receiver_cfg_t, mpeg2ts_join_psi, companion_profile);
PIN_AT(moq_media_receiver_cfg_t, companion_profile,
       104, 72 - ABI_RECEIVER_ENUM_SHIFT, 80);
/* The stream-terminal block starts at the complete sizeof through
 * companion_profile (112 LP64, 76 i386, 88 ARM), past its tail padding,
 * which the reserved spacer covers. */
PIN_THROUGH(moq_media_receiver_cfg_t, companion_profile,
            112, 76 - ABI_RECEIVER_ENUM_SHIFT, 88, 8, 4, 8);
PIN_AFTER(moq_media_receiver_cfg_t, companion_profile, max_stream_terminals);
PIN_AT(moq_media_receiver_cfg_t, max_stream_terminals,
       112, 80 - ABI_RECEIVER_ENUM_SHIFT, 88);
PIN_AT(moq_media_receiver_cfg_t, surface_stream_terminals,
       116, 84 - ABI_RECEIVER_ENUM_SHIFT, 92);
PIN_THROUGH(moq_media_receiver_cfg_t, surface_stream_terminals,
            120, 88 - ABI_RECEIVER_ENUM_SHIFT, 96, 8, 4, 8);
PIN_AFTER(moq_media_receiver_cfg_t, surface_stream_terminals, resource_auth);
PIN_AT(moq_media_receiver_cfg_t, resource_auth,
       120, 88 - ABI_RECEIVER_ENUM_SHIFT, 96);
/* The per-track fetch bound starts at the complete sizeof through
 * resource_auth (128 LP64, 92 i386, 104 ARM), past its tail padding, which
 * the reserved spacer covers (none on LP64 and i386, four bytes on ARM). */
PIN_THROUGH(moq_media_receiver_cfg_t, resource_auth,
            128, 92 - ABI_RECEIVER_ENUM_SHIFT, 104, 8, 4, 8);
PIN_AFTER(moq_media_receiver_cfg_t, resource_auth, max_fetches_per_track);
PIN_AT(moq_media_receiver_cfg_t, _reserved_auth,
       128, 92 - ABI_RECEIVER_ENUM_SHIFT, 100);
PIN_AT(moq_media_receiver_cfg_t, max_fetches_per_track,
       132, 96 - ABI_RECEIVER_ENUM_SHIFT, 104);
/* The join-now switch starts at the complete sizeof through
 * max_fetches_per_track (136 LP64, 100 i386, 112 ARM), aligned as uint64_t. */
PIN_THROUGH(moq_media_receiver_cfg_t, max_fetches_per_track,
            136, 100 - ABI_RECEIVER_ENUM_SHIFT, 112, 8, 4, 8);
PIN_AFTER(moq_media_receiver_cfg_t, max_fetches_per_track, mpeg2ts_join_now);
PIN_AT(moq_media_receiver_cfg_t, mpeg2ts_join_now,
       136, 100 - ABI_RECEIVER_ENUM_SHIFT, 112);
PIN_SIZE(moq_media_receiver_cfg_t, 144, 104 - ABI_RECEIVER_ENUM_SHIFT, 120);
/* A standalone fetch's range: four uint64_t after struct_size (4-aligned on
 * i386), then the priority pair; the v0 floor ends at subscriber_priority. */
PIN_AT(moq_media_fetch_cfg_t, start_group, 8, 4, 8);
PIN_AT(moq_media_fetch_cfg_t, start_object, 16, 12, 16);
PIN_AT(moq_media_fetch_cfg_t, end_group, 24, 20, 24);
PIN_AT(moq_media_fetch_cfg_t, end_object, 32, 28, 32);
PIN_AT(moq_media_fetch_cfg_t, has_subscriber_priority, 40, 36, 40);
PIN_AT(moq_media_fetch_cfg_t, subscriber_priority, 41, 37, 41);
PIN_THROUGH(moq_media_fetch_cfg_t, subscriber_priority, 48, 40, 48, 8, 4, 8);
PIN_SIZE(moq_media_fetch_cfg_t, 48, 40, 48);
PIN_V0(MOQ_MEDIA_FETCH_CFG_V0_SIZE, 42, 38, 42);
/* The descriptor's prefix: the common decoder spans, then the borrowed
 * pointer to the parsed CMAF record, through the is_live floor. */
PIN_AT(moq_media_track_desc_t, codec_config, 112, 64, 64);
PIN_AT(moq_media_track_desc_t, init_data, 128, 72, 72);
PIN_AT(moq_media_track_desc_t, cmaf, 144, 80, 80);
PIN_AT(moq_media_track_desc_t, is_live, 408, 276, 288);
_Static_assert(MOQ_MEDIA_TRACK_DESC_V0_SIZE == ABI_PICK(409, 277, 289),
               "moq_media_track_desc_t: v0 floor");
PIN_AFTER(moq_media_track_desc_t, is_live, extensions);
/* The descriptor's render-group block starts at the complete sizeof
 * through alt_group. */
PIN_THROUGH(moq_media_track_desc_t, alt_group, 440, 300, 312, 8, 4, 8);
PIN_AFTER(moq_media_track_desc_t, alt_group, has_render_group);
PIN_AT(moq_media_track_desc_t, has_render_group, 440, 300, 312);
PIN_AT(moq_media_track_desc_t, render_group, 444, 304, 316);
PIN_AT(moq_media_track_desc_t, has_label, 448, 308, 320);
/* The init-source block starts at the complete sizeof through has_label. */
PIN_THROUGH(moq_media_track_desc_t, has_label, 456, 312, 328, 8, 4, 8);
PIN_AFTER(moq_media_track_desc_t, has_label, init_property_type);
PIN_AT(moq_media_track_desc_t, init_property_type, 456, 312, 328);
PIN_AT(moq_media_track_desc_t, init_source, 464, 320, 336);
PIN_AT(moq_media_track_desc_t, config_generation, 468, 324, 340);
PIN_SIZE(moq_media_track_desc_t, 472, 328, 344);
/* The parsed CMAF record grows on its own: sample_entry starts at the v0
 * floor through default_kid, which leaves no tail padding behind. */
PIN_THROUGH(moq_cmaf_init_info_t, default_kid, 96, 64, 64, 8, 4, 4);
_Static_assert(MOQ_CMAF_INIT_INFO_V0_SIZE == ABI_PICK(96, 64, 64),
               "moq_cmaf_init_info_t: v0 floor");
PIN_AFTER(moq_cmaf_init_info_t, default_kid, sample_entry);
PIN_AT(moq_cmaf_init_info_t, sample_entry, 96, 64, 64);
/* The released sizes are capability extents: LP64's old sizeof (104) is the
 * extent through the reserved word that names its tail padding, and ILP32's
 * (68) is the extent through sample_entry, which had none. The header-facts
 * block starts past both. */
_Static_assert(MOQ_CMAF_INIT_INFO_SIZE_THROUGH_SAMPLE_ENTRY == ABI_PICK(100, 68, 68),
               "moq_cmaf_init_info_t: extent through sample_entry");
_Static_assert(MOQ_CMAF_INIT_INFO_SIZE_THROUGH_RESERVED == ABI_PICK(104, 72, 72),
               "moq_cmaf_init_info_t: extent through the reserved word");
PIN_AT(moq_cmaf_init_info_t, _reserved_sample_entry, 100, 68, 68);
PIN_AT(moq_cmaf_init_info_t, trak_count, 104, 72, 72);
PIN_AT(moq_cmaf_init_info_t, has_trex, 108, 76, 76);
PIN_AT(moq_cmaf_init_info_t, trex_default_sample_description_index, 112, 80, 80);
PIN_AT(moq_cmaf_init_info_t, trex_default_sample_flags, 124, 92, 92);
PIN_AT(moq_cmaf_init_info_t, tenc_version, 128, 96, 96);
PIN_AT(moq_cmaf_init_info_t, default_skip_byte_block, 130, 98, 98);
PIN_AT(moq_cmaf_init_info_t, default_constant_iv, 136, 100, 100);
_Static_assert(MOQ_CMAF_INIT_INFO_SIZE_THROUGH_CONSTANT_IV == ABI_PICK(152, 108, 108),
               "moq_cmaf_init_info_t: extent through default_constant_iv");
/* The edit-list block starts where default_constant_iv ends, with no tail
 * padding before it on any data model, and ends the struct. */
PIN_AT(moq_cmaf_init_info_t, handler_type, 152, 108, 108);
PIN_AT(moq_cmaf_init_info_t, has_edit_list, 156, 112, 112);
_Static_assert(MOQ_CMAF_INIT_INFO_SIZE_THROUGH_EDIT_LIST == ABI_PICK(160, 116, 116),
               "moq_cmaf_init_info_t: extent through _reserved_edit_list");
PIN_SIZE(moq_cmaf_init_info_t, 160, 116, 116);
PIN_AT(moq_media_receiver_info_t, max_bytes, 16, 16, 16);
PIN_AT(moq_media_receiver_info_t, companion_profile, 28, 28, 28);
PIN_AT(moq_media_receiver_info_t, track_events_polled, 40, 40, 40);
PIN_SIZE(moq_media_receiver_info_t, 48, 48, 48);
PIN_AT(moq_media_stream_terminal_t, track, 8, 8, 8);
PIN_AT(moq_media_stream_terminal_t, group_id, 16, 12, 16);
PIN_AT(moq_media_stream_terminal_t, object_id, 32, 28, 32);
PIN_AT(moq_media_stream_terminal_t, last_group_id, 40, 36, 40);
PIN_AT(moq_media_stream_terminal_t, error_code, 48, 44, 48);
PIN_AT(moq_media_stream_terminal_t, has_last_object, 56, 52, 56);
PIN_AT(moq_media_stream_terminal_t, delivery_origin, 60, 56, 60);
PIN_AT(moq_media_stream_terminal_t, last_object_id, 64, 60, 64);
PIN_AT(moq_media_stream_terminal_t, cut_object_id, 72, 68, 72);
PIN_AT(moq_media_stream_terminal_t, initiating_request_id, 80, 76, 80);
PIN_SIZE(moq_media_stream_terminal_t, 88, 84, 88);
/* The event Object: its V0 size ends at the last owned reference. */
PIN_AT(moq_media_event_object_t, track, 8, 4, 4);
PIN_AT(moq_media_event_object_t, group_id, 16, 8, 8);
PIN_AT(moq_media_event_object_t, object_id, 24, 16, 16);
PIN_AT(moq_media_event_object_t, payload, 32, 24, 24);
PIN_AT(moq_media_event_object_t, payload_ref, 48, 32, 32);
PIN_AT(moq_media_event_object_t, has_event_timeline_header, 56, 36, 36);
PIN_AT(moq_media_event_object_t, event_timeline_header, 64, 40, 40);
PIN_AT(moq_media_event_object_t, event_timeline_header_ref, 80, 48, 48);
PIN_SIZE(moq_media_event_object_t, 88, 52, 56);
_Static_assert(MOQ_MEDIA_EVENT_OBJECT_V0_SIZE == ABI_PICK(88, 52, 52),
               "moq_media_event_object_t: V0 size");
/* The other appends after the MPEG2TS fields start past the complete
 * sizeof of the layout before them. */
PIN_AFTER(moq_media_receiver_track_subscribe_cfg_t, mpeg2ts_program_number, location);
PIN_AFTER(moq_media_object_t, discontinuous, metadata);
/* The LOC-05 blocks start past the complete layouts before them. */
PIN_AFTER(moq_media_object_t, initiating_request_id, loc_ext_present);
_Static_assert(offsetof(moq_media_object_t, codec_string) ==
               offsetof(moq_media_object_t, loc_ext_present) + 8,
               "moq_media_object_t.codec_string follows its presence word");
PIN_AFTER(moq_media_parsed_object_t, metadata, loc_ext_present);
_Static_assert(offsetof(moq_media_parsed_object_t, codec_string) ==
               offsetof(moq_media_parsed_object_t, loc_ext_present) + 8,
               "moq_media_parsed_object_t.codec_string follows its presence word");
PIN_AFTER(moq_media_object_parse_cfg_t, mpeg2ts_packet_size, track_loc_ext);
PIN_AFTER(moq_media_object_parse_cfg_t, track_loc_ext, catalog_codec);
PIN_AFTER(moq_media_receiver_stats_t, reorder_refused, tracks_malformed);
#endif

#ifdef ABI_HAVE_MEDIA_SENDER
PIN_THROUGH(moq_media_sender_cfg_t, companion_profile, 184, 108, 120, 8, 4, 8);
PIN_AFTER(moq_media_sender_cfg_t, companion_profile, resource_auth);
PIN_AT(moq_media_sender_cfg_t, resource_auth, 184, 112, 120);
PIN_AFTER(moq_media_sender_cfg_t, resource_auth, has_initial_group_id);
PIN_AT(moq_media_sender_cfg_t, has_initial_group_id, 196, 120, 128);
PIN_AT(moq_media_sender_cfg_t, initial_group_id, 200, 124, 136);
/* The layout through initial_group_id ends without tail padding on every
 * target, so catalog_revision starts exactly at its sizeof; the reserved
 * bytes after it fill the new layout out to the struct's alignment. */
PIN_THROUGH(moq_media_sender_cfg_t, initial_group_id, 208, 132, 144, 8, 4, 8);
PIN_AFTER(moq_media_sender_cfg_t, initial_group_id, catalog_revision);
PIN_AT(moq_media_sender_cfg_t, catalog_revision, 208, 132, 144);
PIN_AT(moq_media_sender_cfg_t, _reserved_catalog_revision, 212, 136, 148);
/* catalog_revision's reserved bytes end at the layout's sizeof on every
 * target, so publish_paused starts exactly there. */
PIN_AFTER(moq_media_sender_cfg_t, _reserved_catalog_revision, publish_paused);
PIN_AT(moq_media_sender_cfg_t, publish_paused, 216, 140, 152);
PIN_AT(moq_media_sender_cfg_t, _reserved_publish_paused, 217, 141, 153);
/* publish_paused's reserved bytes end at that layout's sizeof on every
 * target, so publish_before_ok starts exactly there. */
PIN_AFTER(moq_media_sender_cfg_t, _reserved_publish_paused, publish_before_ok);
PIN_AT(moq_media_sender_cfg_t, publish_before_ok, 224, 148, 160);
PIN_AT(moq_media_sender_cfg_t, _reserved_publish_before_ok, 225, 149, 161);
PIN_SIZE(moq_media_sender_cfg_t, 232, 156, 168);
/* The media track's Track Properties start exactly at the sizeof of the
 * layout that ends at the MPEG2TS block (its enum members change that sizeof
 * under short enums, so the pin is relational), never in its tail padding.
 * The MPEG2TS block starts past the layout that ends at the publisher
 * priority pair, which itself starts past the layout that ends at
 * alt_group. */
PIN_AFTER(moq_media_track_cfg_t, alt_group, has_publisher_priority);
PIN_AFTER(moq_media_track_cfg_t, publisher_priority, extensions);
PIN_AFTER(moq_media_track_cfg_t, mpeg2ts_forward_before_random_access,
          track_properties);
PIN_AFTER(moq_media_track_cfg_t, mpeg2ts_forward_before_random_access,
          dynamic_groups);
PIN_AFTER(moq_media_track_cfg_t, label, group_order);
PIN_AFTER(moq_media_track_cfg_t, group_order, track_loc_ext);
/* The event track cfg: its V0 size ends at history. */
PIN_AT(moq_media_event_track_cfg_t, name, 8, 4, 4);
PIN_AT(moq_media_event_track_cfg_t, event_type, 24, 12, 12);
PIN_AT(moq_media_event_track_cfg_t, history, 40, 20, 20);
PIN_SIZE(moq_media_event_track_cfg_t, 48, 24, 24);
_Static_assert(MOQ_MEDIA_EVENT_TRACK_CFG_V0_SIZE == ABI_PICK(44, 24, 24),
               "moq_media_event_track_cfg_t: V0 size");
PIN_AFTER(moq_media_track_cfg_t, track_loc_ext, locmaf_version);
PIN_AFTER(moq_media_send_object_t, metadata, loc_ext);
_Static_assert(offsetof(moq_media_track_cfg_t, track_properties) ==
               ABI_SIZEOF_THROUGH(moq_media_track_cfg_t,
                                  mpeg2ts_forward_before_random_access),
               "moq_media_track_cfg_t.track_properties: at the MPEG2TS-era sizeof");
#endif

/* Config initializers. Each exported symbol stamps one frozen layout, named
 * here by its last field; an appended field must not move that boundary. Where
 * the consuming call accepts an older, shorter layout, that floor is pinned to
 * the field it ends before and may not exceed what the symbol stamps. */
#define PIN_INIT(T, EXTENT, last)                                              \
    _Static_assert((EXTENT) == ABI_FIELD_END(T, last),                         \
                   #T ": the initializer symbol's layout ends at " #last);     \
    _Static_assert((EXTENT) <= sizeof(T),                                      \
                   #T ": the initializer symbol's layout exceeds the struct")
#define PIN_INIT_FLOOR(T, V0, EXTENT, later)                                   \
    _Static_assert((V0) == offsetof(T, later),                                 \
                   #T ": the accepted floor ends before " #later);             \
    _Static_assert((V0) <= (EXTENT),                                           \
                   #T ": the accepted floor exceeds the symbol's stamp")
PIN_INIT(moq_accept_subscribe_cfg_t,
         MOQ_ACCEPT_SUBSCRIBE_CFG_V0_SIZE, track_properties);
PIN_INIT(moq_reject_subscribe_cfg_t,
         MOQ_REJECT_SUBSCRIBE_CFG_SIZE_THROUGH_REDIRECT, redirect);
PIN_INIT_FLOOR(moq_reject_subscribe_cfg_t,
               MOQ_REJECT_SUBSCRIBE_CFG_V0_SIZE,
               MOQ_REJECT_SUBSCRIBE_CFG_SIZE_THROUGH_REDIRECT, redirect);
PIN_INIT(moq_done_subscribe_cfg_t,
         MOQ_DONE_SUBSCRIBE_CFG_V0_SIZE, reason);
PIN_INIT(moq_accept_fetch_cfg_t,
         MOQ_ACCEPT_FETCH_CFG_SIZE_THROUGH_TRACK_PROPERTIES, track_properties);
PIN_INIT_FLOOR(moq_accept_fetch_cfg_t,
               MOQ_ACCEPT_FETCH_CFG_V0_SIZE,
               MOQ_ACCEPT_FETCH_CFG_SIZE_THROUGH_TRACK_PROPERTIES, track_properties);
PIN_INIT(moq_reject_fetch_cfg_t,
         MOQ_REJECT_FETCH_CFG_SIZE_THROUGH_REDIRECT, redirect);
PIN_INIT_FLOOR(moq_reject_fetch_cfg_t,
               MOQ_REJECT_FETCH_CFG_V0_SIZE,
               MOQ_REJECT_FETCH_CFG_SIZE_THROUGH_REDIRECT, redirect);
PIN_INIT(moq_fetch_object_cfg_t,
         MOQ_FETCH_OBJECT_CFG_V0_SIZE, properties);
PIN_INIT(moq_fetch_update_cfg_t,
         MOQ_FETCH_UPDATE_CFG_V0_SIZE, auth_token_count);
PIN_INIT(moq_request_goaway_cfg_t,
         MOQ_REQUEST_GOAWAY_CFG_V0_SIZE, timeout_ms);
PIN_INIT(moq_reject_publish_cfg_t,
         MOQ_REJECT_PUBLISH_CFG_V0_SIZE, retry_after_ms);
PIN_INIT(moq_accept_namespace_cfg_t,
         MOQ_ACCEPT_NAMESPACE_CFG_V0_SIZE, struct_size);
PIN_INIT(moq_reject_namespace_cfg_t,
         MOQ_REJECT_NAMESPACE_CFG_SIZE_THROUGH_REDIRECT, redirect);
PIN_INIT_FLOOR(moq_reject_namespace_cfg_t,
               MOQ_REJECT_NAMESPACE_CFG_V0_SIZE,
               MOQ_REJECT_NAMESPACE_CFG_SIZE_THROUGH_REDIRECT, redirect);
PIN_INIT(moq_cancel_namespace_cfg_t,
         MOQ_CANCEL_NAMESPACE_CFG_V0_SIZE, reason);
PIN_INIT(moq_reject_track_status_cfg_t,
         MOQ_REJECT_TRACK_STATUS_CFG_SIZE_THROUGH_REDIRECT, redirect);
PIN_INIT_FLOOR(moq_reject_track_status_cfg_t,
               MOQ_REJECT_TRACK_STATUS_CFG_V0_SIZE,
               MOQ_REJECT_TRACK_STATUS_CFG_SIZE_THROUGH_REDIRECT, reason);
PIN_INIT(moq_subscribe_namespace_cfg_t,
         MOQ_SUBSCRIBE_NAMESPACE_CFG_SIZE_THROUGH_AUTH_TOKEN_COUNT, auth_token_count);
PIN_INIT_FLOOR(moq_subscribe_namespace_cfg_t,
               MOQ_SUBSCRIBE_NAMESPACE_CFG_V0_SIZE,
               MOQ_SUBSCRIBE_NAMESPACE_CFG_SIZE_THROUGH_AUTH_TOKEN_COUNT, auth_tokens);
PIN_INIT(moq_accept_ns_sub_cfg_t,
         MOQ_ACCEPT_NS_SUB_CFG_V0_SIZE, struct_size);
PIN_INIT(moq_reject_ns_sub_cfg_t,
         MOQ_REJECT_NS_SUB_CFG_SIZE_THROUGH_REDIRECT, redirect);
PIN_INIT_FLOOR(moq_reject_ns_sub_cfg_t,
               MOQ_REJECT_NS_SUB_CFG_V0_SIZE,
               MOQ_REJECT_NS_SUB_CFG_SIZE_THROUGH_REDIRECT, can_retry);
PIN_INIT(moq_accept_subscribe_tracks_cfg_t,
         MOQ_ACCEPT_SUBSCRIBE_TRACKS_CFG_V0_SIZE, struct_size);
PIN_INIT(moq_reject_subscribe_tracks_cfg_t,
         MOQ_REJECT_SUBSCRIBE_TRACKS_CFG_V0_SIZE, reason);
PIN_INIT(moq_finish_publish_cfg_t,
         MOQ_FINISH_PUBLISH_CFG_V0_SIZE, reason);
PIN_INIT(moq_begin_object_cfg_t,
         MOQ_BEGIN_OBJECT_CFG_V0_SIZE, properties);
PIN_INIT(moq_pub_publish_cfg_t,
         MOQ_PUB_PUBLISH_CFG_V0_SIZE, auth_token_count);
PIN_AFTER(moq_pub_publish_cfg_t, auth_token_count, send_before_publish_ok);
PIN_AT(moq_pub_publish_cfg_t, _reserved_send_before_publish_ok, 56, 36, 36);
PIN_AT(moq_pub_publish_cfg_t, send_before_publish_ok, 60, 40, 40);
PIN_SIZE(moq_pub_publish_cfg_t, 64, 44, 48);
PIN_INIT(moq_pub_retained_group_cfg_t,
         MOQ_PUB_RETAINED_GROUP_CFG_V0_SIZE, object_count);
PIN_INIT(moq_sub_callbacks_t,
         MOQ_SUB_CALLBACKS_V0_SIZE, on_closed);
PIN_INIT(moq_sub_status_cfg_t,
         MOQ_SUB_STATUS_CFG_SIZE_THROUGH_AUTH_TOKEN_COUNT, auth_token_count);
PIN_INIT_FLOOR(moq_sub_status_cfg_t,
               MOQ_SUB_STATUS_CFG_V0_SIZE,
               MOQ_SUB_STATUS_CFG_SIZE_THROUGH_AUTH_TOKEN_COUNT, auth_tokens);
PIN_INIT(moq_sub_fetch_cfg_t,
         MOQ_SUB_FETCH_CFG_SIZE_THROUGH_AUTH_TOKEN_COUNT, auth_token_count);
PIN_INIT_FLOOR(moq_sub_fetch_cfg_t,
               MOQ_SUB_FETCH_CFG_V0_SIZE,
               MOQ_SUB_FETCH_CFG_SIZE_THROUGH_AUTH_TOKEN_COUNT, auth_tokens);

/* Config initializers against frozen declarations. cfg_init_frozen_layout.h
 * declares each config, and each record or scalar it embeds, in plain C
 * types as a binary built at that size declares it. A field that moves or
 * changes width, an embedded record or typedef that changes, a frozen size
 * that ends at a different field of that declaration, or a symbol
 * that would write past such a caller's struct breaks one of these. */
_Static_assert(sizeof(size_t) == sizeof(void *), "size_t is pointer-wide");
#define PIN_FROZEN_FIELD(T, M, f)                                              \
    _Static_assert(offsetof(T, f) == offsetof(M, f),                           \
                   #T "." #f ": moved from its frozen offset");                \
    _Static_assert(sizeof(((T *)0)->f) == sizeof(((M *)0)->f),                 \
                   #T "." #f ": changed width")
#define PIN_FROZEN_RECORD(T, M)                                                \
    _Static_assert(sizeof(T) == sizeof(M), #T ": embedded record changed size"); \
    _Static_assert(_Alignof(T) == _Alignof(M),                                 \
                   #T ": embedded record changed alignment")
#define PIN_FROZEN_EXTENT(T, M, EXTENT, last)                                  \
    _Static_assert((EXTENT) == ABI_FIELD_END(M, last),                         \
                   #T ": the symbol's size left the frozen " #last);           \
    _Static_assert((EXTENT) <= sizeof(M),                                      \
                   #T ": the symbol writes past a frozen caller's struct");    \
    _Static_assert(sizeof(T) >= sizeof(M), #T ": shrank below its frozen layout"); \
    _Static_assert(_Alignof(T) >= _Alignof(M), #T ": lost alignment")
#define PIN_FROZEN_FLOOR(T, M, V0, later)                                      \
    _Static_assert((V0) == offsetof(M, later),                                 \
                   #T ": the accepted floor left the frozen " #later)

PIN_FROZEN_FIELD(moq_bytes_t, test_frozen_bytes_t, data);
PIN_FROZEN_FIELD(moq_bytes_t, test_frozen_bytes_t, len);
PIN_FROZEN_RECORD(moq_bytes_t, test_frozen_bytes_t);
_Static_assert(sizeof(test_frozen_bytes_t) == 2 * sizeof(void *),
               "a byte span is a pointer and a length");
PIN_FROZEN_FIELD(moq_namespace_t, test_frozen_namespace_t, parts);
PIN_FROZEN_FIELD(moq_namespace_t, test_frozen_namespace_t, count);
PIN_FROZEN_RECORD(moq_namespace_t, test_frozen_namespace_t);
_Static_assert(sizeof(test_frozen_namespace_t) == 2 * sizeof(void *),
               "a namespace is a pointer and a count");
PIN_FROZEN_FIELD(moq_redirect_target_t, test_frozen_redirect_t, connect_uri);
PIN_FROZEN_FIELD(moq_redirect_target_t, test_frozen_redirect_t, track_namespace);
PIN_FROZEN_FIELD(moq_redirect_target_t, test_frozen_redirect_t, track_name);
PIN_FROZEN_RECORD(moq_redirect_target_t, test_frozen_redirect_t);
_Static_assert(sizeof(test_frozen_redirect_t) == 6 * sizeof(void *),
               "a redirect target is three two-word records");
_Static_assert(sizeof(moq_request_error_t) == sizeof(uint64_t),
               "request error code width");
_Static_assert(sizeof(moq_group_order_t) == sizeof(uint32_t), "group order width");
_Static_assert(sizeof(moq_namespace_interest_t) == sizeof(uint32_t),
               "namespace interest width");

PIN_FROZEN_FIELD(moq_accept_subscribe_cfg_t, test_frozen_accept_subscribe_cfg_t, struct_size);
PIN_FROZEN_FIELD(moq_accept_subscribe_cfg_t,
                 test_frozen_accept_subscribe_cfg_t, has_track_alias);
PIN_FROZEN_FIELD(moq_accept_subscribe_cfg_t, test_frozen_accept_subscribe_cfg_t, track_alias);
PIN_FROZEN_FIELD(moq_accept_subscribe_cfg_t, test_frozen_accept_subscribe_cfg_t, has_largest);
PIN_FROZEN_FIELD(moq_accept_subscribe_cfg_t, test_frozen_accept_subscribe_cfg_t, largest_group);
PIN_FROZEN_FIELD(moq_accept_subscribe_cfg_t,
                 test_frozen_accept_subscribe_cfg_t, largest_object);
PIN_FROZEN_FIELD(moq_accept_subscribe_cfg_t, test_frozen_accept_subscribe_cfg_t, has_expires);
PIN_FROZEN_FIELD(moq_accept_subscribe_cfg_t, test_frozen_accept_subscribe_cfg_t, expires_ms);
PIN_FROZEN_FIELD(moq_accept_subscribe_cfg_t,
                 test_frozen_accept_subscribe_cfg_t, track_properties);
PIN_FROZEN_EXTENT(moq_accept_subscribe_cfg_t, test_frozen_accept_subscribe_cfg_t,
                  MOQ_ACCEPT_SUBSCRIBE_CFG_V0_SIZE, track_properties);
PIN_FROZEN_FIELD(moq_reject_subscribe_cfg_t, test_frozen_reject_subscribe_cfg_t, struct_size);
PIN_FROZEN_FIELD(moq_reject_subscribe_cfg_t, test_frozen_reject_subscribe_cfg_t, error_code);
PIN_FROZEN_FIELD(moq_reject_subscribe_cfg_t, test_frozen_reject_subscribe_cfg_t, reason);
PIN_FROZEN_FIELD(moq_reject_subscribe_cfg_t, test_frozen_reject_subscribe_cfg_t, can_retry);
PIN_FROZEN_FIELD(moq_reject_subscribe_cfg_t,
                 test_frozen_reject_subscribe_cfg_t, retry_after_ms);
PIN_FROZEN_FIELD(moq_reject_subscribe_cfg_t, test_frozen_reject_subscribe_cfg_t, redirect);
PIN_FROZEN_EXTENT(moq_reject_subscribe_cfg_t, test_frozen_reject_subscribe_cfg_t,
                  MOQ_REJECT_SUBSCRIBE_CFG_SIZE_THROUGH_REDIRECT, redirect);
PIN_FROZEN_FLOOR(moq_reject_subscribe_cfg_t, test_frozen_reject_subscribe_cfg_t,
                 MOQ_REJECT_SUBSCRIBE_CFG_V0_SIZE, redirect);
PIN_FROZEN_FIELD(moq_done_subscribe_cfg_t, test_frozen_done_subscribe_cfg_t, struct_size);
PIN_FROZEN_FIELD(moq_done_subscribe_cfg_t, test_frozen_done_subscribe_cfg_t, status_code);
PIN_FROZEN_FIELD(moq_done_subscribe_cfg_t, test_frozen_done_subscribe_cfg_t, stream_count);
PIN_FROZEN_FIELD(moq_done_subscribe_cfg_t, test_frozen_done_subscribe_cfg_t, reason);
PIN_FROZEN_EXTENT(moq_done_subscribe_cfg_t, test_frozen_done_subscribe_cfg_t,
                  MOQ_DONE_SUBSCRIBE_CFG_V0_SIZE, reason);
PIN_FROZEN_FIELD(moq_accept_fetch_cfg_t, test_frozen_accept_fetch_cfg_t, struct_size);
PIN_FROZEN_FIELD(moq_accept_fetch_cfg_t, test_frozen_accept_fetch_cfg_t, end_of_track);
PIN_FROZEN_FIELD(moq_accept_fetch_cfg_t, test_frozen_accept_fetch_cfg_t, end_group);
PIN_FROZEN_FIELD(moq_accept_fetch_cfg_t, test_frozen_accept_fetch_cfg_t, end_object);
PIN_FROZEN_FIELD(moq_accept_fetch_cfg_t, test_frozen_accept_fetch_cfg_t, empty);
PIN_FROZEN_FIELD(moq_accept_fetch_cfg_t, test_frozen_accept_fetch_cfg_t, track_properties);
PIN_FROZEN_EXTENT(moq_accept_fetch_cfg_t, test_frozen_accept_fetch_cfg_t,
                  MOQ_ACCEPT_FETCH_CFG_SIZE_THROUGH_TRACK_PROPERTIES, track_properties);
PIN_FROZEN_FLOOR(moq_accept_fetch_cfg_t, test_frozen_accept_fetch_cfg_t,
                 MOQ_ACCEPT_FETCH_CFG_V0_SIZE, track_properties);
PIN_FROZEN_FIELD(moq_reject_fetch_cfg_t, test_frozen_reject_fetch_cfg_t, struct_size);
PIN_FROZEN_FIELD(moq_reject_fetch_cfg_t, test_frozen_reject_fetch_cfg_t, error_code);
PIN_FROZEN_FIELD(moq_reject_fetch_cfg_t, test_frozen_reject_fetch_cfg_t, reason);
PIN_FROZEN_FIELD(moq_reject_fetch_cfg_t, test_frozen_reject_fetch_cfg_t, can_retry);
PIN_FROZEN_FIELD(moq_reject_fetch_cfg_t, test_frozen_reject_fetch_cfg_t, retry_after_ms);
PIN_FROZEN_FIELD(moq_reject_fetch_cfg_t, test_frozen_reject_fetch_cfg_t, redirect);
PIN_FROZEN_EXTENT(moq_reject_fetch_cfg_t, test_frozen_reject_fetch_cfg_t,
                  MOQ_REJECT_FETCH_CFG_SIZE_THROUGH_REDIRECT, redirect);
PIN_FROZEN_FLOOR(moq_reject_fetch_cfg_t, test_frozen_reject_fetch_cfg_t,
                 MOQ_REJECT_FETCH_CFG_V0_SIZE, redirect);
PIN_FROZEN_FIELD(moq_fetch_object_cfg_t, test_frozen_fetch_object_cfg_t, struct_size);
PIN_FROZEN_FIELD(moq_fetch_object_cfg_t, test_frozen_fetch_object_cfg_t, group_id);
PIN_FROZEN_FIELD(moq_fetch_object_cfg_t, test_frozen_fetch_object_cfg_t, subgroup_id);
PIN_FROZEN_FIELD(moq_fetch_object_cfg_t, test_frozen_fetch_object_cfg_t, object_id);
PIN_FROZEN_FIELD(moq_fetch_object_cfg_t, test_frozen_fetch_object_cfg_t, publisher_priority);
PIN_FROZEN_FIELD(moq_fetch_object_cfg_t, test_frozen_fetch_object_cfg_t, datagram);
PIN_FROZEN_FIELD(moq_fetch_object_cfg_t, test_frozen_fetch_object_cfg_t, _pad);
PIN_FROZEN_FIELD(moq_fetch_object_cfg_t, test_frozen_fetch_object_cfg_t, payload);
PIN_FROZEN_FIELD(moq_fetch_object_cfg_t, test_frozen_fetch_object_cfg_t, properties);
PIN_FROZEN_EXTENT(moq_fetch_object_cfg_t, test_frozen_fetch_object_cfg_t,
                  MOQ_FETCH_OBJECT_CFG_V0_SIZE, properties);
PIN_FROZEN_FIELD(moq_fetch_update_cfg_t, test_frozen_fetch_update_cfg_t, struct_size);
PIN_FROZEN_FIELD(moq_fetch_update_cfg_t,
                 test_frozen_fetch_update_cfg_t, has_subscriber_priority);
PIN_FROZEN_FIELD(moq_fetch_update_cfg_t, test_frozen_fetch_update_cfg_t, subscriber_priority);
PIN_FROZEN_FIELD(moq_fetch_update_cfg_t, test_frozen_fetch_update_cfg_t, _reserved);
PIN_FROZEN_FIELD(moq_fetch_update_cfg_t, test_frozen_fetch_update_cfg_t, auth_tokens);
PIN_FROZEN_FIELD(moq_fetch_update_cfg_t, test_frozen_fetch_update_cfg_t, auth_token_count);
PIN_FROZEN_EXTENT(moq_fetch_update_cfg_t, test_frozen_fetch_update_cfg_t,
                  MOQ_FETCH_UPDATE_CFG_V0_SIZE, auth_token_count);
PIN_FROZEN_FIELD(moq_request_goaway_cfg_t, test_frozen_request_goaway_cfg_t, struct_size);
PIN_FROZEN_FIELD(moq_request_goaway_cfg_t, test_frozen_request_goaway_cfg_t, new_session_uri);
PIN_FROZEN_FIELD(moq_request_goaway_cfg_t, test_frozen_request_goaway_cfg_t, timeout_ms);
PIN_FROZEN_EXTENT(moq_request_goaway_cfg_t, test_frozen_request_goaway_cfg_t,
                  MOQ_REQUEST_GOAWAY_CFG_V0_SIZE, timeout_ms);
PIN_FROZEN_FIELD(moq_reject_publish_cfg_t, test_frozen_reject_publish_cfg_t, struct_size);
PIN_FROZEN_FIELD(moq_reject_publish_cfg_t, test_frozen_reject_publish_cfg_t, error_code);
PIN_FROZEN_FIELD(moq_reject_publish_cfg_t, test_frozen_reject_publish_cfg_t, reason);
PIN_FROZEN_FIELD(moq_reject_publish_cfg_t, test_frozen_reject_publish_cfg_t, can_retry);
PIN_FROZEN_FIELD(moq_reject_publish_cfg_t, test_frozen_reject_publish_cfg_t, retry_after_ms);
PIN_FROZEN_EXTENT(moq_reject_publish_cfg_t, test_frozen_reject_publish_cfg_t,
                  MOQ_REJECT_PUBLISH_CFG_V0_SIZE, retry_after_ms);
PIN_FROZEN_FIELD(moq_accept_namespace_cfg_t, test_frozen_accept_namespace_cfg_t, struct_size);
PIN_FROZEN_EXTENT(moq_accept_namespace_cfg_t, test_frozen_accept_namespace_cfg_t,
                  MOQ_ACCEPT_NAMESPACE_CFG_V0_SIZE, struct_size);
PIN_FROZEN_FIELD(moq_reject_namespace_cfg_t, test_frozen_reject_namespace_cfg_t, struct_size);
PIN_FROZEN_FIELD(moq_reject_namespace_cfg_t, test_frozen_reject_namespace_cfg_t, error_code);
PIN_FROZEN_FIELD(moq_reject_namespace_cfg_t, test_frozen_reject_namespace_cfg_t, reason);
PIN_FROZEN_FIELD(moq_reject_namespace_cfg_t, test_frozen_reject_namespace_cfg_t, can_retry);
PIN_FROZEN_FIELD(moq_reject_namespace_cfg_t,
                 test_frozen_reject_namespace_cfg_t, retry_after_ms);
PIN_FROZEN_FIELD(moq_reject_namespace_cfg_t, test_frozen_reject_namespace_cfg_t, redirect);
PIN_FROZEN_EXTENT(moq_reject_namespace_cfg_t, test_frozen_reject_namespace_cfg_t,
                  MOQ_REJECT_NAMESPACE_CFG_SIZE_THROUGH_REDIRECT, redirect);
PIN_FROZEN_FLOOR(moq_reject_namespace_cfg_t, test_frozen_reject_namespace_cfg_t,
                 MOQ_REJECT_NAMESPACE_CFG_V0_SIZE, redirect);
PIN_FROZEN_FIELD(moq_cancel_namespace_cfg_t, test_frozen_cancel_namespace_cfg_t, struct_size);
PIN_FROZEN_FIELD(moq_cancel_namespace_cfg_t, test_frozen_cancel_namespace_cfg_t, error_code);
PIN_FROZEN_FIELD(moq_cancel_namespace_cfg_t, test_frozen_cancel_namespace_cfg_t, reason);
PIN_FROZEN_EXTENT(moq_cancel_namespace_cfg_t, test_frozen_cancel_namespace_cfg_t,
                  MOQ_CANCEL_NAMESPACE_CFG_V0_SIZE, reason);
PIN_FROZEN_FIELD(moq_reject_track_status_cfg_t,
                 test_frozen_reject_track_status_cfg_t, struct_size);
PIN_FROZEN_FIELD(moq_reject_track_status_cfg_t,
                 test_frozen_reject_track_status_cfg_t, error_code);
PIN_FROZEN_FIELD(moq_reject_track_status_cfg_t, test_frozen_reject_track_status_cfg_t, reason);
PIN_FROZEN_FIELD(moq_reject_track_status_cfg_t,
                 test_frozen_reject_track_status_cfg_t, can_retry);
PIN_FROZEN_FIELD(moq_reject_track_status_cfg_t,
                 test_frozen_reject_track_status_cfg_t, retry_after_ms);
PIN_FROZEN_FIELD(moq_reject_track_status_cfg_t,
                 test_frozen_reject_track_status_cfg_t, redirect);
PIN_FROZEN_EXTENT(moq_reject_track_status_cfg_t, test_frozen_reject_track_status_cfg_t,
                  MOQ_REJECT_TRACK_STATUS_CFG_SIZE_THROUGH_REDIRECT, redirect);
PIN_FROZEN_FLOOR(moq_reject_track_status_cfg_t, test_frozen_reject_track_status_cfg_t,
                 MOQ_REJECT_TRACK_STATUS_CFG_V0_SIZE, reason);
PIN_FROZEN_FIELD(moq_subscribe_namespace_cfg_t,
                 test_frozen_subscribe_namespace_cfg_t, struct_size);
PIN_FROZEN_FIELD(moq_subscribe_namespace_cfg_t,
                 test_frozen_subscribe_namespace_cfg_t, track_namespace_prefix);
PIN_FROZEN_FIELD(moq_subscribe_namespace_cfg_t,
                 test_frozen_subscribe_namespace_cfg_t, namespace_interest);
PIN_FROZEN_FIELD(moq_subscribe_namespace_cfg_t,
                 test_frozen_subscribe_namespace_cfg_t, auth_tokens);
PIN_FROZEN_FIELD(moq_subscribe_namespace_cfg_t,
                 test_frozen_subscribe_namespace_cfg_t, auth_token_count);
PIN_FROZEN_EXTENT(moq_subscribe_namespace_cfg_t, test_frozen_subscribe_namespace_cfg_t,
                  MOQ_SUBSCRIBE_NAMESPACE_CFG_SIZE_THROUGH_AUTH_TOKEN_COUNT, auth_token_count);
PIN_FROZEN_FLOOR(moq_subscribe_namespace_cfg_t, test_frozen_subscribe_namespace_cfg_t,
                 MOQ_SUBSCRIBE_NAMESPACE_CFG_V0_SIZE, auth_tokens);
PIN_FROZEN_FIELD(moq_accept_ns_sub_cfg_t, test_frozen_accept_ns_sub_cfg_t, struct_size);
PIN_FROZEN_EXTENT(moq_accept_ns_sub_cfg_t, test_frozen_accept_ns_sub_cfg_t,
                  MOQ_ACCEPT_NS_SUB_CFG_V0_SIZE, struct_size);
PIN_FROZEN_FIELD(moq_reject_ns_sub_cfg_t, test_frozen_reject_ns_sub_cfg_t, struct_size);
PIN_FROZEN_FIELD(moq_reject_ns_sub_cfg_t, test_frozen_reject_ns_sub_cfg_t, error_code);
PIN_FROZEN_FIELD(moq_reject_ns_sub_cfg_t, test_frozen_reject_ns_sub_cfg_t, reason);
PIN_FROZEN_FIELD(moq_reject_ns_sub_cfg_t, test_frozen_reject_ns_sub_cfg_t, can_retry);
PIN_FROZEN_FIELD(moq_reject_ns_sub_cfg_t, test_frozen_reject_ns_sub_cfg_t, retry_after_ms);
PIN_FROZEN_FIELD(moq_reject_ns_sub_cfg_t, test_frozen_reject_ns_sub_cfg_t, redirect);
PIN_FROZEN_EXTENT(moq_reject_ns_sub_cfg_t, test_frozen_reject_ns_sub_cfg_t,
                  MOQ_REJECT_NS_SUB_CFG_SIZE_THROUGH_REDIRECT, redirect);
PIN_FROZEN_FLOOR(moq_reject_ns_sub_cfg_t, test_frozen_reject_ns_sub_cfg_t,
                 MOQ_REJECT_NS_SUB_CFG_V0_SIZE, can_retry);
PIN_FROZEN_FIELD(moq_accept_subscribe_tracks_cfg_t,
                 test_frozen_accept_subscribe_tracks_cfg_t, struct_size);
PIN_FROZEN_EXTENT(moq_accept_subscribe_tracks_cfg_t, test_frozen_accept_subscribe_tracks_cfg_t,
                  MOQ_ACCEPT_SUBSCRIBE_TRACKS_CFG_V0_SIZE, struct_size);
PIN_FROZEN_FIELD(moq_reject_subscribe_tracks_cfg_t,
                 test_frozen_reject_subscribe_tracks_cfg_t, struct_size);
PIN_FROZEN_FIELD(moq_reject_subscribe_tracks_cfg_t,
                 test_frozen_reject_subscribe_tracks_cfg_t, error_code);
PIN_FROZEN_FIELD(moq_reject_subscribe_tracks_cfg_t,
                 test_frozen_reject_subscribe_tracks_cfg_t, reason);
PIN_FROZEN_EXTENT(moq_reject_subscribe_tracks_cfg_t, test_frozen_reject_subscribe_tracks_cfg_t,
                  MOQ_REJECT_SUBSCRIBE_TRACKS_CFG_V0_SIZE, reason);
PIN_FROZEN_FIELD(moq_finish_publish_cfg_t, test_frozen_finish_publish_cfg_t, struct_size);
PIN_FROZEN_FIELD(moq_finish_publish_cfg_t, test_frozen_finish_publish_cfg_t, status_code);
PIN_FROZEN_FIELD(moq_finish_publish_cfg_t, test_frozen_finish_publish_cfg_t, stream_count);
PIN_FROZEN_FIELD(moq_finish_publish_cfg_t, test_frozen_finish_publish_cfg_t, reason);
PIN_FROZEN_EXTENT(moq_finish_publish_cfg_t, test_frozen_finish_publish_cfg_t,
                  MOQ_FINISH_PUBLISH_CFG_V0_SIZE, reason);
PIN_FROZEN_FIELD(moq_begin_object_cfg_t, test_frozen_begin_object_cfg_t, struct_size);
PIN_FROZEN_FIELD(moq_begin_object_cfg_t, test_frozen_begin_object_cfg_t, object_id);
PIN_FROZEN_FIELD(moq_begin_object_cfg_t, test_frozen_begin_object_cfg_t, payload_length);
PIN_FROZEN_FIELD(moq_begin_object_cfg_t, test_frozen_begin_object_cfg_t, properties);
PIN_FROZEN_EXTENT(moq_begin_object_cfg_t, test_frozen_begin_object_cfg_t,
                  MOQ_BEGIN_OBJECT_CFG_V0_SIZE, properties);
PIN_FROZEN_FIELD(moq_pub_publish_cfg_t, test_frozen_pub_publish_cfg_t, struct_size);
PIN_FROZEN_FIELD(moq_pub_publish_cfg_t, test_frozen_pub_publish_cfg_t, has_track_alias);
PIN_FROZEN_FIELD(moq_pub_publish_cfg_t, test_frozen_pub_publish_cfg_t, track_alias);
PIN_FROZEN_FIELD(moq_pub_publish_cfg_t, test_frozen_pub_publish_cfg_t, has_forward);
PIN_FROZEN_FIELD(moq_pub_publish_cfg_t, test_frozen_pub_publish_cfg_t, forward);
PIN_FROZEN_FIELD(moq_pub_publish_cfg_t, test_frozen_pub_publish_cfg_t, track_properties);
PIN_FROZEN_FIELD(moq_pub_publish_cfg_t, test_frozen_pub_publish_cfg_t, auth_tokens);
PIN_FROZEN_FIELD(moq_pub_publish_cfg_t, test_frozen_pub_publish_cfg_t, auth_token_count);
PIN_FROZEN_EXTENT(moq_pub_publish_cfg_t, test_frozen_pub_publish_cfg_t,
                  MOQ_PUB_PUBLISH_CFG_V0_SIZE, auth_token_count);
PIN_FROZEN_FIELD(moq_pub_retained_group_cfg_t,
                 test_frozen_pub_retained_group_cfg_t, struct_size);
PIN_FROZEN_FIELD(moq_pub_retained_group_cfg_t, test_frozen_pub_retained_group_cfg_t, group_id);
PIN_FROZEN_FIELD(moq_pub_retained_group_cfg_t, test_frozen_pub_retained_group_cfg_t, objects);
PIN_FROZEN_FIELD(moq_pub_retained_group_cfg_t,
                 test_frozen_pub_retained_group_cfg_t, object_count);
PIN_FROZEN_EXTENT(moq_pub_retained_group_cfg_t, test_frozen_pub_retained_group_cfg_t,
                  MOQ_PUB_RETAINED_GROUP_CFG_V0_SIZE, object_count);
PIN_FROZEN_FIELD(moq_sub_callbacks_t, test_frozen_sub_callbacks_t, struct_size);
PIN_FROZEN_FIELD(moq_sub_callbacks_t, test_frozen_sub_callbacks_t, ctx);
PIN_FROZEN_FIELD(moq_sub_callbacks_t, test_frozen_sub_callbacks_t, on_subscribed);
PIN_FROZEN_FIELD(moq_sub_callbacks_t, test_frozen_sub_callbacks_t, on_subscribe_error);
PIN_FROZEN_FIELD(moq_sub_callbacks_t, test_frozen_sub_callbacks_t, on_draining);
PIN_FROZEN_FIELD(moq_sub_callbacks_t, test_frozen_sub_callbacks_t, on_closed);
PIN_FROZEN_EXTENT(moq_sub_callbacks_t, test_frozen_sub_callbacks_t,
                  MOQ_SUB_CALLBACKS_V0_SIZE, on_closed);
PIN_FROZEN_FIELD(moq_sub_status_cfg_t, test_frozen_sub_status_cfg_t, struct_size);
PIN_FROZEN_FIELD(moq_sub_status_cfg_t, test_frozen_sub_status_cfg_t, track_namespace);
PIN_FROZEN_FIELD(moq_sub_status_cfg_t, test_frozen_sub_status_cfg_t, track_name);
PIN_FROZEN_FIELD(moq_sub_status_cfg_t, test_frozen_sub_status_cfg_t, auth_tokens);
PIN_FROZEN_FIELD(moq_sub_status_cfg_t, test_frozen_sub_status_cfg_t, auth_token_count);
PIN_FROZEN_EXTENT(moq_sub_status_cfg_t, test_frozen_sub_status_cfg_t,
                  MOQ_SUB_STATUS_CFG_SIZE_THROUGH_AUTH_TOKEN_COUNT, auth_token_count);
PIN_FROZEN_FLOOR(moq_sub_status_cfg_t, test_frozen_sub_status_cfg_t,
                 MOQ_SUB_STATUS_CFG_V0_SIZE, auth_tokens);
PIN_FROZEN_FIELD(moq_sub_fetch_cfg_t, test_frozen_sub_fetch_cfg_t, struct_size);
PIN_FROZEN_FIELD(moq_sub_fetch_cfg_t, test_frozen_sub_fetch_cfg_t, track_namespace);
PIN_FROZEN_FIELD(moq_sub_fetch_cfg_t, test_frozen_sub_fetch_cfg_t, track_name);
PIN_FROZEN_FIELD(moq_sub_fetch_cfg_t, test_frozen_sub_fetch_cfg_t, start_group);
PIN_FROZEN_FIELD(moq_sub_fetch_cfg_t, test_frozen_sub_fetch_cfg_t, start_object);
PIN_FROZEN_FIELD(moq_sub_fetch_cfg_t, test_frozen_sub_fetch_cfg_t, end_group);
PIN_FROZEN_FIELD(moq_sub_fetch_cfg_t, test_frozen_sub_fetch_cfg_t, end_object);
PIN_FROZEN_FIELD(moq_sub_fetch_cfg_t, test_frozen_sub_fetch_cfg_t, group_order);
PIN_FROZEN_FIELD(moq_sub_fetch_cfg_t, test_frozen_sub_fetch_cfg_t, has_subscriber_priority);
PIN_FROZEN_FIELD(moq_sub_fetch_cfg_t, test_frozen_sub_fetch_cfg_t, subscriber_priority);
PIN_FROZEN_FIELD(moq_sub_fetch_cfg_t, test_frozen_sub_fetch_cfg_t, auth_tokens);
PIN_FROZEN_FIELD(moq_sub_fetch_cfg_t, test_frozen_sub_fetch_cfg_t, auth_token_count);
PIN_FROZEN_EXTENT(moq_sub_fetch_cfg_t, test_frozen_sub_fetch_cfg_t,
                  MOQ_SUB_FETCH_CFG_SIZE_THROUGH_AUTH_TOKEN_COUNT, auth_token_count);
PIN_FROZEN_FLOOR(moq_sub_fetch_cfg_t, test_frozen_sub_fetch_cfg_t,
                 MOQ_SUB_FETCH_CFG_V0_SIZE, auth_tokens);

/* Event and action detail floors. Each names the last field of the frozen
 * prefix; the first appended field starts at or after it. */
#define PIN_DETAIL_FLOOR(T, V0, last)                                          \
    _Static_assert((V0) == ABI_FIELD_END(T, last),                             \
                   #T ": the frozen detail prefix ends at " #last);            \
    _Static_assert((V0) <= sizeof(T), #T ": the frozen prefix exceeds the record")
#define PIN_DETAIL_TAIL(T, V0, first)                                          \
    _Static_assert(offsetof(T, first) >= (V0),                                 \
                   #T ": " #first " starts inside the frozen prefix")
PIN_DETAIL_FLOOR(moq_setup_complete_event_t,
                 MOQ_SETUP_COMPLETE_EVENT_V0_SIZE, token_count);
PIN_DETAIL_FLOOR(moq_session_closed_event_t,
                 MOQ_SESSION_CLOSED_EVENT_V0_SIZE, reason);
PIN_DETAIL_FLOOR(moq_subscribe_request_event_t,
                 MOQ_SUBSCRIBE_REQUEST_EVENT_V0_SIZE, new_group_request);
PIN_DETAIL_TAIL(moq_subscribe_request_event_t,
                MOQ_SUBSCRIBE_REQUEST_EVENT_V0_SIZE, options);
PIN_DETAIL_FLOOR(moq_subscribe_ok_event_t,
                 MOQ_SUBSCRIBE_OK_EVENT_V0_SIZE, dynamic_groups);
PIN_DETAIL_TAIL(moq_subscribe_ok_event_t,
                MOQ_SUBSCRIBE_OK_EVENT_V0_SIZE, publisher_group_order);
PIN_DETAIL_FLOOR(moq_subscribe_error_event_t,
                 MOQ_SUBSCRIBE_ERROR_EVENT_V0_SIZE, reason);
PIN_DETAIL_FLOOR(moq_request_ready_event_t,
                 MOQ_REQUEST_READY_EVENT_V0_SIZE, available_requests);
PIN_DETAIL_FLOOR(moq_object_received_event_t,
                 MOQ_OBJECT_RECEIVED_EVENT_V0_SIZE, prior_object_gap);
PIN_DETAIL_FLOOR(moq_namespace_published_event_t,
                 MOQ_NAMESPACE_PUBLISHED_EVENT_V0_SIZE, token_count);
PIN_DETAIL_TAIL(moq_namespace_published_event_t,
                MOQ_NAMESPACE_PUBLISHED_EVENT_V0_SIZE, cluster);
PIN_DETAIL_FLOOR(moq_namespace_done_event_t,
                 MOQ_NAMESPACE_DONE_EVENT_V0_SIZE, ann);
PIN_DETAIL_FLOOR(moq_namespace_rejected_event_t,
                 MOQ_NAMESPACE_REJECTED_EVENT_V0_SIZE, reason);
PIN_DETAIL_FLOOR(moq_namespace_accepted_event_t,
                 MOQ_NAMESPACE_ACCEPTED_EVENT_V0_SIZE, ann);
PIN_DETAIL_FLOOR(moq_namespace_cancelled_event_t,
                 MOQ_NAMESPACE_CANCELLED_EVENT_V0_SIZE, reason);
PIN_DETAIL_FLOOR(moq_goaway_event_t,
                 MOQ_GOAWAY_EVENT_V0_SIZE, new_session_uri);
PIN_DETAIL_TAIL(moq_goaway_event_t,
                MOQ_GOAWAY_EVENT_V0_SIZE, has_timeout);
PIN_DETAIL_FLOOR(moq_request_redirect_event_t,
                 MOQ_REQUEST_REDIRECT_EVENT_V0_SIZE, reason);
PIN_DETAIL_FLOOR(moq_request_goaway_event_t,
                 MOQ_REQUEST_GOAWAY_EVENT_V0_SIZE, timeout_ms);
PIN_DETAIL_FLOOR(moq_unsubscribed_event_t,
                 MOQ_UNSUBSCRIBED_EVENT_V0_SIZE, sub);
PIN_DETAIL_TAIL(moq_unsubscribed_event_t,
                MOQ_UNSUBSCRIBED_EVENT_V0_SIZE, cause);
PIN_DETAIL_FLOOR(moq_subscribe_done_event_t,
                 MOQ_SUBSCRIBE_DONE_EVENT_V0_SIZE, reason);
PIN_DETAIL_FLOOR(moq_subscribe_updated_event_t,
                 MOQ_SUBSCRIBE_UPDATED_EVENT_V0_SIZE, new_group_request);
PIN_DETAIL_TAIL(moq_subscribe_updated_event_t,
                MOQ_SUBSCRIBE_UPDATED_EVENT_V0_SIZE, has_filter);
PIN_DETAIL_FLOOR(moq_object_chunk_event_t,
                 MOQ_OBJECT_CHUNK_EVENT_V0_SIZE, prior_object_gap);
PIN_DETAIL_FLOOR(moq_ns_sub_request_event_t,
                 MOQ_NS_SUB_REQUEST_EVENT_V0_SIZE, token_count);
PIN_DETAIL_FLOOR(moq_ns_sub_ok_event_t,
                 MOQ_NS_SUB_OK_EVENT_V0_SIZE, handle);
PIN_DETAIL_FLOOR(moq_ns_sub_error_event_t,
                 MOQ_NS_SUB_ERROR_EVENT_V0_SIZE, reason);
PIN_DETAIL_FLOOR(moq_namespace_found_event_t,
                 MOQ_NAMESPACE_FOUND_EVENT_V0_SIZE, track_namespace_suffix);
PIN_DETAIL_TAIL(moq_namespace_found_event_t,
                MOQ_NAMESPACE_FOUND_EVENT_V0_SIZE, cluster);
PIN_DETAIL_FLOOR(moq_namespace_gone_event_t,
                 MOQ_NAMESPACE_GONE_EVENT_V0_SIZE, track_namespace_suffix);
PIN_DETAIL_FLOOR(moq_fetch_request_event_t,
                 MOQ_FETCH_REQUEST_EVENT_V0_SIZE, token_count);
PIN_DETAIL_TAIL(moq_fetch_request_event_t,
                MOQ_FETCH_REQUEST_EVENT_V0_SIZE, joining_pub);
PIN_DETAIL_FLOOR(moq_fetch_error_event_t,
                 MOQ_FETCH_ERROR_EVENT_V0_SIZE, reason);
PIN_DETAIL_FLOOR(moq_fetch_cancelled_event_t,
                 MOQ_FETCH_CANCELLED_EVENT_V0_SIZE, fetch);
PIN_DETAIL_TAIL(moq_fetch_cancelled_event_t,
                MOQ_FETCH_CANCELLED_EVENT_V0_SIZE, cause);
PIN_DETAIL_FLOOR(moq_fetch_ok_event_t,
                 MOQ_FETCH_OK_EVENT_V0_SIZE, track_properties);
PIN_DETAIL_FLOOR(moq_fetch_complete_event_t,
                 MOQ_FETCH_COMPLETE_EVENT_V0_SIZE, fetch);
PIN_DETAIL_FLOOR(moq_fetch_object_event_t,
                 MOQ_FETCH_OBJECT_EVENT_V0_SIZE, properties);
PIN_DETAIL_TAIL(moq_fetch_object_event_t,
                MOQ_FETCH_OBJECT_EVENT_V0_SIZE, has_prior_group_gap);
PIN_DETAIL_FLOOR(moq_fetch_gap_event_t,
                 MOQ_FETCH_GAP_EVENT_V0_SIZE, object_id);
PIN_DETAIL_FLOOR(moq_publish_request_event_t,
                 MOQ_PUBLISH_REQUEST_EVENT_V0_SIZE, expires_ms);
PIN_DETAIL_FLOOR(moq_publish_ok_event_t,
                 MOQ_PUBLISH_OK_EVENT_V0_SIZE, new_group_request);
PIN_DETAIL_TAIL(moq_publish_ok_event_t,
                MOQ_PUBLISH_OK_EVENT_V0_SIZE, has_filter);
PIN_DETAIL_FLOOR(moq_publish_error_event_t,
                 MOQ_PUBLISH_ERROR_EVENT_V0_SIZE, reason);
PIN_DETAIL_FLOOR(moq_publish_finished_event_t,
                 MOQ_PUBLISH_FINISHED_EVENT_V0_SIZE, reason);
PIN_DETAIL_TAIL(moq_publish_finished_event_t,
                MOQ_PUBLISH_FINISHED_EVENT_V0_SIZE, cause);
PIN_DETAIL_FLOOR(moq_publish_unsubscribed_event_t,
                 MOQ_PUBLISH_UNSUBSCRIBED_EVENT_V0_SIZE, pub);
PIN_DETAIL_TAIL(moq_publish_unsubscribed_event_t,
                MOQ_PUBLISH_UNSUBSCRIBED_EVENT_V0_SIZE, cause);
PIN_DETAIL_FLOOR(moq_publish_updated_event_t,
                 MOQ_PUBLISH_UPDATED_EVENT_V0_SIZE, new_group_request);
PIN_DETAIL_TAIL(moq_publish_updated_event_t,
                MOQ_PUBLISH_UPDATED_EVENT_V0_SIZE, has_filter);
PIN_DETAIL_FLOOR(moq_subscription_update_ok_event_t,
                 MOQ_SUBSCRIPTION_UPDATE_OK_EVENT_V0_SIZE, expires_ms);
PIN_DETAIL_FLOOR(moq_publication_update_ok_event_t,
                 MOQ_PUBLICATION_UPDATE_OK_EVENT_V0_SIZE, expires_ms);
PIN_DETAIL_FLOOR(moq_track_status_request_event_t,
                 MOQ_TRACK_STATUS_REQUEST_EVENT_V0_SIZE, token_count);
PIN_DETAIL_FLOOR(moq_track_status_ok_event_t,
                 MOQ_TRACK_STATUS_OK_EVENT_V0_SIZE, track_properties);
PIN_DETAIL_FLOOR(moq_track_status_error_event_t,
                 MOQ_TRACK_STATUS_ERROR_EVENT_V0_SIZE, reason);
PIN_DETAIL_FLOOR(moq_subscribe_tracks_request_event_t,
                 MOQ_SUBSCRIBE_TRACKS_REQUEST_EVENT_V0_SIZE, token_count);
PIN_DETAIL_TAIL(moq_subscribe_tracks_request_event_t,
                MOQ_SUBSCRIBE_TRACKS_REQUEST_EVENT_V0_SIZE, options);
PIN_DETAIL_FLOOR(moq_subscribe_tracks_ok_event_t,
                 MOQ_SUBSCRIBE_TRACKS_OK_EVENT_V0_SIZE, handle);
PIN_DETAIL_FLOOR(moq_subscribe_tracks_error_event_t,
                 MOQ_SUBSCRIBE_TRACKS_ERROR_EVENT_V0_SIZE, reason);
PIN_DETAIL_FLOOR(moq_publish_blocked_event_t,
                 MOQ_PUBLISH_BLOCKED_EVENT_V0_SIZE, track_name);
PIN_DETAIL_FLOOR(moq_subscribe_tracks_cancelled_event_t,
                 MOQ_SUBSCRIBE_TRACKS_CANCELLED_EVENT_V0_SIZE, handle);
PIN_DETAIL_TAIL(moq_subscribe_tracks_cancelled_event_t,
                MOQ_SUBSCRIBE_TRACKS_CANCELLED_EVENT_V0_SIZE, cause);
PIN_DETAIL_FLOOR(moq_subgroup_finished_event_t,
                 MOQ_SUBGROUP_FINISHED_EVENT_V0_SIZE, _pad);
PIN_DETAIL_TAIL(moq_subgroup_finished_event_t,
                MOQ_SUBGROUP_FINISHED_EVENT_V0_SIZE, has_last_object);
PIN_DETAIL_FLOOR(moq_subgroup_reset_event_t,
                 MOQ_SUBGROUP_RESET_EVENT_V0_SIZE, _pad);
PIN_DETAIL_TAIL(moq_subgroup_reset_event_t,
                MOQ_SUBGROUP_RESET_EVENT_V0_SIZE, has_last_object);
_Static_assert(offsetof(moq_subgroup_reset_event_t, cause) ==
                   offsetof(moq_subgroup_reset_event_t, last_object_id) +
                       sizeof(uint64_t),
               "cause is appended after last_object_id");
PIN_DETAIL_FLOOR(moq_fetch_reset_event_t,
                 MOQ_FETCH_RESET_EVENT_V0_SIZE, _pad);
PIN_DETAIL_TAIL(moq_fetch_reset_event_t,
                MOQ_FETCH_RESET_EVENT_V0_SIZE, cause);
PIN_DETAIL_FLOOR(moq_track_status_terminated_event_t,
                 MOQ_TRACK_STATUS_TERMINATED_EVENT_V0_SIZE, stream_error_code);
PIN_DETAIL_FLOOR(moq_namespace_terminated_event_t,
                 MOQ_NAMESPACE_TERMINATED_EVENT_V0_SIZE, stream_error_code);
PIN_DETAIL_FLOOR(moq_ns_subscription_terminated_event_t,
                 MOQ_NS_SUBSCRIPTION_TERMINATED_EVENT_V0_SIZE, stream_error_code);
PIN_DETAIL_FLOOR(moq_publish_state_event_t,
                 MOQ_PUBLISH_STATE_EVENT_V0_SIZE, location);
PIN_DETAIL_FLOOR(moq_namespace_update_request_event_t,
                 MOQ_NAMESPACE_UPDATE_REQUEST_EVENT_V0_SIZE, update);
PIN_DETAIL_FLOOR(moq_ns_sub_update_request_event_t,
                 MOQ_NS_SUB_UPDATE_REQUEST_EVENT_V0_SIZE, update);
PIN_DETAIL_FLOOR(moq_subscribe_tracks_update_request_event_t,
                 MOQ_SUBSCRIBE_TRACKS_UPDATE_REQUEST_EVENT_V0_SIZE, update);
PIN_DETAIL_FLOOR(moq_namespace_update_result_event_t,
                 MOQ_NAMESPACE_UPDATE_RESULT_EVENT_V0_SIZE, expires_ms);
PIN_DETAIL_TAIL(moq_namespace_update_result_event_t,
                MOQ_NAMESPACE_UPDATE_RESULT_EVENT_V0_SIZE, cluster);
PIN_DETAIL_FLOOR(moq_ns_sub_update_result_event_t,
                 MOQ_NS_SUB_UPDATE_RESULT_EVENT_V0_SIZE, expires_ms);
PIN_DETAIL_FLOOR(moq_subscribe_tracks_update_result_event_t,
                 MOQ_SUBSCRIBE_TRACKS_UPDATE_RESULT_EVENT_V0_SIZE, expires_ms);
PIN_DETAIL_FLOOR(moq_send_control_action_t,
                 MOQ_SEND_CONTROL_ACTION_V0_SIZE, len);
PIN_DETAIL_FLOOR(moq_close_session_action_t,
                 MOQ_CLOSE_SESSION_ACTION_V0_SIZE, reason);
PIN_DETAIL_FLOOR(moq_send_data_action_t,
                 MOQ_SEND_DATA_ACTION_V0_SIZE, fin);
PIN_DETAIL_TAIL(moq_send_data_action_t,
                MOQ_SEND_DATA_ACTION_V0_SIZE, scheduling_priority);
PIN_DETAIL_FLOOR(moq_reset_data_action_t,
                 MOQ_RESET_DATA_ACTION_V0_SIZE, error_code);
PIN_DETAIL_TAIL(moq_reset_data_action_t,
                MOQ_RESET_DATA_ACTION_V0_SIZE, reliable_size);
PIN_DETAIL_FLOOR(moq_stop_data_action_t,
                 MOQ_STOP_DATA_ACTION_V0_SIZE, error_code);
PIN_DETAIL_FLOOR(moq_open_bidi_stream_action_t,
                 MOQ_OPEN_BIDI_STREAM_ACTION_V0_SIZE, fin);
PIN_DETAIL_FLOOR(moq_send_bidi_stream_action_t,
                 MOQ_SEND_BIDI_STREAM_ACTION_V0_SIZE, fin);
PIN_DETAIL_FLOOR(moq_close_bidi_stream_action_t,
                 MOQ_CLOSE_BIDI_STREAM_ACTION_V0_SIZE, stream_ref);
PIN_DETAIL_FLOOR(moq_send_datagram_action_t,
                 MOQ_SEND_DATAGRAM_ACTION_V0_SIZE, len);
PIN_DETAIL_FLOOR(moq_open_uni_control_action_t,
                 MOQ_OPEN_UNI_CONTROL_ACTION_V0_SIZE, len);
PIN_DETAIL_FLOOR(moq_send_uni_control_action_t,
                 MOQ_SEND_UNI_CONTROL_ACTION_V0_SIZE, fin);
PIN_DETAIL_FLOOR(moq_reset_bidi_stream_action_t,
                 MOQ_RESET_BIDI_STREAM_ACTION_V0_SIZE, error_code);
PIN_DETAIL_FLOOR(moq_stop_bidi_stream_action_t,
                 MOQ_STOP_BIDI_STREAM_ACTION_V0_SIZE, error_code);
PIN_DETAIL_FLOOR(moq_abort_bidi_stream_action_t,
                 MOQ_ABORT_BIDI_STREAM_ACTION_V0_SIZE, error_code);
PIN_DETAIL_FLOOR(moq_set_data_priority_action_t,
                 MOQ_SET_DATA_PRIORITY_ACTION_V0_SIZE, priority);

int main(void)
{
    return 0;
}
