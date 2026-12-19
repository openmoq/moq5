# Relay Embedding Contract

## Interface And Layout

The installed headers and the function lists in `relay/abi/` define the public
interface. The two libraries have independent export/import macros and carry
the project's version and `BUILD_SHARED_LIBS` setting; no independent version
number is assigned. Unlike the rest of the library, their shared-library SONAME
and macOS install name carry the full release (`libmoq5-relay.so.X.Y.Z`,
`@rpath/libmoq5-relay.X.Y.Z.dylib`, and the matching `libmoq5-relay-core`
names), with no compatibility-line symlink.

The relay libraries sit outside the project's compatibility line until their
shape settles. Public APIs and value types (stats, handles, intents,
record/delivery views, limits, capacity descriptions, callback tables,
configuration and configuration templates) follow the headers of the release
they ship with and may change in any release, patch releases included. Because
the SONAME and install name encode the full release, a binary built against
one release will not load another and fails to start instead; rebuild embedders
against the installed headers of each release. A size field alone is not an
extension contract. (Windows DLLs carry no version in their file names.)

Configuration and input entry points ending in `_init_sized` accept caller byte
sizes, and each has a matching `_init` macro that passes the caller's `sizeof`
(including `moqr_bind_fill_source_init_sized` / `moqr_bind_fill_source_init`).
They clear and initialize only the known, fully present fields. Pass the actual
allocation size, keep the resulting `struct_size`, and follow each resolver's
minimum-prefix rules. Related field groups (the core authorization pair, the
core shard identity pair, the binding intent router trio, the binding fill wait
pair, and the shard cluster four) are read as a block only when `struct_size`
covers through the group's last field; a shorter size leaves the whole group at
its defaults. Do not claim a larger allocation or use packed structs.
The shard config borrows `const` pointers to its per-shard core and binding
templates (`core_cfg` and `bind_cfg`; `NULL` uses the defaults). They are
copied before any effects and read by their own `struct_size` as their
respective `create` functions read them. The fill wait is configured in
`moqr_bind_cfg_t` (`fill_timeout_default_ms` and `fill_timeout_max_ms`, read as
a block when `struct_size` covers through `fill_timeout_max_ms`; the shard
runtime applies each shard's binding template).
Existing enum and capacity validation continues to apply before construction.

The four `_get_stats_sized` functions require space for the complete record.
An undersized buffer or NULL object/output returns `MOQR_ERR_INVAL` without
modifying output. A valid larger allocation receives exactly the record;
its tail is untouched. A shard lookup failure likewise leaves output unchanged.
The unsized getters require a full object, not a shorter prefix. No getter
makes a mutable owner safe to read from another thread.

Public declarations use only C types and opaque library objects. Test counters,
seal/inspection hooks, binding authorization glue, and the CLI toy policy are
private; defining a testing macro does not expose them from installed headers.

## Cluster Configuration And Metadata

Cluster draft-01 is opt-in on draft-22 sessions. Use a sized session
initializer, then set `cluster_enabled` and `cluster_hop_id` before creation.
Both endpoints must offer the feature. `cluster_has_relay_cost` distinguishes
an omitted cost (one) from `cluster_relay_cost == 0` (free). Query local/peer
identity and negotiation with `moq_session_cluster_info`. Zero withholds an
identity and is valid; use one configured local identity across relay peers.

Use `moqr_cluster_cfg_init_sized` and `moqr_core_create_cluster` for a standalone
core. For the shard runtime, use its appended `cluster_enabled`, `cluster_hop_id`,
`max_cluster_routes` and `max_cluster_hops` fields (read as a block when
`struct_size` covers through `max_cluster_hops`; otherwise cluster mode is off).
A binding refuses a
cluster-enabled session whose local identity differs from its core, or whose
core has clustering disabled. Ordinary sessions can attach to a cluster core.

The default route and received-path limits are 256 routes and 32 hops per
core. Paths exceeding the configured limit are refused without truncation.
`moqr_core_cluster_info` reports these limits and route usage. Before creating
the core, pass the same cluster configuration to
`moqr_core_cluster_capacity_describe`; resolve it with `moqr_cluster_cfg_resolve`
for `moqr_bind_cluster_capacity_describe`. The shard capacity description
includes its cluster pools, copied metadata and bounded replication queues.

Attach peer sessions with `moqr_bind_conn_open`, or use
`moqr_bind_conn_open_cluster` with a sized `moqr_bind_cluster_peer_cfg_t` to
override the peer's relay cost or correlate connections known to be one
endpoint. Correlation IDs remain local. The binding opens namespace discovery
after setup and applies the existing authorization policy before importing
routes. Hop and correlation IDs do not grant access.

Session publication/update configurations carry `moq_cluster_metadata_t`.
Inputs are borrowed for the call; retained paths are copied. Event paths and
`moq_session_namespace_cluster` results are borrowed until the next advancing
session call. `moq_session_send_namespace_cluster` sends discovery metadata;
repeat it to update the same advertisement. Partial publication updates retain
omitted fields; explicit zero changes cost to zero. Updates preserve the first
hop; changing publisher identity requires withdrawal and a new advertisement.

Direct engine hosts configure peer bindings with
`moqr_core_binding_set_cluster` and supply routes through
`moqr_core_announce_cluster`. `moqr_core_cluster_route` selects for one
recipient; its metadata borrows core storage until the next mutating core call.
Its cost is already accumulated. A direct forwarding host appends the local
hop once; the session binding performs that step for attached sessions.

The new cluster functions and the four core/binding capacity-description
functions return `moq_result_t`. Structured query/planner outputs take explicit sizes: require the
named `*_V0_SIZE`, write and stamp `min(out_size, library_size)` only on
`MOQ_OK`, and leave the output untouched on `MOQ_DONE` or error. The unreleased
`moqr_core_capacity_t` and `moqr_bind_capacity_t` are sized in place; rebuild
relay callers against these headers. Existing ordinary relay operations keep
their `MOQR_*` result contract. Do not cast one result vocabulary to the other:
`MOQ_ERR_WOULD_BLOCK` is -8, `MOQ_ERR_STALE_HANDLE` is -6, and the new
`MOQ_ERR_CAPACITY` is -17 (configured admission policy, not automatic retry).
`MOQ_ERR_LIMIT` means non-recyclable identity exhaustion. Validation, intent
credit, capacity and identity-limit refusals change no route/owner/queued
intent. NOMEM may follow reclamation of already-reclaimable cache storage;
it never partially commits metadata or takes live ownership.

Initialize resolved peer input with `moqr_cluster_peer_cfg_init`: cost defaults
to one, explicit zero means free, and an unnegotiated peer must have Hop ID
zero. `moqr_core_binding_set_cluster(core, binding, &peer)` copies the sized
input before routes exist; NULL selects defaults. The binding's host-policy
input uses `moqr_bind_cluster_peer_cfg_init` and `has_relay_cost` to distinguish
an override from negotiation. `moqr_bind_conn_open_cluster(bind, session,
version, &peer)` has one size source (`peer.struct_size`); NULL equals ordinary
attachment policy. Neither operation takes session ownership on refusal.

A route query's `advertisement` is a comparison snapshot: the **original full
binding handle** plus a nonzero, never-reused advertisement serial. All mirrors
inside one live shard runtime retain that ID. Same-ad cost/path-suffix/warm
updates retain it; withdrawal/reannounce changes it, as does binding reuse.
It is comparable only inside that runtime (or one standalone-core lifetime),
not across independent/recreated runtimes. Nonzero publisher Hop ID can
establish content continuity across different advertisements; anonymous
continuity requires the complete advertisement ID. Equality is not proof of
live ownership or authorization. Serial exhaustion refuses admission/update
with LIMIT and leaves withdrawal/query/cleanup usable; binding generations
retire rather than wrap. No global ID allocator or public pool index is used.

Replication, original-owner forced dispatch and warm tie-breaking are private
same-build mechanisms, not application exports. Forced dispatch checks the
owner shard, full live binding, exact local non-mirrored advertisement and
recipient exclusions. Stale selections fail instead of choosing a replacement.
A live direct PUBLISH remains eligible for its exact track without a namespace
advertisement; it grants no namespace or sibling-track permission.

## Ownership

| Resource | Contract |
| --- | --- |
| Engine/log/trace | Created and destroyed through their respective API; no implicit process lifetime |
| Standalone binding | Owns its tables, borrows its engine and attached sessions |
| Shard runtime | Owns its engines, bindings, traces and bounded channels |
| `moqr_shards_core/bind/trace` return values | Borrowed children; never destroy independently or use after parent destruction |
| Allocator/context | Keep both alive through destruction and final retained-buffer release |
| Policy/router callbacks and contexts | Application-owned; valid until all invoking lanes are quiescent |
| Fill source table and context (`moqr_bind_set_fill_source`) | The binding copies the table; the context is caller-owned and must outlive every fill that claimed through it (a shard runtime installs its own) |
| Namespace/name input spans | Borrowed for the call unless that declaration explicitly specifies otherwise |
| Ingest payload/properties | Transfer on `MOQR_OK`; remain caller-owned on refusal |
| Delivery/fetch/intent views | Borrowed under the specific declaration's advancing-call and acknowledgement rules |

Do not retain a namespace pointer from an intent across an advancing core call.
Consume borrowed router intents in-call; only the documented scalar-safe kinds
can be deferred. Borrowed delivery buffers must not outlive their delivery
acknowledgement. Use `moq_rcbuf_incref` when the buffer contract permits retention
beyond a call, and match it with a decref; a copied pointer is not a retained ref.
Destroying a relay abandons retained relay work and releases its references; it
does not close transports or prove application delivery succeeded.

## Retained Track Lifetime

`moqr_core_track_current_generation` resolves a complete retained-track handle
without advancing the owner. It returns the current source generation for
PENDING, ACTIVE and WARM tracks, and leaves output unchanged on failure. NULL
core/output is INVAL; an invalid, retired or replaced handle is STALE_HANDLE.
It allocates nothing and neither borrows storage nor pins the track. Numeric
handle tags do not authorize using another core's handle.

A new source generation is not a new retained identity. Binding metadata is
reclaimed only when the full handle is stale, at normal maintenance or before
charging a new copy. WARM metadata and separately held reply/manager references
remain charged until their own final release; the metadata budget is unchanged.

## Source Metadata Ownership

The historical `moqr_core_binding_open` path remains property-less. Its source
can be published before or after creating a session binding, even when the
caller already consumed ACCEPT_PUBLISH. Only an eligible, admitted direct
source with no recorded metadata obligation receives an explicit empty-property
reply; a default marker on a fresh pending demand cannot authorize a reply.

`moqr_core_binding_open_with_options` accepts NULL/default options for that same
property-less behavior. `moqr_binding_options_init_sized` (and its macro
`moqr_binding_options_init`) initializes only the known
caller prefix; the accepted minimum is a frozen 8 bytes. Unknown flags and
short prefixes are rejected before pool/trace mutation. Existing structs and
the old open entry point are unchanged.

Session attachments and shard pseudo/manager bindings opt into
`MOQR_BINDING_TRACK_METADATA_MANAGED` before admission. The core retains the
selected source's flag, not its subscribers' flags. Its pure
`moqr_core_track_metadata_managed` query resolves the full retained handle and
leaves output unchanged on failure. Managed provenance survives WARM, source
detach, consumed intents, binding recreation, failover and rejoin. Only a
genuinely new retained identity/log starts from its own selected source.

Managed directory loss, explicit UNAVAILABLE, OOM/budget refusal and routed
uncertainty remain unavailable, never empty. Pending/old reply pins stay
immutable. Library metadata imports require a managed local source; applications
needing Track Properties cannot supply them through the property-less direct API.

## Scheduling

An engine, binding, attached session and its stats have one owner. Invoke them
serially on that owner. Callbacks must not reenter advancing relay operations;
queue work back to the owner instead. Use each session's actual negotiated MoQ
version; neither an offered ALPN list nor a facade-wide default is sufficient.
The binding must be the only consumer of that session's events; do not attach
a publisher/subscriber facade that consumes the same queue.

The shard runtime has two mutually exclusive modes per instance:

- `moqr_shards_step`: a single caller drives deterministic rounds with explicit
  monotonic microsecond time. No wall-clock calls or background worker exists.
- `moqr_shards_step_shard`: one owner per shard; obey its complete wake-mask and
  continuation contract, including self-wakes and producer-credit notifications.

Cross-shard payloads can be released on another lane. Supply an allocator whose
allocation/release operations meet the runtime's thread-safety requirements.
Do not infer cross-thread snapshot safety from locks protecting the channels.
Collect owner-local snapshots first, then render immutable copies elsewhere.
The CLI's broker is not an installed synchronization API.

`MOQR_ERR_WOULD_BLOCK` requires progress and retry, not disposal or success.
Follow the individual operation: ordinary admissions reserve before mutation,
but binding close and forced namespace withdrawal explicitly permit resumable
partial progress. Drain intents and retry them until complete. Delivery
acknowledgements distinguish write backpressure, pre-begin refusal, live-edge
stall and terminal error; those outcomes are not interchangeable.

## Shutdown And Capacity

The embedding host supplies the lifecycle: construct, attach sessions, pump,
stop admitting work, detach/drain, quiesce, then destroy. Stop transport callbacks
and retire every in-flight lane callback before freeing their relay context.
While sessions remain alive, finish the binding's connection-close processing
on their owner and continue bounded progress when requested. Only after no
callback, caller, session event consumer or retained borrowed view can touch a
child may the parent runtime be destroyed. The runtime never joins the host's
threads or calls `exit` to enforce this rule.

Capacity descriptions bound relay allocation requests according to their
documented eager/lazy terms. They do not include allocator overhead, application
payloads outside those terms, MoQ sessions, adapters, QUIC/TLS, kernel buffers,
or host thread stacks. The pure metrics renderers consume supplied snapshots
only; callers must not turn an unavailable/incomplete snapshot into zeros.

Two independent engines and runtimes can coexist. There is no process-global
relay owner, allocator or policy context. Isolate their callbacks and schedule
them independently; closing one must not invalidate the other's objects.
