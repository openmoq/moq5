# moq5-relay — Architecture

The deterministic MoQ relay: a sans-I/O relay core over libmoq's public
session API, built to the same standard as the session core it consumes.
This file is the reviewed in-tree architecture reference.

## The one-sentence architecture

A relay is a set of single-writer **shards**; each shard owns sessions and
**tracks**; each track is a **bounded append-and-evict log** of refcounted
object records; every consumer of any kind — live subscriber, fetch, cache
retention, cross-shard pump, cluster leg — is a **cursor** over that
log; and the whole relay is a deterministic state machine whose only inputs
are session events, delivery outcomes, control operations, and time.

Consequences, each load-bearing:

- **The cache is not a component.** It is the log's retained region behind
  the head; retention config *is* cache policy; a warm track serves rejoining
  subscribers, once an upstream answers them, with zero copies and no
  writeback machinery.
- **Backpressure is not a queue.** A slow subscriber is a cursor that stops
  advancing over shared records. Retained memory is bounded by log budgets
  and independent of subscriber count. Lag policy acts at group boundaries
  (skip or retire), always as explicit trace events.
- **Fan-out is reference manipulation.** One retained object record; N
  cursors; one `rcbuf` incref per delivery. Zero payload copies within a
  shard (proven at the session layer by `benchmarks/bench_relay_fanout.c`:
  0 alloc / 0 free after warmup at fanout 64).
- **Multi-core is clones-at-boundaries, not shared payloads.** A track is
  owned by one shard (pluggable pure placement over epoch-stamped snapshots).
  Control, remote-demand lifecycle, AND object data cross shards through
  bounded channels: the owner runs one pump cursor per requesting shard,
  payload and properties are cloned exactly once at the boundary into the
  requester's replica log, and all requester-side fan-out is local rcbuf
  references. No locks, atomics, or RCU appear in the core; the channels'
  leaf mutexes are the only cross-thread synchronization.
- **Determinism is the product.** All nondeterminism enters as inputs
  (events, delivery outcomes, capacity edges, control ops incl. membership
  epochs, time, shard schedule). In simulation every input derives from a
  seed; a bounded scalar-only trace ring hashes the run; identical seed ⇒
  identical hash. Multi-shard interleaving goes through a scheduler seam so
  cluster races are enumerable schedules, not heisenbugs.
- **Intents fan out within a bounded ring.** The core's intent ring must
  hold at least `max(2, max_subs + 1, max_ns_subs, max_ns_nodes)` — the
  largest single *atomic* reservation (a track's upstream resolution
  ≤ max_subs + 1; one namespace's withdrawal ≤ max_ns_subs; a namespace
  subscription's matches ≤ max_ns_nodes), and for cluster cores at least
  `max_subs + 2 * max_tracks + max_ns_subs` for route changes. An explicit
  `max_intents` below that floor is refused (`MOQR_ERR_INVAL`) before
  allocation; 0 selects the larger of 64 and that floor (refused when 32
  bits cannot hold it). Likewise, an explicit `max_sources` below
  `max_tracks` or `fetch_pin_bytes` below the resolved per-track log
  payload budget is refused (`MOQR_ERR_INVAL`) rather than raised.
  A binding close, whose total
  fan-out could be multiplicative (announced namespaces × watchers), is
  **resumable**: it delivers as much as fits, returns WOULD_BLOCK, and the
  binding drains and retries until done — so a close never strands and a
  withdrawal is never suppressed. The binding drains and retries on any
  transient WOULD_BLOCK, so a control event is never dropped and a peer
  never waits forever for a response.
- **Memory bounds are explicit and closed-form, process-wide.** Every
  structure is bounded by config, and the capacity model computes the whole
  relay-state allocation-request ceiling before anything runs — core pools +
  per-track log budgets, bind tables and rcbuf headers, and (at multiple
  lanes) the cross-shard runtime: channels with their byte gauge and clone
  headers, canonical-key pools, allocate-before-push staging, the admission
  progress tables, and the CLI's own snapshot rows. `moq5-relay capacity`
  prints it at every lane count; overflow refuses `INVAL` rather than
  under-reporting. Admission control refuses past capacity instead of
  degrading.

## Cluster routing

Draft-22 sessions can negotiate the pinned
[MoQ Cluster draft-01](../../docs/draft-lcurley-moq-cluster-01.txt). The
[embedding guide](../README.md#cluster-routing) describes configuration.
The host creates and reconnects peer connections; core and binding remain
sans-I/O and run on their existing owners.

The core retains bounded alternative routes for a namespace. Selection starts
with the longest advertised prefix, excludes routes returning to the requester
or containing its nonzero hop ID, then prefers known paths, lower accumulated
cost, fewer hops and newer arrival. Local-loop routes are dropped. Link costs
saturate, and a currently served path advertises zero cost while retaining its
accumulated cost for later use. Warm reparenting uses a deterministic ordering.

The binding advertises one selected route per recipient, appending its local
hop exactly once. Same-publisher metadata changes update the advertisement;
publisher changes withdraw it before replacement. Ordinary publishers enter
the mesh as path `[0]`; separate unknown publishers retain distinct lifetimes.
Peer identifiers guide routing while the existing authorization policy
continues to control namespace discovery and content requests.

Track ingest and upstream FETCH retain the selected source and generation.
Same-origin failover resumes beyond the previous source's largest group; old
partial records are abandoned and unsealed subgroups reset before replacement.
Different/unknown publishers do not share retained content. Shards copy route
metadata through bounded queues and verify the current source generation before
applying replies, so delayed old-source data cannot enter a replacement log.

## Hard rules (CI-enforced where possible)

1. `relay/src/core/` is sans-I/O: no sockets, threads, clocks, globals. Time is an
   input. Same discipline as libmoq `core/src/session/`.
2. Public libmoq API only. Never `transport_bridge.h` / `wire.h` / `codec.h`
   / `control*.h` / `session_internal.h`, and not the publisher/subscriber
   facades (they own session event polling; the relay needs raw events).
   One exception, by file: `relay/src/core/props_codec.c`, the property codec
   translation primitive, uses `moq/vi64.h` and `moq/wire.h` (and nothing
   else forbidden) to re-encode Object and Track Property integers between
   draft-16 (i) and draft-18/22 (vi64) when a relay forwards across drafts.
   Enforced by `scripts/check_relay_boundary.sh` (`relay_boundary` ctest),
   whose exception and its neighbors `relay_boundary_selftest` checks.
3. Single-writer per shard. Cross-shard = bounded mailboxes + explicit
   `moq_rcbuf_clone` only.
4. Everything bounded; every bound is a capacity-model term.
5. Payload opacity: object payloads are never parsed, split, combined, or
   modified (spec MUST — citation pinned in log.h).
6. Borrow discipline: everything non-owned in a polled `moq_event_t` is
   borrowed until the next advancing call — `apply()` copies what it retains
   (interned names, parked auth-token bytes) during the call; trace records
   hold scalars only.
7. Determinism is tested (run-twice hash equality), not aspirational.
8. No protocol claims from memory — every wire behavior cites the local MoQ
   specs checkout.

## Layout

```
relay/
  include/moq/relay/    installed public headers; fixed-layout and ownership
                        contracts documented in docs/api.md
  src/core/  sans-I/O relay core (moq::relay-core; links moq::core only)
  src/bind/  production session binding (moq::relay; transport-
             agnostic — proven over SimPair by the parity suite, driven by
             the executable over the MsQuic managed lane)
  src/obs/   observability serializers (moq::relay; links the binding):
             Prometheus 0.0.4 and OpenMetrics 1.0 expositions over core +
             binding stat snapshots, selected by an explicit render mode.
             Pure — no I/O, no allocation. Trace JSONL and route dumps live
             with the core state they render.
  src/shard/ bounded multi-shard runtime (moq::relay): placement,
             announce replication, winner enforcement, directed control and
             demand channels, and deterministic plus concurrent step seams
  tests/     deterministic engine, binding, shard, observation, scheduler,
             and source-contract tests plus their owned fixtures
  bench/     relay benchmark binaries; orchestration and result analysis stay
             with the command-line tool

tools/moq5-relay/
  admin/     the bounded HTTP surface (moqr-admin; links moq::relay):
             a sans-I/O request parser with fixed request/header bounds and
             a deterministic multi-client state machine over preallocated
             body banks. No socket, no thread, no per-request allocation
  cli/       the moq5-relay executable: JSON config, capacity printout,
             `serve` over one or more MsQuic managed lanes (one shard/lane),
             the snapshot broker, the loopback admin listener and its two
             API documents, and the serve log (text or JSON events)
  tests/     CLI/admin/config/lifecycle tests and managed-transport integration
  scripts/   benchmark orchestration and result analysis
```
There is no standalone relay `sim/` directory. Deterministic coverage lives in
the shard scheduler, scenario, and SimPair-backed binding tests.

Build: `-DMOQ_BUILD_RELAY=ON` builds the transport-independent relay libraries,
benchmarks, and tests whose dependencies are available. The production
`moq5-relay` executable and its raw-QUIC loopback smoke are gated on
`moq::adapter-msquic-managed`
(`-DMOQ_BUILD_ADAPTER_MSQUIC=ON -DMOQ_BUILD_MSQUIC_MANAGED=ON`). Tests use the
committed test-only certificate and key; they do not mint credentials from the
wall clock. When `moq::adapter-wtquic-msquic-managed` is also available, the
same executable gains the separately gated WebTransport facade. Without the
raw MsQuic managed adapter the executable is not built. Tests carry the
`relay` ctest label.

## The production runtime (MsQuic managed lanes)

`moq5-relay serve` runs over the **MsQuic managed** server by default, gated on
`moq::adapter-msquic-managed`. Where the threaded PicoQUIC server is also built,
`listener.transport: "picoquic"` serves raw QUIC on it instead; it is never
chosen implicitly (see below). `listener.lanes` defaults to 1 and is bounded at 64.
Lane count 1 keeps the direct single-core path; lane count greater than 1
instantiates `moqr_shards_t` with exactly one shard per lane:

```
MsQuic managed lane i  ->  shard i { one moqr_bind_t, one moqr_core_t, one trace }  ->  sessions
```

**The PicoQUIC listener** (`listener.transport: "picoquic"`) runs the same
shard runtime, binding, core, auth, cache, retrieval, admin endpoint and
metrics; only the facade differs. It is one `moq_pq_threaded_t` -- one
picoquic context and network thread -- on the listener port, and it runs the
shard runtime at its one lane (no cross-shard plane at one shard). What it is
and is not:

- Raw QUIC only, drafts 16, 18 and 22 as configured. A `webtransport` object
  beside it is refused at load; WebTransport is the wtquic-MsQuic listener's.
- One lane. `listener.lanes` above 1 is refused at load: several picoquic
  contexts on one port would be routed by the kernel on each datagram's
  address, not its connection ID, so a connection whose packets reach another
  context (a NAT rebinding, a socket joining the port) would be lost. One
  context validates and follows a client's new path itself (RFC 9000,
  Section 9). Several lanes need connection-ID routing between contexts.
- The facade is created with `retain_terminal_until_ack`, so a closed
  connection and its session stay valid until the binding has detached and
  the reap pass acknowledges it (`moqr_relay_reap_pass_pq`).
- Tuning (`relay_pq_configure`, through the facade's `configure_quic`): the
  configured congestion controller (`listener.picoquic.congestion`, default
  BBR), 8192 concurrent unidirectional and 1024 bidirectional streams, 64 MiB
  connection and 16 MiB request/control-stream credit, NEW_TOKEN issuance
  (cookie mode 2), datagram priority above media streams and below control,
  a 10 s handshake timeout, and the socket buffer size
  (`listener.picoquic.socket_buffer_bytes`, default 4 MiB).
- Lane doorbell statistics are an MsQuic facade's; the PicoQUIC lane row
  reports them as refused, never as zeros, and the single shard's cross-shard
  plane as absent.

- **`on_lane_pump` is the only session-access window.** Every `moq_session_*`
  and `moqr_bind_*` call happens inside it, under that lane's lock domain.
  Nothing touches a session outside the pump; `stop`/
  `wait`/`destroy` run only from the main thread, never in a callback.
- **Each lane iterates only its own connections.** It walks
  `moq_msquic_lane_next_conn(lane, …)` and gets each session via
  `moq_msquic_managed_conn_session(conn)`. It must **not** call
  `moq_msquic_managed_session()` — that is a client-only convenience and is
  NULL on a server (and outside the pump).
- **The admin endpoint adds one CLI-owned thread.** With an `admin`
  section configured, one further thread the CLI owns runs the bounded client
  state machine on a loopback socket, alongside whatever threads the
  transport keeps for its lanes. It never touches a session, core, binding,
  journal or trace: it reads only the rows a lane copied into the snapshot,
  and renders them into preallocated per-generation storage. Bind and thread
  start are all-or-nothing before the readiness records, and it is cancelled
  and joined before any facade stop, facade destroy or snapshot destroy.
- **One broker serial, separate demand.** Publication identity and output
  demand are distinct: the broker assigns one snapshot serial that every
  producer joins, while demand bits say who receives that generation. A
  scrape therefore never triggers a signal dump, and SIGUSR1 still emits
  metrics and routes. Two body banks are pinned for the duration of a
  client's write; a third generation while both are pinned is answered
  `503`, never truncated. Lanes gather stats only when the serial advances.
- **Per-connection state lives in `conn_user`** — a small tag (unattached →
  attach to the binding on first sight; attached; dead once the binding
  observes `SESSION_CLOSED` or the connection is refused). Never a map keyed
  by conn/session pointer: those values can be reused by a successor
  connection.
- **A lane is a shard's single writer.** Lane `i` attaches its sessions to
  shard `i`'s binding, runs `moqr_shards_step_shard`, then wakes exactly the
  lanes named by the returned wake mask: destinations that accepted a push
  PLUS producers whose channel toward this shard regained capacity through a
  durable pop (the producer-credit wake — a lane held on channel-full never
  waits for an idle sweep; redundant wakes are possible, lost credits are
  not). The shard core and binding never cross lane ownership.
- **Cross-shard control is live.** Namespace announcements replicate through
  directed coalescing mailboxes; deterministic rendezvous selects the winner;
  losing local publishers are force-withdrawn; and remote subscribe demand
  round-trips over separate ordered demand channels. Those channels carry
  owned copies and have leaf mutexes; they never introduce a lock into a
  shard core.
- **A SUBSCRIBE reaches every matching publisher.** A new track sends
  SUBSCRIBE to every session whose PUBLISH_NAMESPACE is a prefix of the
  track's namespace (draft-16 Section 8.5, draft-18 Section 9.5), one per
  session at its longest matching prefix, longest first; each is a source with
  its own generation. A WARM rejoin and a failover re-open the track the same
  way, and a publisher that announces later is sent a SUBSCRIBE for each
  matching subscription. The first SUBSCRIBE_OK accepts the parked
  subscribers: a subscriber is never accepted before an upstream subscription
  is established (draft-16 Section 8.4, draft-18 Section 9.4), not from a
  WARM track's retained objects either. An acceptance the binding executes
  after every Established source of its track has failed (or its session
  began closing) -- one still waiting in its ordered output, one run while it
  drains before retrying a source's end, or one staged for a remote demand --
  is sent as a refusal instead. A source that finished still owes it what it
  delivered: the acceptance goes out, then those objects and the terminal.
  An upstream refusal ends only that source; parked subscribers are refused
  only when no source is left to answer, with the refusal of the
  longest-namespace publisher that refused, if any. A SUBSCRIBE_OK sets the
  track properties unless a longer source is already established. Source
  records come from a bounded pool (`max_sources`, every track keeping one),
  and a publisher left out for want of one is counted under the `sources`
  refusal reason. Cluster mode keeps its single
  cost-based route, and a core of several shards one source per track; by
  default both reserve one record per track.
- **Exact namespaces have one active source per shard.** When another
  connection publishes an exact namespace already owned locally, the binding
  uses the newer PUBLISH_NAMESPACE request as the deterministic winner. It
  force-withdraws the incumbent generation, terminates tracks sourced by that
  generation, cancels the old request, then admits the replacement. This is
  the relay's bounded single-source policy under the multiple-publisher rules
  in draft-16 Section 8.3 and draft-18 Section 9.3; a duplicate on the same
  session remains invalid. Cross-shard rendezvous applies the corresponding
  deterministic winner policy between shards.
- **A fill is answered the same on every shard.** A shard whose feed of a
  remote-owned track began at the owner's ACK cannot hold the Objects at or
  below the Largest that ACK reported. The binding's fill source
  (`moqr_bind_set_fill_source`, installed by the shard runtime when admission
  is on) claims that part of a draft-22 fill's range — whole groups up to the
  first group the feed brought — and the shard retrieves exactly it from the
  owner over the same demand channels: a REQ carrying the range, the fill's
  deadline and a credit window; the owner reads its own retained log through
  a fill cursor on the requester's pseudo-binding, waits at a run it does not
  hold until the deadline exactly as a fill served there would, and answers
  OPEN, then one item per credit (object, Timed-Out run, evicted-prefix
  marker), then END. The rest of the range is served from the shard's own
  log. An answer that has not begun by the deadline is reported as one
  Timed-Out run and ignored if it arrives later; one that has begun keeps
  delivering the Objects the owner holds (draft-22 Section 3.2.3). Retrieved
  Objects never enter the requester's log, so live subscribers there are
  unaffected; window items stay charged to the channel that carried them
  until the fill consumes them, so the channel caps and the capacity ceiling
  bound them; and the owner sends retrieval answers ahead of live data, which
  the credit window keeps from starving it.
- **A shard step is six phases, in order:** (1) inbound drain — control
  mailboxes plus the demand channels, applying every message class above;
  (2) the bind pump; (3) dirty journal reconcile (mirrors, winners,
  re-targets); (4) outbound control; (5) the demand phase — liveness probes,
  DEMAND/UNDEMAND forwarding, ACK/DONE replies, and the staged retryable
  teardowns/terminals; (6) the data pump — pull admitted deliveries from the
  per-origin pseudo-bindings and cross them (whole records as one message,
  chunked/live-edge streams via the progress cursor, abandons as resets,
  eviction watermarks and seals as acknowledged notices). At K=1 the manager
  phases are structurally inert (no manager exists) and the step collapses to
  the bind pump.
- **Cross-shard object data is production behaviour, automatically on for
  multiple lanes.** The shared CLI builder sets `admit_remote_demand =
  (lanes > 1)` — the single place that rule lives, consumed identically by
  `capacity` and `serve`; a single-lane relay uses the direct single-lane path with no
  cross-shard plane, and there is **no user-facing admission key or toggle**.
  When admission is on, the demand channel is one ordered FIFO per directed
  shard pair carrying the full vocabulary in arrival order:
  DEMAND/UNDEMAND/ACK/DONE control, whole-object records (OBJ), live-edge
  chunk streams (OBJ_OPEN / OBJ_CHUNK… / OBJ_END with a per-demand
  subgroup-progress slot as the resume cursor), and terminals (OBJ_RESET and
  GRP_RESET with bit-exact 62-bit codes, GRP_EVICT carrying the eviction
  watermark, SG_SEAL as the durable subgroup FIN). Ordering by construction:
  the ACK precedes any data, data precedes its reset/seal/DONE. Every
  crossing payload is an independently owned clone — never a shared rcbuf,
  never a borrowed pointer across the boundary. Bounds are explicit:
  per-channel entry counts plus a logical-byte gauge (validated ≥ one
  resolved log record so a legal record is never unsendable), bounded
  per-demand progress tables on both sides, and per-turn message/byte
  budgets (soft-first, no debt; zero-byte terminals still spend a message).
  A sticky per-channel control/data arbiter keeps either class from starving
  the other; every notice or terminal is acknowledged to the core only after
  its channel message is durable; and any identity mismatch, lost
  observation, or unknown kind is a fail-stop, never a guess. When a lane
  holds on a full channel, a durable pop credits the producer through the
  step's returned wake mask, so a stalled lane never waits for an idle
  sweep. Every path is covered by the deterministic, threaded, and
  real-MsQuic suites, including a serve-shaped regression that drives the
  full lifecycle through the actual CLI composition on both drafts.
- **`streaming_objects = true` is the production receive mode**: the relay
  ingests `OBJECT_CHUNK` slices and forwards chunk-by-chunk with live-edge
  delivery within a shard, rather than surfacing whole-object events.
- **Server lifetime follows the facade, not any one connection.** The serve
  loop runs until signal-driven stop; it breaks only when `wait()` returns
  `MOQ_ERR_CLOSED` on a true facade terminal (stop / lane-pump exit). A
  per-connection terminal never ends the listener, so one bad client cannot
  take the relay down.
- **The transport admission cap uses the strict per-lane clamp.** Because
  each lane's manager consumes `lanes` core binding slots at K>1,
  `max_connections` is `lanes × usable_bindings_per_shard` (the external
  remainder per lane), not the old coarse `lanes × max_bindings`; each
  binding still enforces its own table, so uneven lane occupancy fails
  closed at the shard boundary. The CLI serve composition
  (`moqr_cli_serve_compose`) produces this cap and the shard config from the
  one builder, so `capacity` and `serve` never disagree.
- **Capacity output never overclaims, at any lane count.** `moq5-relay
  capacity` and serve startup print the complete process ceiling — including
  the cross-shard runtime and the CLI snapshot rows — for one lane or many;
  a lane-1 relay's ceiling is byte-identical whether admission is nominally
  on or off (K=1 builds no manager, so admission storage is zero).
- **Multi-version listener: one endpoint can serve several drafts.**
  `listener.versions` is an ordered, non-empty set of known drafts (22, 18,
  16), most preferred first. The default is `[22, 18, 16]`: every draft the
  core reports wire-ready, newest first.
  One listener offers `moqt-22`, `moqt-18` and `moqt-16`, and ALPN selects
  each connection's draft.
  A single entry keeps the exact-version representation for byte-stable
  single-draft output.
- **Signal dumps: lanes own their traversal; who owns the aggregate depends
  on the admin endpoint.** Multi-lane SIGUSR epochs are latched by lock-free
  atomics. Each lane renders its own shard's route and journal dumps
  (SIGUSR1) and trace (SIGUSR2) inside its pump window and PUBLISHES its
  metrics row — that half is lane-owned in every composition. Exactly ONE
  multi-shard Prometheus document per epoch is then rendered from the
  published rows, and never by traversing a live lane's core, bind, journal,
  route or trace. With an admin endpoint configured, the admin thread is the
  broker's sole owner — including the transaction the latched signal demand
  opens — and emits that document through the signal sink from the same
  frozen rows the endpoint served; the main-thread coordinator deliberately
  does none of it, because two owners on one broker is the defect being
  avoided. Without an admin endpoint, the main-thread coordinator owns that
  render itself. Rendering waits until every row carries the newest requested
  epoch (newest-epoch-only coalescing);
  per-shard series keep their names, process aggregates use separate
  `moqrelay_process_*` names, and a lane's own metrics/stats are read
  through the stats seam (`moqr_shards_get_stats`), with route/journal epochs
  never aggregated.

## Public API fact table

The libmoq surface the relay relies on, with ownership semantics and
citations. Implementers extend this table rather than inferring — if a
needed fact isn't here, read the header, verify, and add the row. Citations
are source anchors in this checkout; when a cited header moves, update the
contract row, not just the path text.

| API | Contract that matters to the relay | Citation |
|---|---|---|
| `moq_session_on_data_rcbuf` | zero-copy ingest; session increfs/slices as needed; caller may decref on return | `core/include/moq/session.h:316` |
| `OBJECT_RECEIVED.payload/.properties` | **owned** refs transfer on poll; `moq_event_cleanup` mandatory | `core/include/moq/session.h:764-765`, `:1268` |
| `OBJECT_CHUNK` | owned chunk refs; zero-copy slices of transport buffers when eligible | `core/include/moq/session.h:903-920` |
| Borrowed event fields (names, namespaces, reasons) | valid only until the next advancing call (borrow epoch) | `core/include/moq/session.h:30-49` |
| `moq_resolved_token_t.token_value` | **BORROWED from output scratch**; deep-copy before any retention (DEFER, caches) | `core/include/moq/session.h:633-638` |
| `moq_session_write_object` / `_write_object_ex` | payload/properties increfed by the session before queueing; caller keeps its ref → N-way fan-out = N increfs of one rcbuf | `core/include/moq/session.h:2246`, `:2280`; incref at `core/src/session/session_subgroup.c:489` |
| `moq_session_open_subgroup` / `close` / `reset` | outgoing subgroup lifecycle per (group, subgroup); pooled, bounded | `core/include/moq/session.h:2239`, `:2286-2295` |
| Streaming send (`begin_object_ex` / `write_object_data` / `end_object`) | chunk-through egress; declared `payload_length` known up front | `core/include/moq/session.h:2414`, `:2431`, `:2447` |
| Fetch serving (`write_fetch_object` / `write_fetch_range` / `end_fetch`) | fetch data-stream egress incl. gap markers | `core/include/moq/session.h:1623`, `:1633`, `:1645` |
| Datagram send (`send_object_datagram`, pub variants) | lossy by contract; datagram-preference objects; status-only objects use `send_status_datagram` (`:1799`); the `properties` bytes are validated as a wire-form KVP block by the encoder (garbage ⇒ `MOQ_ERR_PROTO`) — relayed properties are wire-valid by origin, but synthetic ones must be encoded | `core/include/moq/session.h:1784`, `:1799`, `:1811` |
| `moq_session_request_goaway_*` | d18 per-request migration; keeps session + data streams alive | `core/include/moq/session.h:1658-1695` |
| `moq_redirect_target_t` on reject cfgs | REDIRECT (§10.6) targets for load shedding | `core/include/moq/session.h:1371-1391` |
| `MOQ_ERR_WOULD_BLOCK` on advancing calls | reserve-before-mutate: nothing half-applied; retry after draining actions | `core/include/moq/session.h:285-289` and per-call docs |
| `moq_session_has_transport_stream` | post- vs pre-retention distinction after WOULD_BLOCK (pre-retention ⇒ adapter goes fatal) | `core/include/moq/session.h:2464-2472` |
| `moq_action_cleanup` / poll `_ex` ABI | owned SEND_DATA refs transfer to poller; size-negotiated drains | `core/include/moq/session.h:539`, `:559` |
| `moq_rcbuf_*` shard contract | refcounts non-atomic; single affinity domain; **cross-shard transfer = `moq_rcbuf_clone` with destination-valid allocator, only** | `core/include/moq/rcbuf.h:7-16`, clone `:124` |
| `moq_rcbuf_wrap` / `slice` | zero-copy external wrap + zero-copy subranges (slices flattened to root) | `core/include/moq/rcbuf.h:76`, `:98` |
| `moq_alloc_t` seam | per-shard recycling pool plugs in here; rcbuf copies the vtable so last decref frees correctly | `core/include/moq/types.h:106-118`, `rcbuf.h:20-24` |
| `moq_handle_pack` family | public packed-handle layout the relay's handle universe reuses | `core/include/moq/types.h:201-226` |
| Per-request `*_cfg_init` (subscribe/publish/track-status/subscribe-namespace) | these DO fully `memset(sizeof(*cfg))`, zeroing appended fields — a plain init is safe (verified against the checkout) | `session_subscribe.c:2064`, `session_publish.c:591`, `session_track_status.c:386`, `session_namespace_sub.c:488` |
| `SUBSCRIBE_NAMESPACE` interest | draft-18 carries no interest field on the wire; the profile requires exactly `MOQ_NAMESPACE_INTEREST_NAMESPACE_STATE` (draft-16 accepts 0/1/2) — use NAMESPACE_STATE for portable code | `core/src/session/profile_d18.c:696`; d16 validator `session_namespace_sub.c:539` |
| MsQuic managed (`moq_msquic_managed_t`) — the production relay transport | create/stop/destroy + `on_lane_pump` lane-thread confinement; multi-connection server; a client is exact-version, while a server offers either that one ALPN or an ordered `versions` list and selects per connection (the facade-level negotiated version is then 0; ask the connection inside the pump); `stop`/`wait` refused inside a callback | `adapters/msquic/include/moq/msquic_managed.h` |
| `moq_msquic_lane_next_conn` / `moq_msquic_managed_conn_session` | lane-local connection iteration + per-conn session, valid only inside `on_lane_pump`; a terminal conn stays visible for the batch delivering `SESSION_CLOSED`, then is reaped; `_conn_close(conn, code)` defers past the pump | `adapters/msquic/include/moq/msquic_managed.h` |
| `moq_msquic_managed_conn_user` / `_set_user` | per-connection state slot — the relay keys its per-conn binding tag here (never a pointer-keyed map: conn/session pointers can be reused by a successor connection) | `adapters/msquic/include/moq/msquic_managed.h` |
| `moq_msquic_managed_session` | CLIENT-only convenience — NULL on a SERVER and outside the pump; the relay server must NOT use it, it iterates lane conns instead | `adapters/msquic/include/moq/msquic_managed.h` |
| `moq_pq_threaded_t` — the PicoQUIC relay transport (`listener.transport: "picoquic"`) | one network thread and one lane; the relay runs one facade; `on_lane_pump` confinement, run with or without connections; per-connection slot `moq_picoquic_threaded_conn_user`/`_set_user`; terminal connections retained until `moq_picoquic_threaded_conn_ack_terminal` | `adapters/picoquic/include/moq/picoquic_threaded.h` |
| `moq_mvfst_managed_t` — NOT a relay transport | same create/stop/destroy + `on_pump` confinement shape | `adapters/mvfst/include/moq/mvfst.h` |

## Draft-22 behaviour

The relay serves drafts 16, 18 and 22 on one listener and forwards between
sessions of different drafts. What is specific to draft-22 sessions:

- **Update answers.** The binding turns on
  `moq_session_set_defer_subscription_updates` for every session it
  attaches, so no subscriber update is acknowledged before the relay has
  decided. A replacement LOCATION_FILTER is mapped onto the relay
  subscription exactly as a SUBSCRIBE's filter is and applied before the
  acceptance, so REQUEST_UPDATE_OK follows the change; the acceptance states
  the relay's own Largest Object for the track. A filter the relay does not
  serve is refused with `moq_session_reject_subscription_update`
  (REQUEST_UPDATE_ERROR INTERNAL_ERROR, reason "location filter not served"),
  after which the session ends the subscription with PUBLISH_DONE
  UPDATE_FAILED. An answer the session cannot take yet is held on the
  subscription and retried every pump without holding up other
  subscriptions. Updates on drafts 16 and 18 are accepted at once.
- **Filters served.** None, Next Object, every Relative Start (0 is the
  next group, 1 the current group, larger values count back), Absolute Start
  and Absolute Start with a Group End, plus Absolute Range with an inclusive
  object-level end (type 0x04). These six semantic forms are carried to
  relay-core on SUBSCRIBE and replacement REQUEST_UPDATE. Range Filters are
  separate: the session refuses them (MAX_FILTER_RANGES is 0).
  A lowered start in a replacement filter keeps the delivery frontier where
  it is: records already passed are not replayed (a subscriber that wants
  them asks for a fill). On draft-22 a subscription stays established after
  the Largest Object passes its filter's end, since draft-22 has no
  SUBSCRIPTION_ENDED status.
- **Fills.** A fill opens its fetch stream with the header at once. It serves
  retained Objects and retrieves missing runs upstream with FETCH, through the
  same bounded retrieval cursor used by standalone FETCH. This includes a
  range advertised by the origin's Largest Object before the relay subscribed
  upstream, even when the relay's log is empty. Retrieved Objects go straight
  to the fill response; they are not ingested into the live log. Coverage uses
  Objects, explicit gaps and implicit non-existence (§3.2.2); unavailable runs are marked Timed-Out
  when the original deadline expires. Locations past a known End of Group or
  End of Track are left unmarked. An upstream retrieval failure resets only
  the fill with UNKNOWN_OBJECT_STATUS; a local failure uses INTERNAL_ERROR.
  A successful response ends with FIN. The wait is
  min(FILL_TIMEOUT, maximum), or the default when the fill carries none; a
  FILL_TIMEOUT of 0 reports everything unavailable as Timed-Out at once
  (§9.20.5). The defaults are 1000 ms and a
  10,000 ms maximum (`MOQR_BIND_DEF_FILL_TIMEOUT_MS`,
  `MOQR_BIND_DEF_FILL_TIMEOUT_MAX_MS`), configured via
  `moqr_bind_cfg_t.fill_timeout_default_ms` and `fill_timeout_max_ms` (read as
  a block when `struct_size` covers through `fill_timeout_max_ms`, and applied
  to every shard from `moqr_shards_cfg_t.bind_cfg`). On a shard that does not
  own the track, the part of
  the range before the shard's own feed began is retrieved from the owner
  (above, "A fill is answered the same on every shard").
  Fills inherit or override Group Order (§3.4): descending fills visit newer
  groups first, with Objects ascending inside each group, including when an
  older prefix comes from another shard and a newer suffix is held locally.
  FILL_TIMEOUT is hop-local (§9.20). New upstream FETCHes omit it; the relay
  enforces the original absolute deadline itself and cancels unfinished
  retrieval. This is the same policy for every origin, not a retry after a
  refusal. A zero budget sends no upstream FETCH. A live-log route dump alone
  establishes neither successful nor failed fill delivery.
- **Fill deadlines wake the runtime.** `moqr_bind_next_deadline_us` reports
  the nearest fill deadline; the `moq5-relay` command maps each lane to its
  own shard's deadline through the MsQuic and WebTransport facades'
  `app_lane_deadline_us`, so a fill on a quiet track ends at its deadline
  rather than at the next unrelated wake.
- **FETCH ranges** are resolved by the relay against its own Largest
  (`moq_session_set_defer_fetch_ranges`, described under "Status").
- **Standalone FETCH retrieves what the relay does not hold** (§3.2.3). A
  standalone FETCH, on every draft, is admitted once. It is answered with
  FETCH_OK at once when the relay can state the End Location itself: it
  follows the track (an active upstream subscription or publication), knows
  where the track ends, or the range ends within what it holds. Otherwise --
  it no longer follows the track, so its Largest Object may be stale, or it
  never held the track -- it withholds FETCH_OK (draft-16 §8.4, draft-18 §9.4,
  draft-22 §7.4),
  sends one upstream FETCH for the part of the range past its Largest Object
  (the whole range for a track it never held) to the track's origin, and
  takes the End Location and End Of Track from that FETCH_OK (draft-16
  §9.17). That FETCH then serves the run it covers; the relay asks nothing
  twice. If the origin has nothing past the relay's Largest Object
  (INVALID_RANGE), or does not answer within the wait budget, the response is
  bounded by what the relay holds (for a track the relay never held, a
  timeout or origin disconnect before FETCH_OK fails with REQUEST_ERROR
  INTERNAL_ERROR); any other refusal is the response's REQUEST_ERROR. If the
  origin disconnects after FETCH_OK, the response is reset with
  UNKNOWN_OBJECT_STATUS after the Objects already received; if it stalls, the
  remaining range ends with End of Timed-Out Range (draft-22) or End of
  Unknown Range (draft-16, draft-18) at the deadline, then FIN. A track the relay never held gets a core entry with nothing
  cached, freed like any other once unused. The origin is the track's
  upstream connection, else the publisher of its namespace -- where a
  SUBSCRIBE would go (draft-16 §8.5, draft-18 §9.5, draft-22 §7.6) -- and only
  a range with an absolute start and
  end is asked of it this way. Its range is then covered in the requested group order -- descending
  orders groups, each group's Objects stay in Object order (§3.2.1) -- from
  the cache, and each run the cache does not hold is retrieved with one
  upstream FETCH for exactly that run, through the same retrieval cursor and
  bounded collector pool fills use. A run with no upstream subscription or
  publication to retrieve it through is fetched from the origin, and a
  retrieval goes on when the subscription it was fetched through ends (the
  upstream lingering out), or is renewed on the same connection: the track's
  later source generations from its origin are the one it was admitted
  against; another connection's never are. In descending order one upstream
  FETCH may serve several groups. An upstream FETCH is served as it arrives
  once its FETCH_OK has bounded it, and taken in only as fast as it is served:
  each collector sets receive limits on its upstream FETCH
  (`moq_session_set_fetch_receive_limit`) -- totals since the fetch began,
  equal to what it has taken plus the slots and `fetch_forward_bytes` pool
  room it has (at most half of what other collectors and cached copies leave)
  -- and raises them as its subscriber takes items. Past the limits the
  publisher is held by flow control, so a run of any length goes through the
  bounded pool instead of overflowing it. The first item after a call that
  raises a limit surfaces whatever its size, so an
  Object larger than the collector's share but within the free pool reaches
  the subscriber whole (a collector holds at most its share plus one Object);
  one larger than the free pool overflows the collector and resets the FETCH. The wait budget bounds waiting for the
  origin, so it is paused while the relay itself holds an upstream FETCH --
  items its subscriber has not taken yet, or exhausted receive limits -- and
  the deadline moves on by that time (without an upper bound): a subscriber
  that reads slowly gets every Object, never a Timed-Out or Unknown range for
  Objects the origin was ready to send. FILL_TIMEOUT is one total budget for all
  of a request's upstream FETCHes (§9.20.5), enforced locally rather than
  forwarded as an upstream parameter. A run still unavailable at the deadline
  is marked End of Timed-Out Range while the response continues; a FILL_TIMEOUT
  of 0 asks nothing upstream. A run with no connection to retrieve it from is marked
  End of Unknown Range at once (Timed-Out once the budget is spent), and an
  Object still arriving is waited for up to the deadline. A draft without End
  of Timed-Out Range (draft-16, draft-18) gets End of Unknown Range instead:
  never a FIN that would say the Objects do not exist (draft-16 §9.16.3,
  draft-18 §10.12.3). Retrieved Objects
  are not ingested into the live log. An upstream FETCH that fails resets the
  response with UNKNOWN_OBJECT_STATUS (§3.2.2); a local failure resets it
  with INTERNAL_ERROR; a request the relay cannot take on (no FETCH slot, or
  a full FETCH pool) is refused as capacity, with its retry hint. All of these
  are request-local:
  the session, its subscriptions and its other FETCHes are unaffected, and a
  reset the session cannot take yet is retried until it commits. The
  subscriber's cancellation retires the request at once and cancels its
  upstream FETCH. On a shard that does not own the track the FETCH is routed
  to the owning shard, which admits it against its own log and answers it
  from its cache and upstream across the shard channels (above), so the
  response is the same whichever shard the subscriber landed on. The binding
  serves every draft's FETCH this way; the core's retained-only
  `moqr_core_fetch_open` stays available to embedders that choose it.

Tests: `relay_session_binding_fetch`, `relay_session_binding_d22`,
`relay_shard_fill`,
`relay_standalone_fetch_*` (`relay_standalone_fetch_origin_*`: the origin
asked for the End and the missing part, on every draft;
`relay_standalone_fetch_{,d16_,d18_}large_retrieval`), `relay_standalone_fetch_shard_*`,
`fetch_receive_limit`,
`relay_fill_deadline_*`
(single lane, lanes, fill subscriber first, dual listener), `relay_mixed_draft`,
`relay_multiversion`, `scenario_relay_bootstrap_d22`.

## Status

Implemented: the bounded log/cursor primitive with capacity model and trace
ring; the control plane (namespace trie, track table with coalescing,
pull-model subscribe delivery); retained standalone FETCH through the core
cursor and production binding, including FETCH over chunk-retained COMPLETE
records, with every Location of a FETCH or fill response accounted for
(served, marked as an End of Unknown Range -- or, on a draft-22 fill whose
wait budget is spent, an End of Timed-Out Range -- or left unmarked only past
a known END_OF_GROUP / END_OF_TRACK, since an unmarked gap tells the fetcher
the Objects do not exist); bounded forwarding of an ascending Joining FETCH on a
SUBSCRIBE-initiated subscription (one standalone upstream FETCH per request
to the pinned source generation, the complete response collected within
`fetch_forward_bytes` / 64 objects / 16 gaps before the downstream FETCH_OK,
never ingested into the live log; joining-publication and descending shapes
stay rejected NOT_SUPPORTED; a downstream FETCH refusal the session cannot
take yet is held per connection and retried until it commits or the request
goes away); and chunk-through ingest/delivery with
live-edge stalls, downstream reset propagation, and retained replay. The
production session binding is proven against real sessions over SimPair on
drafts 16, 18 and 22 (`relay_session_binding` and the
`relay_session_binding_*` suites).

The multi-shard runtime owns one core, binding, and trace per shard. Its
deterministic runner preserves reproducible schedule oracles; its concurrent
per-shard seam uses bounded directed control mailboxes and demand channels,
with sanitizer coverage for their cross-thread ownership. Announcements
replicate, rendezvous winners converge, losing publishers are force-withdrawn,
and remote subscribe demand round-trips to the owner with full ACK/DONE/cancel
lifecycle. The `moq5-relay` executable maps those shards onto one or more
MsQuic managed lanes. Same-shard and cross-shard object delivery are both
active; the shared CLI builder turns remote-demand admission on for every
multi-lane serve (`admit_remote_demand = (lanes > 1)`), with no operator
toggle, so the capacity command describes admission-on storage the moment
production would allocate it. A single lane keeps admission structurally
inert (K=1 builds no manager).

The observability surface includes bounded-cardinality counters (object flow,
refusals by resource, live entities by state, intent high-water), Prometheus
0.0.4 and OpenMetrics 1.0 expositions over core + binding snapshots, JSONL
trace, and entity-detailed route dumps (epoch triple, announces, namespace
watchers, tracks, log watermarks, and cursor state). SIGUSR1 emits metrics
plus routes and SIGUSR2 emits trace JSONL. Each lane renders only its own
shard's routes, journal and trace inside `on_lane_pump`; the one aggregate
metrics document is rendered from the published rows by whichever owner the
composition gives the broker — the admin thread when an endpoint is
configured, the main-thread coordinator otherwise. A
fixed-bucket forward-latency histogram observes successful downstream writes
from retained `arrival_us` to delivery time; blocked and failed writes are
excluded, and a regressed clock saturates to zero.

Authorization is a synchronous control-plane seam: the binding checks every
setup, announce, subscribe, namespace-subscribe, track-status, and publish
against a pluggable hook before the core acts. The default is allow-all (a
NULL hook, zero overhead); a bundled static-toy verifier (deterministic
action × namespace-prefix rules, no crypto) is the other in-tree option, and
the seam is shaped for a real CAT-4-MoQ verifier to drop in later. A setup
denial hard-closes the connection with the session UNAUTHORIZED code; a
request denial rejects with the request-level UNAUTHORIZED. A request-path
DEFER parks the request in bounded core storage (deep-copied action/namespace/
name/token bytes, capped by `max_parked` slots and `parked_bytes`), keyed by
the verifier's ticket; the verifier later calls `moqr_bind_auth_resolve`, and
the binding resumes the original op (ALLOW) or rejects it (DENY) — a core-
stores / binding-executes split, with binding close retiring the connection's
parked requests. A setup DEFER is not parked (it hard-closes, like a setup
denial). Decisions and denials fan out as bounded `moqrelay_auth_*` counters
(action × verdict, and denials by reason) — never any token bytes or peer
identity.

An ALLOW for a subscribe or an announce may carry a CAT `moqt-reval` lease
(`revalidate_after_us`): the binding then reserves a bounded core grant before
the op mutates routing state (deep-copied material, capped by `max_grants`
slots and `grant_bytes`) and commits it once the op succeeds — a reserve
failure fails the request closed with no wire accept. This holds for a
synchronous ALLOW and equally for an async ALLOW that resolves a parked DEFER,
so an async-approved subscription is revalidatable, not permanently authorized.
On each `tick`, a due grant re-invokes the hook off the control-plane clock
(never on the object path): a renewed ALLOW reschedules, an ALLOW without a
lease clears the grant, and a DENY/DEFER revokes — a subscribe by its profile's
PUBLISH_DONE terminal, an announce by withdrawing the namespace and cancelling
it toward the publisher. The announce cancel is backpressure-safe: the revoked
grant is the durable record (peeked, not drained) and the cancel is retried on
the next pump until it lands, so a session-queue WOULD_BLOCK never drops it. The
denial code is preserved (the verifier's custom code, else UNAUTHORIZED), except
on draft-18 announce cancellation, which the wire expresses as a request-stream
reset carrying only the fixed §3.3.3 CANCELLED code, not a request-error code.
Binding close retires the connection's grants, so a later tick never touches a
torn-down session.

FETCH ranges are the relay's to resolve: every attached session leaves a
draft-22 range stated relative to Largest Object (an open end, a relative or
Next Object start, no Location Filter) unresolved
(`moq_session_set_defer_fetch_ranges`), and `moqr_core_fetch_open` resolves
it against the track's Largest in the same call that plans the range; the
session holds the FETCH_OK End to the request's form. The Largest Object
advances on the first byte of an Object (an OPEN record), so it can name an
Object still arriving; a FETCH or fill whose range includes it waits for it
(`MOQR_FETCH_ITEM_PENDING`) up to the request's wait budget, serves it whole
once it completes, and marks its Location otherwise. A FETCH marks what it
does not serve at once, Unknown while its FILL_TIMEOUT budget lasts and
Timed-Out once it is spent (at once for a FILL_TIMEOUT of 0) on a draft whose
fetch stream has that marker. On draft-22 a FETCH first retrieves upstream
what it does not hold and marks only what stays unavailable ("Standalone
FETCH retrieves what the relay does not hold", above). On a draft-22 shard
that does not own the track a FETCH is routed to the owning shard and
resolved there; on draft-16 and draft-18 it is resolved against the shard's
copy only while the owner feeds it (its Largest then follows the owner's);
otherwise it is refused with INTERNAL_ERROR, never answered DOES_NOT_EXIST or
bounded by a Largest that lags.

Not yet implemented: Prior Group/Object ID Gap
properties are not read as evidence that Objects do not exist (those
Locations are marked like any other the relay cannot vouch for); external selector-based auth revocation
(`AUTH_REVOKE` — timer-driven lease revalidation is wired, immediate selector
revoke is not); qlog, OpenTelemetry export, tenancy or authorization scopes,
and paged route/session views. A second WebTransport listener exists as
conditional code, compiled only where the wtquic managed adapter target is
present and absent from the raw-only build. Nothing here claims browser
compatibility or a particular negotiated profile for it. Its Origin
authorization policy and allowlist are resolved from configuration and handed
to the transport. The explicit native boundary fixture has exercised all ten
Origin-policy rows over loopback on the supported macOS MsQuic lane, with the
client verifying a private-CA server certificate and its DNS identity before
the Origin decision. That proves the configured authorization boundary; it is
not evidence of browser compatibility or of a browser selecting any particular
WebTransport profile.
Cross-shard object admission and the process-wide multi-lane capacity
calculation are both complete: admission is on for every multi-lane serve
and the capacity command prints the closed-form process ceiling at any lane
count.

An optional loopback HTTP endpoint serves three read-only resources from the
same generations: `GET /metrics` (content-negotiated between the two
expositions; a missing or `*/*` Accept selects OpenMetrics, an unsatisfiable
one is `406`), `GET /api/v1/info` (an immutable document of the configuration
the process is running, from an allowlist that admits no credential path or
authorization rule), and `GET /api/v1/shards` (one JSON row per shard from the
frozen snapshot). Any other target is `404`. It is TCP loopback only — a
non-loopback host is refused at parse time — has no authentication, and is off
unless configured; the endpoint is part of the relay's health, so an owner
that stops for any reason but shutdown stops the relay rather than leaving a
dead surface advertised. A shard row states its capability rather than
inventing counters: a single-lane serve composes no shard runtime and reports
`absent` with the core and binding families only, while a refused row poisons
the generation into a `500`. Storage for every bank, row and document is
included in the capacity ceiling; the admin thread stack is reported beside it
as a reservation.

Serve output is text by default, byte for byte as before. `logging.format =
json` instead makes the serve's standard output one JSON event per line — the
same versioned records under a `schema` member, with a nullable `elapsed_us` —
and moves every human message, the capacity ceiling included, to standard
error. Each event is serialized completely before any of it is emitted, and
the sink stops for the rest of the run after one diagnostic on the first
write or flush failure, appending no later event. That is the whole
guarantee: it is not atomic delivery to stdio or to a reader, and a failed
write or flush can leave an incomplete final line, so a consumer must treat an
unterminated last line as absent. A successful flush hands bytes to the
operating system and is not durable delivery. Ordinary signal output remains
synchronous and can block on stderr.

Metric naming is deliberately clean-room: a distinct `moqrelay_*` prefix,
concept-aligned with common relay metrics but not copied from any schema
(no Prometheus schema exists in the workspace to copy — the comparison
stack uses fb303/ServiceData callbacks, not exposition text). Labels are
bounded by construction — shard, transport, draft version, and per-series
enum reason/state — never namespace, track, session, or cursor identity;
per-entity detail lives in the route dump and the trace ring.

Cluster replication reserves one allocation-free withdrawal record per directed
mailbox in addition to its configured admission slots. A new advertisement
refused by a full receiver cannot block the withdrawal that frees its capacity.
The record obeys the same visibility barrier; a reannouncement cannot overtake
its pending withdrawal. Its create-time storage is included in the cluster
mailbox capacity term and is absent when clustering is disabled. Mirrors
retain the original owner-qualified advertisement ID, and a reparented PUSH
loses ingest authority immediately when the source generation
changes, even while its wire cancellation is waiting for session credit.
