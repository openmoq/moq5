import Foundation

/// Subscribes to a namespace's catalog and media tracks over an endpoint.
///
/// Track discovery is eager: the engine drains the receiver's track-event
/// queue every pass (the C queue's overflow is TERMINAL — the SDK's job is
/// to make that unreachable) into a Swift FIFO that ``trackEvents``
/// consumes. Object delivery is the opposite, strictly PULL-based: the C
/// object queue is the only buffer, and ``objects`` polls one object per
/// demand so the configured overflow policy keeps acting on the real queue
/// depth. ``subscribe(_:start:priority:)``/``unsubscribe(_:)`` provide
/// manual track selection.
@available(macOS 13.0, iOS 16.0, tvOS 16.0, watchOS 9.0, *)
public final class MediaReceiver: @unchecked Sendable {

    // MARK: Configuration

    public struct Configuration: Sendable {
        /// What happens when the app polls slower than media arrives. The C
        /// tier owns the queue and the eviction; there is no default — the
        /// choice is forced, exactly like the C configuration.
        public enum OverflowPolicy: Sendable {
            /// Live playback: evict whole groups, always keep the newest
            /// keyframe suffix.
            case dropToKeyframe(maxObjects: Int? = nil, maxBytes: Int? = nil)
            /// Evict whole groups from the oldest end.
            case dropGroup(maxObjects: Int? = nil, maxBytes: Int? = nil)
            /// Never drop: pause the subscription upstream instead
            /// (auto-resumes as the app catches up).
            case flowControl(maxObjects: Int? = nil, maxBytes: Int? = nil)
        }

        public var namespace: MediaNamespace
        public var overflowPolicy: OverflowPolicy
        public var autoSubscribe: Bool
        public var timeMode: TimeMode
        /// Media profile. `.automatic` (the default) follows the negotiated
        /// draft; an explicit profile refuses the other drafts. Draft 22
        /// supports only `.raw` time mode: `.sharedEpoch` is refused with the
        /// explicit draft-22 profile, and fails `.automatic` on draft 22.
        public var companionProfile: MediaCompanionProfile
        /// Catalog track name; `nil` uses the MSF default ("catalog").
        public var catalogTrack: String?

        public init(namespace: MediaNamespace,
                    overflowPolicy: OverflowPolicy,
                    autoSubscribe: Bool = true) {
            self.namespace = namespace
            self.overflowPolicy = overflowPolicy
            self.autoSubscribe = autoSubscribe
            self.timeMode = .raw
            self.companionProfile = .automatic
            self.catalogTrack = nil
        }

        /// The live-player preset (mirrors the C `cfg_init_live`):
        /// drop-to-keyframe overflow, auto-subscribe.
        public static func live(namespace: MediaNamespace) -> Configuration {
            Configuration(namespace: namespace, overflowPolicy: .dropToKeyframe())
        }

        /// The lossless/VOD preset (mirrors the C `cfg_init_flow_control`):
        /// upstream pause instead of drops.
        public static func flowControl(namespace: MediaNamespace) -> Configuration {
            Configuration(namespace: namespace, overflowPolicy: .flowControl())
        }

        package func validate() throws {
            try namespace.validate()
            let (maxObjects, maxBytes): (Int?, Int?)
            switch overflowPolicy {
            case .dropToKeyframe(let o, let b),
                 .dropGroup(let o, let b),
                 .flowControl(let o, let b):
                (maxObjects, maxBytes) = (o, b)
            }
            if let o = maxObjects, o <= 0 {
                throw MoQServiceError.invalidArgument(
                    "overflow maxObjects must be positive (nil = library default)")
            }
            if let b = maxBytes, b <= 0 {
                throw MoQServiceError.invalidArgument(
                    "overflow maxBytes must be positive (nil = library default)")
            }
        }
    }

    /// Receiver counters, a snapshot of the C `moq_media_receiver_stats_t`.
    ///
    /// The fields through ``isPaused`` are always reported. Each later field
    /// is `nil` when the library did not report it (an older library reports
    /// fewer), never zero. The fields from ``catalogRevision`` through
    /// ``locOrderForced`` are one block, and the LOCMAF fields from
    /// ``locmafObjectsRebuilt`` through ``locmafResets`` another: each block
    /// is reported whole or is `nil` throughout.
    public struct Statistics: Sendable, Equatable {
        /// Media objects accepted for a known track, queued or dropped
        /// (malformed objects are counted in ``parseDrops`` instead).
        public let objectsReceived: UInt64
        /// Objects in the native queue now. An object already taken by the
        /// ``MediaReceiver/objects`` stream is not counted.
        public let objectsQueued: UInt64
        /// Payload bytes in the native queue now.
        public let bytesQueued: UInt64
        /// Received objects dropped by the overflow policy or by a disabled
        /// or unsubscribed track; a subset of ``objectsReceived``.
        public let objectsDropped: UInt64
        /// Whole groups discarded.
        public let groupsDropped: UInt64
        /// Keyframes among the dropped objects.
        public let keyframesDropped: UInt64
        /// Media-level parse failures, each also a parse-drop track event.
        public let parseDrops: UInt64
        /// Times the overflow policy had to act.
        public let overflowEvents: UInt64
        /// Flow-control pause and resume edges.
        public let pauseTransitions: UInt64
        /// Flow control is pausing delivery.
        public let isPaused: Bool
        /// Catalog updates dropped without disturbing the effective catalog.
        public let catalogDrops: UInt64?
        /// A catalog with isComplete (MSF 5.1.3) was adopted: the broadcast
        /// is complete. Latches; not the receiver's terminal.
        public let isCatalogComplete: Bool?
        /// Loss reports the object stream handed out.
        public let gapsReported: UInt64?
        /// The loss reports whose tail is unknown; a subset of ``gapsReported``.
        public let gapTailsUnknown: UInt64?
        /// Objects a reorder window refused as late or duplicated.
        public let reorderRefused: UInt64?
        /// Tracks whose subscription ended because the track was malformed.
        public let tracksMalformed: UInt64?
        /// The effective catalog's MSF revision, the C `moq_msf_revision_t`
        /// (0 is MSF-01, 1 is MSF-02; MoQCatalog's `MSFRevision` raw values),
        /// meaningful once the catalog is ready.
        public let catalogRevision: UInt32?
        /// Catalog and media-timeline objects decompressed (MSF-02 12.1).
        public let objectsDecompressed: UInt64?
        /// Compressed objects whose data was malformed.
        public let decompressFailures: UInt64?
        /// Compressed objects over the decompressed-size cap.
        public let decompressLimited: UInt64?
        /// Objects and subscriptions refused for their compression: an
        /// algorithm this build does not decompress, a repeated or malformed
        /// property, or a compressed MSF-01 catalog.
        public let compressionRefused: UInt64?
        /// Objects carrying the object compression property where the track
        /// property is set.
        public let compressionConflicts: UInt64?
        /// Timeline objects whose compression property was not interpreted
        /// under an MSF-01 catalog.
        public let compressionIgnored: UInt64?
        /// SAP-timeline objects whose origin carried an event-timeline header.
        public let eventTimelineHeadersIgnored: UInt64?
        /// Objects the in-group ordering stage of an "object"-mapped LOC track
        /// gave up on (a policy, not proof the network lost them).
        public let locOrderGaps: UInt64?
        /// Advances the ordering stage's capacity forced.
        public let locOrderForced: UInt64?
        /// LOCMAF objects (draft-einarsson-moq-locmaf-01 or -02, the track's
        /// packaging version) decoded and handed to delivery as canonical
        /// CMAF; the queue may still drop them. Each LOCMAF object a track
        /// subscription receives is counted once, here or in one of the next
        /// three.
        public let locmafObjectsRebuilt: UInt64?
        /// LOCMAF objects that could not be decoded: malformed, unsupported,
        /// without their reference, or refused by the per-group rules.
        public let locmafObjectsUndecodable: UInt64?
        /// LOCMAF objects held for a fill hand-off that did not come in time,
        /// or past the hold's capacity.
        public let locmafObjectsExpired: UInt64?
        /// LOCMAF objects whose group had already closed.
        public let locmafObjectsLate: UInt64?
        /// LOCMAF groups closed because a third opened while two were in
        /// flight.
        public let locmafGroupsEvicted: UInt64?
        /// LOCMAF decoder resets: a reset stream, a datagram, a second
        /// subgroup or a disabled track.
        public let locmafResets: UInt64?

        package init(objectsReceived: UInt64 = 0, objectsQueued: UInt64 = 0,
                     bytesQueued: UInt64 = 0, objectsDropped: UInt64 = 0,
                     groupsDropped: UInt64 = 0, keyframesDropped: UInt64 = 0,
                     parseDrops: UInt64 = 0, overflowEvents: UInt64 = 0,
                     pauseTransitions: UInt64 = 0, isPaused: Bool = false,
                     catalogDrops: UInt64? = nil, isCatalogComplete: Bool? = nil,
                     gapsReported: UInt64? = nil, gapTailsUnknown: UInt64? = nil,
                     reorderRefused: UInt64? = nil, tracksMalformed: UInt64? = nil,
                     catalogRevision: UInt32? = nil, objectsDecompressed: UInt64? = nil,
                     decompressFailures: UInt64? = nil, decompressLimited: UInt64? = nil,
                     compressionRefused: UInt64? = nil, compressionConflicts: UInt64? = nil,
                     compressionIgnored: UInt64? = nil,
                     eventTimelineHeadersIgnored: UInt64? = nil,
                     locOrderGaps: UInt64? = nil, locOrderForced: UInt64? = nil,
                     locmafObjectsRebuilt: UInt64? = nil,
                     locmafObjectsUndecodable: UInt64? = nil,
                     locmafObjectsExpired: UInt64? = nil, locmafObjectsLate: UInt64? = nil,
                     locmafGroupsEvicted: UInt64? = nil, locmafResets: UInt64? = nil) {
            self.objectsReceived = objectsReceived
            self.objectsQueued = objectsQueued
            self.bytesQueued = bytesQueued
            self.objectsDropped = objectsDropped
            self.groupsDropped = groupsDropped
            self.keyframesDropped = keyframesDropped
            self.parseDrops = parseDrops
            self.overflowEvents = overflowEvents
            self.pauseTransitions = pauseTransitions
            self.isPaused = isPaused
            self.catalogDrops = catalogDrops
            self.isCatalogComplete = isCatalogComplete
            self.gapsReported = gapsReported
            self.gapTailsUnknown = gapTailsUnknown
            self.reorderRefused = reorderRefused
            self.tracksMalformed = tracksMalformed
            self.catalogRevision = catalogRevision
            self.objectsDecompressed = objectsDecompressed
            self.decompressFailures = decompressFailures
            self.decompressLimited = decompressLimited
            self.compressionRefused = compressionRefused
            self.compressionConflicts = compressionConflicts
            self.compressionIgnored = compressionIgnored
            self.eventTimelineHeadersIgnored = eventTimelineHeadersIgnored
            self.locOrderGaps = locOrderGaps
            self.locOrderForced = locOrderForced
            self.locmafObjectsRebuilt = locmafObjectsRebuilt
            self.locmafObjectsUndecodable = locmafObjectsUndecodable
            self.locmafObjectsExpired = locmafObjectsExpired
            self.locmafObjectsLate = locmafObjectsLate
            self.locmafGroupsEvicted = locmafGroupsEvicted
            self.locmafResets = locmafResets
        }
    }

    public let endpoint: MoQEndpoint
    public let configuration: Configuration
    /// The engine's hook closures capture THIS object -- never the receiver
    /// or the endpoint -- so no retain cycle runs engine -> receiver ->
    /// endpoint -> engine, and both deinit backstops stay reachable.
    package let attachment: ReceiverAttachment
    package var backend: any ReceiverBackend { attachment.backend }
    private var state: ReceiverState { attachment.state }

    package init(endpoint: MoQEndpoint,
                 configuration: Configuration,
                 backend: any ReceiverBackend) {
        self.endpoint = endpoint
        self.configuration = configuration
        self.attachment = ReceiverAttachment(backend: backend)
    }

    deinit {
        /* Best-effort backstop: the app dropped the receiver without
         * close(). Skip if already detached -- the slot may belong to a
         * NEWER receiver by then. Remove the hook ONLY when the detach job
         * was accepted: once engine shutdown has begun, submissions are
         * rejected, and the still-installed hook is what makes the shutdown
         * teardown own the detach instead. */
        guard !attachment.state.isDetached else { return }
        let attachment = self.attachment
        let engine = endpoint.engine
        if engine.post({ attachment.finalizeDetach() }) {
            attachment.hook.remove(from: engine, kind: .receiver)
        }
    }

    // MARK: Lifecycle

    /// Attach to an existing endpoint (one receiver per endpoint; may share
    /// the endpoint with one ``MediaSender``). Synchronous: validation, the
    /// C-side attach, and the engine slot claim happen here; discovery
    /// proceeds on the endpoint's service thread. Throws
    /// ``MoQServiceError/unsupported`` for an endpoint without an
    /// installed-stack backend (the MoQService product provides one).
    public static func attach(to endpoint: MoQEndpoint,
                              configuration: Configuration) throws -> MediaReceiver {
        try configuration.validate()
        guard let factory = endpoint.backend as? any ReceiverBackendFactory else {
            throw MoQServiceError.unsupported
        }
        let backend = try factory.makeReceiverBackend(configuration: configuration)
        do {
            return try attach(to: endpoint, configuration: configuration,
                              backend: backend)
        } catch {
            backend.detach()    /* never leak the C receiver on a slot race */
            throw error
        }
    }

    /// The wiring behind the public attach, parameterized by backend; tests
    /// drive it with scripted backends. Throws `.wrongState` when the
    /// endpoint already has a receiver, `.closed` once it is shutting down.
    package static func attach(to endpoint: MoQEndpoint,
                               configuration: Configuration,
                               backend: any ReceiverBackend) throws -> MediaReceiver {
        try configuration.validate()
        let receiver = MediaReceiver(
            endpoint: endpoint, configuration: configuration, backend: backend)
        let attachment = receiver.attachment    /* NOT the receiver: no cycle */
        let token = try endpoint.engine.installPumpHook(
            kind: .receiver,
            run: { attachment.drainTrackEvents() },
            teardown: { attachment.finalizeDetach() })
        attachment.hook.set(token)
        return receiver
    }

    /// Detach from the endpoint: stops discovery, releases the attachment
    /// slot, and ends ``trackEvents`` cleanly (already-drained events still
    /// deliver first). Idempotent; safe concurrently with `endpoint.close()`
    /// (whichever runs first performs the one detach). Cancellation-immune:
    /// a cancelled caller still detaches.
    public func close() async {
        let attachment = self.attachment
        let engine = endpoint.engine
        await engine.postAndWait {
            attachment.finalizeDetach()
            attachment.hook.remove(from: engine, kind: .receiver)
        }
        /* A false return means the engine is shutting down (or gone): its
         * teardown pass performs the same detach. */
    }

    // MARK: Track discovery

    /// The discovery event stream. Single active consumer (a second
    /// concurrent `next()` throws ``MoQServiceError/wrongState``); a new
    /// iteration after one ends picks up from the current queue. Ends `nil`
    /// on clean close/detach after all queued events drain; throws
    /// ``MoQServiceError/fatal(code:)`` once drained when the receiver
    /// failed; throws ``MoQServiceError/interrupted`` only when it would
    /// have to WAIT while the endpoint latch is set (queued events deliver
    /// through the latch, like the C track-event poll). Extended-only records are
    /// consumed and skipped. Both event views share this consumer claim. A
    /// `next()` whose task is cancelled throws `CancellationError` before it
    /// takes any record, including between skipped records and after a wait.
    public var trackEvents: TrackEvents { TrackEvents(receiver: self) }

    /// Legacy events, fill terminals and local failures from one FIFO, without replay.
    /// Overlapping next calls on either view throw wrongState. As with
    /// trackEvents, already-staged records drain after detach; close does
    /// not promise to drain the native queue before destroying the receiver.
    public var trackEventsExtended: ExtendedTrackEvents { ExtendedTrackEvents(receiver: self) }

    /// Snapshot of every discovered track, in discovery order. Handles stay
    /// valid (and listed) after removal/end, mirroring the C handle
    /// lifetime.
    public var tracks: [MediaTrack] { state.orderedTracks() }

    // MARK: Objects

    /// The media object stream, strictly PULL-based: each element is one
    /// demand-driven poll on the service thread, and the C object queue is
    /// the ONLY buffer -- the configured overflow policy keeps acting on
    /// the real queue depth. Single active consumer (a second concurrent
    /// `next()` throws ``MoQServiceError/wrongState``); may be consumed
    /// concurrently with ``trackEvents`` by a different task. Objects drain
    /// after terminal, then the stream ends `nil` (clean) or throws
    /// ``MoQServiceError/fatal(code:)``. Throws
    /// ``MoQServiceError/interrupted`` while the endpoint latch is set,
    /// EVEN with objects queued -- the C object poll is latch-gated, unlike
    /// the track-event poll. Cancellation: a poll that already started
    /// delivers its object (exactly-once cleanup either way); a cancel
    /// before it starts leaves the queue untouched.
    public var objects: MediaObjects { MediaObjects(receiver: self) }

    /// Subscribe a discovered track (manual selection; pause/resume model).
    /// An ASYNCHRONOUS command, like C: success means validated and
    /// recorded -- peer acceptance surfaces as delivered objects, rejection
    /// as a `.ended` track event. Start mode and priority apply only when
    /// the underlying subscription is first issued; later calls are
    /// idempotent resume commands.
    public func subscribe(_ track: MediaTrack,
                          start: StartMode = .current,
                          priority: UInt8? = nil) async throws {
        try await subscribe(track, start: start, priority: priority, options: .init())
    }

    /// Explicit location/fill input for the first subscription. Native service
    /// validates the selected companion, negotiated version and ranges. Later
    /// calls validate options but only resume; they do not reconfigure.
    public func subscribe(_ track: MediaTrack,
                          start: StartMode = .current,
                          priority: UInt8? = nil,
                          options: MediaTrackSubscriptionOptions) async throws {
        try await command(for: track, name: "subscribe") { backend, id in
            backend.subscribe(handleID: id, start: start, priority: priority, options: options)
        }
    }

    /// Schedule cancellation of one known fill ID (including zero). Success
    /// records intent, not a winning terminal cause; a peer terminal may win.
    /// Leaves the parent, other fills and already-owned objects intact. Like
    /// subscribe, this command is accepted through the endpoint interrupt latch.
    public func cancelFill(_ track: MediaTrack, initiatingRequestID: UInt64) async throws {
        try await command(for: track, name: "cancel fill") { backend, id in
            backend.cancelFill(handleID: id, initiatingRequestID: initiatingRequestID)
        }
    }

    /// Request a draft-22 fill on the track's existing subscription: one
    /// UPDATE carrying `options`. The subscription, its filter and the
    /// track's other fills are unchanged. An ASYNCHRONOUS command, like C:
    /// success means recorded, not sent or accepted; it goes out once the
    /// track is delivering and no other UPDATE of it awaits a response.
    ///
    /// Its admission is an ``ExtendedTrackEvent/fillCreated(_:initiatingRequestID:)``
    /// on ``trackEventsExtended``, carrying the ID ``cancelFill(_:initiatingRequestID:)``
    /// takes. One command per track stays unobserved: until that event is
    /// dequeued by this receiver's event consumer -- not merely staged, and
    /// not by a cancelled wait -- a second call throws
    /// ``MoQServiceError/wouldBlock`` with no effect. ``trackEvents`` consumes
    /// and skips it, so the ID is lost there, exactly as for a short C poll;
    /// use ``trackEventsExtended`` to observe it. Several admitted fills may
    /// coexist. ``unsubscribe(_:)`` withdraws a command not yet taken by the
    /// service and never cancels admitted fills. Accepted through the
    /// endpoint interrupt latch. ``MoQServiceError/wrongState`` for a track
    /// not subscribed, disabled, ended, failed or removed;
    /// ``MoQServiceError/unsupported`` outside the draft-22 companion.
    public func fill(_ track: MediaTrack, options: MediaFillOptions) async throws {
        guard let handleID = attachment.handleID(for: track) else {
            throw MoQServiceError.invalidArgument(
                "fill: the track does not belong to this receiver")
        }
        let attachment = self.attachment
        try await endpoint.engine.perform {
            guard !attachment.state.isDetached else { throw MoQServiceError.closed }
            /* The native slot frees when the receipt is staged; this one
             * holds until the receipt is dequeued. */
            guard attachment.state.fillMayIssue(handleID) else {
                throw MoQServiceError.wouldBlock
            }
            try Self.check(attachment.backend.fillTrack(handleID: handleID, options: options),
                           name: "fill")
            attachment.state.noteFillIssued(handleID)
        }
    }

    /// Pause delivery and purge this track's queued objects; a later
    /// ``subscribe(_:start:priority:)`` resumes cheaply.
    public func unsubscribe(_ track: MediaTrack) async throws {
        try await command(for: track, name: "unsubscribe") { backend, id in
            backend.unsubscribe(handleID: id)
        }
    }

    /// Query the current native delivery state on the endpoint executor, not
    /// an event-derived cache. The snapshot may advance before the caller acts.
    /// Closed/detached receivers cannot be queried; staged events remain separate.
    public func trackStateExtended(_ track: MediaTrack) async throws -> ExtendedTrackSubscriptionState {
        guard let handleID = attachment.handleID(for: track) else {
            throw MoQServiceError.invalidArgument(
                "track state: the track does not belong to this receiver")
        }
        let attachment = self.attachment
        return try await endpoint.engine.perform {
            guard !attachment.state.isDetached else { throw MoQServiceError.closed }
            return try attachment.backend.trackState(handleID: handleID).get()
        }
    }

    // MARK: Observing

    /// A snapshot of the receiver's counters, read on the endpoint's service
    /// thread when called: nothing refreshes it between calls. A receiver at
    /// its terminal still answers; a closed one, or one whose endpoint
    /// closed, throws ``MoQServiceError/closed``. Not gated by the endpoint
    /// interrupt latch.
    public func statistics() async throws -> Statistics {
        let attachment = self.attachment
        return try await endpoint.engine.perform {
            guard !attachment.state.isDetached else { throw MoQServiceError.closed }
            return try attachment.backend.statistics()
        }
    }

    private func command(
        for track: MediaTrack, name: String,
        _ body: @escaping @Sendable (any ReceiverBackend, UInt64) -> ReceiverCommandResult
    ) async throws {
        guard let handleID = attachment.handleID(for: track) else {
            throw MoQServiceError.invalidArgument(
                "\(name): the track does not belong to this receiver")
        }
        let attachment = self.attachment
        try await endpoint.engine.perform {
            guard !attachment.state.isDetached else {
                throw MoQServiceError.closed
            }
            try Self.check(body(attachment.backend, handleID), name: name)
        }
    }

    private static func check(_ result: ReceiverCommandResult, name: String) throws {
        switch result {
        case .ok:
            return
        case .invalidArgument:
            throw MoQServiceError.invalidArgument("\(name): invalid track")
        case .wrongState:
            throw MoQServiceError.wrongState
        case .closed:
            throw MoQServiceError.closed
        case .unsupported:
            throw MoQServiceError.unsupported
        case .wouldBlock:
            throw MoQServiceError.wouldBlock
        case .nativeFailure(let code):
            throw MoQServiceError.internalError(code)
        }
    }

    // MARK: Stream plumbing

    /// One stream element; see ``trackEvents`` for the contract.
    package func nextTrackEvent() async throws -> TrackEvent? {
        guard case .legacy(let event)? = try await nextEvent(includeExtended: false) else { return nil }
        return event
    }

    package func nextExtendedTrackEvent() async throws -> ExtendedTrackEvent? {
        try await nextEvent(includeExtended: true)
    }

    private func nextEvent(includeExtended: Bool) async throws -> ExtendedTrackEvent? {
        guard state.claimConsumer() else {
            throw MoQServiceError.wrongState
        }
        defer { state.releaseConsumer() }
        while true {
            /* Decided before anything is dequeued, on entry and after every
             * wake: a cancelled call consumes nothing, so it can neither
             * lose a record nor release a fill receipt's command. */
            try Task.checkCancellation()
            switch state.takeNext() {
            case .item(let event, let freedCapacity):
                /* Consuming this event dropped the FIFO below its cap, so a
                 * demand can now stage the retained surplus and poll. Wake any
                 * parked object waiter to re-evaluate -- without this the async
                 * object stream would sit until an unrelated engine wake. */
                if freedCapacity { endpoint.engine.nudgeWaiters() }
                if includeExtended { return event }
                if case .legacy = event { return event }
                // Keep the same consumer claim across filtered records and waits.
                continue
            case .terminalClean:
                return nil
            case .terminalFatal(let code):
                throw MoQServiceError.fatal(code: code)
            case .empty:
                break
            }
            do {
                try await endpoint.engine.waitUntil { [state] in
                    state.hasItemOrTerminal ? .satisfied : .pending
                }
            } catch let error as MoQServiceError where error == .closed {
                /* Engine shutdown: the teardown pass marked us terminal
                 * (after a final drain) -- loop to deliver what remains.
                 * Defensive nil if the state somehow never terminalized. */
                if !state.hasItemOrTerminal { return nil }
            }
        }
    }

    /// One object-stream element; see ``objects`` for the contract.
    package func nextObject() async throws -> MediaObject? {
        guard state.claimObjectsConsumer() else {
            throw MoQServiceError.wrongState
        }
        defer { state.releaseObjectsConsumer() }
        let attachment = self.attachment
        while true {
            let demand: ReceiverAttachment.ObjectDemand
            do {
                /* One demand = one service-thread poll. perform's started-
                 * job rule IS the cancellation guarantee: a poll that
                 * already began always delivers its result, so a
                 * transferred object reaches the (even cancelled) caller
                 * and ARC performs the one cleanup. */
                demand = try await endpoint.engine.perform {
                    attachment.demandObject()
                }
            } catch let error as MoQServiceError where error == .closed {
                /* Engine gone: teardown detached us. Undelivered C-queued
                 * objects died with the C receiver (destroy semantics). */
                return try state.finalObjectDisposition()
            }
            switch demand {
            case .object(let object):
                return object
            case .interrupted:
                throw MoQServiceError.interrupted
            case .terminalClean:
                return nil
            case .terminalFatal(let code):
                throw MoQServiceError.fatal(code: code)
            case .empty:
                do {
                    try await endpoint.engine.waitUntil {
                        attachment.objectWaiterReady ? .satisfied : .pending
                    }
                } catch let error as MoQServiceError where error == .closed {
                    return try state.finalObjectDisposition()
                }
            }
        }
    }
}

// MARK: - The engine-facing attachment

/// The receiver's engine-facing half: the backend plus all state the pump
/// hook touches. Deliberately references NEITHER the receiver NOR the
/// endpoint, so the engine's hook slot never keeps them alive (their deinit
/// backstops must stay reachable when an app forgets close()).
@available(macOS 13.0, iOS 16.0, tvOS 16.0, watchOS 9.0, *)
package final class ReceiverAttachment: @unchecked Sendable {

    /// Which installation of the receiver hook is this attachment's.
    package let hook = PumpHookOwnership()

    package let backend: any ReceiverBackend
    fileprivate let state = ReceiverState()

    init(backend: any ReceiverBackend) {
        self.backend = backend
    }

    /// Drain the backend's event queue into the bounded Swift FIFO, staging at
    /// most ``ReceiverState/stagingCapacity`` (64, matching the C queue default
    /// this backend uses). Stops BEFORE polling once staging is full, leaving
    /// the surplus backend-owned (end-to-end backpressure) -- so a full ring
    /// costs zero backend polls. Runs on the service thread every engine pass.
    ///
    /// Returns `true` when it stopped because staging is full (the backend may
    /// still hold events, including a `TRACK_ADDED` for an object not yet
    /// delivered); `false` when it drained to empty or hit a terminal.
    @discardableResult
    package func drainTrackEvents() -> Bool {
        while true {
            guard !state.isDetached else { return false }
            if state.stagingIsFull { return true }   // stop before the 65th poll
            switch backend.pollTrackEvent() {
            case .none:
                return false
            case .closed:
                state.markTerminal(fatal: backend.isFatal,
                                   code: backend.fatalCode)
                return false
            case .event(let polled):
                state.integrate(polled)
            }
        }
    }

    /// Read-only observability (package-internal, no behavior change): the
    /// number of track events currently staged in the Swift FIFO. Lets tests
    /// assert the eager drain's staging depth directly.
    package var stagedTrackEventCount: Int { state.stagedCount }

    /// One consumed staged track event, exactly the vocabulary the real
    /// stream consumer (`nextTrackEvent`) drives through `state.takeNext()`.
    /// Package-internal test-drive seam: NOT a public API and NOT a config
    /// field -- it lets a synchronous test free ring slots and observe order,
    /// identity, and terminal disposition without the async engine, so the
    /// bounded-staging contract is provable deterministically.
    package enum TakenTrackEvent: Sendable {
        case item(ExtendedTrackEvent)
        case empty
        case terminalClean
        case terminalFatal(code: UInt64)
    }

    /// Consume one staged track event (front of the FIFO), or report the
    /// terminal disposition once the FIFO is drained. A faithful pass-through
    /// of the consumer's `state.takeNext()` step.
    package func takeStagedTrackEvent() -> TakenTrackEvent {
        switch state.takeNext() {
        case .item(let event, _):     return .item(event)
        case .empty:                  return .empty
        case .terminalClean:          return .terminalClean
        case .terminalFatal(let code): return .terminalFatal(code: code)
        }
    }

    /// Exactly-once detach (service thread): the first caller — receiver
    /// close, the receiver deinit backstop, or the engine's shutdown
    /// teardown — wins.
    package func finalizeDetach() {
        guard state.beginDetach() else { return }
        backend.detach()
    }

    // MARK: Objects (demand-driven; the C queue is the only buffer)

    package enum ObjectDemand {
        case object(MediaObject)
        case empty
        case interrupted
        case terminalClean
        case terminalFatal(code: UInt64)
    }

    /// One demand: drain pending track events FIRST (the C discipline —
    /// every handle is known before its first object), then poll ONE
    /// object. Service thread only.
    package func demandObject() -> ObjectDemand {
        while true {
            guard !state.isDetached else { return state.objectTerminalDemand() }
            // If staging filled up, a required TRACK_ADDED for the next object
            // may still be retained in the backend. There is no queued-track
            // predicate in the backend protocol, so use the staging state as
            // the gate: do NOT poll an object -- neither adopt nor discard it --
            // until the consumer frees a slot and the add can be staged first.
            if drainTrackEvents() { return .empty }
            switch backend.pollObject() {
            case .none:
                return .empty
            case .interrupted:
                return .interrupted
            case .closed:
                state.markTerminal(fatal: backend.isFatal,
                                   code: backend.fatalCode)
                return state.objectTerminalDemand()
            case .object(let polled):
                guard let track = state.track(for: polled.handleID) else {
                    /* Impossible per the C contract (TRACK_ADDED precedes
                     * every object); never leak the transferred buffers. */
                    polled.storage.cleanup()
                    continue
                }
                return .object(MediaObject(
                    storage: polled.storage,
                    track: track,
                    isKeyframe: polled.isKeyframe,
                    endsGroup: polled.endsGroup,
                    isDatagram: polled.isDatagram,
                    presentationTime: polled.presentationTime,
                    decodeTime: polled.decodeTime,
                    compositionOffset: polled.compositionOffset,
                    captureTime: polled.captureTime,
                    wireIdentity: polled.wireIdentity,
                    metadata: polled.metadata,
                    objectProperties: polled.objectProperties,
                    trackProperties: polled.trackProperties,
                    delivery: polled.delivery))
            }
        }
    }

    /// The parked object consumer's level term: something to poll, or a
    /// terminal state to report. Evaluated on the service thread each pass.
    ///
    /// Backend-driven readiness (a queued object AND a backend terminal, which
    /// `demandObject()` observes only via `pollObject()`) is *ready* only when
    /// the Swift track-event FIFO has room: `demandObject()` drains events
    /// before polling and returns `.empty` when that drain stops on a full
    /// FIFO, so reporting either as ready while full would wake the waiter into
    /// an immediate `.empty` and re-park -- a hot retry that also burns a
    /// service-thread `perform` each pass. Gating both on `!stagingIsFull`
    /// closes that edge; `nextTrackEvent()` nudges the engine when it frees a
    /// slot so the waiter is re-evaluated (see ``Taken``). Detach is the one
    /// exception: `demandObject()` reports the Swift-side terminal disposition
    /// without polling the backend, so it needs no capacity.
    package var objectWaiterReady: Bool {
        state.isDetached
            || (!state.stagingIsFull
                && (backend.hasQueuedObjects || backend.isTerminal))
    }

    /// The stable handle for a track discovered by THIS receiver.
    package func handleID(for track: MediaTrack) -> UInt64? {
        state.handleID(for: track)
    }
}

// MARK: - Track event stream

/// The ``MediaReceiver/trackEvents`` async sequence.
@available(macOS 13.0, iOS 16.0, tvOS 16.0, watchOS 9.0, *)
public struct TrackEvents: AsyncSequence, Sendable {
    public typealias Element = TrackEvent

    let receiver: MediaReceiver

    public func makeAsyncIterator() -> Iterator {
        Iterator(receiver: receiver)
    }

    public struct Iterator: AsyncIteratorProtocol {
        let receiver: MediaReceiver
        public mutating func next() async throws -> TrackEvent? {
            try await receiver.nextTrackEvent()
        }
    }

    /// Convenience for the common player shape: consume discovery events
    /// until the first VIDEO track is added and return it; nil when the
    /// stream ends first (clean close with no video). Other events are
    /// consumed and dropped; the single-consumer rule applies while this
    /// runs, and a later iteration picks up from the current queue.
    public func firstVideoTrack() async throws -> MediaTrack? {
        for try await event in self {
            if case .added(let track) = event,
               track.description.mediaType == .video {
                return track
            }
        }
        return nil
    }
}

/// The ``MediaReceiver/objects`` async sequence.
@available(macOS 13.0, iOS 16.0, tvOS 16.0, watchOS 9.0, *)
public struct MediaObjects: AsyncSequence, Sendable {
    public typealias Element = MediaObject

    let receiver: MediaReceiver

    public func makeAsyncIterator() -> Iterator {
        Iterator(receiver: receiver)
    }

    public struct Iterator: AsyncIteratorProtocol {
        let receiver: MediaReceiver
        public mutating func next() async throws -> MediaObject? {
            try await receiver.nextObject()
        }
    }
}

// MARK: - Lock-guarded receiver state

/// FIFO + track map + terminal/consumer flags. Mutated by the service
/// thread (drain/teardown) and read/popped by consumer tasks; one lock
/// guards it all. Lock order: this lock may take a MediaTrack's inner lock
/// (updateDescription); nothing takes them in reverse.
@available(macOS 13.0, iOS 16.0, tvOS 16.0, watchOS 9.0, *)
private final class ReceiverState: @unchecked Sendable {

    enum Taken {
        /// `freedCapacity` is true when this pop dropped the FIFO out of a
        /// full state -- the edge that makes a parked object waiter runnable
        /// again, so the consumer nudges the engine to re-evaluate it.
        case item(ExtendedTrackEvent, freedCapacity: Bool)
        case empty
        case terminalClean
        case terminalFatal(code: UInt64)
    }

    /// A staged event; a fill receipt also names the command it answers.
    private struct Staged {
        let event: ExtendedTrackEvent
        let receipt: (handleID: UInt64, generation: UInt64)?
    }

    /// A fill command's binding-private occupancy, per track handle: issued
    /// (no receipt staged yet), or its receipt staged but not dequeued. The
    /// native slot frees when the eager drain polls the receipt; this one
    /// holds until the application's consumer takes it.
    private enum FillOccupancy: Equatable {
        case issued(UInt64)
        case staged(UInt64)
    }

    private let lock = NSLock()
    private var fifo: [Staged] = []
    private var fillOccupancy: [UInt64: FillOccupancy] = [:]
    private var fillGeneration: UInt64 = 0
    private var tracksByID: [UInt64: MediaTrack] = [:]
    private var idsByTrack: [ObjectIdentifier: UInt64] = [:]
    private var ordered: [MediaTrack] = []
    private var terminal = false
    private var fatal = false
    private var fatalCode: UInt64 = 0
    private var detached = false
    private var consumerBusy = false
    private var objectsConsumerBusy = false

    /// Map one polled backend event into the model and queue it. Unknown
    /// handles (an update/remove for a track never added) are dropped
    /// defensively — the C receiver never emits that ordering.
    func integrate(_ polled: ReceiverPolledEvent) {
        lock.lock()
        defer { lock.unlock() }
        switch polled.kind {
        case .added:
            guard let description = polled.trackDescription else { return }
            let track = MediaTrack(description: description)
            tracksByID[polled.handleID] = track
            idsByTrack[ObjectIdentifier(track)] = polled.handleID
            ordered.append(track)
            fifo.append(Staged(event: .legacy(.added(track)), receipt: nil))
        case .updated:
            guard let track = tracksByID[polled.handleID] else { return }
            if let description = polled.trackDescription {
                track.updateDescription(description)
            }
            fifo.append(Staged(event: .legacy(.updated(track)), receipt: nil))
        case .removed:
            guard let track = tracksByID[polled.handleID] else { return }
            fifo.append(Staged(event: .legacy(.removed(track)), receipt: nil))
        case .ended:
            guard let track = tracksByID[polled.handleID] else { return }
            fifo.append(Staged(event: .legacy(.ended(track)), receipt: nil))
        case .parseDrop:
            /* Non-fatal diagnostic for a known track; never a track end. The
             * class is part of the diagnostic -- a missing class is dropped,
             * never defaulted to .media. */
            guard let track = tracksByID[polled.handleID],
                  let cls = polled.parseDropClass else { return }
            fifo.append(Staged(event: .legacy(.parseDrop(track, class: cls,
                                   total: polled.parseDropTotal,
                                   delta: polled.parseDropDelta)), receipt: nil))
        case .catalogReady:
            fifo.append(Staged(event: .legacy(.catalogReady), receipt: nil))
        case .fillTerminal(let terminal):
            guard let track = tracksByID[polled.handleID] else { return }
            fifo.append(Staged(event: .fillTerminal(track, terminal), receipt: nil))
        case .localFailure(let localResult):
            guard let track = tracksByID[polled.handleID] else { return }
            fifo.append(Staged(event: .localFailure(track, localResult: localResult), receipt: nil))
        case .updateLocalFailure(let localResult):
            guard let track = tracksByID[polled.handleID] else { return }
            fifo.append(Staged(event: .updateLocalFailure(track, localResult: localResult), receipt: nil))
        case .deliveryLocalFailure(let localResult, let origin, let initiatingRequestID):
            guard let track = tracksByID[polled.handleID] else { return }
            fifo.append(Staged(event: .deliveryLocalFailure(track, localResult: localResult,
                                               origin: origin, initiatingRequestID: initiatingRequestID), receipt: nil))
        case .fillCreated(let initiatingRequestID):
            guard let track = tracksByID[polled.handleID] else { return }
            var receipt: (handleID: UInt64, generation: UInt64)?
            if case .issued(let generation)? = fillOccupancy[polled.handleID] {
                fillOccupancy[polled.handleID] = .staged(generation)
                receipt = (polled.handleID, generation)
            }
            fifo.append(Staged(event: .fillCreated(track, initiatingRequestID: initiatingRequestID),
                               receipt: receipt))
        }
    }

    /// Whether `fill` may ask the backend: not while a receipt is staged
    /// but not yet dequeued. An issued command without a staged receipt is
    /// the backend's to refuse (or, withdrawn, to accept a successor).
    func fillMayIssue(_ handleID: UInt64) -> Bool {
        lock.lock(); defer { lock.unlock() }
        if case .staged? = fillOccupancy[handleID] { return false }
        return true
    }

    /// A new command was recorded: it takes a new private generation.
    func noteFillIssued(_ handleID: UInt64) {
        lock.lock(); defer { lock.unlock() }
        fillGeneration += 1
        fillOccupancy[handleID] = .issued(fillGeneration)
    }

    func markTerminal(fatal isFatal: Bool, code: UInt64) {
        lock.lock()
        defer { lock.unlock() }
        terminal = true
        if isFatal && !fatal {          /* first fatal classification wins */
            fatal = true
            fatalCode = code
        }
    }

    /// True exactly once: the winner performs the backend detach.
    func beginDetach() -> Bool {
        lock.lock()
        defer { lock.unlock() }
        if detached { return false }
        detached = true
        terminal = true                 /* detach is a clean terminal unless
                                         * a fatal was already recorded */
        return true
    }

    var isDetached: Bool {
        lock.lock(); defer { lock.unlock() }
        return detached
    }

    var hasItemOrTerminal: Bool {
        lock.lock(); defer { lock.unlock() }
        return !fifo.isEmpty || terminal
    }

    /// The bound on Swift-side track-event staging: matches the C queue default
    /// this backend uses (no public config field). Surplus beyond this stays
    /// backend-owned so backpressure reaches the peer end to end.
    static let stagingCapacity = 64

    /// Read-only observability of the staged track-event count. No mutation,
    /// no behavior change; lets tests observe the FIFO depth.
    var stagedCount: Int {
        lock.lock(); defer { lock.unlock() }
        return fifo.count
    }

    /// True once staging has reached ``stagingCapacity`` -- the eager drain
    /// stops before polling further, leaving the surplus backend-owned.
    var stagingIsFull: Bool {
        lock.lock(); defer { lock.unlock() }
        return fifo.count >= Self.stagingCapacity
    }

    func takeNext() -> Taken {
        lock.lock()
        defer { lock.unlock() }
        if !fifo.isEmpty {
            let wasFull = fifo.count >= Self.stagingCapacity
            let staged = fifo.removeFirst()
            /* Dequeuing a receipt frees only the command it answers. */
            if let receipt = staged.receipt,
               fillOccupancy[receipt.handleID] == .staged(receipt.generation) {
                fillOccupancy[receipt.handleID] = nil
            }
            return .item(staged.event, freedCapacity: wasFull)
        }
        if terminal {
            return fatal ? .terminalFatal(code: fatalCode) : .terminalClean
        }
        return .empty
    }

    func claimConsumer() -> Bool {
        lock.lock(); defer { lock.unlock() }
        if consumerBusy { return false }
        consumerBusy = true
        return true
    }

    func releaseConsumer() {
        lock.lock()
        consumerBusy = false
        lock.unlock()
    }

    func claimObjectsConsumer() -> Bool {
        lock.lock(); defer { lock.unlock() }
        if objectsConsumerBusy { return false }
        objectsConsumerBusy = true
        return true
    }

    func releaseObjectsConsumer() {
        lock.lock()
        objectsConsumerBusy = false
        lock.unlock()
    }

    func orderedTracks() -> [MediaTrack] {
        lock.lock(); defer { lock.unlock() }
        return ordered
    }

    func track(for handleID: UInt64) -> MediaTrack? {
        lock.lock(); defer { lock.unlock() }
        return tracksByID[handleID]
    }

    func handleID(for track: MediaTrack) -> UInt64? {
        lock.lock(); defer { lock.unlock() }
        return idsByTrack[ObjectIdentifier(track)]
    }

    /// The object stream's answer once the receiver is terminal/detached.
    func objectTerminalDemand() -> ReceiverAttachment.ObjectDemand {
        lock.lock(); defer { lock.unlock() }
        return fatal ? .terminalFatal(code: fatalCode) : .terminalClean
    }

    /// The object stream's answer once the ENGINE is gone: nil for a clean
    /// end, or the recorded fatal.
    func finalObjectDisposition() throws -> MediaObject? {
        lock.lock(); defer { lock.unlock() }
        if fatal { throw MoQServiceError.fatal(code: fatalCode) }
        return nil
    }
}
