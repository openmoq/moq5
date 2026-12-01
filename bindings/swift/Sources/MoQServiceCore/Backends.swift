import Foundation

/// Package-internal backend seams.
///
/// The public model types are written against these protocols so the whole
/// async surface is unit-testable with scripted implementations — no relay,
/// no network, no wall-clock. The real implementations (over the C service
/// tier via the CMoQService system module) live in the MoQService target; the
/// scripted ones live in MoQServiceCoreTests.
///
/// These are implementation seams, not public API: everything here is
/// `package`-scoped on purpose.

/// What one blocking activity wait observed (the C `moq_endpoint_wait` /
/// receiver-wait / sender-wait return vocabulary: MOQ_OK / MOQ_DONE /
/// MOQ_ERR_INTERRUPTED / MOQ_ERR_CLOSED).
@available(macOS 13.0, iOS 16.0, tvOS 16.0, watchOS 9.0, *)
package enum EndpointWaitResult: Sendable, Hashable {
    case activity, timeout, interrupted, closed
}

/// One drain call's outcome (the C `moq_endpoint_drain` vocabulary; the
/// wrong-thread state cannot occur -- the engine never calls from the C
/// network thread).
@available(macOS 13.0, iOS 16.0, tvOS 16.0, watchOS 9.0, *)
package enum EndpointDrainResult: Sendable, Hashable {
    case complete, timeout, interrupted, closed, unsupported
}

/// The endpoint's transport backing. Two call classes with different rules:
///
/// Any-thread (C-snapshot semantics): `state`, `negotiatedVersion`,
/// `isFatal`, `fatalCode`, `setInterrupted`, `wake`. `wake` is the C pump
/// nudge: coalesced, LEVEL-retained (a wake landing before the next wait is
/// not lost), non-allocating, harmless after stop.
///
/// Service-thread only, never concurrent (the engine is the sole caller):
/// `waitForActivity` (the ONE blocking C wait; which C wait it maps to --
/// endpoint, receiver, or sender -- is this backend's choice), `drain`,
/// `stop` (joins the C network thread), `destroy`.
@available(macOS 13.0, iOS 16.0, tvOS 16.0, watchOS 9.0, *)
package protocol EndpointBackend: AnyObject, Sendable {
    var state: MoQEndpoint.State { get }
    var negotiatedVersion: MoQVersion? { get }
    var negotiatedWireVersion: WireVersion? { get }
    /// The session-wide GOAWAY's New Session URI, `nil` until one arrives.
    var goawayNewSessionURI: Data? { get }
    var isFatal: Bool { get }
    var fatalCode: UInt64 { get }
    /// Why the endpoint went terminal, classified transport-agnostically.
    /// Meaningful once `state == .closed`; drives how `established()` throws.
    var terminalFailure: TerminalFailure { get }
    func setInterrupted(_ interrupted: Bool)
    func wake()
    func waitForActivity(timeoutMicroseconds: UInt64) -> EndpointWaitResult
    func drain(timeoutMicroseconds: UInt64) -> EndpointDrainResult
    func stop()
    func destroy()
}

@available(macOS 13.0, iOS 16.0, tvOS 16.0, watchOS 9.0, *)
extension EndpointBackend {
    package var negotiatedWireVersion: WireVersion? { negotiatedVersion.map(WireVersion.init) }
    package var goawayNewSessionURI: Data? { nil }
}

/// Mirror of the C `moq_endpoint_terminal_reason_t`, carrying the transport-
/// native detail code (a QUIC CRYPTO_ERROR / TLS alert for the TLS cases).
@available(macOS 13.0, iOS 16.0, tvOS 16.0, watchOS 9.0, *)
package enum TerminalFailure: Sendable, Equatable {
    case none                           // not terminal, or reason unknown
    case clean                          // clean close
    case protocolFatal(code: UInt64)    // MoQ/bridge fatal code
    case tlsCertificate(code: UInt64)   // peer certificate verification failed
    case tls(code: UInt64)              // other TLS/crypto handshake failure
    case transport(code: UInt64)        // generic transport/handshake failure
}

/// One track event polled from the receiver backend (the C
/// `moq_media_track_event_t`, eagerly copied). `handleID` is the stable
/// track identity: the same C `moq_media_track_t*` (never recycled for the
/// receiver's life) always maps to the same ID, so the Swift side can keep
/// one `MediaTrack` instance per handle. `trackDescription` is a deep copy
/// taken AT poll time on the service thread — no C borrow crosses this seam.
/// `configGeneration` is the generation of the description the event
/// announces. An MSF-02 replacement links two handles: its `.removed` names
/// the successor (`replacedByHandleID`) and the `.added` right after it names
/// the predecessor (`replacesHandleID`); both are nil on every other event
/// and when the native event does not carry them.
@available(macOS 13.0, iOS 16.0, tvOS 16.0, watchOS 9.0, *)
package struct ReceiverPolledEvent: Sendable {
    package enum Kind: Sendable {
        case added, updated, removed, ended, catalogReady, parseDrop
        case fillTerminal(MediaFillTerminal)
        case localFailure(localResult: Int32?)
        case updateLocalFailure(localResult: Int32?)
        case deliveryLocalFailure(localResult: Int32?, origin: UInt32?, initiatingRequestID: UInt64?)
        /// A fill_track command was admitted; nil when the sized output
        /// omitted the complete ID.
        case fillCreated(initiatingRequestID: UInt64?)
    }
    package var kind: Kind
    package var handleID: UInt64
    package var trackDescription: TrackDescription?
    /* parseDrop only; ignored for other kinds. */
    package var parseDropClass: ParseDropClass?
    package var parseDropTotal: UInt64
    package var parseDropDelta: UInt64
    package var configGeneration: UInt32
    package var replacesHandleID: UInt64?
    package var replacedByHandleID: UInt64?

    package init(kind: Kind, handleID: UInt64,
                 trackDescription: TrackDescription?,
                 parseDropClass: ParseDropClass? = nil,
                 parseDropTotal: UInt64 = 0,
                 parseDropDelta: UInt64 = 0,
                 configGeneration: UInt32 = 0,
                 replacesHandleID: UInt64? = nil,
                 replacedByHandleID: UInt64? = nil) {
        self.kind = kind
        self.handleID = handleID
        self.trackDescription = trackDescription
        self.parseDropClass = parseDropClass
        self.parseDropTotal = parseDropTotal
        self.parseDropDelta = parseDropDelta
        self.configGeneration = configGeneration
        self.replacesHandleID = replacesHandleID
        self.replacedByHandleID = replacedByHandleID
    }
}

/// One `pollTrackEvent` outcome (the C `moq_media_receiver_poll_track`
/// vocabulary: MOQ_OK / MOQ_DONE / MOQ_ERR_CLOSED-when-empty-and-terminal).
@available(macOS 13.0, iOS 16.0, tvOS 16.0, watchOS 9.0, *)
package enum ReceiverPollResult: Sendable {
    case event(ReceiverPolledEvent)
    case none
    case closed
}

/// One media object polled from the receiver backend with EXCLUSIVE
/// ownership (the C `moq_media_object_t` on MOQ_OK): `storage` owns the
/// transferred buffers and is released exactly once by ``MediaObject``'s
/// deinit. Metadata is copied at poll time; `handleID` resolves to the
/// `MediaTrack` delivered by the track-event stream.
@available(macOS 13.0, iOS 16.0, tvOS 16.0, watchOS 9.0, *)
package struct ReceiverPolledObject: Sendable {
    package var handleID: UInt64
    package var storage: any OwnedObjectStorage
    package var isKeyframe: Bool
    package var endsGroup: Bool
    package var isDatagram: Bool
    package var presentationTime: Duration
    package var decodeTime: Duration
    package var compositionOffset: Duration
    package var captureTime: Date?
    package var wireIdentity: MediaObjectIdentity?
    package var metadata: MediaObjectMetadata?
    package var objectProperties: Data?
    package var trackProperties: Data?
    package var delivery: MediaObjectDelivery?

    package init(handleID: UInt64, storage: any OwnedObjectStorage,
                 isKeyframe: Bool, endsGroup: Bool, isDatagram: Bool,
                 presentationTime: Duration, decodeTime: Duration,
                 compositionOffset: Duration, captureTime: Date?,
                 wireIdentity: MediaObjectIdentity? = nil,
                 metadata: MediaObjectMetadata? = nil,
                 objectProperties: Data? = nil,
                 trackProperties: Data? = nil,
                 delivery: MediaObjectDelivery? = nil) {
        self.handleID = handleID
        self.storage = storage
        self.isKeyframe = isKeyframe
        self.endsGroup = endsGroup
        self.isDatagram = isDatagram
        self.presentationTime = presentationTime
        self.decodeTime = decodeTime
        self.compositionOffset = compositionOffset
        self.captureTime = captureTime
        self.wireIdentity = wireIdentity
        self.metadata = metadata
        self.objectProperties = objectProperties
        self.trackProperties = trackProperties
        self.delivery = delivery
    }
}

/// One `pollObject` outcome (the C `moq_media_receiver_poll_object`
/// vocabulary). Unlike the track-event poll, this IS latch-gated: the C
/// side checks the endpoint latch before inspecting the queue, so
/// `.interrupted` wins even over queued objects.
@available(macOS 13.0, iOS 16.0, tvOS 16.0, watchOS 9.0, *)
package enum ReceiverObjectPollResult: Sendable {
    case object(ReceiverPolledObject)   /* MOQ_OK: ownership transferred */
    case none                           /* MOQ_DONE */
    case interrupted                    /* MOQ_ERR_INTERRUPTED (latch) */
    case closed                         /* MOQ_ERR_CLOSED (empty AND terminal) */
}

/// One subscribe/unsubscribe/cancel-fill outcome (asynchronous commands in C:
/// ok means validated-and-recorded, not peer-accepted).
@available(macOS 13.0, iOS 16.0, tvOS 16.0, watchOS 9.0, *)
package enum ReceiverCommandResult: Sendable {
    case ok
    case invalidArgument
    case wrongState                     /* track already ended */
    case closed
    case unsupported                    /* MSF namespace-override tracks */
    case wouldBlock                     /* fill: the previous command's receipt
                                         * is not yet observed */
    case nativeFailure(Int32)           /* unmodeled refusal, lossless */
}

/// An endpoint backend that can vend REAL attachment backends (the
/// installed-mode C bridge conforms; scripted test backends do not, so the
/// public attach keeps throwing `.unsupported` against them). The factory
/// call creates the C-side attachment (e.g. `moq_media_receiver_attach`) --
/// callable from the attach caller's thread, per the C service contract.
@available(macOS 13.0, iOS 16.0, tvOS 16.0, watchOS 9.0, *)
package protocol ReceiverBackendFactory {
    func makeReceiverBackend(
        configuration: MediaReceiver.Configuration) throws -> any ReceiverBackend
}

/// Receiver-side backing. SAP/timeline record polling lands later.
///
/// Any-thread C snapshots: `isFatal`/`fatalCode` (composing the receiver's
/// own fatal codes with the endpoint's), `isTerminal` (closed OR fatal --
/// the object waiter's level term), `hasQueuedObjects` (stats under the C
/// receiver lock). Service-thread only: `pollTrackEvent`, `pollObject`,
/// `subscribe`, `unsubscribe`, `cancelFill`, `fillTrack`, `trackState`,
/// `statistics`, and `detach` (the C receiver destroy, called
/// exactly once, after which NO method may be called; queued undelivered
/// objects die with it, like the C destroy).
@available(macOS 13.0, iOS 16.0, tvOS 16.0, watchOS 9.0, *)
package protocol ReceiverBackend: AnyObject, Sendable {
    var isFatal: Bool { get }
    var fatalCode: UInt64 { get }
    var isTerminal: Bool { get }
    var hasQueuedObjects: Bool { get }
    func pollTrackEvent() -> ReceiverPollResult
    func pollObject() -> ReceiverObjectPollResult
    func subscribe(handleID: UInt64, start: StartMode,
                   priority: UInt8?, options: MediaTrackSubscriptionOptions) -> ReceiverCommandResult
    func unsubscribe(handleID: UInt64) -> ReceiverCommandResult
    func cancelFill(handleID: UInt64, initiatingRequestID: UInt64) -> ReceiverCommandResult
    func fillTrack(handleID: UInt64, options: MediaFillOptions) -> ReceiverCommandResult
    func trackState(handleID: UInt64) -> Result<ExtendedTrackSubscriptionState, MoQServiceError>
    /// One stats snapshot (`moq_media_receiver_get_stats`), copied.
    func statistics() throws -> MediaReceiver.Statistics
    func detach()
}

/// One write/endTrack outcome (the C media_sender vocabulary). For write,
/// `.ok` means ownership transferred; every other case transfers nothing.
@available(macOS 13.0, iOS 16.0, tvOS 16.0, watchOS 9.0, *)
package enum SenderOperationResult: Sendable {
    case ok
    case wouldBlock        /* bounded queue full / no anchor; retryable */
    case invalidArgument
    case wrongState        /* ended/removed/VOD track, or after complete */
    case interrupted       /* the endpoint latch (C checks it in write) */
    case closed            /* terminal; discriminate via isFatal/fatalCode */
    case outOfMemory       /* allocation failure (payload buffer, C NOMEM) */
    case unsupported       /* native companion/profile eligibility refusal */
}

/// One addTrack outcome.
@available(macOS 13.0, iOS 16.0, tvOS 16.0, watchOS 9.0, *)
package enum SenderAddTrackResult: Sendable {
    case track(handleID: UInt64)
    case invalidArgument   /* duplicate name, malformed cfg, bad CP refs */
    case wouldBlock        /* post-ready add vs a name still tearing down */
    case wrongState        /* after complete() */
    case closed
    case outOfMemory
}

/// One bounded sender wait's outcome (the S0 `moq_media_sender_wait`
/// vocabulary; its level is ready AND active-queue headroom, and the latch,
/// then terminal state, WIN over the level).
@available(macOS 13.0, iOS 16.0, tvOS 16.0, watchOS 9.0, *)
package enum SenderWaitOutcome: Sendable {
    case activity          /* MOQ_OK: level holds OR the endpoint
                              woke -- attempt (another) write now; the
                              level is NOT guaranteed */
    case timeout           /* MOQ_DONE */
    case interrupted
    case closed
}

/// An endpoint backend that can vend REAL sender backends (the
/// installed-mode C bridge conforms); see ``ReceiverBackendFactory``.
@available(macOS 13.0, iOS 16.0, tvOS 16.0, watchOS 9.0, *)
package protocol SenderBackendFactory {
    func makeSenderBackend(
        configuration: MediaSender.Configuration) throws -> any SenderBackend
}

/// Sender-side backing. Subscriber/demand events, remove/convert/complete,
/// and stats are not part of this backing.
///
/// Any-thread C snapshots: `isReady` (announced + catalog published, NOT
/// demand), `isTerminal` (closed OR fatal), `isFatal`/`fatalCode` (the
/// terminal discriminator -- C collapses fatal and clean terminal into
/// MOQ_ERR_CLOSED). Service-thread only: `addTrack`, `write`, `endTrack`,
/// `wait` (BLOCKING for at most the given slice -- legal on the service
/// thread for the same reason the endpoint drain is: while a job runs, the
/// loop is not in the endpoint wait, so there is exactly one C waiter),
/// and `detach` (the C sender destroy; called exactly once, nothing after).
@available(macOS 13.0, iOS 16.0, tvOS 16.0, watchOS 9.0, *)
package protocol SenderBackend: AnyObject, Sendable {
    var isReady: Bool { get }
    var isTerminal: Bool { get }
    var isFatal: Bool { get }
    var fatalCode: UInt64 { get }
    func addTrack(_ configuration: TrackConfiguration) -> SenderAddTrackResult
    func write(handleID: UInt64, object: OutgoingObject) -> SenderOperationResult
    func endTrack(handleID: UInt64) -> SenderOperationResult
    func wait(timeoutMicroseconds: UInt64) -> SenderWaitOutcome
    func detach()
    /// The pending new-group request on a track (its value), cleared by
    /// taking it; nil when none is pending.
    func takeNewGroupRequest(handleID: UInt64) -> UInt64?
}

@available(macOS 13.0, iOS 16.0, tvOS 16.0, watchOS 9.0, *)
extension SenderBackend {
    package func takeNewGroupRequest(handleID: UInt64) -> UInt64? { nil }
}

/// Exclusive ownership of one received object's backing storage (the C
/// tier's transferred rcbufs, or a test mock). ``MediaObject`` releases it
/// exactly once from `deinit`.
///
/// Sendable is part of the contract because ``MediaObject`` is Sendable and
/// stores this: every implementation must state its own concurrency story.
/// The C storage will be `@unchecked Sendable` on the exclusive-ownership +
/// thread-safe-allocator argument (bytes immutable, the only refcount
/// mutation is the exactly-once cleanup); mocks must lock their counters.
@available(macOS 13.0, iOS 16.0, tvOS 16.0, watchOS 9.0, *)
package protocol OwnedObjectStorage: AnyObject, Sendable {
    var mediaByteCount: Int { get }
    var fragmentByteCount: Int { get }
    func withMediaBytes<R>(_ body: (UnsafeRawBufferPointer) throws -> R) rethrows -> R
    func withFragmentBytes<R>(_ body: (UnsafeRawBufferPointer) throws -> R) rethrows -> R
    /// Release the backing storage. Called exactly once, from any single
    /// thread (exclusive ownership + thread-safe allocator make this legal).
    func cleanup()
}

/// The token of an attachment's pump-hook installation, set once it is
/// installed: the attachment removes its own hook, never a later one's.
@available(macOS 13.0, iOS 16.0, tvOS 16.0, watchOS 9.0, *)
package final class PumpHookOwnership: @unchecked Sendable {
    private let lock = NSLock()
    private var held: EndpointEngine.PumpHookToken?

    package init() {}

    package var token: EndpointEngine.PumpHookToken? {
        lock.lock(); defer { lock.unlock() }
        return held
    }

    package func set(_ token: EndpointEngine.PumpHookToken) {
        lock.lock(); defer { lock.unlock() }
        held = token
    }

    /// Remove the hook this attachment installed, if it is still the one
    /// installed.
    package func remove(from engine: EndpointEngine, kind: EndpointEngine.PumpHookKind) {
        if let token { engine.removePumpHook(kind: kind, token: token) }
    }
}
