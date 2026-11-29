import Foundation

/// A client connection to a MoQ relay: one QUIC/WebTransport connection, one
/// network thread (owned by the C service tier), and up to one
/// ``MediaReceiver`` plus one ``MediaSender`` attachment.
///
/// Lifecycle (`established`/`drain`/`close`), the interrupt latch, and state
/// run over the endpoint's service-thread engine. The public `connect`
/// factory (a real transport backend) is provided by the MoQService target.
@available(macOS 13.0, iOS 16.0, tvOS 16.0, watchOS 9.0, *)
public final class MoQEndpoint: @unchecked Sendable {

    // MARK: Configuration

    /// How the connection reaches the relay. `.automatic` derives from the
    /// URL scheme (`moqt://`/`moq://` → raw QUIC, `https://` → WebTransport);
    /// an explicit value overrides the scheme.
    public enum TransportProtocol: Sendable, Hashable {
        case automatic, rawQUIC, webTransport
    }

    /// Which QUIC stack serves the connection.
    ///
    /// `.automatic` is the STABLE picoquic default: it always resolves to
    /// the picoquic family (raw QUIC via `moq_pq_threaded`, WebTransport
    /// via `moq_pico_wt_managed`) and never drifts to an opt-in backend,
    /// even when one is compiled in. When the applicable picoquic facade
    /// is not compiled into the installed service, `.automatic` fails
    /// with `.unsupported` -- it does not fall back. Every other case is explicit opt-in
    /// and fails with `.unsupported` when that backend is not compiled
    /// into the installed service (or does not serve the resolved
    /// protocol):
    /// - `.picoquic` — the default family, raw QUIC + WebTransport.
    /// - `.mvfst` — raw QUIC only; exact-version offers only.
    /// - `.proxygen` — WebTransport only.
    /// - `.msquic` — raw QUIC only; exact-version offers only; no
    ///   separate SNI or CA file (`serverName` must match the URL host,
    ///   `caFileURL` unsupported with verification on).
    /// - `.wtquicNetwork` — WebTransport over Apple's Network.framework
    ///   (wtquic backend); Apple-only, client-only, full multi-version
    ///   negotiation; same SNI/CA-file limitation as `.msquic` (system
    ///   trust or `insecureSkipVerify` only).
    /// - `.wtquicMsquic` — WebTransport over MsQuic (wtquic backend);
    ///   cross-platform wherever wtquic's MsQuic component is built,
    ///   client-only, full multi-version WT-Protocol negotiation. Raw QUIC
    ///   returns `.unsupported`. Same SNI/CA-file limitation as `.msquic`
    ///   (system trust or `insecureSkipVerify` only; no separate SNI, no
    ///   custom `caFileURL` with verification on). Distinct from `.msquic`
    ///   (direct raw QUIC over MsQuic) and `.wtquicNetwork` (WebTransport
    ///   over Network.framework). Selecting it against an installed service
    ///   without this backend — e.g. the iOS xcframework, which does not
    ///   build MsQuic — compiles as API but fails at connect with
    ///   `.unsupported`.
    public enum TransportBackend: Sendable, Hashable {
        case automatic, picoquic, mvfst, proxygen, msquic, wtquicNetwork,
             wtquicMsquic
    }

    /// How the endpoint reads ``Configuration/url``.
    ///
    /// - `.standard` is opt-in and reads the URL as the MOQT URI scheme
    ///   defines it: `moqt` and `https` matched case-insensitively, port 443
    ///   when the URL has none, the authority and path/query kept exactly as
    ///   written, and a WebTransport path of `/` when the URL path is empty.
    ///   The URL is the only source of the WebTransport path, so
    ///   ``Configuration/webTransportPath`` must be left `nil` or empty.
    ///   The legacy `moq` scheme is refused with `.unsupported` at connect.
    /// - `.legacy` (the default) selects the original reading: exact lowercase `moqt`,
    ///   `moq` and `https` schemes, port 4433 for a `moqt`/`moq` URL with no
    ///   port, ``Configuration/webTransportPath`` as an override, and `/moq`
    ///   when neither it nor the URL gives a WebTransport path.
    public enum URIMode: Sendable, Hashable {
        case standard, legacy
    }

    /// RFC 8446 X25519 TLS NamedGroup. Availability depends on the provider.
    public static let tlsGroupX25519: UInt16 = 0x001d
    /// RFC 8446 secp256r1 TLS NamedGroup. Availability depends on the provider.
    public static let tlsGroupSECP256R1: UInt16 = 0x0017

    public struct Configuration: Sendable {
        /// Relay URL: `moqt://host:port[/path]` or `https://host:port[/path]`.
        public var url: URL
        public var transportProtocol: TransportProtocol
        public var backend: TransportBackend
        public var versions: VersionOffer
        public var wireVersions: WireVersionOffer?
        /// TLS SNI + certificate-verification name; `nil` uses the URL host.
        public var serverName: String?
        /// CA bundle; `nil` uses the system roots.
        public var caFileURL: URL?
        /// Disables certificate verification. Local/self-signed testing ONLY.
        public var insecureSkipVerify: Bool
        /// WebTransport CONNECT path override, honored only under
        /// ``URIMode/legacy`` (where `nil` uses the URL path, or "/moq").
        /// Under ``URIMode/standard`` the URL carries the path and a
        /// non-empty value is refused before connecting.
        public var webTransportPath: String?
        /// How the URL is read; `.legacy` by default. See ``URIMode``.
        public var uriMode: URIMode
        /// The version offered first in an ``VersionOffer/automatic`` offer;
        /// `nil` keeps the library default (draft-18 first). The rest of the
        /// offer stays newest first behind it. A `.list` or `.exactly` offer
        /// already gives its order, so setting this beside one is refused
        /// before connecting.
        public var preferredVersion: MoQVersion?
        public var preferredWireVersion: WireVersion?
        /// TLS NamedGroup to move first while retaining every fallback group.
        /// `nil` leaves the provider's policy unchanged. Named values include
        /// ``MoQEndpoint/tlsGroupX25519`` and ``MoQEndpoint/tlsGroupSECP256R1``;
        /// other UInt16 IDs pass through unchanged. Selected zero reaches the
        /// service as an invalid argument; an unavailable group, provider
        /// capability or backend is unsupported, with no backend switching.
        /// This guarantees neither the negotiated group nor avoidance of
        /// HelloRetryRequest. Certificate trust remains independent.
        public var preferredTLSGroup: UInt16?
        /// AUTHORIZATION TOKEN parameters carried in this endpoint's SETUP
        /// message, in order. Empty by default. Only the picoquic-based
        /// backends forward them; another backend refuses a non-empty list
        /// at connect rather than dropping it.
        public var setupAuthorizationTokens: [SetupAuthorizationToken]

        public init(url: URL) {
            self.url = url
            self.transportProtocol = .automatic
            self.backend = .automatic
            self.versions = .automatic
            self.wireVersions = nil
            self.serverName = nil
            self.caFileURL = nil
            self.insecureSkipVerify = false
            self.webTransportPath = nil
            self.uriMode = .legacy
            self.preferredVersion = nil
            self.preferredWireVersion = nil
            self.preferredTLSGroup = nil
            self.setupAuthorizationTokens = []
        }

        public init(url: URL, wireVersions: WireVersionOffer) {
            self.init(url: url)
            self.wireVersions = wireVersions
        }

        public init(url: URL, wireVersion: WireVersion) {
            self.init(url: url, wireVersions: .exactly(wireVersion))
        }

        /// Synchronous preflight: the checks that must reject a
        /// configuration BEFORE any I/O. Scheme and host shape, then the
        /// two combinations the C tier also refuses (a WebTransport path
        /// under `.standard`, a preferred version beside an explicit
        /// offer), reported here with their own message. Full URL
        /// semantics remain the C tier's job at connect.
        package func validate() throws {
            guard let scheme = url.scheme?.lowercased(),
                  ["moqt", "moq", "https"].contains(scheme) else {
                throw MoQServiceError.invalidArgument(
                    "URL scheme must be moqt://, moq://, or https://")
            }
            guard let host = url.host, !host.isEmpty else {
                throw MoQServiceError.invalidArgument("URL must include a host")
            }
            if uriMode == .standard, let path = webTransportPath, !path.isEmpty {
                throw MoQServiceError.invalidArgument(
                    "webTransportPath is a URIMode.legacy override; under "
                    + "URIMode.standard the URL carries the WebTransport path")
            }
            if wireVersions != nil, versions != .automatic {
                throw MoQServiceError.invalidArgument("Choose versions or wireVersions")
            }
            if preferredVersion != nil, preferredWireVersion != nil {
                throw MoQServiceError.invalidArgument("Choose one preferred version")
            }
            if preferredVersion != nil || preferredWireVersion != nil,
               versions != .automatic || (wireVersions != nil && wireVersions != .automatic) {
                throw MoQServiceError.invalidArgument(
                    "preferredVersion applies only to an automatic version "
                    + "offer; a list or exact offer already gives the order")
            }
        }
    }

    /// One SETUP AUTHORIZATION TOKEN: the application-defined token type and
    /// its opaque value, sent by value (no alias registration).
    public struct SetupAuthorizationToken: Sendable, Hashable {
        public var tokenType: UInt64
        public var value: Data

        public init(tokenType: UInt64, value: Data) {
            self.tokenType = tokenType
            self.value = value
        }
    }

    // MARK: State

    public enum State: Sendable, Hashable {
        case connecting, established, draining, closed
    }

    public let configuration: Configuration
    package let engine: EndpointEngine
    package var backend: any EndpointBackend { engine.backend }

    package init(configuration: Configuration, engine: EndpointEngine) {
        self.configuration = configuration
        self.engine = engine
    }

    deinit {
        /* Best-effort, non-blocking backstop: an endpoint dropped without
         * close() still tears its service thread and backend down. */
        engine.beginShutdown()
    }

    /// `.closed` once the endpoint has been closed/destroyed (the engine
    /// answers post-teardown reads itself; the backend is never touched
    /// after destroy).
    public var state: State { engine.state }
    /// The negotiated version; retains its last value across close.
    public var negotiatedVersion: MoQVersion? { engine.negotiatedVersion }
    public var negotiatedWireVersion: WireVersion? { engine.negotiatedWireVersion }
    /// The New Session URI from the peer's session-wide GOAWAY, once one has
    /// arrived; `nil` before that. Empty data means "reconnect to the current
    /// URI". Retains its value across close.
    public var goawayNewSessionURI: Data? { engine.goawayNewSessionURI }

    // MARK: Interrupt latch

    /// Set the sticky, endpoint-wide interrupt latch: every suspended call on
    /// this endpoint and its attachments throws
    /// ``MoQServiceError/interrupted`` until ``resume()``. Non-terminal;
    /// callable from any thread (GStreamer `unlock`/`unlock_stop` analog).
    public func interrupt() { engine.setInterrupted(true) }

    /// Clear the interrupt latch; suspended surfaces become usable again.
    public func resume() { engine.setInterrupted(false) }

    // MARK: Lifecycle

    /// Suspends until the connection is ESTABLISHED. Throws
    /// ``MoQServiceError/interrupted`` while the latch is set; once terminal,
    /// ``MoQServiceError/closed`` (clean close), ``MoQServiceError/fatal(code:)``
    /// (protocol fatal), or ``MoQServiceError/connectionFailed(_:)`` (TLS,
    /// certificate, or transport failure, classified by reason). Task
    /// cancellation throws `CancellationError`.
    public func established() async throws {
        let backend = self.backend
        try await engine.waitUntil {
            switch backend.state {
            case .established:
                return .satisfied
            case .closed:
                switch backend.terminalFailure {
                case .none, .clean:
                    return .failure(.closed)
                case .protocolFatal(let code):
                    return .failure(.fatal(code: code))
                case .tlsCertificate(let code):
                    return .failure(.connectionFailed(ConnectionFailure(
                        kind: .certificateUnverified,
                        code: Int64(bitPattern: code))))
                case .tls(let code):
                    return .failure(.connectionFailed(ConnectionFailure(
                        kind: .tls, code: Int64(bitPattern: code))))
                case .transport(let code):
                    return .failure(.connectionFailed(ConnectionFailure(
                        kind: .transport, code: Int64(bitPattern: code))))
                }
            case .connecting, .draining:
                return .pending
            }
        }
    }

    /// Like ``established()`` but bounded by a finite `deadline`. If the
    /// connection has not reached ESTABLISHED (nor failed on its own) within
    /// `deadline`, the establishment waiter is cancelled, the endpoint is
    /// closed cleanly, and this throws
    /// ``MoQServiceError/connectionFailed(_:)`` with kind `.transport` — so a
    /// caller never sits in `.connecting` indefinitely behind an unreachable or
    /// silently-wedged peer. A connection that establishes (or fails with its
    /// own terminal reason) before the deadline behaves exactly like
    /// ``established()``. Task cancellation still throws `CancellationError`.
    /// The unbounded ``established()`` is unchanged; this is the explicit
    /// opt-in for a bounded deadline.
    public func established(within deadline: Duration) async throws {
        guard deadline > .zero else {
            throw MoQServiceError.invalidArgument(
                "establishment deadline must be positive")
        }
        enum Outcome: Sendable { case established, timedOut }
        let outcome: Outcome = try await withThrowingTaskGroup(of: Outcome.self) {
            group in
            group.addTask { try await self.established(); return .established }
            group.addTask {
                try await Task.sleep(for: deadline)
                return .timedOut
            }
            // First to finish wins; established() failing on its own rethrows
            // here (surfaced as its real terminal reason, not a timeout).
            // Returning cancels the loser (the waiter on timeout, the sleep on
            // establishment) and awaits it, discarding its CancellationError.
            let first = try await group.next() ?? .timedOut
            group.cancelAll()
            return first
        }
        if case .timedOut = outcome {
            // Deadline expired: the waiter was cancelled above. Close the
            // endpoint cleanly and surface a transport failure (code 0 = a
            // local establishment timeout, no native transport code).
            await close()
            throw MoQServiceError.connectionFailed(
                ConnectionFailure(kind: .transport, code: 0))
        }
    }

    /// Flush locally queued reliable stream data before stopping -- THE
    /// flush guarantee (``close()`` never drains). Returns once the local
    /// stream backlog is provably empty; throws
    /// ``MoQServiceError/wouldBlock`` when `timeout` elapses first,
    /// ``MoQServiceError/unsupported`` when the backend cannot prove a
    /// flush, plus the interrupted/closed/fatal states.
    public func drain(timeout: Duration) async throws {
        guard timeout > .zero else {
            throw MoQServiceError.invalidArgument("drain timeout must be positive")
        }
        try await engine.drain(timeoutMicroseconds: timeout.wholeMicroseconds)
    }

    /// Tear down: stop (joins the network thread) and destroy. Idempotent;
    /// never throws. This is NOT graceful -- queued send data may be
    /// truncated. For a flush guarantee, `try await drain(timeout:)` first
    /// and handle its errors, then close.
    public func close() async {
        await engine.close()
    }
}

@available(macOS 13.0, iOS 16.0, tvOS 16.0, watchOS 9.0, *)
extension Duration {
    /// Whole microseconds, saturating; non-positive durations become 0.
    package var wholeMicroseconds: UInt64 {
        guard self > .zero else { return 0 }
        let parts = components
        let fromSeconds = UInt64(parts.seconds).multipliedReportingOverflow(
            by: 1_000_000)
        if fromSeconds.overflow { return .max }
        /* 1 microsecond == 10^12 attoseconds */
        let fromAtto = UInt64(parts.attoseconds / 1_000_000_000_000)
        let total = fromSeconds.partialValue.addingReportingOverflow(fromAtto)
        return total.overflow ? .max : total.partialValue
    }
}
