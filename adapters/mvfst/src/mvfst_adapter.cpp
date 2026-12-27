/*
 * mvfst adapter: wires quic::QuicSocket callbacks to the shared
 * transport bridge (moq_transport_bridge_t).
 *
 * adapter::impl inherits mvfst callback interfaces and routes
 * inbound events through bridge inbound handlers. Outbound actions
 * flow through bridge_service() → endpoint ops → QuicSocket.
 *
 * The bridge owns all pending state (outbound + inbound), stream
 * mapping, tombstones, and service ordering. The adapter only
 * manages mvfst-specific concerns: read callbacks, pauseRead/
 * resumeRead for transport-level backpressure, IOBuf→rcbuf
 * conversion, and the managed client/server lifecycle.
 */

#include <moq/mvfst.h>
#include <moq/mvfst.hpp>
#include <moq/transport_bridge.h>
#include <moq/rcbuf.h>
#include "mvfst_endpoint_ops.h"
#ifdef MOQ_MVFST_TESTING
#include "mvfst_managed_testing.h"
#endif
#include "../../common/moq_alpn.h"  /* moq_alpn_to_version / _for_version */
#include "../../common/moq_adapter_binding.h"

#include <quic/api/QuicSocket.h>
#include <quic/handshake/TransportParameters.h>
#include <quic/QuicConstants.h>
#include <quic/state/QuicStreamUtilities.h>

#include <cassert>
#include <map>
#include <chrono>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <functional>
#include <memory>
#include <new>
#include <type_traits>
#include <unordered_map>
#include <unordered_set>
#include <utility>

/* -- Managed lifecycle C API ----------------------------------------- */

#include <quic/client/QuicClientTransport.h>
#include <quic/congestion_control/CongestionControllerFactory.h>
#include <quic/congestion_control/ServerCongestionControllerFactory.h>
#include <quic/common/events/FollyQuicEventBase.h>
#include <quic/common/udpsocket/FollyQuicAsyncUDPSocket.h>
#include <quic/fizz/client/handshake/FizzClientQuicHandshakeContext.h>
#include <quic/server/QuicServer.h>
#include <quic/server/QuicServerTransport.h>
#include <fizz/backend/openssl/certificate/CertUtils.h>
#include <fizz/backend/openssl/certificate/OpenSSLCertificateVerifier.h>
#include <fizz/protocol/CertificateVerifier.h>
#include <fizz/server/DefaultCertManager.h>
#include <fizz/server/FizzServerContext.h>
#include <folly/io/async/ssl/OpenSSLTransportCertificate.h>

#include <folly/io/async/EventBase.h>
#include <folly/io/async/AsyncTimeout.h>

#include <openssl/x509v3.h>

#include <arpa/inet.h>

#include <atomic>
#include <condition_variable>
#include <fstream>
#include <stdexcept>
#include <mutex>
#include <sstream>
#include <string>
#include <thread>
#include <vector>

namespace {
/* fizz's OpenSSLCertificateVerifier grew a static create() factory and made
 * its constructors protected (they now also take the CertificateAuthorities
 * advertised in the handshake). fizz carries no version macro, so detect the
 * factory and fall back to the public constructors of older releases. A null
 * store selects system trust in both APIs. */
template <typename V, typename = void>
struct has_verifier_create : std::false_type {};
template <typename V>
struct has_verifier_create<V, std::void_t<decltype(V::create(
    std::declval<std::unique_ptr<V> &>(), std::declval<fizz::Error &>(),
    std::declval<fizz::VerificationContext>(),
    std::declval<folly::ssl::X509StoreUniquePtr &&>()))>>
    : std::true_type {};

template <typename V = fizz::openssl::OpenSSLCertificateVerifier>
std::shared_ptr<V> make_chain_verifier(folly::ssl::X509StoreUniquePtr store)
{
    if constexpr (has_verifier_create<V>::value) {
        std::unique_ptr<V> ret;
        fizz::Error err;
        if (V::create(ret, err, fizz::VerificationContext::Client,
                      std::move(store)) != fizz::Status::Success || !ret)
            throw std::runtime_error("OpenSSLCertificateVerifier::create");
        return std::shared_ptr<V>(std::move(ret));
    } else {
        if (store)
            return std::make_shared<V>(fizz::VerificationContext::Client,
                                       std::move(store));
        return std::make_shared<V>(fizz::VerificationContext::Client);
    }
}
} // namespace

/*
 * Certificate verifier: chain validation + host/IP identity.
 *
 * IP literals (detected via inet_pton) match only iPAddress SANs
 * via X509_check_ip_asc. DNS names match only dNSName SANs via
 * X509_check_host. This prevents a cert with DNS:127.0.0.1 from
 * satisfying an IP-literal connection to 127.0.0.1.
 */
class identity_verifier final : public fizz::CertificateVerifier {
public:
    identity_verifier(
        std::shared_ptr<fizz::openssl::OpenSSLCertificateVerifier> chain,
        std::string expected_host)
        : chain_(std::move(chain))
        , expected_host_(std::move(expected_host))
        , is_ip_(detect_ip(expected_host_)) {}

    fizz::Status verify(
        std::shared_ptr<const fizz::Cert> &ret,
        fizz::Error &err,
        const std::vector<std::shared_ptr<const fizz::PeerCert>> &certs)
        const override
    {
        auto st = chain_->verify(ret, err, certs);
        if (st != fizz::Status::Success)
            return st;

        if (certs.empty())
            return err.error("no peer certificate");

        auto x509 = folly::OpenSSLTransportCertificate
            ::tryExtractX509(certs.front().get());
        if (!x509)
            return err.error("cannot extract X509 from peer cert");

        if (is_ip_) {
            if (X509_check_ip_asc(x509.get(),
                    expected_host_.c_str(), 0) == 1)
                return fizz::Status::Success;
        } else {
            if (X509_check_host(x509.get(),
                    expected_host_.c_str(),
                    expected_host_.size(), 0, nullptr) == 1)
                return fizz::Status::Success;
        }

        return err.error("peer certificate identity mismatch");
    }

    fizz::Status getCertificateRequestExtensions(
        std::vector<fizz::Extension> &ret,
        fizz::Error &err) const override
    {
        return chain_->getCertificateRequestExtensions(ret, err);
    }

private:
    static bool detect_ip(const std::string &host) {
        unsigned char buf[sizeof(struct in6_addr)];
        if (inet_pton(AF_INET, host.c_str(), buf) == 1) return true;
        if (inet_pton(AF_INET6, host.c_str(), buf) == 1) return true;
        return false;
    }

    std::shared_ptr<fizz::openssl::OpenSSLCertificateVerifier> chain_;
    std::string expected_host_;
    bool is_ip_;
};

/* Forward declare so conn_server_cb can reference it. */
struct moq_mvfst_managed;

/* The single lane of a managed facade. mvfst runs one EventBase worker,
 * so a facade has exactly one lane; it exists to match the shared lane
 * API. It just points back at its owner (the pump/iteration operate on
 * the owner's one connection set / EventBase). */
struct moq_mvfst_managed_lane {
    moq_mvfst_managed *owner = nullptr;
    uint32_t index = 0;
};

/*
 * Per-connection state for managed server mode.
 * Owns session, adapter, transport, and callbacks for one
 * accepted QUIC connection. Created by the factory on the
 * managed EventBase thread.
 */
struct moq_mvfst_conn
    : public quic::QuicSocket::ConnectionSetupCallback
    , public quic::QuicSocket::ConnectionCallback
{
    moq_mvfst_managed *parent = nullptr;
    std::shared_ptr<quic::QuicServerTransport> transport;
    moq_session_t *session = nullptr;
    std::unique_ptr<moq::mvfst::adapter> adp;
    bool close_requested = false;
    bool fatal = false;
    bool started = false;   /* bound (when required) and started */

    /* Schedule a server pump on parent (defined out-of-line; parent is
     * incomplete here). These connection callbacks run on server_evb, so the
     * scheduled pump observes handshake/close/fatal transitions promptly
     * instead of waiting on a poll. */
    void notify_parent_pump() noexcept;

    void onTransportReady() noexcept override { notify_parent_pump(); }
    void onConnectionSetupError(quic::QuicError) noexcept override {
        fatal = true;
        notify_parent_pump();
    }
    void onReplaySafe() noexcept override { notify_parent_pump(); }
    void onFullHandshakeDone() noexcept override {}
    void onNewBidirectionalStream(quic::StreamId) noexcept override {}
    void onNewUnidirectionalStream(quic::StreamId) noexcept override {}
    void onStopSending(quic::StreamId,
                        quic::ApplicationErrorCode) noexcept override {}
    void onConnectionEnd() noexcept override { notify_parent_pump(); }
    void onConnectionError(quic::QuicError) noexcept override {
        fatal = true;
        notify_parent_pump();
    }

    bool should_remove() const {
        return fatal || close_requested ||
               (adp && (adp->is_fatal() || adp->is_closed()));
    }

    void destroy() {
        adp.reset();
        if (transport) {
            transport->close(quic::QuicError(
                quic::ApplicationErrorCode(0)));
            transport.reset();
        }
        if (session) {
            moq_session_destroy(session);
            session = nullptr;
        }
    }
};

/* The QUIC settings every connection a managed facade owns carries over the
 * transport defaults: the client connection, each accepted server connection
 * and the server-wide override all apply exactly this, so a setting added here
 * reaches all three. Takes values, not the facade, because the server override
 * runs on worker threads. */
static void managed_transport_settings(quic::TransportSettings &ts,
                                       uint16_t max_num_ptos,
                                       uint32_t initial_rtt_us,
                                       uint32_t keep_alive_interval_ms)
{
    ts.advertisedInitialMaxStreamsBidi = 100;
    ts.advertisedInitialMaxStreamsUni = 100;

    ts.datagramConfig.enabled = true;
    ts.datagramConfig.sendDropOldDataFirst = true;
    if (max_num_ptos)
        ts.maxNumPTOs = max_num_ptos;
    if (initial_rtt_us)
        ts.initialRtt = std::chrono::microseconds(initial_rtt_us);
    /* mvfst arms its keepalive timer with the idle timer, so the PING goes out
     * once the connection has been idle for the interval. */
    if (keep_alive_interval_ms) {
        ts.enableKeepalive = true;
        ts.keepAliveTimeout = std::chrono::milliseconds(keep_alive_interval_ms);
    }
}

#ifdef MOQ_MVFST_TESTING
static moq_mvfst_keepalive_probe *keepalive_probe = nullptr;
static void capture_keepalive(moq_mvfst_keepalive_probe &out,
                              const quic::TransportSettings &ts)
{
    out.observed = true;
    out.enabled = ts.enableKeepalive;
    out.interval_ms = (uint64_t)ts.keepAliveTimeout.count();
    out.bidi = ts.advertisedInitialMaxStreamsBidi;
    out.uni = ts.advertisedInitialMaxStreamsUni;
    out.datagrams = ts.datagramConfig.enabled;
    out.drop_old = ts.datagramConfig.sendDropOldDataFirst;
    out.ptos = ts.maxNumPTOs;
    out.rtt_us = (uint64_t)ts.initialRtt.count();
}
#endif

#ifdef MOQ_MVFST_TESTING
static std::atomic<const moq_mvfst_test_evb_probe *> evb_probe{nullptr};
#endif

/* An EventBase that threads other than its owner may use for one call at a
 * time.
 *
 * Folly's cross-thread EventBase methods are safe to call from any thread
 * only while the EventBase is alive: entering one after destruction has begun
 * is undefined. The owner publishes the EventBase once it is live and retires
 * it before destroying it. A borrow either finds nothing published and does
 * nothing, or keeps the EventBase alive until its single call returns:
 * retire() unpublishes the EventBase and then waits for every borrow already
 * granted. Destruction itself stays with the owner.
 *
 * Borrowers only enqueue a callback, request that the loop terminate, or ask
 * whether they run on the loop thread. None of those blocks or calls back into
 * this object, so the retire wait is bounded by their duration. No lock is held
 * while a borrower uses the EventBase. The owner's own code, on the thread
 * that will destroy the EventBase, keeps using its own pointer. */
class evb_lease {
public:
    explicit evb_lease(int kind) : kind_(kind) {}
    evb_lease(const evb_lease &) = delete;
    evb_lease &operator=(const evb_lease &) = delete;

    void publish(folly::EventBase *e) {
        std::lock_guard<std::mutex> lk(mu_);
        evb_ = e;
    }

    /* Whether an EventBase is published now; a hint only (a later borrow can
     * still find it retired). */
    bool published() {
        std::lock_guard<std::mutex> lk(mu_);
        return evb_ != nullptr;
    }

    /* Run use(evb) on the published EventBase, which stays alive until use
     * returns. True when use ran; false when nothing was published. */
    template <class F> bool borrow(int site, F &&use) {
        folly::EventBase *e;
        {
            std::lock_guard<std::mutex> lk(mu_);
            e = evb_;
            if (!e) return false;
            ++borrows_;
        }
        /* The borrow ends even if use throws, so retirement cannot wait on
         * a borrow that will never end. */
        struct end_guard {
            evb_lease *lease;
            int site;
            ~end_guard() { lease->end_borrow(site); }
        } guard{this, site};
        if (!test_borrowed(site)) return false;
        use(e);
        return true;
    }

    /* Owner: unpublish, then wait until no granted borrow remains. After it
     * returns no other thread uses the EventBase. Idempotent. */
    void retire() {
        unsigned granted;
        {
            std::lock_guard<std::mutex> lk(mu_);
            evb_ = nullptr;
            granted = borrows_;
        }
        test_retire_begin(granted);
        {
            std::unique_lock<std::mutex> lk(mu_);
            idle_.wait(lk, [this] { return borrows_ == 0; });
        }
        test_retired();
    }

private:
    void end_borrow(int site) {
        /* Reported before the count drops, so retirement is never observed
         * ahead of the end of a borrow it waited for. */
        test_borrow_end(site);
        std::lock_guard<std::mutex> lk(mu_);
        if (--borrows_ == 0 && !evb_) idle_.notify_all();
    }

#ifdef MOQ_MVFST_TESTING
    bool test_borrowed(int site) {
        const auto *p = evb_probe.load(std::memory_order_acquire);
        return !(p && p->borrowed) || p->borrowed(p->ctx, kind_, site);
    }
    void test_borrow_end(int site) {
        const auto *p = evb_probe.load(std::memory_order_acquire);
        if (p && p->borrow_end) p->borrow_end(p->ctx, kind_, site);
    }
    void test_retire_begin(unsigned granted) {
        const auto *p = evb_probe.load(std::memory_order_acquire);
        if (p && p->retire_begin) p->retire_begin(p->ctx, kind_, granted);
    }
    void test_retired() {
        const auto *p = evb_probe.load(std::memory_order_acquire);
        if (p && p->retired) p->retired(p->ctx, kind_);
    }
#else
    static bool test_borrowed(int) { return true; }
    static void test_borrow_end(int) {}
    static void test_retire_begin(unsigned) {}
    static void test_retired() {}
#endif

    [[maybe_unused]] const int kind_;
    std::mutex mu_;
    std::condition_variable idle_;
    folly::EventBase *evb_ = nullptr;
    unsigned borrows_ = 0;
};

/* Borrow sites (the testing probe reports which one). */
enum : int {
    EVB_SITE_ENQUEUE = 1,       /* queue one pump callback */
    EVB_SITE_NOTIFY = 2,        /* ask the loop to terminate */
    EVB_SITE_THREAD_CHECK = 3   /* is the caller the loop thread? */
};
enum : int { EVB_LEASE_CLIENT = 1, EVB_LEASE_SERVER = 2 };

#ifdef MOQ_MVFST_TESTING
static void test_drain_begin(folly::EventBase *e)
{
    const auto *p = evb_probe.load(std::memory_order_acquire);
    if (p && p->drain_begin) p->drain_begin(p->ctx, e);
}
static bool test_drain_fails()
{
    const auto *p = evb_probe.load(std::memory_order_acquire);
    return p && p->drain_fails && p->drain_fails(p->ctx);
}
static void test_destroy_begin(folly::EventBase *e, bool transport_released)
{
    const auto *p = evb_probe.load(std::memory_order_acquire);
    if (p && p->destroy_begin) p->destroy_begin(p->ctx, e, transport_released);
}
#else
static void test_drain_begin(folly::EventBase *) {}
static bool test_drain_fails() { return false; }
static void test_destroy_begin(folly::EventBase *, bool) {}
#endif

/* Owner thread, once the client loop has exited and its lease is retired:
 * run the work teardown left on the client EventBase, then destroy it.
 *
 * Teardown closes the transport, which leaves mvfst's close and drain work
 * (callbacks and timers) on this EventBase. That work has to run here, while
 * the EventBase and its backend are alive: the destructor cancels any timer
 * still pending only after its backend is gone, and mvfst's drain timeout
 * treats a cancellation as expiry and re-registers its socket.
 *
 * A terminateLoopSoon() that reached the EventBase after its loop had exited
 * is still pending, and folly documents that it makes the next call to loop
 * terminate soon after starting. The non-blocking loopOnce() below is that
 * next call: it returns at once with nothing processed when a stop is
 * pending, and otherwise runs only what is already ready. Folly documents
 * that a later restart processes pending events normally, so loop() then runs
 * until no events remain. No other stop can be requested by then: the lease
 * is retired, so no other thread reaches the EventBase, and the pump body and
 * deadline timer are gone, so nothing left on it asks the loop to terminate.
 *
 * The closed transport is what leaves work on the EventBase, and it owns
 * itself until that work is done: QuicClientTransport::newClient makes it
 * self-owning, and only its drain timeout's expiry (drainTimeoutExpired:
 * close the UDP socket, then unbindConnection) drops that self reference.
 * The facade keeps its own reference until here. After a full drain the
 * timeout has run. A false result from either loop call is an event-loop
 * error, not completion: the timeout may still be pending. On that path
 * only, the transport is closed at once on this, its owner thread:
 * closeNow() cancels a drain timeout left by the earlier close and expires
 * it, which closes the socket and drops the self reference while the
 * backend lives. A non-blocking loopOnce() then runs what that made ready;
 * its result is not taken as completion either. In both cases the facade's
 * reference is released before the EventBase is destroyed, so no transport
 * work outlives it. The failure is returned. */
static bool finish_client_evb(std::unique_ptr<folly::EventBase> &evb,
                              std::shared_ptr<quic::QuicClientTransport> transport)
{
    if (!evb) return true;
    test_drain_begin(evb.get());
    bool ok = evb->loopOnce(EVLOOP_NONBLOCK);
    ok = !test_drain_fails() && evb->loop() && ok;
    if (!ok && transport) {
        transport->closeNow(quic::QuicError(
            quic::QuicErrorCode(quic::LocalErrorCode::SHUTTING_DOWN),
            std::string("event loop failed during the final drain")));
        (void)evb->loopOnce(EVLOOP_NONBLOCK);
    }
    std::weak_ptr<quic::QuicClientTransport> released = transport;
    transport.reset();
    test_destroy_begin(evb.get(), released.expired());
    evb.reset();
    return ok;
}

class managed_server_factory : public quic::QuicServerTransportFactory {
public:
    managed_server_factory(moq_mvfst_managed *owner,
                           std::shared_ptr<quic::CongestionControllerFactory> cc)
        : owner_(owner), cc_(std::move(cc)) {}

    quic::QuicServerTransport::Ptr make(
        folly::EventBase *evb,
        std::unique_ptr<quic::FollyAsyncUDPSocketAlias> sock,
        const folly::SocketAddress &, quic::QuicVersion,
        std::shared_ptr<const fizz::server::FizzServerContext> ctx)
        noexcept override;

private:
    moq_mvfst_managed *owner_;
    std::shared_ptr<quic::CongestionControllerFactory> cc_;
};

/*
 * Managed lifecycle state machine:
 *
 *   running:  true while the pump loop is active. Set by the thread
 *             on successful init, cleared by stop() request or
 *             natural pump exit (on_lane_pump returns nonzero).
 *
 *   thread_exited: true once the network thread has finished
 *             (client session retained, thread about to return). Set by
 *             the thread itself. After this, wake() and wait()
 *             return MOQ_ERR_CLOSED.
 *
 *   joined:   true once the app thread has joined the network
 *             thread via stop() or destroy(). Prevents double-join.
 */
/* Default cap on retained accepted connections in managed server mode; bounds
 * memory and per-tick CPU against idle peers. Overridable via cfg.max_connections. */
static constexpr size_t MOQ_MVFST_DEFAULT_MAX_CONNECTIONS = 1024;

/* The transport facts of a connection whose handshake has completed (the
 * peer's transport parameters are known): QUIC DATAGRAM support is the local
 * transport settings on the receive side and the peer's
 * max_datagram_frame_size on the send side. */
static uint32_t mvfst_binding_facts(const quic::QuicSocket &sock,
                                    const std::vector<quic::TransportParameter> &peer)
{
    uint32_t supported = MOQ_BINDING_HANDSHAKE_COMPLETE;
    if (sock.getTransportSettings().datagramConfig.enabled)
        supported |= MOQ_BINDING_LOCAL_QUIC_DATAGRAM | MOQ_BINDING_DATAGRAM_RECEIVE;
    auto size = quic::getIntegerParameter(
        quic::TransportParameterId::max_datagram_frame_size, peer);
    if (size.has_value() && size.value().has_value() && *size.value() > 0)
        supported |= MOQ_BINDING_PEER_QUIC_DATAGRAM | MOQ_BINDING_DATAGRAM_SEND;
    return supported;
}

static uint64_t managed_now_us();

/* Bind (when the profile requires it) and start a session created before its
 * handshake, once the transport knows the peer's parameters. Returns 1 when
 * started, 0 while the handshake is still in progress, <0 on refusal. */
static int mvfst_bind_and_start(moq_session_t *session, const quic::QuicSocket &sock,
                                const moq_connection_target_t *target,
                                uint64_t now_us)
{
    auto peer = sock.getPeerTransportParams();
    if (!peer.has_value()) return 0;
    moq_result_t rc = moq_adapter_bind_session(
        session, MOQ_BINDING_RAW_QUIC, MOQ_BINDING_FACTS_ALL,
        mvfst_binding_facts(sock, *peer), target);
    if (rc != MOQ_OK) return -1;
    rc = moq_session_start(session, now_us);
    if (rc != MOQ_OK && rc != MOQ_ERR_WRONG_STATE) return -1;
    return 1;
}

struct moq_mvfst_managed {
    moq_alloc_t alloc;
    moq_session_cfg_t session_cfg;
    std::string host;
    int port = 0;
    bool insecure_skip_verify = false;
    std::string cert_path;
    uint16_t max_num_ptos = 0;
    uint32_t initial_rtt_us = 0;
    uint32_t keep_alive_interval_ms = 0;

    /* TLS server name (SNI + cert-verifier identity); empty = use `host`. */
    std::string sni;
    /* EXACT-VERSION: the single offered ALPN + its fixed session version.
     * negotiated latches cfg_version once the session reaches ESTABLISHED
     * (0 before); int holds the moq_version_t for lock-free reads. */
    std::string alpn = "moqt-16";
    moq_version_t cfg_version = MOQ_VERSION_DRAFT_16;
    std::atomic<int> negotiated{0};
    /* True when cfg_version's profile must be bound to its transport before
     * it starts; such a session starts on the first pump after the
     * handshake completes rather than at create(). */
    bool needs_binding = false;
    bool client_started = false;
    /* The connection target (owned spelling) or the server's URI policy. */
    std::string target_authority;
    std::string target_path_query;
    uint32_t target_present = 0;
    moq_uri_accept_fn accept_uri = nullptr;
    void *accept_uri_ctx = nullptr;

    moq_connection_target_t target_view() const {
        moq_connection_target_t t;
        std::memset(&t, 0, sizeof(t));
        t.struct_size = (uint32_t)sizeof(t);
        t.target_present = target_present;
        t.authority.data = (const uint8_t *)target_authority.data();
        t.authority.len = target_authority.size();
        t.path_query.data = (const uint8_t *)target_path_query.data();
        t.path_query.len = target_path_query.size();
        t.accept_uri = accept_uri;
        t.accept_uri_ctx = accept_uri_ctx;
        return t;
    }
    std::vector<quic::QuicVersion> client_supported_versions{
        quic::QuicVersion::QUIC_V1};

    std::atomic<moq_session_t *> session{nullptr};   /* client session; freed
                                                       * by the destructor,
                                                       * after the thread is
                                                       * joined */
    ~moq_mvfst_managed() {
        moq_session_t *s = session.exchange(nullptr);
        if (s) moq_session_destroy(s);
    }
    moq_perspective_t perspective = MOQ_PERSPECTIVE_CLIENT;

    struct start_cb
        : quic::QuicSocket::ConnectionSetupCallback
        , quic::QuicSocket::ConnectionCallback {
        void onTransportReady() noexcept override {}
        void onConnectionSetupError(quic::QuicError) noexcept override {}
        void onReplaySafe() noexcept override {}
        void onFullHandshakeDone() noexcept override {}
        void onNewBidirectionalStream(quic::StreamId) noexcept override {}
        void onNewUnidirectionalStream(quic::StreamId) noexcept override {}
        void onStopSending(quic::StreamId,
            quic::ApplicationErrorCode) noexcept override {}
        void onConnectionEnd() noexcept override {}
        void onConnectionError(quic::QuicError) noexcept override {}
    } transport_start_cb;

    /* Client: transport/adapter owned by the network thread. */
    std::shared_ptr<quic::QuicClientTransport> transport;
    std::unique_ptr<moq::mvfst::adapter> adapter_ptr;

    /* Server: QuicServer + per-connection state. server_evb is the QuicServer
     * worker EventBase, owned by QuicServer, which the manager thread owns in
     * turn: the manager sets server_evb during setup, reads it, and destroys
     * the worker by resetting `server` at teardown. server_evb is read on the
     * manager thread only. Every other thread reaches the worker EventBase
     * through server_evb_lease, which the manager retires before the server
     * is shut down. */
    std::string key_path;
    std::shared_ptr<quic::QuicServer> server;
    folly::EventBase *server_evb = nullptr;
    evb_lease server_evb_lease{EVB_LEASE_SERVER};
    /* Client mode: the EventBase the managed thread owns, runs and destroys.
     * Published while its pump loop runs and retired when the loop exits,
     * before teardown and destruction; app, credit and write-ready threads
     * reach it only through this lease. Never published in server mode. */
    evb_lease client_evb_lease{EVB_LEASE_CLIENT};
    std::atomic<uint16_t> local_port{0};
    std::vector<std::unique_ptr<moq_mvfst_conn>> conns;
    size_t max_connections = MOQ_MVFST_DEFAULT_MAX_CONNECTIONS;
    std::atomic<size_t> conn_count{0};

    moq_mvfst_lane_pump_fn on_lane_pump = nullptr;
    moq_mvfst_activity_fn on_activity = nullptr;
    void *user_ctx = nullptr;

    /* App service-deadline query (ctx = the service endpoint), folded into the
     * pump's earliest deadline. Consulted only inside a live pump. */
    uint64_t (*app_deadline_us)(void *) = nullptr;
    void *app_deadline_ctx = nullptr;

    /* the facade's single lane (owner set in create). The `struct` tag is
     * required: the public moq_mvfst_managed_lane() accessor hides the tag
     * in C++ ordinary lookup. */
    struct moq_mvfst_managed_lane lane;

    std::unique_ptr<std::thread> thread;
    std::mutex tid_mu;
    std::thread::id network_tid;
    bool network_tid_set = false;

    std::atomic<bool> running{false};
    std::atomic<bool> thread_exited{false};
    std::atomic<bool> joined{false};
    std::atomic<bool> fatal{false};
    std::atomic<uint64_t> fatal_code_val{0};

    std::mutex init_mu;
    std::condition_variable init_cv;
    std::atomic<bool> init_done{false};
    std::atomic<moq_result_t> init_result{MOQ_ERR_INTERNAL};

    std::mutex wake_mu;
    std::condition_variable wake_cv;
    std::atomic<bool> wake_flag{false};

    /* wait() sleeps on wait_cv under wait_mu. Every publication a waiter's
     * predicate reads (activity, and the terminal flags behind is_closed())
     * is followed by taking wait_mu before notifying, so it cannot land
     * between a waiter's predicate check and its sleep. */
    std::mutex wait_mu;
    std::condition_variable wait_cv;

    std::atomic<bool> activity_flag{false};
    /* Advanced with every activity signal (under wait_mu): a wait that is
     * blocked returns once it moves, so one signal releases every waiter,
     * while activity_flag keeps a signal no wait was blocked for. */
    uint64_t activity_gen = 0;
    /* Serializes stop(): one caller joins, a concurrent one waits for it. */
    std::mutex stop_mu;

    void set_network_tid() {
        std::lock_guard<std::mutex> lk(tid_mu);
        network_tid = std::this_thread::get_id();
        network_tid_set = true;
    }

    bool is_managed_thread() {
        std::lock_guard<std::mutex> lk(tid_mu);
        return network_tid_set &&
               network_tid == std::this_thread::get_id();
    }

    /* While the worker EventBase is published, the network thread is its loop
     * thread; otherwise it is the managed thread. Callable from any thread. */
    bool is_network_thread() {
        bool on_worker = false;
        if (server_evb_lease.borrow(EVB_SITE_THREAD_CHECK,
                [&on_worker](folly::EventBase *e) {
                    on_worker = e->isInEventBaseThread();
                }))
            return on_worker;
        return is_managed_thread();
    }

    /* True ONLY while on_lane_pump is executing (set around that one call,
     * cleared before on_activity). in_lane_pump is written and read solely
     * on the network thread, so a plain bool needs no synchronization: the
     * gated APIs read it only after is_network_thread() has confirmed we
     * are on that thread. This is the mvfst analogue of the MsQuic pump
     * marker — session/lane/conn access is the pump's exclusive window, not
     * merely "any EventBase callback" (on_activity runs on this thread too,
     * but outside the window). */
    bool in_lane_pump = false;
    bool in_pump_window() {
        return is_network_thread() && in_lane_pump;
    }

    /* Earliest deadline driving the pump's one-shot AsyncTimeout: the minimum of
     * the session deadlines and, ONLY while the pump is live, the application
     * service deadline. The single source of truth for both the client
     * deadline_to and the server server_deadline_to reschedules. Session reads
     * run on the network thread; the app callback is pure/non-reentrant and is
     * consulted only when running (a stopping facade clears running before
     * teardown, so nothing rearms a timer from it). */
    uint64_t compute_earliest_deadline() {
        uint64_t dl = UINT64_MAX;
        if (session.load()) {
            uint64_t d = moq_session_next_deadline_us(session.load());
            if (d < dl) dl = d;
        }
        for (auto &c : conns) {
            if (!c->session) continue;
            uint64_t d = moq_session_next_deadline_us(c->session);
            if (d < dl) dl = d;
        }
        if (app_deadline_us &&
            running.load(std::memory_order_acquire)) {
            uint64_t ad = app_deadline_us(app_deadline_ctx);
            if (ad < dl) dl = ad;
        }
        return dl;
    }

    bool is_closed() const {
        return fatal.load() || thread_exited.load() || !running.load();
    }

    void set_fatal(uint64_t code) {
        fatal.store(true);
        fatal_code_val.store(code);
    }

    /* A failure found during shutdown: recorded unless an earlier one is. */
    void note_failure(uint64_t code) {
        bool was = false;
        if (fatal.compare_exchange_strong(was, true))
            fatal_code_val.store(code);
    }

    void signal_activity() {
        {
            std::lock_guard<std::mutex> lk(wait_mu);
            activity_flag.store(true);
            activity_gen++;
        }
        wait_cv.notify_all();
    }

    /* Client mode: coalesced MoQ-pump scheduler. The managed thread runs a
     * normal EventBase loop (mvfst owns the socket and its ACK/loss timers);
     * the MoQ pump is just another callback scheduled onto that loop.
     * pump_scheduled (the coalescing latch) and pump_settle_needed (the
     * bounded second-pass request) are deliberately touched cross-thread --
     * external wake sources set them from app/credit/write-ready threads while
     * the pump callback clears them on the EventBase thread -- so both are
     * atomic. pump_run is assigned/cleared only on the EventBase thread (before
     * loop() starts / after it exits) and invoked only from the pump callback. */
    std::atomic<bool> pump_scheduled{false};
    std::atomic<bool> pump_settle_needed{false};
    std::function<void()> pump_run;

    /* Enqueue one coalesced pump callback on the client EventBase (internal;
     * external wake sources use request_pump). Idempotent while a pump is
     * already queued -- the flag clears at the head of the enqueued callback,
     * so many wakes in one loop turn collapse to a single pump_tick.
     * runInEventBaseThreadAlwaysEnqueue -- not runInEventBaseThread -- so the
     * pump never runs inline when scheduled from the EventBase thread itself
     * (e.g. an inbound callback); it always lands on the next loop turn, which
     * keeps pump_tick non-reentrant. */
    void schedule_pump() {
        if (pump_scheduled.exchange(true)) return;   /* already queued */
        if (!client_evb_lease.borrow(EVB_SITE_ENQUEUE,
                [this](folly::EventBase *evb) { enqueue_pump(evb); }))
            pump_scheduled.store(false);
    }

    void enqueue_pump(folly::EventBase *evb) {
        evb->runInEventBaseThreadAlwaysEnqueue([this]() {
            pump_scheduled.store(false);
            if (pump_run) pump_run();
            /* Settle pass. An external wake may have changed app state that
             * on_lane_pump only observes on a *later* pass -- the classic managed
             * on_lane_pump state machine reads an event this pass and acts on it
             * the next (e.g. poll_events sees SETUP_COMPLETE, then a following
             * pump sends SUBSCRIBE). The old 5ms cadence supplied that second
             * pass implicitly; here one bounded follow-up preserves it without
             * a periodic timer. The follow-up does NOT set pump_settle_needed,
             * so it cannot self-perpetuate -- only a fresh external wake
             * re-arms it, and an idle loop stays idle. */
            if (pump_settle_needed.exchange(false))
                schedule_pump();
        });
    }

    /* Request one MoQ pump from an external wake source (app, credit,
     * write-ready, inbound transport callback, deadline timer, initial). Arms
     * a bounded settle pass, then enqueues a coalesced pump. Thread-safe;
     * callable from any thread. */
    void request_pump() {
        pump_settle_needed.store(true);
        schedule_pump();
    }

    /* -- Server mode: event-driven pump on the QuicServer worker EventBase -- *
     * The server does NOT own its EventBase (QuicServer does) and does not run
     * loopForever; instead pump_tick is scheduled onto server_evb as a
     * coalesced callback. server_pump_enabled is the shutdown gate: every
     * scheduling site AND every queued callback checks it, so once teardown
     * clears it no pump work touches conns/session/timer. server_pump_run is
     * assigned by the manager thread before server_pump_enabled is set (a
     * release store), and the pump callback reads it only after observing that
     * flag (an acquire load) -- so the assignment is safely published without a
     * data race; it is cleared on server_evb in the teardown barrier once the
     * gate is off. server_deadline_to is created, scheduled, canceled and
     * destroyed only on server_evb. */
    std::atomic<bool> server_pump_scheduled{false};
    std::atomic<bool> server_pump_settle_needed{false};
    std::atomic<bool> server_pump_enabled{false};
    std::function<void()> server_pump_run;
    std::unique_ptr<folly::AsyncTimeout> server_deadline_to;

    /* Enqueue one coalesced server pump onto server_evb (internal). Gated by
     * server_pump_enabled so nothing is scheduled before startup or after
     * shutdown begins. AlwaysEnqueue keeps pump_tick off the calling stack
     * (inbound callbacks run on server_evb too), so it is never reentrant. */
    void server_schedule_pump() {
        if (!server_pump_enabled.load(std::memory_order_acquire)) return;
        if (server_pump_scheduled.exchange(true)) return;
        if (!server_evb_lease.borrow(EVB_SITE_ENQUEUE,
                [this](folly::EventBase *evb) { server_enqueue_pump(evb); }))
            server_pump_scheduled.store(false);
    }

    void server_enqueue_pump(folly::EventBase *evb) {
        evb->runInEventBaseThreadAlwaysEnqueue([this]() {
            server_pump_scheduled.store(false);
            if (!server_pump_enabled.load(std::memory_order_acquire)) return;
            if (server_pump_run) server_pump_run();
            /* Bounded settle pass (same rationale as the client): an external
             * wake may have changed app state that on_lane_pump only observes on a
             * later pass. One follow-up; it does not re-arm settle. */
            if (server_pump_settle_needed.exchange(false))
                server_schedule_pump();
        });
    }

    /* External server wake entry (new conn, inbound callback, app wake,
     * deadline timer, initial). Arms the settle pass, then schedules. */
    void server_request_pump() {
        server_pump_settle_needed.store(true);
        server_schedule_pump();
    }

    /* Wake the pump promptly from an external source. Client mode schedules on
     * the owned EventBase; server mode schedules on the QuicServer worker
     * EventBase. The condvar fallback only applies before the pump machinery is
     * live (e.g. during startup) or on a handle with neither evb. */
    void wake_pump() {
        if (client_evb_lease.published()) {
            request_pump();
        } else if (server_pump_enabled.load(std::memory_order_acquire)) {
            server_request_pump();
        } else {
            wake_flag.store(true);
            wake_cv.notify_one();
        }
    }

    void notify_shutdown() {
        /* Gate server scheduling BEFORE anything else: new schedule sites and
         * already-queued callbacks bail on this, so the server_evb teardown
         * barrier can cancel the timer and destroy conns with no pump work
         * racing it. */
        server_pump_enabled.store(false, std::memory_order_release);
        wake_cv.notify_all();
        /* The terminal flag (running or thread_exited) is already stored. */
        { std::lock_guard<std::mutex> lk(wait_mu); }
        wait_cv.notify_all();
        /* Break the client pump loop. A stop that lands after the loop has
         * exited, before retirement, stays pending until the owner's final
         * drain consumes it (finish_client_evb); once the client EventBase is
         * retired this borrows nothing and does nothing. */
        client_evb_lease.borrow(EVB_SITE_NOTIFY,
            [](folly::EventBase *evb) { evb->terminateLoopSoon(); });
    }

    /* Turn on managed-only outbound stream-credit gating for the client
     * adapter and wire the credit-wake to this pump. Defined out-of-line
     * below, after adapter::impl is complete. */
    void enable_credit_gating();

    /* Wire a managed server connection's adapter so its inbound transport
     * callbacks schedule the server pump. Defined out-of-line (needs the
     * complete adapter::impl); the friend grant on adapter exposes impl_. */
    void wire_conn_server_pump(moq::mvfst::adapter *adp);
    /* The event-progress tokens of every live connection, summed, and whether
     * any still holds events. Network thread only. */
    uint64_t event_progress(bool *has_events) const;

    /* Report a local close the owner has just completed (transport->close()
     * returned) to the adapter's session, on the owning thread and outside
     * every socket callback, before the owner removes or destroys the
     * adapter. close() removes the connection callbacks first, so nothing
     * else will. A terminal the session already has is kept. Defined
     * out-of-line (needs the complete adapter::impl). */
    static void settle_local_close(moq::mvfst::adapter *adp, uint64_t now);

#ifdef MOQ_MVFST_TESTING
    /* Test-only telemetry (compiled into the test-internals object lib, not the
     * shipped adapter): outbound stream-credit block events and peer credit
     * grants on the client adapter -- deterministic backpressure evidence. */
    uint64_t credit_block_count() const;
    uint64_t credit_grant_count() const;
    bool has_client_session() const;
    size_t client_quic_versions(uint32_t *out, size_t cap) const;
    /* Deliver one read result to an attach adapter exactly as mvfst's
     * readAvailable would (the friend grant on adapter reaches impl_). */
    static void test_inject_uni_read(moq::mvfst::adapter *a, uint64_t sid,
                                     std::unique_ptr<folly::IOBuf> buf, bool eof);
#endif
};

/* Defined here now that moq_mvfst_managed is complete. Runs on server_evb (a
 * connection callback), scheduling a coalesced pump; the enabled gate makes it
 * a no-op once shutdown begins. */
inline void moq_mvfst_conn::notify_parent_pump() noexcept
{
    if (parent) parent->server_request_pump();
}

/* Register the factory and the final worker override together. The worker
 * replaces factory settings before invoking this callback (QuicServerWorker::
 * makeTransport); observing only the factory would miss that overwrite. */
template<class Server>
static void configure_managed_server(Server &server, moq_mvfst_managed *owner,
    const std::shared_ptr<quic::ServerCongestionControllerFactory> &cc)
{
    uint16_t ptos = owner->max_num_ptos;
    uint32_t irtt = owner->initial_rtt_us;
    uint32_t ka = owner->keep_alive_interval_ms;
    server.setTransportSettingsOverrideFn(
        [ptos, irtt, ka](quic::TransportSettings &sts) {
            managed_transport_settings(sts, ptos, irtt, ka);
        });
    server.setQuicServerTransportFactory(
        std::make_unique<managed_server_factory>(owner, cc));
#ifdef MOQ_MVFST_TESTING
    /* Only the real server startup instantiation may set this observation.
     * The recording handoff below must never make missing startup wiring pass. */
    if constexpr (std::is_same_v<Server, quic::QuicServer>) {
        if (keepalive_probe) keepalive_probe->server_registered = true;
    }
#endif
}

quic::QuicServerTransport::Ptr managed_server_factory::make(
    folly::EventBase * /*evb*/,
    std::unique_ptr<quic::FollyAsyncUDPSocketAlias> sock,
    const folly::SocketAddress &, quic::QuicVersion,
    std::shared_ptr<const fizz::server::FizzServerContext> ctx)
    noexcept
{
    try {
        /* Reject once shutdown has begun. running is cleared (under wake_mu)
         * before the teardown barrier destroys conns, so a connection accepted
         * in the window between the barrier and server->shutdown() would be
         * appended to a conns list nothing will ever destroy -- moq_mvfst_conn
         * has a manual destroy() but no destructor cleanup, so that would leak
         * its session/adapter and leave callbacks holding a dangling parent.
         * make() runs on server_evb (serialized with the barrier), so a conn
         * accepted before the barrier is still swept by it; this gate covers
         * the post-barrier window. */
        if (!owner_->running.load(std::memory_order_acquire))
            return nullptr;

        /* Connection cap: reject before allocating any per-connection state so
         * idle peers cannot grow memory/CPU without bound. Returning nullptr is
         * the factory's existing reject path (see the catch below) -- mvfst drops
         * the connection; nothing is appended to conns or counted. Read on the
         * server EventBase thread, the same thread that mutates conns. */
        if (owner_->conns.size() >= owner_->max_connections)
            return nullptr;

        /* mvfst owns the socket and hands it over here; a null one is invalid
         * input, so reject it the way every other precondition above does
         * rather than dereferencing it. */
        if (!sock)
            return nullptr;

        /* Read the socket's EventBase BEFORE the socket is moved into the
         * call. Argument initializations are indeterminately sequenced
         * (C++17 [expr.call]/8), so a compiler may complete the move into the
         * second parameter before evaluating the first -- which would leave
         * this dereferencing a moved-from unique_ptr. Both orders are legal
         * and compilers differ, so the ordering must be expressed here rather
         * than assumed. */
        folly::EventBase *sock_evb = sock->getEventBase();

        auto conn = std::make_unique<moq_mvfst_conn>();
        conn->parent = owner_;

        auto t = quic::QuicServerTransport::make(
            sock_evb, std::move(sock),
            conn.get(), conn.get(), std::move(ctx));
        /* Settings create the controller before QuicServerWorker supplies
         * its factory. Use that same server-owned factory at both stages. */
        t->setCongestionControllerFactory(cc_);
        auto ts = t->getTransportSettings();
        managed_transport_settings(ts, owner_->max_num_ptos,
                                   owner_->initial_rtt_us,
                                   owner_->keep_alive_interval_ms);
        t->setTransportSettings(ts);
        conn->transport = t;

        owner_->conns.push_back(std::move(conn));
        auto *c = owner_->conns.back().get();
        owner_->conn_count.store(owner_->conns.size());
#ifdef MOQ_MVFST_TESTING
        /* Keep callback ownership intact while stopping before session/accept. */
        if (keepalive_probe) return t;
#endif

        moq_result_t rc = moq_session_create(
            &owner_->session_cfg, 0, &c->session);
        if (rc < 0) {
            c->fatal = true;
            t->close(quic::QuicError(quic::ApplicationErrorCode(0)));
            return t;
        }
        /* A profile that requires no facts is bound now, before any input,
         * so the server's URI policy judges the target a client names. */
        if (!owner_->needs_binding) {
            moq_connection_target_t tv = owner_->target_view();
            if (moq_adapter_bind_session(c->session, MOQ_BINDING_RAW_QUIC, 0, 0,
                                         &tv) != MOQ_OK) {
                c->fatal = true;
                t->close(quic::QuicError(quic::ApplicationErrorCode(0)));
                return t;
            }
        }

        auto acfg = moq::mvfst::adapter::config::server();
        try {
            c->adp = std::make_unique<moq::mvfst::adapter>(
                acfg, c->session, c->transport);
            /* Inbound callbacks on this conn schedule the server pump so
             * on_lane_pump drains its events (SUBSCRIBE etc.) without a poll. */
            owner_->wire_conn_server_pump(c->adp.get());
            if (owner_->needs_binding) {
                moq_mvfst_managed *owner = owner_;
                c->adp->on_transport_ready([owner, c]() {
                    if (c->started || !c->session || !c->transport) return;
                    moq_connection_target_t tv = owner->target_view();
                    int brc = mvfst_bind_and_start(c->session, *c->transport, &tv,
                                                   managed_now_us());
                    if (brc < 0) c->fatal = true;
                    else if (brc > 0) c->started = true;
                });
            }
        } catch (...) {
            c->fatal = true;
            t->close(quic::QuicError(quic::ApplicationErrorCode(0)));
        }

        /* New connection: schedule a pump so on_lane_pump picks it up. Runs on
         * server_evb (we are in the factory callback); a no-op until the pump
         * machinery is enabled at startup, after which the initial pump also
         * sweeps any conn accepted during that window. */
        owner_->server_request_pump();
        return t;
    } catch (...) {
        return nullptr;
    }
}

static uint64_t managed_now_us()
{
    return static_cast<uint64_t>(
        std::chrono::duration_cast<std::chrono::microseconds>(
            std::chrono::steady_clock::now().time_since_epoch()).count());
}

extern "C" {

static bool cfg_has_field(const moq_mvfst_managed_cfg_t *cfg,
                           size_t offset, size_t size)
{
    return cfg->struct_size >= offset && size <= cfg->struct_size - offset;
}

#define CFG_HAS(cfg, field) \
    cfg_has_field(cfg, offsetof(moq_mvfst_managed_cfg_t, field), \
                  sizeof((cfg)->field))

/* keep_alive_interval_ms starts at or past the sizeof of the layout that ended
 * at target, so an old caller's tail padding is never read as it. */
static_assert(offsetof(moq_mvfst_managed_cfg_t, keep_alive_interval_ms) >=
                  ((offsetof(moq_mvfst_managed_cfg_t, target) +
                    sizeof(const moq_connection_target_t *) +
                    alignof(moq_mvfst_managed_cfg_t) - 1u) &
                   ~(alignof(moq_mvfst_managed_cfg_t) - 1u)),
              "keep_alive_interval_ms must start past the previous sizeof");

/* Frozen v0 prefix size: the layout up to and including the callback pointers,
 * ending just before the first appended field (goaway_timeout_us). The
 * pointer-only initializer cannot know the caller's storage size, so it touches
 * only this prefix -- safe for a caller whose moq_mvfst_managed_cfg_t ended
 * here (the original layout, before any field was appended). */
#define MOQ_MVFST_MANAGED_CFG_V0_SIZE \
    (offsetof(moq_mvfst_managed_cfg_t, goaway_timeout_us))

/* Clear and stamp ONLY the frozen v0 prefix: writing sizeof(*cfg) here would
 * overflow a caller compiled against the original (smaller) struct. Appended
 * fields stay disabled (struct_size == prefix); callers that want them use
 * moq_mvfst_managed_cfg_init_sized(). */
void moq_mvfst_managed_cfg_init(moq_mvfst_managed_cfg_t *cfg)
{
    moq_mvfst_managed_cfg_init_sized(cfg, MOQ_MVFST_MANAGED_CFG_V0_SIZE);
}

void moq_mvfst_managed_cfg_init_sized(moq_mvfst_managed_cfg_t *cfg,
                                      size_t cfg_size)
{
    if (!cfg) return;
    /* Clear exactly what the caller allocated, never more than this library's
     * struct knows about. A caller older than the library passes a smaller
     * cfg_size (we clear/stamp that prefix); a caller newer than the library
     * passes a larger one (we clamp to our sizeof and leave its extra fields to
     * its own initializer). */
    size_t n = cfg_size < sizeof(*cfg) ? cfg_size : sizeof(*cfg);
    if (n < sizeof(cfg->struct_size)) return;  /* too small to even stamp */
    std::memset(cfg, 0, n);
    cfg->struct_size = (uint32_t)n;
}

moq_result_t moq_mvfst_managed_create(
    const moq_mvfst_managed_cfg_t *cfg,
    moq_mvfst_managed_t **out)
{
    if (!cfg || !out) return MOQ_ERR_INVAL;
    *out = nullptr;

    /* Minimum struct_size must include at least through on_lane_pump. */
    if (cfg->struct_size < offsetof(moq_mvfst_managed_cfg_t, on_lane_pump) +
        sizeof(cfg->on_lane_pump))
        return MOQ_ERR_INVAL;

    /* Validate perspective from its representation. A C caller's storage
     * can hold any value of the enum's underlying integer type, and one that
     * names no perspective must be refused without ever being read as the
     * C++ enum: copy the bytes into that integer type, compare them with
     * the two perspectives, and only then form the enum. */
    using persp_rep_t = std::underlying_type<moq_perspective_t>::type;
    static_assert(sizeof(persp_rep_t) == sizeof(cfg->perspective),
                  "perspective is stored as its underlying integer type");
    persp_rep_t persp_rep = 0;
    if (CFG_HAS(cfg, perspective))
        std::memcpy(&persp_rep, &cfg->perspective, sizeof(persp_rep));
    if (persp_rep != static_cast<persp_rep_t>(MOQ_PERSPECTIVE_CLIENT) &&
        persp_rep != static_cast<persp_rep_t>(MOQ_PERSPECTIVE_SERVER))
        return MOQ_ERR_INVAL;
    const moq_perspective_t persp = static_cast<moq_perspective_t>(persp_rep);

    /* on_lane_pump is required. */
    if (!CFG_HAS(cfg, on_lane_pump) || !cfg->on_lane_pump)
        return MOQ_ERR_INVAL;

    /* mvfst is single-EventBase: exactly one lane. Reject any real
     * multi-lane request rather than faking it behind one domain. */
    if (CFG_HAS(cfg, lane_count) && cfg->lane_count > 1)
        return MOQ_ERR_UNSUPPORTED;

    /* Read all fields via CFG_HAS. */
    const char *host = CFG_HAS(cfg, host) ? cfg->host : NULL;
    int port = CFG_HAS(cfg, port) ? cfg->port : 0;
    const char *cert = CFG_HAS(cfg, cert_path) ? cfg->cert_path : NULL;
    const char *key = CFG_HAS(cfg, key_path) ? cfg->key_path : NULL;
    bool insecure = CFG_HAS(cfg, insecure_skip_verify) ? cfg->insecure_skip_verify : false;
    const char *sni = CFG_HAS(cfg, sni) ? cfg->sni : NULL;

    /* MoQ-over-QUIC ALPN offer → exact session version. EXACT-VERSION only:
     * the session is created eagerly (before the TLS/ALPN handshake), so a
     * real multi-version offer / AUTO cannot be negotiated here yet. */
    moq_version_t version = MOQ_VERSION_DRAFT_16;
    const char *alpn_tok = "moqt-16";
    if (CFG_HAS(cfg, alpn_count) && cfg->alpn_count > 0) {
        if (cfg->alpn_count > 1) return MOQ_ERR_UNSUPPORTED;
        if (!CFG_HAS(cfg, alpn_list) || !cfg->alpn_list || !cfg->alpn_list[0])
            return MOQ_ERR_INVAL;
        alpn_tok = cfg->alpn_list[0];
        moq_version_t v;
        if (!moq_alpn_to_version(alpn_tok, std::strlen(alpn_tok), &v))
            return MOQ_ERR_UNSUPPORTED;   /* unknown / non-MoQ ALPN */
        version = v;
    }

    /* Allocator: optional (NULL = default), validate if provided. */
    const moq_alloc_t *alloc_ptr = CFG_HAS(cfg, alloc) ? cfg->alloc : NULL;
    if (alloc_ptr && (!alloc_ptr->alloc || !alloc_ptr->free || !alloc_ptr->realloc))
        return MOQ_ERR_INVAL;
    const moq_alloc_t *alloc = alloc_ptr ? alloc_ptr : moq_alloc_default();

    bool has_cert = cert && cert[0] != '\0';
    bool has_key = key && key[0] != '\0';

    if (persp == MOQ_PERSPECTIVE_SERVER) {
        if (!has_cert || !has_key) return MOQ_ERR_INVAL;
        if (insecure) return MOQ_ERR_INVAL;
        if (port < 0 || port > 65535) return MOQ_ERR_INVAL;
    } else {
        if (host && host[0] != '\0') {
            if (port < 1 || port > 65535) return MOQ_ERR_INVAL;
        }
        if (insecure && has_cert) return MOQ_ERR_INVAL;
    }
    if (has_cert) { auto *f = std::fopen(cert, "r"); if (!f) return MOQ_ERR_INVAL; std::fclose(f); }
    if (has_key) { auto *f = std::fopen(key, "r"); if (!f) return MOQ_ERR_INVAL; std::fclose(f); }

    auto *m = static_cast<moq_mvfst_managed_t *>(
        alloc->alloc(sizeof(moq_mvfst_managed_t), alloc->ctx));
    if (!m) return MOQ_ERR_NOMEM;
    bool constructed = false;
    try {
        new (m) moq_mvfst_managed_t();
        constructed = true;
        m->alloc = *alloc;
        m->perspective = persp;
        if (host) m->host = host;
        m->port = port;
        m->insecure_skip_verify = insecure;
        if (cert) m->cert_path = cert;
        if (key) m->key_path = key;
        if (sni && sni[0]) m->sni = sni;
        m->cfg_version = version;
        m->alpn = alpn_tok;
        m->needs_binding = moq_version_binding_requirements(version) != 0;
        {
            const moq_connection_target_t *target =
                CFG_HAS(cfg, target) ? cfg->target : nullptr;
            moq_connection_target_t derived;
            char derived_buf[1024];
            if (!target && persp == MOQ_PERSPECTIVE_CLIENT && host && host[0]) {
                /* A dial identity that does not fit is refused, never an
                 * unidentified client. */
                if (!moq_adapter_target_from_dial(derived_buf,
                                                  sizeof(derived_buf), host,
                                                  port, nullptr, &derived))
                    throw std::invalid_argument("connection target");
                target = &derived;
            }
            if (target) {
                if (target->struct_size < MOQ_CONNECTION_TARGET_V0_SIZE ||
                    (target->target_present & ~MOQ_BINDING_TARGET_COMPLETE) ||
                    (target->authority.len && !target->authority.data) ||
                    (target->path_query.len && !target->path_query.data))
                    throw std::invalid_argument("connection target");
                m->target_present = target->target_present;
                m->target_authority.assign(
                    (const char *)target->authority.data, target->authority.len);
                m->target_path_query.assign(
                    (const char *)target->path_query.data, target->path_query.len);
                m->accept_uri = target->accept_uri;
                m->accept_uri_ctx = target->accept_uri_ctx;
            }
            if (persp == MOQ_PERSPECTIVE_SERVER && !m->accept_uri)
                m->accept_uri = moq_adapter_accept_any_uri;
        }
        if (CFG_HAS(cfg, max_num_ptos)) m->max_num_ptos = cfg->max_num_ptos;
        if (CFG_HAS(cfg, initial_rtt_us)) m->initial_rtt_us = cfg->initial_rtt_us;
        if (CFG_HAS(cfg, keep_alive_interval_ms))
            m->keep_alive_interval_ms = cfg->keep_alive_interval_ms;
        if (CFG_HAS(cfg, max_connections) && cfg->max_connections)
            m->max_connections = cfg->max_connections;
        m->on_lane_pump = cfg->on_lane_pump;
        m->on_activity = CFG_HAS(cfg, on_activity) ? cfg->on_activity : nullptr;
        m->user_ctx = CFG_HAS(cfg, user_ctx) ? cfg->user_ctx : nullptr;
        /* app_deadline_us + app_deadline_ctx are ONE ABI block: gated on the
         * LAST field's fit, so the pair is read together or not at all -- never
         * the callback with a context read past the caller's struct. */
        if (CFG_HAS(cfg, app_deadline_ctx)) {
            m->app_deadline_us = cfg->app_deadline_us;
            m->app_deadline_ctx = cfg->app_deadline_ctx;
        }
        m->lane.owner = m;
        m->lane.index = 0;

        moq_session_cfg_init_sized(&m->session_cfg, sizeof(m->session_cfg), &m->alloc, persp);
        m->session_cfg.version = version;   /* exact version (16 == default) */
        if (CFG_HAS(cfg, send_request_capacity)) m->session_cfg.send_request_capacity = cfg->send_request_capacity;
        if (CFG_HAS(cfg, initial_request_capacity)) m->session_cfg.initial_request_capacity = cfg->initial_request_capacity;
        if (CFG_HAS(cfg, max_actions) && cfg->max_actions) m->session_cfg.max_actions = cfg->max_actions;
        if (CFG_HAS(cfg, max_events) && cfg->max_events) m->session_cfg.max_events = cfg->max_events;
        if (CFG_HAS(cfg, max_subscriptions) && cfg->max_subscriptions) m->session_cfg.max_subscriptions = cfg->max_subscriptions;
        if (CFG_HAS(cfg, max_data_streams) && cfg->max_data_streams) m->session_cfg.max_data_streams = cfg->max_data_streams;
        if (CFG_HAS(cfg, send_buffer_size) && cfg->send_buffer_size) m->session_cfg.send_buffer_size = cfg->send_buffer_size;
        if (CFG_HAS(cfg, recv_buffer_size) && cfg->recv_buffer_size) m->session_cfg.recv_buffer_size = cfg->recv_buffer_size;
        if (CFG_HAS(cfg, goaway_timeout_us) && cfg->goaway_timeout_us) m->session_cfg.goaway_timeout_us = cfg->goaway_timeout_us;
    } catch (const std::invalid_argument &) {
        if (constructed) m->~moq_mvfst_managed_t();
        alloc->free(m, sizeof(*m), alloc->ctx);
        return MOQ_ERR_INVAL;
    } catch (...) {
        if (constructed) m->~moq_mvfst_managed_t();
        alloc->free(m, sizeof(*m), alloc->ctx);
        return MOQ_ERR_INTERNAL;
    }

    /*
     * signal_init: notify create() of success or failure.
     * Does NOT set thread_exited — only teardown does that.
     */
    auto signal_init = [](moq_mvfst_managed_t *h, moq_result_t rc) {
#ifdef MOQ_MVFST_TESTING
        if (moq_mvfst_test_init_signalling) moq_mvfst_test_init_signalling(h);
#endif
        {
            /* Under init_mu: create() checks init_done under it before it
             * sleeps, so the store cannot fall between the two. */
            std::lock_guard<std::mutex> lk(h->init_mu);
            h->init_result.store(rc);
            h->init_done.store(true);
        }
        h->init_cv.notify_one();
    };

    /*
     * teardown: sole owner of thread_exited and shutdown notification.
     * Destroys adapter, transport and server; retains the client session
     * until handle destruction. Safe with nulls.
     */
    auto teardown = [](moq_mvfst_managed_t *h)
            -> std::shared_ptr<quic::QuicClientTransport> {
        /* Gate server pump scheduling: new schedule sites and already-queued
         * callbacks bail on this, so the server_evb barrier below owns the
         * timer/conn teardown with no pump work racing it. Idempotent with
         * notify_shutdown / the fatal path. */
        h->server_pump_enabled.store(false, std::memory_order_release);
        /* Close the transport BEFORE destroying the adapter. mvfst has no
         * unregister for the connection-write callback; closing clears it
         * (firing onConnectionWriteError) on the still-live impl, so an armed
         * notifyPendingWriteOnConnection cannot fire into a freed adapter. The
         * transport object stays alive until after ~impl (whose
         * teardown_callbacks clears the read/setup/datagram callbacks). */
        if (h->transport) {
            h->transport->close(
                quic::QuicError(quic::ApplicationErrorCode(0)));
            /* close() removed the connection callbacks before closing, and
             * the pump is gone: the session learns of this close here, while
             * its adapter still exists. */
            moq_mvfst_managed::settle_local_close(h->adapter_ptr.get(),
                                                  managed_now_us());
        }
        h->adapter_ptr.reset();
        /* The closed client transport leaves the facade here, still draining:
         * the caller hands it to finish_client_evb, which owns it until the
         * EventBase work it left is settled. */
        std::shared_ptr<quic::QuicClientTransport> closing = std::move(h->transport);
        /* The client session is NOT destroyed here. It outlives the network
         * thread until moq_mvfst_managed_destroy(), as it does on the
         * picoquic facades: the service tier's media sender keeps a pointer
         * to it and, once the endpoint is terminal, runs moq_pub_destroy()
         * inline on the application thread (sender_destroy_pub_task cannot be
         * posted to a dead pump). Freeing the session on a fatal loop exit
         * left that destroy dereferencing freed memory (segfault in
         * track_hist_release after a relay closed a draft-18 session). Nothing
         * on this thread touches the session after adapter_ptr is gone, and
         * moq_mvfst_managed_session() only hands it out inside the pump
         * window. */
        if (auto *sevb = h->server_evb) {
            /* Barrier on server_evb: any in-flight pump callback has already
             * completed (FIFO), and scheduling is gated off, so it is safe to
             * cancel/destroy the deadline timer, drop the pump body, and
             * destroy the conns here. All timer ops stay on server_evb. */
            sevb->runInEventBaseThreadAndWait([h]() {
                if (h->server_deadline_to) {
                    h->server_deadline_to->cancelTimeout();
                    h->server_deadline_to.reset();
                }
                h->server_pump_run = nullptr;
                for (auto &c : h->conns) c->destroy();
                h->conns.clear();
                h->conn_count.store(0);
            });
        } else {
            for (auto &c : h->conns) c->destroy();
            h->conns.clear();
            h->conn_count.store(0);
        }
        /* Retire the worker EventBase before the server can destroy it: once
         * this returns, no other thread is inside a call on it, and none can
         * start one. shutdown() and reset() then release the worker (the
         * server's last reference may be this one). */
        h->server_evb_lease.retire();
        if (h->server) {
            h->server->shutdown();
            h->server.reset();
        }
        h->server_evb = nullptr;
        h->thread_exited.store(true);
        h->notify_shutdown();
        return closing;
    };

    try {
    m->thread = std::make_unique<std::thread>(
        [m, signal_init, teardown]()
    {
        m->set_network_tid();

        std::unique_ptr<folly::EventBase> evb_ptr;

        if (m->perspective == MOQ_PERSPECTIVE_SERVER) {
            /* --- Server init --- */
            try {
                std::ifstream cf(m->cert_path);
                std::ifstream kf(m->key_path);
                if (!cf.good() || !kf.good())
                    throw std::runtime_error("open cert/key");
                std::ostringstream cs, ks;
                cs << cf.rdbuf(); ks << kf.rdbuf();

                auto sctx = std::make_shared<
                    fizz::server::FizzServerContext>();
                sctx->setSupportedAlpns({m->alpn});  /* exact version */
                auto mgr = std::make_shared<
                    fizz::server::DefaultCertManager>();
                std::unique_ptr<fizz::SelfCert> sc;
                fizz::Error ferr;
                auto fst = fizz::openssl::CertUtils::makeSelfCert(
                    sc, ferr, cs.str(), ks.str());
                if (fst != fizz::Status::Success || !sc)
                    throw std::runtime_error("load cert/key PEM");
                mgr->addCertAndSetDefault(
                    std::shared_ptr<fizz::SelfCert>(std::move(sc)));
                sctx->setCertManager(mgr);

                m->server = quic::QuicServer::createQuicServer();
                auto cc = std::make_shared<quic::ServerCongestionControllerFactory>();
                m->server->setCongestionControllerFactory(cc);
                m->server->setFizzContext(sctx);
                configure_managed_server(*m->server, m, cc);
#ifdef MOQ_MVFST_TESTING
                if (keepalive_probe) {
                    /* Unconditional opt-in stop, even if registration is
                     * removed: the test must fail its observation assertion,
                     * never fall through to listening as a negative control. */
                    signal_init(m, MOQ_OK);
                    teardown(m);
                    return;
                }
#endif

                folly::SocketAddress bind_addr;
                if (m->host.empty())
                    bind_addr = folly::SocketAddress("0.0.0.0", m->port);
                else
                    bind_addr = folly::SocketAddress(
                        m->host, static_cast<uint16_t>(m->port), true);

                m->server->start(bind_addr, 1);
                m->server->waitUntilInitialized();

                m->local_port.store(
                    m->server->getAddress().getPort());

                auto evbs = m->server->getWorkerEvbs();
                if (evbs.empty())
                    throw std::runtime_error("no worker evb");
                m->server_evb = evbs[0];
                m->server_evb_lease.publish(evbs[0]);

            } catch (...) {
                signal_init(m, MOQ_ERR_INTERNAL);
                teardown(m);
                return;
            }
        } else {
            /* --- Client init --- */
            moq_session_t *sess = nullptr;
            moq_result_t rc = moq_session_create(
                &m->session_cfg, 0, &sess);
            if (rc < 0) {
                signal_init(m, rc);
                teardown(m);
                return;
            }
            m->session.store(sess);

            /* A profile that must be told how it is carried starts on the
             * first pump after the handshake; the others start now, bound
             * first (they require no facts) so the setup names the client's
             * target. */
            if (!m->needs_binding) {
                moq_connection_target_t tv = m->target_view();
                rc = moq_adapter_bind_session(sess, MOQ_BINDING_RAW_QUIC, 0, 0,
                                              &tv);
                if (rc == MOQ_OK)
                    rc = moq_session_start(sess, managed_now_us());
                if (rc < 0) {
                    signal_init(m, rc);
                    teardown(m);
                    return;
                }
                m->client_started = true;
            }

            try {
                if (!m->host.empty()) {
                    /* TLS server name: explicit SNI if set, else the host.
                     * Drives both the SNI sent and the verifier identity. */
                    const std::string &server_name =
                        m->sni.empty() ? m->host : m->sni;

                    evb_ptr = std::make_unique<folly::EventBase>();
                    auto qevb = std::make_shared<
                        quic::FollyQuicEventBase>(evb_ptr.get());
                    auto sock = std::make_unique<
                        quic::FollyQuicAsyncUDPSocket>(qevb);

                    auto fizz_ctx = std::make_shared<
                        fizz::client::FizzClientContext>();
                    fizz_ctx->setSupportedAlpns({m->alpn});

                    std::shared_ptr<const fizz::CertificateVerifier>
                        verifier;
                    if (m->insecure_skip_verify) {
                        verifier = std::make_shared<
                            fizz::InsecureCertificateVerifier>(
                                fizz::VerificationContext::Client);
                    } else {
                        std::shared_ptr<fizz::openssl::
                            OpenSSLCertificateVerifier> chain;
                        if (!m->cert_path.empty()) {
                            auto store =
                                folly::ssl::X509StoreUniquePtr(
                                    X509_STORE_new());
                            if (!store)
                                throw std::runtime_error(
                                    "X509_STORE_new");
                            if (X509_STORE_load_locations(store.get(),
                                    m->cert_path.c_str(), nullptr) != 1)
                                throw std::runtime_error(
                                    "load CA file");
                            X509_STORE_set_flags(store.get(),
                                X509_V_FLAG_PARTIAL_CHAIN);
                            chain = make_chain_verifier(std::move(store));
                        } else {
                            chain = make_chain_verifier(nullptr);
                        }
                        verifier = std::make_shared<identity_verifier>(
                            std::move(chain), server_name);
                    }

                    auto hsk_builder =
                        quic::FizzClientQuicHandshakeContext::Builder()
                            .setFizzClientContext(fizz_ctx)
                            .setCertificateVerifier(verifier);
                    auto hsk = std::move(hsk_builder).build();

                    m->transport =
                        quic::QuicClientTransport::newClient(
                            qevb, std::move(sock), std::move(hsk));
                    m->transport->setCongestionControllerFactory(
                        std::make_shared<quic::DefaultCongestionControllerFactory>());

                    folly::SocketAddress peer(
                        m->host,
                        static_cast<uint16_t>(m->port), true);
                    m->transport->addNewPeerAddress(peer);
                    m->transport->setHostname(server_name);  /* SNI */
                    /* Offer standard QUIC v1 only. mvfst's client default
                     * puts Meta's private QuicVersion::MVFST (0xfaceb002)
                     * first, and on the Version Negotiation packet every
                     * non-mvfst server answers with (picoquic, quiche,
                     * msquic) it fails the connection with
                     * LocalErrorCode::NEW_VERSION_NEGOTIATED instead of
                     * retrying -- so this client could only ever reach an
                     * mvfst server. moxygen's own clients pin QUIC_V1 the
                     * same way. */
                    m->transport->setSupportedVersions(
                        m->client_supported_versions);

                    auto ts =
                        m->transport->getTransportSettings();
                    managed_transport_settings(ts, m->max_num_ptos,
                                               m->initial_rtt_us,
                                               m->keep_alive_interval_ms);
                    m->transport->setTransportSettings(ts);
#ifdef MOQ_MVFST_TESTING
                    if (keepalive_probe) {
                        capture_keepalive(*keepalive_probe,
                                          m->transport->getTransportSettings());
                        signal_init(m, MOQ_OK);
                        auto closing = teardown(m);
                        if (!finish_client_evb(evb_ptr, std::move(closing)))
                            m->note_failure(0x1);
                        return; /* no start(), socket bind, or packet send */
                    }
#endif


                    m->transport->start(&m->transport_start_cb,
                                         &m->transport_start_cb);

                    auto acfg = moq::mvfst::adapter::config::client();
                    m->adapter_ptr =
                        std::make_unique<moq::mvfst::adapter>(
                            acfg, sess, m->transport);
                    /* Bind and start before any inbound byte can reach the
                     * session: the peer may send its SETUP as soon as the
                     * handshake completes. */
                    if (m->needs_binding) {
                        m->adapter_ptr->on_transport_ready([m]() {
                            moq_session_t *cs = m->session.load();
                            if (!cs || m->client_started || !m->transport) return;
                            moq_connection_target_t tv = m->target_view();
                            int brc = mvfst_bind_and_start(cs, *m->transport, &tv,
                                                           managed_now_us());
                            if (brc < 0) m->set_fatal(0x1);
                            else if (brc > 0) m->client_started = true;
                        });
                    }
                    /* Managed mode: gate outbound stream-credit backpressure
                     * (no createStream spam; retry on the MAX_STREAMS
                     * callback). Attach mode never calls this. */
                    m->enable_credit_gating();
                }
            } catch (...) {

                signal_init(m, MOQ_ERR_INTERNAL);
                auto closing = teardown(m);
                if (!finish_client_evb(evb_ptr, std::move(closing)))
                    m->note_failure(0x1);
                return;
            }
        }

        m->running.store(true);
        signal_init(m, MOQ_OK);

        /*
         * pump_tick: service adapters, call on_lane_pump, remove dead
         * conns. For client mode, called directly on the managed
         * thread. For server mode, called on the worker EventBase
         * via runInEventBaseThreadAndWait.
         */
        struct pump_result { bool ok; uint64_t earliest_deadline; };

        auto pump_tick = [](moq_mvfst_managed_t *h) -> pump_result {
            auto now = managed_now_us();

            /* Sessions whose profile requires a transport binding were
             * created before their handshake: bind and start them once the
             * transport knows the peer's parameters. A refused binding is a
             * connection the facade cannot carry at this version. */
            if (h->needs_binding) {
                moq_connection_target_t tv = h->target_view();
                moq_session_t *cs = h->session.load();
                if (cs && !h->client_started && h->transport) {
                    int brc = mvfst_bind_and_start(cs, *h->transport, &tv, now);
                    if (brc < 0) { h->set_fatal(0x1); return {false, UINT64_MAX}; }
                    if (brc > 0) h->client_started = true;
                }
                for (auto &c : h->conns) {
                    if (c->started || c->should_remove() || !c->session || !c->transport)
                        continue;
                    int brc = mvfst_bind_and_start(c->session, *c->transport, &tv, now);
                    if (brc < 0) c->fatal = true;
                    else if (brc > 0) c->started = true;
                }
            }

            if (h->adapter_ptr) {
                moq_result_t src = h->adapter_ptr->service(now);
                if ((src < 0 && src != MOQ_ERR_WOULD_BLOCK)
                    || h->adapter_ptr->is_fatal()) {
                    h->set_fatal(h->adapter_ptr->is_fatal()
                        ? h->adapter_ptr->fatal_code() : 0x1);
                    return {false, UINT64_MAX};
                }
            }

            for (auto &c : h->conns) {
                if (c->should_remove() || !c->adp) continue;
                moq_result_t crc = c->adp->service(now);
                if ((crc < 0 && crc != MOQ_ERR_WOULD_BLOCK) || c->adp->is_fatal())
                    c->fatal = true;
                else if (c->adp->is_closed()) c->close_requested = true;
            }

            /* Latch the negotiated version once a session is ESTABLISHED.
             * EXACT-VERSION adapter: the version is fixed at create, so this
             * just flips negotiated_version() from 0 to cfg_version at the
             * handshake/setup boundary (parity with the picoquic helper).
             * It runs before the app's pump, so a pump that sees
             * SETUP_COMPLETE already reads the version, as the header
             * promises once the session is ESTABLISHED. Runs on the network
             * thread, where session access is valid. */
            if (h->negotiated.load(std::memory_order_relaxed) == 0) {
                moq_session_t *cs = h->session.load();
                bool est = cs && moq_session_state(cs) == MOQ_SESS_ESTABLISHED;
                for (auto &c : h->conns) {
                    if (est) break;
                    if (c->session &&
                        moq_session_state(c->session) == MOQ_SESS_ESTABLISHED)
                        est = true;
                }
                if (est)
                    h->negotiated.store((int)h->cfg_version);
            }

            bool has_events = false;
            const uint64_t pre_token = h->event_progress(&has_events);
            h->in_lane_pump = true;
            int pump_rc = h->on_lane_pump(h, &h->lane, now, h->user_ctx);
            h->in_lane_pump = false;
            if (pump_rc != 0)
                return {false, UINT64_MAX};

            if (h->adapter_ptr) {
                moq_result_t src = h->adapter_ptr->service(now);
                if ((src < 0 && src != MOQ_ERR_WOULD_BLOCK)
                    || h->adapter_ptr->is_fatal()) {
                    h->set_fatal(h->adapter_ptr->is_fatal()
                        ? h->adapter_ptr->fatal_code() : 0x1);
                    return {false, UINT64_MAX};
                }
                if (h->adapter_ptr->is_closed())
                    return {false, UINT64_MAX};
            }
            for (auto &c : h->conns) {
                if (c->should_remove() || !c->adp) continue;
                moq_result_t crc = c->adp->service(now);
                if ((crc < 0 && crc != MOQ_ERR_WOULD_BLOCK) || c->adp->is_fatal())
                    c->fatal = true;
                else if (c->adp->is_closed()) c->close_requested = true;
            }

            /* Events moved and some remain: the application is owed another
             * pump. What the service above took in may be the last the peer
             * had to send, and then no callback would bring one. An
             * application that polls nothing moves no events, so this
             * settles. */
            if (h->event_progress(&has_events) != pre_token && has_events) {
                h->schedule_pump();
                h->server_schedule_pump();
            }

            auto it = h->conns.begin();
            while (it != h->conns.end()) {
                if ((*it)->should_remove()) {
                    (*it)->destroy();
                    it = h->conns.erase(it);
                } else {
                    ++it;
                }
            }
            h->conn_count.store(h->conns.size());

            /* Earliest deadline (min of session deadlines + the live app
             * deadline) on the correct thread — server conns live on the worker
             * EventBase. Drives both the client deadline_to and the server
             * server_deadline_to reschedules below. Reached only on the live
             * path: the fatal / closed / nonzero-pump-result returns above skip
             * it, so the app callback is never consulted for a terminal pump. */
            return {true, h->compute_earliest_deadline()};
        };

        /* --- Pump loop --- */
        try {
            if (evb_ptr) {
                /* CLIENT: EventBase-owned loop. mvfst owns the socket and its
                 * ACK/loss/PTO timers; the MoQ pump is just a coalesced
                 * callback scheduled onto that loop. The thread does NOT block
                 * on a session-only deadline -- doing so would starve mvfst's
                 * QUIC timers while app-level stream reads are paused (the peer
                 * would stop seeing ACKs and hit lossTimeoutExpired). Wakes
                 * (app, credit, write-ready, inbound data) request a pump; a
                 * one-shot AsyncTimeout requests one at the next MoQ session
                 * deadline. Zero idle spin, prompt pumping, live QUIC timers. */
                folly::EventBase *own_evb = evb_ptr.get();
                m->client_evb_lease.publish(own_evb);
                auto deadline_to = folly::AsyncTimeout::make(
                    *evb_ptr, [m]() noexcept { m->request_pump(); });

                /* The pump body, always run on the EventBase thread through
                 * request_pump(). Reschedules the deadline timer from the MoQ
                 * session's next deadline (mvfst's own timers are independent
                 * and keep running regardless). */
                m->pump_run = [m, &pump_tick, &deadline_to, own_evb]() {
                    pump_result pr = pump_tick(m);
                    if (m->on_activity)
                        m->on_activity(m, m->user_ctx);
                    m->signal_activity();
                    if (!pr.ok) {
                        m->running.store(false);
                        own_evb->terminateLoopSoon();   /* owner thread */
                        return;
                    }
                    deadline_to->cancelTimeout();
                    if (pr.earliest_deadline != UINT64_MAX) {
                        auto cur = managed_now_us();
                        uint64_t d = pr.earliest_deadline <= cur
                            ? 0 : pr.earliest_deadline - cur;
                        uint64_t ms = d == 0 ? 0 : (d + 999) / 1000;
                        /* AsyncTimeout takes a uint32_t millisecond delay.
                         * Unlike the old 5ms-capped loop, this schedules the
                         * full MoQ session deadline, which can be a large
                         * configured idle/goaway/delivery horizon -- clamp so a
                         * far deadline cannot wrap the cast. Firing early on a
                         * clamp is harmless: the pump just re-evaluates and
                         * reschedules. */
                        if (ms > UINT32_MAX) ms = UINT32_MAX;
                        deadline_to->scheduleTimeout(
                            static_cast<uint32_t>(ms));
                    }
                };

                m->request_pump();     /* initial service + on_lane_pump */
                /* loopForever (not loop): keep the EventBase a durable owner of
                 * this thread so it never returns when momentarily idle (e.g.
                 * after a stream FIN with no registered read event). A plain
                 * loop() can exit between callbacks, stranding pump callbacks
                 * enqueued via runInEventBaseThread on a loop that has stopped.
                 * Exits only via terminateLoopSoon (notify_shutdown / fatal). */
                evb_ptr->loopForever();

                m->pump_run = nullptr;  /* stop dispatching before locals die */
                deadline_to->cancelTimeout();
                m->client_evb_lease.retire();
            } else if (folly::EventBase *sevb = m->server_evb) {
                /* SERVER: event-driven pump scheduled onto the QuicServer
                 * worker EventBase -- no 5ms poll. The manager thread wires the
                 * pump body + deadline timer, kicks one initial pump, then
                 * blocks until shutdown. pump_tick / on_lane_pump / conn work all run
                 * on server_evb (where inbound callbacks already run). */
                m->server_pump_run = [m, &pump_tick]() {
                    pump_result pr = pump_tick(m);
                    if (m->on_activity)
                        m->on_activity(m, m->user_ctx);
                    m->signal_activity();
                    if (!pr.ok) {
                        /* Fatal: gate further pumps and wake the manager thread
                         * to tear down. running is set under wake_mu so the
                         * no-timeout wait cannot miss the notify. */
                        m->server_pump_enabled.store(
                            false, std::memory_order_release);
                        {
                            std::lock_guard<std::mutex> lk(m->wake_mu);
                            m->running.store(false);
                        }
                        m->wake_cv.notify_all();
                        return;
                    }
                    /* Reschedule the MoQ session deadline on the server_evb-owned
                     * timer (mvfst's own timers are independent). */
                    if (m->server_deadline_to) {
                        m->server_deadline_to->cancelTimeout();
                        if (pr.earliest_deadline != UINT64_MAX) {
                            auto cur = managed_now_us();
                            uint64_t d = pr.earliest_deadline <= cur
                                ? 0 : pr.earliest_deadline - cur;
                            uint64_t ms = d == 0 ? 0 : (d + 999) / 1000;
                            if (ms > UINT32_MAX) ms = UINT32_MAX;
                            m->server_deadline_to->scheduleTimeout(
                                static_cast<uint32_t>(ms));
                        }
                    }
                };

                /* Create the deadline timer ON server_evb (foreign evb: all
                 * timer ops happen there), then enable scheduling and kick the
                 * initial pump. */
                sevb->runInEventBaseThreadAndWait([m, sevb]() {
                    m->server_deadline_to = folly::AsyncTimeout::make(
                        *sevb,
                        [m]() noexcept { m->server_request_pump(); });
                });
                m->server_pump_enabled.store(true, std::memory_order_release);
                m->server_request_pump();   /* initial pump */

                /* No polling: block until shutdown. Wakes/pumps happen on
                 * server_evb; teardown runs after this returns. */
                std::unique_lock<std::mutex> lk(m->wake_mu);
                m->wake_cv.wait(lk, [m]() { return !m->running.load(); });
            } else {
                /* No EventBase at all: the lifecycle-only mode (host==NULL
                 * client, no transport created). There is no event source, so
                 * on_lane_pump can only be driven by a bounded manager-thread loop.
                 * This is neither the server latency path nor a real traffic
                 * path -- it exists for create/stop/destroy discipline -- so a
                 * small wait here is fine (it is the pre-event-driven behavior
                 * for this degenerate handle). */
                while (m->running.load()) {
                    pump_result pr = pump_tick(m);
                    if (!pr.ok) {
                        std::lock_guard<std::mutex> lk(m->wake_mu);
                        m->running.store(false);
                        break;
                    }
                    if (m->on_activity)
                        m->on_activity(m, m->user_ctx);
                    m->signal_activity();
                    std::unique_lock<std::mutex> lk(m->wake_mu);
                    m->wake_cv.wait_for(lk, std::chrono::microseconds(5000),
                        [m]() {
                            return m->wake_flag.load() || !m->running.load();
                        });
                    m->wake_flag.store(false);
                }
            }
        } catch (...) {
            m->set_fatal(0x1);
            m->running.store(false);
        }
        /* Every exit from the loop, an exception included: stop dispatching the
         * pump body (it refers to locals of the loop scope) and retire the
         * client EventBase before teardown and its destruction below. Both are
         * no-ops when the loop exited normally. */
        m->pump_run = nullptr;
        m->client_evb_lease.retire();

        auto closing = teardown(m);
        /* teardown(m) closed the client transport, leaving mvfst's close and
         * drain work on this EventBase: run it to completion while the
         * EventBase lives, then destroy it here, on its owner thread. The
         * lease is retired and the pump body and deadline timer are gone, so
         * no stop can be requested during this drain (finish_client_evb). The
         * early-exit paths above are the same, before the EventBase was ever
         * published. */
        if (!finish_client_evb(evb_ptr, std::move(closing)))
            m->note_failure(0x1);
    });
    } catch (...) {
        m->~moq_mvfst_managed_t();
        alloc->free(m, sizeof(*m), alloc->ctx);
        return MOQ_ERR_INTERNAL;
    }

    /* Wait for thread to finish init. */
    {
        std::unique_lock<std::mutex> lk(m->init_mu);
        m->init_cv.wait(lk, [m]() {
            bool done = m->init_done.load();
#ifdef MOQ_MVFST_TESTING
            if (!done && moq_mvfst_test_init_sleeping)
                moq_mvfst_test_init_sleeping(m);
#endif
            return done;
        });
    }

    moq_result_t rc = m->init_result.load();
    if (rc < 0) {
        if (m->thread && m->thread->joinable())
            m->thread->join();
        m->~moq_mvfst_managed_t();
        alloc->free(m, sizeof(*m), alloc->ctx);
        return rc;
    }

    *out = m;
    return MOQ_OK;
}

moq_result_t moq_mvfst_managed_stop(moq_mvfst_managed_t *m)
{
    if (!m) return MOQ_ERR_INVAL;
    if (m->joined.load()) return MOQ_OK;
    if (m->is_managed_thread()) return MOQ_ERR_INVAL;
    if (m->is_network_thread()) return MOQ_ERR_INVAL;
    std::lock_guard<std::mutex> stop_lk(m->stop_mu);
    if (m->joined.load()) return MOQ_OK;   /* a concurrent stop joined */
#ifdef MOQ_MVFST_TESTING
    if (moq_mvfst_test_stop_entered) moq_mvfst_test_stop_entered(m);
#endif

    /* Set running under wake_mu: the server manager thread blocks on
     * wake_cv.wait(!running) with no timeout, so the store must be serialized
     * with its predicate check to avoid a lost wakeup (the old 5ms wait_for
     * masked this). */
    {
        std::lock_guard<std::mutex> lk(m->wake_mu);
        m->running.store(false);
    }
    m->notify_shutdown();

    if (m->thread && m->thread->joinable())
        m->thread->join();

    m->joined.store(true);
    return MOQ_OK;
}

void moq_mvfst_managed_destroy(moq_mvfst_managed_t *m)
{
    if (!m) return;
    moq_result_t rc = moq_mvfst_managed_stop(m);
    if (rc == MOQ_ERR_INVAL) return;
    moq_alloc_t alloc = m->alloc;
    m->~moq_mvfst_managed_t();
    alloc.free(m, sizeof(*m), alloc.ctx);
}

moq_session_t *moq_mvfst_managed_session(moq_mvfst_managed_t *m)
{
    if (!m) return nullptr;
    if (m->perspective == MOQ_PERSPECTIVE_SERVER) return nullptr;
    if (!m->in_pump_window()) return nullptr; /* pump window only */
    return m->session.load();
}

uint32_t moq_mvfst_managed_lane_count(const moq_mvfst_managed_t *m)
{
    return m ? 1u : 0u;
}

moq_mvfst_managed_lane_t *moq_mvfst_managed_lane(
    moq_mvfst_managed_t *m, uint32_t index)
{
    if (!m || index != 0) return nullptr;
    return &m->lane;
}

uint32_t moq_mvfst_lane_index(const moq_mvfst_managed_lane_t *lane)
{
    return lane ? lane->index : 0u;
}

moq_mvfst_conn_t *moq_mvfst_lane_next_conn(
    moq_mvfst_managed_lane_t *lane, moq_mvfst_conn_t *prev)
{
    /* only valid inside this lane's own on_lane_pump window */
    if (!lane || !lane->owner) return nullptr;
    moq_mvfst_managed_t *m = lane->owner;
    if (&m->lane != lane) return nullptr;
    if (!m->in_pump_window()) return nullptr;
    if (m->conns.empty()) return nullptr;

    if (!prev) return m->conns.front().get();

    for (size_t i = 0; i < m->conns.size(); i++) {
        if (m->conns[i].get() == prev) {
            if (i + 1 < m->conns.size())
                return m->conns[i + 1].get();
            return nullptr;
        }
    }
    return nullptr;
}

moq_mvfst_managed_lane_t *moq_mvfst_managed_conn_lane(
    moq_mvfst_conn_t *conn)
{
    if (!conn || !conn->parent) return nullptr;
    return &conn->parent->lane;
}

moq_result_t moq_mvfst_lane_wake(moq_mvfst_managed_lane_t *lane)
{
    if (!lane || !lane->owner) return MOQ_ERR_INVAL;
    return moq_mvfst_managed_wake(lane->owner);
}

moq_session_t *moq_mvfst_conn_session(moq_mvfst_conn_t *conn)
{
    if (!conn) return nullptr;
    if (!conn->parent || !conn->parent->in_pump_window())
        return nullptr;
    return conn->session;
}

moq_result_t moq_mvfst_conn_close(moq_mvfst_conn_t *conn,
                                    uint64_t error_code)
{
    if (!conn) return MOQ_ERR_INVAL;
    if (!conn->parent || !conn->parent->in_pump_window())
        return MOQ_ERR_INVAL;
    conn->close_requested = true;
    if (conn->transport) {
        conn->transport->close(quic::QuicError(
            quic::ApplicationErrorCode(error_code)));
        /* Both service loops skip a connection whose close was requested,
         * and close() removed its connection callbacks: the session learns
         * of the close now, so on_lane_pump can still observe it before the
         * connection is removed. */
        moq_mvfst_managed::settle_local_close(conn->adp.get(),
                                              managed_now_us());
    }
    return MOQ_OK;
}

size_t moq_mvfst_managed_conn_count(const moq_mvfst_managed_t *m)
{
    if (!m) return 0;
    return m->conn_count.load();
}

uint16_t moq_mvfst_managed_local_port(const moq_mvfst_managed_t *m)
{
    if (!m) return 0;
    return m->local_port.load();
}

moq_result_t moq_mvfst_managed_wake(moq_mvfst_managed_t *m)
{
    if (!m) return MOQ_ERR_INVAL;
    if (m->is_closed()) return MOQ_ERR_CLOSED;
    m->wake_pump();
    return MOQ_OK;
}

moq_result_t moq_mvfst_managed_wait(moq_mvfst_managed_t *m,
                                      uint64_t timeout_us)
{
    if (!m) return MOQ_ERR_INVAL;
    if (m->is_closed()) return MOQ_ERR_CLOSED;

    std::unique_lock<std::mutex> lk(m->wait_mu);
    if (m->activity_flag.exchange(false)) {
        if (m->is_closed()) return MOQ_ERR_CLOSED;
        return MOQ_OK;
    }

    if (timeout_us == 0) return MOQ_DONE;

    /* Another waiter may consume activity_flag first: the generation still
     * shows activity that happened while this wait was blocked. */
    const uint64_t gen = m->activity_gen;
    auto ready = [m, gen]() {
        bool r = m->activity_gen != gen || m->is_closed();
#ifdef MOQ_MVFST_TESTING
        if (!r && moq_mvfst_test_wait_sleeping) moq_mvfst_test_wait_sleeping(m);
#endif
        return r;
    };
    if (timeout_us == UINT64_MAX)
        m->wait_cv.wait(lk, ready);
    else
        m->wait_cv.wait_for(lk, std::chrono::microseconds(timeout_us), ready);

    if (m->is_closed()) return MOQ_ERR_CLOSED;
    if (m->activity_gen != gen) {
        m->activity_flag.store(false);
        return MOQ_OK;
    }
    return MOQ_DONE;
}

bool moq_mvfst_managed_is_fatal(const moq_mvfst_managed_t *m)
{
    if (!m) return false;
    return m->fatal.load();
}

uint64_t moq_mvfst_managed_fatal_code(const moq_mvfst_managed_t *m)
{
    if (!m) return 0;
    return m->fatal_code_val.load();
}

moq_version_t moq_mvfst_managed_negotiated_version(
    const moq_mvfst_managed_t *m)
{
    if (!m) return (moq_version_t)0;
    return (moq_version_t)m->negotiated.load();
}

} /* extern "C" */

/* -- C++ attach adapter ---------------------------------------------- */

namespace moq::mvfst {

unsupported_socket::~unsupported_socket() = default;

static uint64_t now_us_from_clock()
{
    auto now = std::chrono::steady_clock::now();
    return static_cast<uint64_t>(
        std::chrono::duration_cast<std::chrono::microseconds>(
            now.time_since_epoch()).count());
}

static void iobuf_rcbuf_release(void *ctx,
                                const uint8_t * /*data*/,
                                size_t /*len*/)
{
    delete static_cast<folly::IOBuf *>(ctx);
}

#ifdef MOQ_MVFST_TESTING
/* Test-only held-input observer (declared in mvfst_managed_testing.h). */
static moq_mvfst_test_hold_cb g_hold_cb = nullptr;
static void *g_hold_ctx = nullptr;
extern "C" void moq_mvfst_test_set_hold_observer(moq_mvfst_test_hold_cb cb,
                                                 void *ctx)
{
    g_hold_cb = cb;
    g_hold_ctx = ctx;
}
#define MVFST_HOLD_OBSERVE(id, phase, len, fin) \
    do { if (g_hold_cb) g_hold_cb(g_hold_ctx, (id), (phase), (len), (fin), MOQ_OK, false); } while (0)
/* Test-only failure injection: the next allocation at the named point fails
 * (declared in mvfst_managed_testing.h). */
static int g_test_fail_next = 0;
extern "C" void moq_mvfst_test_fail_next(int which) { g_test_fail_next = which; }
/* Interleaving hooks (declared in mvfst_managed_testing.h). */
extern "C" {
void (*moq_mvfst_test_stop_entered)(moq_mvfst_managed_t *m) = nullptr;
void (*moq_mvfst_test_wait_sleeping)(moq_mvfst_managed_t *m) = nullptr;
void (*moq_mvfst_test_init_signalling)(moq_mvfst_managed_t *m) = nullptr;
void (*moq_mvfst_test_init_sleeping)(moq_mvfst_managed_t *m) = nullptr;
}
static bool mvfst_test_fail(int which)
{
    if (g_test_fail_next != which) return false;
    g_test_fail_next = 0;
    return true;
}
#define MVFST_TEST_FAIL(which) mvfst_test_fail(which)
#else
#define MVFST_TEST_FAIL(which) false
#define MVFST_HOLD_OBSERVE(id, phase, len, fin) \
    do { (void)(id); (void)(phase); (void)(len); (void)(fin); } while (0)
enum {
    MOQ_MVFST_TEST_HOLD_HELD = 1,
    MOQ_MVFST_TEST_HOLD_REFUSED_AGAIN = 2,
    MOQ_MVFST_TEST_HOLD_ACCEPTED = 3,
    MOQ_MVFST_TEST_HOLD_DROPPED_RESET = 4,
    MOQ_MVFST_TEST_HOLD_DROPPED_TEARDOWN = 5
};
enum {
    MOQ_MVFST_TEST_FAIL_HOLD_RECORD = 1,
    MOQ_MVFST_TEST_FAIL_HOLD_COPY = 2,
    MOQ_MVFST_TEST_FAIL_REPLAY = 3
};
#endif

/* The socket's own notice that its connection has begun to close. mvfst
 * tells every attached observer closeStarted() at the start of a close,
 * before it reflects the connection's error onto the read callbacks of the
 * streams still open and before the connection callback
 * (QuicTransportBaseLite::closeImpl). A read error that arrives after it is
 * that close; one that arrives without it is a RESET_STREAM from the peer.
 * ManagedObserver detaches itself when destroyed. */
struct __attribute__((visibility("hidden"))) close_started_observer
    : public quic::QuicSocket::ManagedObserver
{
    bool started = false;
    /* What settlement needs of the error the close was started with
     * (close()/closeNow()'s argument, or the peer's or transport's): whether
     * it was an application error and, if so, its code -- 0 included. Plain
     * scalars, copied without allocating: the notice is noexcept, and the
     * error's message is never kept. */
    bool app_reason = false;
    uint64_t app_code = 0;
    /* Told of each close notice; it only schedules work, never runs it. */
    void (*notify)(void *ctx) = nullptr;
    void *ctx = nullptr;

    void closeStarted(
        quic::QuicSocketLite *,
        const quic::SocketObserverInterface::CloseStartedEvent &ev) noexcept
        override {
        started = true;
        app_reason = false;
        app_code = 0;
        if (ev.maybeCloseReason) {
            if (auto *app = ev.maybeCloseReason->code.asApplicationErrorCode()) {
                app_reason = true;
                app_code = static_cast<uint64_t>(*app);
            }
        }
        if (notify) notify(ctx);
    }

    void closing(quic::QuicSocketLite *,
                 const quic::SocketObserverInterface::ClosingEvent &) noexcept
        override {
        if (notify) notify(ctx);
    }
};

struct __attribute__((visibility("hidden"))) adapter::impl
    : public quic::QuicSocket::ConnectionSetupCallback
    , public quic::QuicSocket::ConnectionCallback
    , public quic::QuicSocket::ReadCallback
    , public quic::QuicSocket::DatagramCallback
    , public quic::ConnectionWriteCallback
    , public quic::ByteEventCallback
{
    moq_session_t *session;
    std::shared_ptr<quic::QuicSocket> socket;
    /* Registered on `socket` before the adapter is attached; declared after
     * it so it is destroyed, and detached, while the socket still exists. */
    std::unique_ptr<close_started_observer> close_obs;

    /* Armed while a connection-write-ready notification is outstanding. Set
     * when a service leaves the bridge with pending writes the transport could
     * not accept yet; cleared when onConnectionWriteReady fires (one-shot in
     * mvfst) or the connection errors. Touched only on the network/EventBase
     * thread, so no synchronization is needed. */
    bool write_armed = false;
    /* Only the event-driven managed client arms write-readiness (its pump has
     * no poll to fall back on). The server path still polls and reorders its
     * own teardown separately, so leave its conns unarmed for now. */
    bool write_ready_enabled = false;
    /* Outbound-progress pump slot (managed only): armed while a TX
     * byte-event registration is outstanding for the last-written
     * stream offset. TX fires once the bytes reach the wire (past
     * congestion control and pacing), and its firing schedules the
     * next pump — so a publisher that emits more data from on_lane_pump
     * keeps its own transmission-paced clock with no reliance on app
     * wakes. TX, not ACK: an ACK-paced slot adds an RTT plus the
     * peer's delayed-ACK timer per window, which serializes a
     * one-object-in-flight publisher at ACK-timer cadence.
     * Network-thread confined. */
    bool progress_pump_enabled = false;
    bool progress_armed = false;

    /* Shared transport bridge — all routing goes through this. */
    moq_transport_bridge_t *shared_bridge = nullptr;
    moq_transport_endpoint_ops_t shared_ops = {};
    mvfst_endpoint_ctx_t shared_ep_ctx = {};

    bool local_is_client = true;

    /* Control stream identification (bidi-control profiles only).
     * Uni-control-pair profiles (draft-18) carry control on unidirectional
     * streams the bridge classifies itself; no bidi is ever control and
     * these stay unset. */
    bool uni_control_mode = false;   /* set at bridge creation */
    bool peer_control_seen = false;
    uint64_t peer_control_stream_id = UINT64_MAX;
    uint64_t local_control_stream_id = UINT64_MAX;

    /* mvfst-specific: track which streams have read callbacks. */
    std::unordered_set<quic::StreamId> read_cb_streams;
    std::unordered_set<quic::StreamId> paused_read_streams;
    std::unordered_set<quic::StreamId> local_bidi_ids;

    /* Receive admission (MOQ_TRANSPORT_CAP_HOLD_INPUT): a peer uni chunk the
     * bridge refused whole, kept exactly as read (the rcbuf wrapping the
     * IOBuf, or no bytes for a FIN-only read) with its FIN flag, until a
     * service pass sees the session able to admit again and it is redelivered
     * unchanged. The stream stays paused in mvfst meanwhile, so nothing newer
     * is read from it: one held chunk is one read(id, 0), at most what the
     * stream's receive flow-control window let mvfst buffer; the rest waits in
     * mvfst under that window and the connection window. Keyed in stream order
     * so redelivery after capacity returns is deterministic. */
    struct held_input {
        moq_rcbuf_t *buf;
        bool fin;
    };
    std::map<quic::StreamId, held_input> held_inputs;

    void drop_held(quic::StreamId id, int phase) {
        auto it = held_inputs.find(id);
        if (it == held_inputs.end()) return;
        size_t len = it->second.buf ? moq_rcbuf_len(it->second.buf) : 0;
        bool fin = it->second.fin;
        if (it->second.buf) moq_rcbuf_decref(it->second.buf);
        held_inputs.erase(it);
        MVFST_HOLD_OBSERVE(id, phase, len, fin);
    }

    void drop_all_held(int phase) {
        while (!held_inputs.empty())
            drop_held(held_inputs.begin()->first, phase);
    }

    /* Take ownership of a refused chunk. Returns false (after releasing the
     * chunk) when it cannot be recorded; the caller treats that as a
     * transport error -- never as acceptance. */
    bool hold_input(quic::StreamId id, moq_rcbuf_t *buf, bool fin) {
        /* A second refused chunk for a stream that already holds one would
         * mean bytes were read past the held chunk: a contract breach, never
         * a silent replacement of the earlier chunk. */
        if (held_inputs.count(id)) {
            if (buf) moq_rcbuf_decref(buf);
            return false;
        }
        try {
            if (MVFST_TEST_FAIL(MOQ_MVFST_TEST_FAIL_HOLD_RECORD))
                throw std::bad_alloc();
            held_inputs[id] = held_input{buf, fin};
        } catch (...) {
            if (buf) moq_rcbuf_decref(buf);
            return false;
        }
        pause_read_cb(id);
        MVFST_HOLD_OBSERVE(id, MOQ_MVFST_TEST_HOLD_HELD,
                           buf ? moq_rcbuf_len(buf) : 0, fin);
        return true;
    }

    /* Redeliver every held chunk whose stream the bridge no longer reports
     * pending. Refused again: the chunk is kept exactly as it is. Taken: the
     * stream continues like any other read (resumed by resume_paused_reads
     * unless the bridge retained it or it ended). */
    void redeliver_held(uint64_t now) {
        if (held_inputs.empty()) return;
        /* A failed snapshot allocation propagates to the caller's catch
         * (readAvailable / adapter::service), which records a transport
         * error; the held chunks stay owned until teardown releases them. */
        if (MVFST_TEST_FAIL(MOQ_MVFST_TEST_FAIL_REPLAY))
            throw std::bad_alloc();
        std::vector<quic::StreamId> ready;
        for (auto &kv : held_inputs)
            if (!moq_transport_bridge_stream_has_pending(shared_bridge, kv.first))
                ready.push_back(kv.first);
        for (auto id : ready) {
            if (is_terminal()) return;
            auto it = held_inputs.find(id);
            if (it == held_inputs.end()) continue;
            moq_rcbuf_t *buf = it->second.buf;
            bool fin = it->second.fin;
            size_t len = buf ? moq_rcbuf_len(buf) : 0;
            moq_result_t rc = buf
                ? moq_transport_bridge_on_peer_uni_rcbuf(shared_bridge, id, buf, fin, now)
                : moq_transport_bridge_on_peer_uni_bytes(shared_bridge, id, nullptr, 0, fin, now);
#ifdef MOQ_MVFST_TESTING
            if (g_hold_cb)
                g_hold_cb(g_hold_ctx, id, MOQ_MVFST_TEST_HOLD_REPLAY, len, fin,
                          rc, moq_transport_bridge_stream_has_pending(shared_bridge, id));
#endif
            if (rc == MOQ_ERR_INPUT_NOT_CONSUMED) {
                MVFST_HOLD_OBSERVE(id, MOQ_MVFST_TEST_HOLD_REFUSED_AGAIN, len, fin);
                continue;
            }
            if (buf) moq_rcbuf_decref(buf);
            held_inputs.erase(it);
            MVFST_HOLD_OBSERVE(id, MOQ_MVFST_TEST_HOLD_ACCEPTED, len, fin);
            if (rc == MOQ_ERR_WOULD_BLOCK) {
                /* retained by the session: the stream stays paused until the
                 * bridge's pending state clears */
            } else if (rc < 0 && rc != MOQ_ERR_CLOSED) {
                unregister_read_cb(id);
            } else if (fin && rc >= 0) {
                unregister_read_cb(id);
            }
        }
    }

    /* Called from ep_open_bidi (inside bridge_service). Cannot call
     * bridge functions here (reentrancy). Just register the read
     * callback and track the control stream ID. Failures are handled
     * by register_read_cb setting a deferred error flag. */
    bool deferred_bidi_error = false;

    /* Set by the managed facade: wakes the managed pump when the peer grants
     * outbound stream credit. Unset (null) in attach mode. */
    std::function<void()> credit_wake;

    /* Set by the managed client facade: schedules a coalesced MoQ pump on the
     * managed EventBase after an inbound transport callback advances the
     * bridge, so the app's on_lane_pump drains the newly-queued events. Unset
     * (null) in attach mode, where the caller drives its own pump. */
    std::function<void()> pump_wake;
    void wake_managed_pump() { if (pump_wake) pump_wake(); }
    /* Caller's handshake-complete hook (see adapter::on_transport_ready). */
    std::function<void()> transport_ready;

    static void on_local_bidi_opened(void *ctx, uint64_t stream_id) {
        auto *self = static_cast<impl *>(ctx);
        try {
            self->local_bidi_ids.insert(stream_id);

            auto r = self->socket->setReadCallback(stream_id, self);
            if (r.hasError()) {
                self->deferred_bidi_error = true;
                return;
            }
            self->read_cb_streams.insert(stream_id);

            /* Bidi-control profiles: the client's first locally opened
             * bidi is the MoQ control stream. Uni-control-pair profiles
             * open a bidi per request; none is control. */
            if (self->local_is_client && !self->uni_control_mode &&
                self->local_control_stream_id == UINT64_MAX) {
                self->local_control_stream_id = stream_id;
                auto sr = self->socket->setControlStream(stream_id);
                if (sr.has_value())
                    self->deferred_bidi_error = true;
            }
        } catch (...) {
            self->deferred_bidi_error = true;
        }
    }

    impl(moq_session_t *sess, std::shared_ptr<quic::QuicSocket> sock,
         bool is_client)
        : session(sess)
        , socket(sock)
        , local_is_client(is_client)
    {
        mvfst_endpoint_ops_init(&shared_ops, &shared_ep_ctx, sock,
                                 on_local_bidi_opened, this);
        moq_transport_bridge_cfg_t bcfg;
        moq_transport_bridge_cfg_init(&bcfg, moq_alloc_default());
        if (moq_transport_bridge_create(&bcfg, sess, &shared_ops,
                                         &shared_ep_ctx, &shared_bridge) < 0)
            throw std::bad_alloc();
        uni_control_mode =
            moq_transport_bridge_uses_uni_control(shared_bridge);
    }

    ~impl() {
        if (close_obs) close_obs->detach();
        teardown_callbacks();
        moq_transport_bridge_destroy(shared_bridge);
    }

    bool close_started() const {
        return close_obs && close_obs->started;
    }

    static void on_close_notice(void *ctx) {
        static_cast<impl *>(ctx)->wake_managed_pump();
    }

    /* mvfst removes the connection callbacks when its own user closes the
     * socket -- close() before its close begins, closeGracefully() before it
     * reflects anything (QuicTransportBaseLite::close,
     * QuicTransportBase::closeGracefully) -- and only then. So a close that
     * has begun, has run to completion (this runs outside every socket
     * callback), and has left the session without its terminal is that local
     * close: it is reported as the orderly close it is, with the application
     * code it carried, if any. A close the session decided first keeps its
     * event; a close the adapter dispatched has already closed the bridge. */
    void settle_local_close(uint64_t now) {
        if (!close_started() || is_terminal()) return;
        uint64_t code = close_obs->app_reason ? close_obs->app_code : 0;
        moq_transport_bridge_on_transport_close(shared_bridge, code, now);
    }

    /* Drop a stream's read-callback bookkeeping without calling the socket:
     * for a socket that is removing its read callbacks itself. */
    void forget_read_cb(quic::StreamId id) {
        read_cb_streams.erase(id);
        paused_read_streams.erase(id);
        local_bidi_ids.erase(id);
    }

    moq_perspective_t local_perspective() const {
        return local_is_client ? MOQ_PERSPECTIVE_CLIENT
                               : MOQ_PERSPECTIVE_SERVER;
    }

    void install_callbacks() {
        socket->setConnectionSetupCallback(this);
        socket->setConnectionCallback(this);
        auto r = socket->setDatagramCallback(this);
        if (r.hasError()) {
            moq_transport_bridge_on_transport_error(
                shared_bridge, 0x1, now_us_from_clock());
        }
    }

    void teardown_callbacks() {
        drop_all_held(MOQ_MVFST_TEST_HOLD_DROPPED_TEARDOWN);
        /* An armed byte-event holds a raw pointer to this impl; the
         * socket outlives us (shared_ptr member), so cancel explicitly —
         * the cancellation callback lands on the still-live impl. */
        if (progress_armed)
            socket->cancelAllByteEventCallbacks();
        for (auto id : read_cb_streams)
            socket->setReadCallback(id, nullptr, std::nullopt);
        read_cb_streams.clear();
        paused_read_streams.clear();
        socket->setConnectionSetupCallback(nullptr);
        socket->setConnectionCallback(nullptr);
        socket->setDatagramCallback(nullptr);
    }

    bool is_fatal() const {
        return moq_transport_bridge_is_fatal(shared_bridge);
    }

    bool is_closed() const {
        return moq_transport_bridge_is_closed(shared_bridge);
    }

    bool is_terminal() const {
        return moq_transport_bridge_is_terminal(shared_bridge);
    }

    uint64_t fatal_code() const {
        return moq_transport_bridge_fatal_code(shared_bridge);
    }

    void register_read_cb(quic::StreamId id) {
        auto r = socket->setReadCallback(id, this);
        if (r.hasError()) {
            moq_transport_bridge_on_transport_error(
                shared_bridge, 0x1, now_us_from_clock());
            return;
        }
        read_cb_streams.insert(id);
        paused_read_streams.erase(id);
    }

    void unregister_read_cb(quic::StreamId id) {
        socket->setReadCallback(id, nullptr, std::nullopt);
        read_cb_streams.erase(id);
        paused_read_streams.erase(id);
        local_bidi_ids.erase(id);
    }

    void pause_read_cb(quic::StreamId id) {
        if (!read_cb_streams.count(id)) return;
        if (paused_read_streams.count(id)) return;
        auto r = socket->pauseRead(id);
        if (!r.hasError()) paused_read_streams.insert(id);
    }

    void resume_paused_reads() {
        auto copy = paused_read_streams;
        for (auto id : copy) {
            if (!moq_transport_bridge_stream_has_pending(shared_bridge, id)) {
                auto r = socket->resumeRead(id);
                if (!r.hasError()) paused_read_streams.erase(id);
            }
        }
    }

    /*
     * Central service: delegates to shared bridge, then resumes reads.
     */
    moq_result_t service_all(uint64_t now) {
        if (is_terminal()) {
            drop_all_held(MOQ_MVFST_TEST_HOLD_DROPPED_TEARDOWN);
            return is_fatal() ? MOQ_ERR_INTERNAL : MOQ_OK;
        }
        /* The connection's close has begun: mvfst takes no more output once
         * it has (it marks the connection closed before it reflects anything
         * onto the streams), so nothing is serviced, written, replayed or
         * resumed until the close's terminal reaches the bridge. */
        if (close_started()) return MOQ_OK;

        moq_result_t rc = moq_transport_bridge_service(shared_bridge, now);

        if (deferred_bidi_error) {
            deferred_bidi_error = false;
            moq_transport_bridge_on_transport_error(
                shared_bridge, 0x1, now);
            return MOQ_ERR_INTERNAL;
        }

        redeliver_held(now);
        if (is_terminal()) {
            drop_all_held(MOQ_MVFST_TEST_HOLD_DROPPED_TEARDOWN);
            return is_fatal() ? MOQ_ERR_INTERNAL : MOQ_OK;
        }

        resume_paused_reads();
        arm_write_if_pending();
        arm_progress_pump();
        return rc;
    }

    /* If the bridge still has writes the transport could not accept, register a
     * one-shot connection-write-ready notification so the WOULD_BLOCK retry is
     * driven by mvfst send capacity instead of a poll. Coalesced via
     * write_armed. Runs on the network/EventBase thread (where service_all and
     * the write callbacks run). */
    void arm_write_if_pending() {
        if (!write_ready_enabled) return;
        if (write_armed || !socket) return;
        /* Outbound-only: arm write-ready solely for writes the transport could
         * not accept. Using the mixed has_pending() would also fire for inbound
         * paused-read retry, and since connections are almost always
         * write-ready, that spins onConnectionWriteReady and starves QUIC
         * read/ACK/timer processing (peer then hits lossTimeoutExpired). */
        if (!moq_transport_bridge_has_outbound_pending(shared_bridge)) return;
        auto r = socket->notifyPendingWriteOnConnection(this);
        if (!r.hasError()) write_armed = true;
    }

    /* After a pass that wrote stream data, register a one-shot TX
     * byte-event at the last written offset. Registration for an
     * already-transmitted offset is legal — mvfst schedules the
     * callback asynchronously, never inline. If the stream is already
     * reclaimed (everything it carried was sent and acknowledged), the
     * transmission this registration would wait for has effectively
     * happened: give the pump its slot directly instead. */
    void arm_progress_pump() {
        if (!progress_pump_enabled || progress_armed || !socket) return;
        if (!shared_ep_ctx.wrote_since_pump_arm) return;
        shared_ep_ctx.wrote_since_pump_arm = false;
        uint64_t id = shared_ep_ctx.last_write_stream;
        auto off = socket->getStreamWriteOffset(id);
        if (!off.hasError() && *off > 0) {
            auto r = socket->registerByteEventCallback(
                quic::ByteEvent::Type::TX, id, *off - 1, this);
            if (!r.hasError()) {
                progress_armed = true;
                return;
            }
        }
        wake_managed_pump();
    }

    void onByteEvent(quic::ByteEvent) noexcept override {
        progress_armed = false;
        try {
            /* The wire drained what the last pass wrote: service (which
             * re-arms if this pass writes) and give the app its pump. */
            service_all(now_us_from_clock());
            wake_managed_pump();
        } catch (...) {
            moq_transport_bridge_on_transport_error(
                shared_bridge, 0x1, now_us_from_clock());
        }
    }

    void onByteEventCanceled(quic::ByteEventCancellation) noexcept override {
        progress_armed = false;   /* stream reset or connection teardown */
    }

    void onConnectionWriteReady(uint64_t /*maxToSend*/) noexcept override {
        write_armed = false;   /* mvfst one-shot: consumed by this call */
        try {
            /* Flush pending writes now that the transport can accept more;
             * service_all re-arms if writes remain. */
            service_all(now_us_from_clock());
            wake_managed_pump();
        } catch (...) {
            moq_transport_bridge_on_transport_error(
                shared_bridge, 0x1, now_us_from_clock());
        }
    }

    void onConnectionWriteError(quic::QuicError /*error*/) noexcept override {
        write_armed = false;   /* connection tearing down; nothing to retry */
    }

    /* -- ConnectionSetupCallback --------------------------------------- */

    void onTransportReady() noexcept override {
        if (transport_ready) {
            try { transport_ready(); } catch (...) {
                moq_transport_bridge_on_transport_error(
                    shared_bridge, 0x1, now_us_from_clock());
            }
        }
        try { service_all(now_us_from_clock()); wake_managed_pump(); } catch (...) {
            moq_transport_bridge_on_transport_error(
                shared_bridge, 0x1, now_us_from_clock());
        }
    }
    void onReplaySafe() noexcept override {
        try { service_all(now_us_from_clock()); wake_managed_pump(); } catch (...) {
            moq_transport_bridge_on_transport_error(
                shared_bridge, 0x1, now_us_from_clock());
        }
    }
    void onFullHandshakeDone() noexcept override {}

    void onConnectionSetupError(quic::QuicError error) noexcept override {
        (void)error;
        moq_transport_bridge_on_transport_error(
            shared_bridge, 0x1, now_us_from_clock());
        wake_managed_pump();  /* schedule a pump so the managed handle latches
                               * fatal (handshake/cert/DNS failure path) */
    }

    /* -- ConnectionCallback -------------------------------------------- */

    void onNewBidirectionalStream(quic::StreamId id) noexcept override {
        try {
            register_read_cb(id);
        } catch (...) {
            moq_transport_bridge_on_transport_error(
                shared_bridge, 0x1, now_us_from_clock());
        }
    }

    void onNewUnidirectionalStream(quic::StreamId id) noexcept override {
        try {
            register_read_cb(id);
        } catch (...) {
            moq_transport_bridge_on_transport_error(
                shared_bridge, 0x1, now_us_from_clock());
        }
    }

    /* Peer granted more outbound stream credit (MAX_STREAMS). Clear the
     * matching credit-block so the next service() retries the pending open,
     * and wake the managed pump. No-op for attach mode (credit_wake unset;
     * the blocked flag is ignored when gating is off). */
    void onUnidirectionalStreamsAvailable(uint64_t) noexcept override {
        if (!shared_ep_ctx.credit_gating) return;  /* attach mode: inert */
        shared_ep_ctx.uni_blocked = false;
        shared_ep_ctx.uni_credit_grants.fetch_add(1, std::memory_order_relaxed);
        if (credit_wake) credit_wake();
    }

    void onBidirectionalStreamsAvailable(uint64_t) noexcept override {
        if (!shared_ep_ctx.credit_gating) return;  /* attach mode: inert */
        shared_ep_ctx.bidi_blocked = false;
        shared_ep_ctx.bidi_credit_grants.fetch_add(1, std::memory_order_relaxed);
        if (credit_wake) credit_wake();
    }

    void onStopSending(quic::StreamId id,
                        quic::ApplicationErrorCode error) noexcept override {
        try {
            uint64_t now = now_us_from_clock();
            moq_result_t rc = moq_transport_bridge_on_peer_stop_sending(
                shared_bridge, id, error, now);
            if (rc == MOQ_ERR_WOULD_BLOCK)
                pause_read_cb(id);
            service_all(now);
            wake_managed_pump();
        } catch (...) {
            moq_transport_bridge_on_transport_error(
                shared_bridge, 0x1, now_us_from_clock());
        }
    }

    void onConnectionEnd() noexcept override {
        moq_transport_bridge_on_transport_close(
            shared_bridge, 0, now_us_from_clock());
        wake_managed_pump();  /* let the pump observe the close and stop */
    }

    void onConnectionError(quic::QuicError error) noexcept override {
        uint64_t code = 0x1;
        if (auto *tc = error.code.asTransportErrorCode())
            code = static_cast<uint64_t>(*tc);
        else if (auto *app = error.code.asApplicationErrorCode())
            code = *app;
        moq_transport_bridge_on_transport_error(
            shared_bridge, code, now_us_from_clock());
        wake_managed_pump();  /* let the pump observe the fatal and stop */
    }

    /* -- ReadCallback -------------------------------------------------- */

    static constexpr size_t kReadPiece = size_t{64} * 1024;

    void readAvailable(quic::StreamId id) noexcept override {
        try {
            if (is_terminal()) return;
            if (held_inputs.count(id))
                return;   /* a held chunk goes first; the stream is paused */
            if (moq_transport_bridge_stream_has_pending(shared_bridge, id))
                return;

            /* Bounded: the session may keep all of one read, against its
             * receive budget. What is left stays in the transport, inside the
             * stream's window, and is offered again on the next loop turn. */
            auto result = socket->read(id, kReadPiece);
            if (result.hasError()) return;

            on_read(id, std::move(result->first), result->second);
        } catch (...) {
            moq_transport_bridge_on_transport_error(
                shared_bridge, 0x1, now_us_from_clock());
        }
    }

    /* One read result for stream `id`: `buf` is what the transport handed
     * out (a chain is coalesced below), `eof` its FIN. Routes control, bidi
     * and uni input to the bridge and applies the hold/pause/retire rules. */
    void on_read(quic::StreamId id, std::unique_ptr<folly::IOBuf> buf, bool eof) {
#ifdef MOQ_MVFST_TESTING
        MVFST_HOLD_OBSERVE(id, MOQ_MVFST_TEST_HOLD_INPUT,
                          buf ? buf->computeChainDataLength() : 0, eof);
#endif
        try {
            if (!buf && !eof) return;

            const uint8_t *data = nullptr;
            size_t len = 0;
            if (buf) {
                buf->coalesce();
                data = buf->data();
                len = buf->length();
            }

            uint64_t now = now_us_from_clock();
            moq_result_t rc = MOQ_OK;
            bool is_bidi = quic::isBidirectionalStream(id);
            bool is_local = local_bidi_ids.count(id) > 0;

            if (is_bidi) {
                /* Bidi-control profiles: MoQ control is client-initiated
                 * bidi stream 0 (marked for mvfst priority on first
                 * encounter). Uni-control-pair profiles route every bidi
                 * as a request stream -- including stream 0. */
                bool is_control = (id == 0) && !uni_control_mode;
                if (is_control && !peer_control_seen && !is_local) {
                    peer_control_seen = true;
                    peer_control_stream_id = id;
                    auto sr = socket->setControlStream(id);
                    if (sr.has_value()) {
                        moq_transport_bridge_on_transport_error(
                            shared_bridge, 0x1, now);
                        service_all(now);
                        return;
                    }
                }
                if (!is_control)
                    is_control = (id == local_control_stream_id);

                if (is_control) {
                    rc = moq_transport_bridge_on_peer_control_bytes(
                        shared_bridge, id, data, len, eof, now);
                } else {
                    rc = moq_transport_bridge_on_peer_bidi_bytes(
                        shared_bridge, id, data, len, eof, now);
                }
            } else if (buf && len > 0) {
                auto *raw = buf.release();
                moq_rcbuf_t *input = nullptr;
                moq_result_t wrc = moq_rcbuf_wrap(
                    moq_alloc_default(),
                    raw->data(), raw->length(),
                    iobuf_rcbuf_release, raw,
                    &input);
                if (wrc < 0) {
                    delete raw;
                    moq_transport_bridge_on_transport_error(
                        shared_bridge, 0x1, now);
                    service_all(now);
                    return;
                }
                rc = moq_transport_bridge_on_peer_uni_rcbuf(
                    shared_bridge, id, input, eof, now);
                if (rc == MOQ_ERR_INPUT_NOT_CONSUMED) {
                    /* Refused at admission: the chunk (and its FIN) is now the
                     * adapter's to keep and redeliver unchanged. Retain exactly
                     * the payload in adapter-owned storage. IOBuf capacity can
                     * be narrowed without releasing its backing allocation,
                     * so even capacity == length is not a backing-size proof.
                     * The transport's buffer is released now. A failed copy or
                     * record is a transport error, never acceptance. */
                    moq_rcbuf_t *keep = nullptr;
                    if (MVFST_TEST_FAIL(MOQ_MVFST_TEST_FAIL_HOLD_COPY) ||
                        moq_rcbuf_create(moq_alloc_default(), raw->data(),
                                         raw->length(), &keep) < 0) {
                        moq_rcbuf_decref(input);
                        moq_transport_bridge_on_transport_error(
                            shared_bridge, 0x1, now);
                        service_all(now);
                        return;
                    }
                    moq_rcbuf_decref(input);
                    if (!hold_input(id, keep, eof)) {
                        moq_transport_bridge_on_transport_error(
                            shared_bridge, 0x1, now);
                        service_all(now);
                        return;
                    }
                } else {
                    moq_rcbuf_decref(input);
                }
            } else {
                rc = moq_transport_bridge_on_peer_uni_bytes(
                    shared_bridge, id, data, len, eof, now);
                if (rc == MOQ_ERR_INPUT_NOT_CONSUMED &&
                    !hold_input(id, nullptr, eof)) {
                    moq_transport_bridge_on_transport_error(
                        shared_bridge, 0x1, now);
                    service_all(now);
                    return;
                }
            }

            if (rc == MOQ_ERR_INPUT_NOT_CONSUMED) {
                /* held above; the stream is paused until redelivery */
            } else if (rc == MOQ_ERR_WOULD_BLOCK) {
                pause_read_cb(id);
            } else if (rc < 0 && rc != MOQ_ERR_CLOSED) {
                unregister_read_cb(id);
            } else if (eof && rc >= 0) {
                unregister_read_cb(id);
            }

            service_all(now);
            wake_managed_pump();
        } catch (...) {
            moq_transport_bridge_on_transport_error(
                shared_bridge, 0x1, now_us_from_clock());
        }
    }

    void readError(quic::StreamId id,
                    quic::QuicError error) noexcept override {
        try {
            uint64_t code = 0;
            if (auto *app = error.code.asApplicationErrorCode())
                code = *app;

            uint64_t now = now_us_from_clock();

            /* Close provenance comes first, for every stream: control or
             * data, bidirectional or unidirectional. */
            if (close_started()) {
                /* The connection's close, reflected onto this stream. The
                 * socket is removing its read callbacks itself and takes no
                 * more work; the connection callback reports the close, or
                 * settle_local_close() does where the close removed it. */
                forget_read_cb(id);
                wake_managed_pump();
                return;
            }
            if (auto *local = error.code.asLocalErrorCode();
                local && *local == quic::LocalErrorCode::NO_ERROR) {
                /* The socket's graceful local shutdown: closeGracefully()
                 * removes the connection callbacks and reflects
                 * LocalErrorCode::NO_ERROR onto every stream before any close
                 * begins, and nothing else reflects that code before one
                 * has. No connection callback follows, so the orderly local
                 * close is reported here. A close the session decided first
                 * keeps its event. */
                forget_read_cb(id);
                moq_transport_bridge_on_transport_close(shared_bridge, 0, now);
                wake_managed_pump();
                return;
            }

            /* Bidi-control profiles: this callback has two sources. mvfst
             * calls it for a RESET_STREAM frame from the peer, with that
             * frame's application error code, and it calls it for every
             * stream that still has a read callback when the connection
             * closes, with the connection's error -- after the socket's
             * close-started notice and before onConnectionEnd or
             * onConnectionError. The notice tells them apart; the code
             * never does. (In uni-control-pair mode these ids are never
             * set; a peer reset of its uni control channel falls through to
             * on_peer_stream_reset, where the bridge terminates the session
             * itself.) */
            if (id == local_control_stream_id ||
                id == peer_control_stream_id) {
                if (error.code.asApplicationErrorCode()) {
                    /* The peer reset the control stream while the
                     * connection is open, with an application code, zero
                     * included: the control stream has ended (the bridge
                     * closes an open session as a protocol violation and
                     * leaves an already decided close as it is). */
                    drop_held(id, MOQ_MVFST_TEST_HOLD_DROPPED_RESET);
                    moq_transport_bridge_on_peer_stream_reset(
                        shared_bridge, id, code, now);
                } else {
                    /* A local or transport error on the control stream of an
                     * open connection is a transport failure, never a clean
                     * close. */
                    moq_transport_bridge_on_transport_error(
                        shared_bridge, 0x1, now);
                }
                unregister_read_cb(id);
                service_all(now);
                wake_managed_pump();
                return;
            }

            drop_held(id, MOQ_MVFST_TEST_HOLD_DROPPED_RESET);
            moq_result_t rc = moq_transport_bridge_on_peer_stream_reset(
                shared_bridge, id, code, now);
            if (rc == MOQ_ERR_WOULD_BLOCK) {
                pause_read_cb(id);
            } else {
                unregister_read_cb(id);
            }
            service_all(now);
            wake_managed_pump();
        } catch (...) {
            moq_transport_bridge_on_transport_error(
                shared_bridge, 0x1, now_us_from_clock());
        }
    }

    /* -- DatagramCallback ---------------------------------------------- */

    void onDatagramsAvailable() noexcept override {
        try {
            auto result = socket->readDatagramBufs();
            if (result.hasError()) return;

            uint64_t now = now_us_from_clock();
            for (auto &buf : *result) {
                if (!buf) continue;
                buf->coalesce();
                moq_transport_bridge_on_peer_datagram(
                    shared_bridge, buf->data(), buf->length(), now);
            }
            service_all(now);
            wake_managed_pump();
        } catch (...) {
            moq_transport_bridge_on_transport_error(
                shared_bridge, 0x1, now_us_from_clock());
        }
    }

};

adapter::adapter(config cfg,
                 moq_session_t *session,
                 std::shared_ptr<quic::QuicSocket> socket)
{
    if (cfg.local_perspective != MOQ_PERSPECTIVE_CLIENT &&
        cfg.local_perspective != MOQ_PERSPECTIVE_SERVER)
        throw std::invalid_argument(
            "adapter::config::local_perspective must be CLIENT or SERVER");
    if (!session)
        throw std::invalid_argument("adapter: session must not be null");
    if (moq_session_perspective(session) != cfg.local_perspective)
        throw std::invalid_argument(
            "adapter: config perspective must match session perspective");
    if (!socket)
        throw std::invalid_argument("adapter: socket must not be null");
    /* Close provenance first, before the adapter keeps the socket, installs a
     * callback or can send a byte: a socket that cannot report the start of
     * its close is refused as it was given. If anything below throws, the
     * observer is destroyed on the way out and detaches itself. */
    auto obs = std::make_unique<close_started_observer>();
    if (!socket->addObserver(obs.get()))
        throw unsupported_socket();
    impl_ = std::make_unique<struct impl>(
        session, std::move(socket),
        cfg.local_perspective == MOQ_PERSPECTIVE_CLIENT);
    impl_->close_obs = std::move(obs);
    impl_->close_obs->ctx = impl_.get();
    impl_->close_obs->notify = &impl::on_close_notice;
    impl_->install_callbacks();
}

adapter::~adapter() {
}

moq_session_t *adapter::raw_session() const noexcept {
    return impl_->session;
}

// The socket() invariant below relies on two facts: (1) the constructor
// validates the socket at construction time (throws on null, so a live
// adapter never has a null socket), and (2) the adapter is non-movable -
// the user-declared destructor suppresses the implicit move constructor,
// so impl_ can never be moved-from to null. Guard (2) at compile time so
// a future move constructor cannot silently break the invariant.
static_assert(!std::is_move_constructible_v<adapter>,
              "adapter must stay non-movable: socket() relies on impl_ "
              "never being moved-from (see construction invariant)");

quic::QuicSocket &adapter::socket() const noexcept {
    // Invariant: a successfully-constructed adapter always holds a
    // non-null socket. The constructor rejects a null socket (throws
    // std::invalid_argument), and impl_->socket (a shared_ptr) is set
    // once at construction and never reassigned. This branch is therefore
    // unreachable; a debug-only assert documents/guards the invariant
    // instead of a production process abort.
    assert(impl_->socket &&
           "adapter::socket: socket is null (construction invariant violated)");
    return *impl_->socket;
}

moq_result_t adapter::service(uint64_t now_us) {
    try {
        impl_->settle_local_close(now_us);
        return impl_->service_all(now_us);
    } catch (const std::bad_alloc &) {
        moq_transport_bridge_on_transport_error(
            impl_->shared_bridge, 0x1, now_us);
        return MOQ_ERR_NOMEM;
    } catch (...) {
        moq_transport_bridge_on_transport_error(
            impl_->shared_bridge, 0x1, now_us);
        return MOQ_ERR_INTERNAL;
    }
}

bool adapter::is_fatal() const noexcept {
    return impl_->is_fatal();
}

bool adapter::is_closed() const noexcept {
    return impl_->is_closed();
}

uint64_t adapter::fatal_code() const noexcept {
    return impl_->fatal_code();
}

void adapter::on_transport_ready(std::function<void()> fn) {
    impl_->transport_ready = std::move(fn);
}

bool adapter::has_pending() const noexcept {
    return moq_transport_bridge_has_pending(impl_->shared_bridge);
}

} // namespace moq::mvfst

/* -- Managed credit-gating wiring -------------------------------------- *
 * Defined at global scope (moq_mvfst_managed is a global C struct) and after
 * moq::mvfst::adapter::impl is complete. The friend declaration on adapter
 * grants access to its private impl_. */

void moq_mvfst_managed::enable_credit_gating()
{
    if (!adapter_ptr) return;
    auto *im = adapter_ptr->impl_.get();
    im->shared_ep_ctx.credit_gating = true;
    im->write_ready_enabled = true; /* event-driven client: retry via write-readiness */
    im->progress_pump_enabled = true; /* pump slots ride TX progress */
    moq_mvfst_managed *self = this;
    im->credit_wake = [self]() {
        self->wake_pump();
    };
    /* Inbound transport callbacks schedule a coalesced MoQ pump so the app's
     * on_lane_pump drains newly-queued events (the EventBase itself keeps mvfst's
     * QUIC timers alive; the pump is a callback on it, not a blocking wait). */
    im->pump_wake = [self]() {
        self->request_pump();
    };
}

void moq_mvfst_managed::settle_local_close(moq::mvfst::adapter *adp,
                                           uint64_t now)
{
    if (adp) adp->impl_->settle_local_close(now);
}

uint64_t moq_mvfst_managed::event_progress(bool *has_events) const
{
    uint64_t token = 0;
    *has_events = false;
    auto add = [&](const moq::mvfst::adapter &a) {
        const moq_transport_bridge_t *b = a.impl_->shared_bridge;
        if (!b) return;
        token += moq_transport_bridge_event_progress_token(b);
        *has_events = *has_events || moq_transport_bridge_has_events(b);
    };
    if (adapter_ptr) add(*adapter_ptr);
    for (const auto &c : conns)
        if (c->adp && !c->should_remove()) add(*c->adp);
    return token;
}

void moq_mvfst_managed::wire_conn_server_pump(moq::mvfst::adapter *adp)
{
    if (!adp) return;
    moq_mvfst_managed *self = this;
    /* Server conns route pump_wake to the server_evb scheduler (not the client
     * request_pump). onConnectionWriteReady/credit paths are inert here: server
     * conns leave write_ready_enabled/credit_gating off. */
    adp->impl_->pump_wake = [self]() {
        self->server_request_pump();
    };
    /* Server publishers get the same transmission-paced pump slots as
     * the client (their conns leave write_ready/credit gating off, but
     * outbound progress must still schedule the next pass). */
    adp->impl_->progress_pump_enabled = true;
}

#ifdef MOQ_MVFST_TESTING
/* Test-only telemetry: compiled only into the test-internals object library
 * (CMake target moq-adapter-mvfst-test-internals, which sets MOQ_MVFST_TESTING
 * and default visibility). The shipped moq-adapter-mvfst defines neither these
 * member functions nor the C accessors below, so no test seam reaches the
 * installed ABI and shared-library symbol hygiene is unaffected. */
uint64_t moq_mvfst_managed::credit_block_count() const
{
    if (!adapter_ptr) return 0;
    const auto *im = adapter_ptr->impl_.get();
    return im->shared_ep_ctx.uni_block_count.load(std::memory_order_relaxed) +
           im->shared_ep_ctx.bidi_block_count.load(std::memory_order_relaxed);
}

uint64_t moq_mvfst_managed::credit_grant_count() const
{
    if (!adapter_ptr) return 0;
    const auto *im = adapter_ptr->impl_.get();
    return im->shared_ep_ctx.uni_credit_grants.load(std::memory_order_relaxed) +
           im->shared_ep_ctx.bidi_credit_grants.load(std::memory_order_relaxed);
}

bool moq_mvfst_managed::has_client_session() const
{
    return session.load(std::memory_order_acquire) != nullptr;
}

size_t moq_mvfst_managed::client_quic_versions(uint32_t *out, size_t cap) const
{
    size_t n = client_supported_versions.size();
    size_t m = n < cap ? n : cap;
    for (size_t i = 0; i < m; i++)
        out[i] = static_cast<uint32_t>(client_supported_versions[i]);
    return n;
}

void moq_mvfst_managed::test_inject_uni_read(moq::mvfst::adapter *a, uint64_t sid,
                                              std::unique_ptr<folly::IOBuf> buf, bool eof)
{
    if (!a) return;
    a->impl_->on_read(sid, std::move(buf), eof);
}

void moq_mvfst_test_inject_uni_read(moq::mvfst::adapter *a, uint64_t stream_id,
                                    std::unique_ptr<folly::IOBuf> buf, bool eof)
{
    moq_mvfst_managed::test_inject_uni_read(a, stream_id, std::move(buf), eof);
}

/* Declared in mvfst_managed_testing.h (not in <moq/mvfst.h>). */
extern "C" uint64_t moq_mvfst_managed_credit_block_count(
    const moq_mvfst_managed_t *m)
{
    return m ? m->credit_block_count() : 0;
}

extern "C" uint64_t moq_mvfst_managed_credit_grant_count(
    const moq_mvfst_managed_t *m)
{
    return m ? m->credit_grant_count() : 0;
}

extern "C" bool moq_mvfst_managed_test_has_client_session(
    const moq_mvfst_managed_t *m)
{
    return m ? m->has_client_session() : false;
}

extern "C" moq_session_t *moq_mvfst_managed_test_client_session(
    moq_mvfst_managed_t *m)
{
    return m ? m->session.load(std::memory_order_acquire) : nullptr;
}

extern "C" void moq_mvfst_managed_test_set_keepalive_probe(
    moq_mvfst_keepalive_probe *probe)
{
    keepalive_probe = probe;
}

static_assert(int(MOQ_MVFST_TEST_EVB_CLIENT) == int(EVB_LEASE_CLIENT) &&
              int(MOQ_MVFST_TEST_EVB_SERVER) == int(EVB_LEASE_SERVER),
              "lease names reported to the probe");
static_assert(int(MOQ_MVFST_TEST_EVB_ENQUEUE) == int(EVB_SITE_ENQUEUE) &&
              int(MOQ_MVFST_TEST_EVB_NOTIFY) == int(EVB_SITE_NOTIFY) &&
              int(MOQ_MVFST_TEST_EVB_THREAD_CHECK) == int(EVB_SITE_THREAD_CHECK),
              "borrow sites reported to the probe");

extern "C" void moq_mvfst_test_set_evb_probe(const moq_mvfst_test_evb_probe *probe)
{
    evb_probe.store(probe, std::memory_order_release);
}

/* No listening socket or packet input. Drive the production registration and
 * factory, then the registered callback at the worker's final settings handoff.
 * The copied defaults intentionally DISCARD the factory's settings first.
 * This pins adapter wiring, not upstream worker dispatch or wire behavior. */
extern "C" bool moq_mvfst_managed_test_server_keepalive(
    moq_mvfst_managed_t *m, moq_mvfst_keepalive_probe *factory_out,
    moq_mvfst_keepalive_probe *worker_out)
{
    struct handoff {
        quic::QuicServer::TransportSettingsOverrideFn override_fn;
        std::unique_ptr<quic::QuicServerTransportFactory> factory;
        void setTransportSettingsOverrideFn(
            quic::QuicServer::TransportSettingsOverrideFn fn) {
            override_fn = std::move(fn);
        }
        void setQuicServerTransportFactory(
            std::unique_ptr<quic::QuicServerTransportFactory> f) {
            factory = std::move(f);
        }
    } server;
    if (!m || !m->thread_exited.load() ||
        m->perspective != MOQ_PERSPECTIVE_SERVER) return false;
    folly::EventBase evb;
    auto cc = std::make_shared<quic::ServerCongestionControllerFactory>();
    configure_managed_server(server, m, cc);
    if (!server.factory || !server.override_fn) return false;
    /* QuicServerTransport construction asks for the local address. Supply
     * only that virtual boundary; never create/bind an OS socket. */
    struct address_socket : quic::FollyAsyncUDPSocketAlias {
        folly::SocketAddress local{"127.0.0.1", 443};
        explicit address_socket(folly::EventBase *base)
            : quic::FollyAsyncUDPSocketAlias(base) {}
        const folly::SocketAddress &address() const override { return local; }
    };
    m->running.store(true);
    auto transport = server.factory->make(&evb,
        std::make_unique<address_socket>(&evb),
        folly::SocketAddress("127.0.0.1", 443), quic::QuicVersion::QUIC_V1,
        std::make_shared<fizz::server::FizzServerContext>());
    m->running.store(false);
    bool ok = bool(transport);
    if (transport) {
        capture_keepalive(*factory_out, transport->getTransportSettings());
        quic::TransportSettings worker_settings;
        server.override_fn(worker_settings);
        transport->setTransportSettings(worker_settings);
        capture_keepalive(*worker_out, transport->getTransportSettings());
    }
    for (auto &conn : m->conns) conn->destroy();
    m->conns.clear();
    m->conn_count.store(0);
    transport.reset();
    evb.loop();
    return ok;
}

extern "C" size_t moq_mvfst_managed_test_client_quic_versions(
    const moq_mvfst_managed_t *m, uint32_t *out, size_t cap)
{
    return m ? m->client_quic_versions(out, cap) : 0;
}

/* The earliest deadline the pump would publish to its one-shot AsyncTimeout —
 * the SAME moq_mvfst_managed::compute_earliest_deadline() the client and server
 * pump paths call. Lets a test drive the session+app fold deterministically,
 * without waiting on wall-clock timer delivery. Intended for an idle facade with
 * no sessions (so the read is safe off the network thread and reflects only the
 * app fold). */
extern "C" uint64_t moq_mvfst_managed_test_earliest_deadline(
    moq_mvfst_managed_t *m)
{
    return m ? m->compute_earliest_deadline() : UINT64_MAX;
}

/* Drive the live/stopping latch the fold guards on, so a test can exercise the
 * terminal path (a stopping pump must not consult the app callback). */
extern "C" void moq_mvfst_managed_test_set_running(
    moq_mvfst_managed_t *m, bool running)
{
    if (m) m->running.store(running, std::memory_order_release);
}
#endif /* MOQ_MVFST_TESTING */
