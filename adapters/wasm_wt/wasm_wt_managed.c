/*
 * moq_wasm_wt_managed: managed WebTransport facade for a browser build.
 * See <moq/wasm_wt_managed.h>. The browser side is wasm_wt_browser.js.
 */
#include <moq/wasm_wt_managed.h>
#include <moq/transport_bridge.h>
#include <moq/transport_binding.h>
#include <moq/rcbuf.h>

#include "../common/moq_adapter_binding.h"
#include "../common/moq_alpn.h"
#include "../common/moq_setup_tokens.h"
#include "wasm_wt_js.h"

#include <emscripten.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

/* WT_ALPN_ERROR: a failed application protocol negotiation
 * (draft-ietf-webtrans-http3-15 sections 3.3 and 9.5). A page can end a
 * session only with WT_CLOSE_SESSION, so the code travels there, as the
 * pico_wt client sends it. */
#define WWM_WT_ALPN_ERROR 0x0817b3ddu
/* Session termination codes: NO_ERROR and INTERNAL_ERROR (draft-16
 * section 3.4, draft-18 section 3.5, draft-22 section 12.2). */
#define WWM_NO_ERROR       0x0u
#define WWM_INTERNAL_ERROR 0x1u

/* Stream creation (see wwm_open): a refused browser call is retried after
 * WWM_CREATE_RETRY_MIN_US, the delay doubling up to WWM_CREATE_RETRY_MAX_US,
 * and a creation not done WWM_CREATE_LIMIT_US after its first call fails the
 * session. */
#define WWM_CREATE_RETRY_MIN_US    25000u
#define WWM_CREATE_RETRY_MAX_US   200000u
#define WWM_CREATE_LIMIT_US     10000000u

enum { WWM_CREATE_IDLE, WWM_CREATE_PENDING, WWM_CREATE_RETRY, WWM_CREATE_READY };

/* One stream creation per direction (index 0 unidirectional, 1 bidirectional). */
typedef struct wwm_create {
    int      state;
    int      id;              /* PENDING: the browser call's; READY: the stream's */
    uint32_t attempts;        /* browser calls made for this creation */
    uint64_t started_us;      /* the first call: the limit runs from here */
    uint64_t retry_at_us;     /* RETRY: when the next call is made */
} wwm_create_t;

/* -- State ------------------------------------------------------------ */

struct moq_wasm_wt_managed {
    moq_alloc_t alloc;

    char *host;
    int   port;
    char *path;
    char *wt_protocols;

    bool     send_request_capacity;
    uint64_t initial_request_capacity;
    uint64_t goaway_timeout_us;

    moq_connection_target_t target;     /* borrows target_bytes */
    uint8_t *target_bytes;
    size_t   target_bytes_len;
    moq_setup_tokens_t setup_tokens;

    int      (*on_pump)(moq_wasm_wt_managed_t *, uint64_t, void *);
    void    *on_pump_ctx;
    uint64_t (*app_deadline_us)(void *);
    void    *app_deadline_ctx;

    moq_session_t          *session;
    moq_transport_bridge_t *bridge;
    moq_transport_endpoint_ops_t ops;
    moq_version_t version;
    size_t  datagram_max;
    wwm_create_t create[2];

    bool ready;
    bool fatal;
    bool closed;
    bool stopped;
    bool pump_ended;
    bool in_service;
    bool again;
    bool released;                      /* JS side told to forget this facade */
    bool close_requested;               /* JS side asked to close the session */
    uint64_t fatal_code;
    uint64_t close_code;
};

static uint64_t wwm_now_us(void) { return (uint64_t)(emscripten_get_now() * 1000.0); }

static char *wwm_strdup(const moq_alloc_t *a, const char *s)
{
    size_t n = strlen(s) + 1;
    char *p = (char *)a->alloc(n, a->ctx);
    if (p) memcpy(p, s, n);
    return p;
}

/* -- Endpoint ops for the transport bridge (all through JavaScript) ---- */

/* Starts one browser call to create a stream in direction `bidi`. */
static void wwm_create_call(moq_wasm_wt_managed_t *m, int bidi)
{
    wwm_create_t *c = &m->create[bidi];
    c->state = WWM_CREATE_PENDING;
    c->attempts++;
    c->id = moq_wasm_wt_js_create_stream(m, bidi);
}

/* The bridge is given a stream id only once the browser has created the
 * stream. Creation is asynchronous, so until it completes open answers
 * WOULD_BLOCK and the bridge asks again from a later service; there is one
 * browser call per direction at a time, made on demand. A browser may refuse
 * a call while the peer's stream credit is spent, where one that implements
 * waitUntilAvailable would wait: such a refusal is retried (see
 * moq_wasm_wt_on_stream_create_failed), and a creation still not done
 * WWM_CREATE_LIMIT_US after its first call fails the session (see
 * wwm_create_tick). */
static moq_transport_result_t wwm_open(moq_wasm_wt_managed_t *m, int bidi, uint64_t *id)
{
    wwm_create_t *c = &m->create[bidi];
    if (c->state == WWM_CREATE_READY) {
        *id = (uint64_t)c->id;
        memset(c, 0, sizeof(*c));
        return MOQ_TRANSPORT_OK;
    }
    if (c->state == WWM_CREATE_IDLE) {
        c->started_us = wwm_now_us();
        wwm_create_call(m, bidi);
    }
    return MOQ_TRANSPORT_WOULD_BLOCK;
}

static moq_transport_result_t op_open_uni(void *c, uint64_t *id)
{
    return wwm_open((moq_wasm_wt_managed_t *)c, 0, id);
}

static moq_transport_result_t op_open_bidi(void *c, uint64_t *id)
{
    return wwm_open((moq_wasm_wt_managed_t *)c, 1, id);
}

/* A write JavaScript takes is copied before it returns, so the bridge may
 * release its bytes (an rcbuf payload included) on OK; nothing outlives the
 * call. A stream holds a bounded queue in the browser: at the bound nothing is
 * taken, the bridge keeps the write (WOULD_BLOCK), and
 * moq_wasm_wt_on_writable runs the service that retries it once the queue
 * drains. A half that has failed takes nothing either: its failure is the
 * peer's STOP_SENDING, reported through moq_wasm_wt_on_stream_stop, after
 * which the bridge writes nothing more to the stream, or the session's end. */
static moq_transport_result_t wwm_write(moq_wasm_wt_managed_t *m, uint64_t id, const uint8_t *d, size_t n,
                                        bool fin)
{
    int r = moq_wasm_wt_js_write(m, (int)id, d, (int)n, fin ? 1 : 0);
    return r == MOQ_WASM_WT_JS_WRITE_OK ? MOQ_TRANSPORT_OK : MOQ_TRANSPORT_WOULD_BLOCK;
}

static moq_transport_result_t op_write(void *c, uint64_t id, const uint8_t *d, size_t n, bool fin)
{
    return wwm_write((moq_wasm_wt_managed_t *)c, id, d, n, fin);
}

static moq_transport_result_t op_write_payload(void *c, uint64_t id, moq_rcbuf_t *b, bool fin)
{
    return wwm_write((moq_wasm_wt_managed_t *)c, id, moq_rcbuf_data(b), moq_rcbuf_len(b), fin);
}

/* WebTransport stream and session error codes are 32-bit; a larger code is
 * clamped as the browser would clamp it (W3C WebTransport, the send stream
 * abort and receive stream cancel steps). It crosses to JavaScript in an int
 * and is read back there as unsigned. */
static int wwm_code32(uint64_t code) { return (int)(uint32_t)(code > UINT32_MAX ? UINT32_MAX : code); }

static moq_transport_result_t op_reset(void *c, uint64_t id, uint64_t code)
{
    moq_wasm_wt_js_reset((moq_wasm_wt_managed_t *)c, (int)id, wwm_code32(code));
    return MOQ_TRANSPORT_OK;
}

static moq_transport_result_t op_stop(void *c, uint64_t id, uint64_t code)
{
    moq_wasm_wt_js_stop((moq_wasm_wt_managed_t *)c, (int)id, wwm_code32(code));
    return MOQ_TRANSPORT_OK;
}

static moq_transport_result_t op_datagram(void *c, const uint8_t *d, size_t n)
{
    moq_wasm_wt_managed_t *m = (moq_wasm_wt_managed_t *)c;
    if (n > m->datagram_max) return MOQ_TRANSPORT_TOO_LARGE;
    moq_wasm_wt_js_datagram(m, d, (int)n);
    return MOQ_TRANSPORT_OK;
}

static size_t op_max_datagram(void *c) { return ((moq_wasm_wt_managed_t *)c)->datagram_max; }

static moq_transport_result_t op_close(void *c, uint64_t code, const uint8_t *r, size_t n)
{
    (void)r; (void)n;
    moq_wasm_wt_js_close((moq_wasm_wt_managed_t *)c, wwm_code32(code));
    return MOQ_TRANSPORT_OK;
}

/* -- Pump cycle ---------------------------------------------------------- */

/* Asks the browser to close the session, once. A session the browser or the
 * peer already ended ignores it. */
static void wwm_close(moq_wasm_wt_managed_t *m, uint32_t code)
{
    if (m->close_requested || m->released) return;
    m->close_requested = true;
    moq_wasm_wt_js_close(m, wwm_code32(code));
}

static void wwm_note_terminal(moq_wasm_wt_managed_t *m)
{
    if (!m->bridge) return;
    if (!m->fatal && moq_transport_bridge_is_fatal(m->bridge)) {
        m->fatal = true;
        m->fatal_code = moq_transport_bridge_fatal_code(m->bridge);
        /* A bridge that failed sends nothing more; the session must not stay
         * open behind it. Its code is a session termination code. */
        wwm_close(m, m->fatal_code <= UINT32_MAX ? (uint32_t)m->fatal_code
                                                 : WWM_INTERNAL_ERROR);
    }
    if (!m->closed && moq_transport_bridge_is_closed(m->bridge)) {
        m->closed = true;
        m->close_code = moq_transport_bridge_close_code(m->bridge);
    }
}

static bool wwm_terminal(const moq_wasm_wt_managed_t *m) { return m->fatal || m->closed || m->pump_ended; }

/* A failure of the browser side found by the facade itself: the session is
 * failed as a transport failure (fatal_code stays 0) and closed with
 * `close_code`. The caller runs the pump. */
static void wwm_mark_failed(moq_wasm_wt_managed_t *m, uint32_t close_code)
{
    if (!m->fatal) {
        m->fatal = true;
        m->fatal_code = 0;
    }
    wwm_close(m, close_code);
}

/* Makes the next browser call of a refused creation once its delay is up,
 * and fails the session when a creation has outlived WWM_CREATE_LIMIT_US. */
static void wwm_create_tick(moq_wasm_wt_managed_t *m, uint64_t now)
{
    if (m->stopped || wwm_terminal(m)) return;
    for (int bidi = 0; bidi < 2; bidi++) {
        wwm_create_t *c = &m->create[bidi];
        if (c->state != WWM_CREATE_PENDING && c->state != WWM_CREATE_RETRY) continue;
        if (now - c->started_us >= WWM_CREATE_LIMIT_US) {
            wwm_mark_failed(m, WWM_INTERNAL_ERROR);
            return;
        }
        if (c->state == WWM_CREATE_RETRY && now >= c->retry_at_us) wwm_create_call(m, bidi);
    }
}

static void wwm_arm_timer(moq_wasm_wt_managed_t *m)
{
    if (m->released || m->stopped || wwm_terminal(m)) return;
    uint64_t d = UINT64_MAX;
    if (m->session) d = moq_session_next_deadline_us(m->session);
    if (m->app_deadline_us) {
        uint64_t a = m->app_deadline_us(m->app_deadline_ctx);
        if (a < d) d = a;
    }
    for (int bidi = 0; bidi < 2; bidi++) {
        const wwm_create_t *c = &m->create[bidi];
        if (c->state != WWM_CREATE_PENDING && c->state != WWM_CREATE_RETRY) continue;
        uint64_t limit = c->started_us + WWM_CREATE_LIMIT_US;
        if (limit < d) d = limit;
        if (c->state == WWM_CREATE_RETRY && c->retry_at_us < d) d = c->retry_at_us;
    }
    if (d == UINT64_MAX) return;       /* nothing time-based pending: events drive the next cycle */
    uint64_t now = wwm_now_us();
    moq_wasm_wt_js_schedule(m, d > now ? (double)(d - now) / 1000.0 : 0.0);
}

void moq_wasm_wt_managed_service(moq_wasm_wt_managed_t *m)
{
    if (!m || m->released) return;
    if (m->in_service) {               /* re-entered from a callback of this very cycle */
        m->again = true;
        return;
    }
    m->in_service = true;
    do {
        m->again = false;
        uint64_t now = wwm_now_us();
        wwm_create_tick(m, now);
        if (m->bridge && !m->fatal && !m->closed) {
            if (moq_transport_bridge_service(m->bridge, now) < 0) wwm_note_terminal(m);
        }
        uint64_t pre_token = m->bridge ? moq_transport_bridge_event_progress_token(m->bridge) : 0;
        if (m->on_pump && !m->pump_ended && m->on_pump(m, now, m->on_pump_ctx) != 0) {
            /* The application ended the pump: close the session, as stop does. */
            m->pump_ended = true;
            wwm_close(m, WWM_NO_ERROR);
            if (!m->fatal) m->closed = true;
        }
        if (m->bridge && !m->fatal && !m->closed) {
            if (moq_transport_bridge_service(m->bridge, now) < 0) wwm_note_terminal(m);
        }
        wwm_note_terminal(m);
        /* Events moved and some remain: the application is owed another pump.
         * The peer may have nothing more to send, and then nothing else would
         * bring one, least of all when the session just ended: its last events
         * are among them. An application that polls nothing moves no events,
         * so this settles. */
        if (m->on_pump && !m->pump_ended && m->bridge &&
            moq_transport_bridge_event_progress_token(m->bridge) != pre_token &&
            moq_transport_bridge_has_events(m->bridge))
            m->again = true;
    } while (m->again);
    m->in_service = false;
    wwm_arm_timer(m);
}

/* -- Browser to libmoq -------------------------------------------------- */

EMSCRIPTEN_KEEPALIVE uint8_t *moq_wasm_wt_alloc(int n) { return (uint8_t *)malloc(n > 0 ? (size_t)n : 1u); }
EMSCRIPTEN_KEEPALIVE void moq_wasm_wt_free(uint8_t *p) { free(p); }

/* The browser's session failed or could not be used: a transport failure,
 * with no MoQ termination code (fatal_code stays 0), closed with
 * `close_code`. */
static void wwm_fail(moq_wasm_wt_managed_t *m, uint32_t close_code)
{
    wwm_mark_failed(m, close_code);
    moq_wasm_wt_managed_service(m);
}

/* True when `protocol` (plen bytes) is one of the tokens in the offer, a
 * comma-separated list whose tokens may be double-quoted and space-padded. */
static bool wwm_offered(const char *offer, const char *protocol, size_t plen)
{
    const char *p = offer;
    while (*p) {
        const char *end = strchr(p, ',');
        if (!end) end = p + strlen(p);
        const char *a = p, *b = end;
        while (a < b && *a == ' ') a++;
        while (b > a && b[-1] == ' ') b--;
        if (b - a >= 2 && *a == '"' && b[-1] == '"') { a++; b--; }
        if ((size_t)(b - a) == plen && memcmp(a, protocol, plen) == 0) return true;
        p = *end ? end + 1 : end;
    }
    return false;
}

/* The connection is up and the relay named the subprotocol ("" = none). */
EMSCRIPTEN_KEEPALIVE void moq_wasm_wt_on_ready(moq_wasm_wt_managed_t *m, const char *protocol, int datagrams)
{
    if (!m || m->released || m->stopped) return;
    moq_version_t v = (moq_version_t)0;
    size_t plen = protocol ? strlen(protocol) : 0;
    /* A relay that names no subprotocol, or one we did not offer, cannot be
     * served: a browser has no in-band version negotiation to fall back on,
     * and a client that requires negotiation closes such a session with
     * WT_ALPN_ERROR (draft-ietf-webtrans-http3-15 section 3.3). */
    if (plen == 0 || !wwm_offered(m->wt_protocols, protocol, plen) ||
        !moq_alpn_to_version(protocol, plen, &v)) {
        wwm_fail(m, WWM_WT_ALPN_ERROR);
        return;
    }

    moq_session_cfg_t scfg;
    moq_session_cfg_init_sized(&scfg, sizeof(scfg), &m->alloc, MOQ_PERSPECTIVE_CLIENT);
    scfg.version = v;
    scfg.send_request_capacity = m->send_request_capacity;
    scfg.initial_request_capacity = m->initial_request_capacity ? m->initial_request_capacity : 64;
    scfg.goaway_timeout_us = m->goaway_timeout_us;
    scfg.setup_auth_tokens = m->setup_tokens.tokens;
    scfg.setup_auth_token_count = m->setup_tokens.count;
    uint64_t now = wwm_now_us();
    if (moq_session_create(&scfg, now, &m->session) != MOQ_OK) { m->session = NULL; wwm_fail(m, WWM_INTERNAL_ERROR); return; }
    m->version = v;

    m->datagram_max = datagrams ? (size_t)moq_wasm_wt_js_datagram_max(m) : 0;
    memset(&m->ops, 0, sizeof(m->ops));
    m->ops.struct_size = sizeof(m->ops);
    m->ops.capabilities = MOQ_TRANSPORT_CAP_WRITE_PAYLOAD | MOQ_TRANSPORT_CAP_HOLD_INPUT |
                          (m->datagram_max ? MOQ_TRANSPORT_CAP_DATAGRAM : 0u);
    m->ops.open_uni = op_open_uni;
    m->ops.open_bidi = op_open_bidi;
    m->ops.write = op_write;
    m->ops.write_payload = op_write_payload;
    m->ops.reset_stream = op_reset;
    m->ops.stop_sending = op_stop;
    m->ops.send_datagram = op_datagram;
    m->ops.max_datagram_size = op_max_datagram;
    m->ops.close_transport = op_close;
    moq_transport_bridge_cfg_t bc;
    moq_transport_bridge_cfg_init(&bc, &m->alloc);
    if (moq_transport_bridge_create(&bc, m->session, &m->ops, m, &m->bridge) != MOQ_OK) {
        m->bridge = NULL;
        wwm_fail(m, WWM_INTERNAL_ERROR);
        return;
    }

    /* A WebTransport session names its target and tells the profile what the
     * connection supports. The browser exposes datagrams through the same
     * object, so local and peer support are one fact here. */
    uint32_t known = MOQ_BINDING_FACTS_ALL;
    uint32_t supported = MOQ_BINDING_HANDSHAKE_COMPLETE;
    if (m->datagram_max)
        supported |= MOQ_BINDING_LOCAL_QUIC_DATAGRAM | MOQ_BINDING_PEER_QUIC_DATAGRAM |
                     MOQ_BINDING_DATAGRAM_SEND | MOQ_BINDING_DATAGRAM_RECEIVE;
    if (moq_adapter_bind_session(m->session, MOQ_BINDING_WEBTRANSPORT_H3, known, supported, &m->target) != MOQ_OK) {
        wwm_fail(m, WWM_INTERNAL_ERROR);
        return;
    }
    if (moq_session_start(m->session, now) != MOQ_OK) { wwm_fail(m, WWM_INTERNAL_ERROR); return; }
    m->ready = true;
    moq_wasm_wt_managed_service(m);
}

/* The connection never came up (CONNECT refused, certificate rejected, ...):
 * `code` says which step failed, for the page's diagnostics only. There is no
 * session to close. */
EMSCRIPTEN_KEEPALIVE void moq_wasm_wt_on_failed(moq_wasm_wt_managed_t *m, int code)
{
    (void)code;
    if (!m || m->released) return;
    m->close_requested = true;
    wwm_fail(m, WWM_NO_ERROR);
}

/* The connection ended: `clean` when the peer closed it with a close code. */
EMSCRIPTEN_KEEPALIVE void moq_wasm_wt_on_closed(moq_wasm_wt_managed_t *m, int code, int clean)
{
    if (!m || m->released) return;
    m->close_requested = true;          /* the session is already over */
    uint64_t code64 = (uint32_t)code;   /* a 32-bit application error code */
    if (m->bridge) {
        if (clean) (void)moq_transport_bridge_on_transport_close(m->bridge, code64, wwm_now_us());
        else       (void)moq_transport_bridge_on_transport_error(m->bridge, code64, wwm_now_us());
    } else {
        if (clean) { m->closed = true; m->close_code = code64; }
        else       { m->fatal = true; m->fatal_code = code64; }
    }
    moq_wasm_wt_managed_service(m);
}

/* Bytes of a peer stream. kind: 0 unidirectional, 1 bidirectional. Returns the
 * bridge's result; MOQ_ERR_WOULD_BLOCK and MOQ_ERR_INPUT_NOT_CONSUMED mean the
 * chunk was not taken and JavaScript redelivers it after the next pump cycle. */
EMSCRIPTEN_KEEPALIVE int moq_wasm_wt_on_stream_bytes(moq_wasm_wt_managed_t *m, int id, int kind,
                                                      const uint8_t *d, int n, int fin)
{
    if (!m || m->released || !m->bridge) return MOQ_ERR_CLOSED;
    uint64_t now = wwm_now_us();
    moq_result_t rc = kind ? moq_transport_bridge_on_peer_bidi_bytes(m->bridge, (uint64_t)id, d, (size_t)n, fin != 0, now)
                           : moq_transport_bridge_on_peer_uni_bytes(m->bridge, (uint64_t)id, d, (size_t)n, fin != 0, now);
    moq_wasm_wt_managed_service(m);
    return rc;
}

EMSCRIPTEN_KEEPALIVE void moq_wasm_wt_on_stream_reset(moq_wasm_wt_managed_t *m, int id, int code)
{
    if (!m || m->released || !m->bridge) return;
    (void)moq_transport_bridge_on_peer_stream_reset(m->bridge, (uint64_t)id, (uint64_t)(unsigned)code, wwm_now_us());
    moq_wasm_wt_managed_service(m);
}

/* The peer stopped reading stream `id`: the browser failed our half's writer
 * with the peer's STOP_SENDING code. The bridge answers it: on a request
 * stream the peer opened it is the peer cancelling its request (a
 * subscription's publisher then resets the subscription's streams), on a
 * data stream the subscriber's stop of it, on a control stream the end of the
 * session. */
EMSCRIPTEN_KEEPALIVE void moq_wasm_wt_on_stream_stop(moq_wasm_wt_managed_t *m, int id, int code)
{
    if (!m || m->released || !m->bridge) return;
    (void)moq_transport_bridge_on_peer_stop_sending(m->bridge, (uint64_t)id, (uint64_t)(unsigned)code,
                                                    wwm_now_us());
    moq_wasm_wt_managed_service(m);
}

/* The browser reports nothing more on stream `id`: the page stopped reading
 * it (op_stop), after which the browser shows neither the peer's FIN nor its
 * reset, and both of its halves have ended. Not a FIN: the bridge releases a
 * stream whose stop it issued on this report. */
EMSCRIPTEN_KEEPALIVE void moq_wasm_wt_on_stream_terminal(moq_wasm_wt_managed_t *m, int id)
{
    if (!m || m->released || !m->bridge) return;
    (void)moq_transport_bridge_on_peer_stream_terminal(m->bridge, (uint64_t)id, wwm_now_us());
    moq_wasm_wt_managed_service(m);
}

/* A stream that refused a write (MOQ_WASM_WT_JS_WRITE_FULL) has drained below
 * its bound: the service retries the writes the bridge kept. */
EMSCRIPTEN_KEEPALIVE void moq_wasm_wt_on_writable(moq_wasm_wt_managed_t *m)
{
    if (m) moq_wasm_wt_managed_service(m);
}

EMSCRIPTEN_KEEPALIVE void moq_wasm_wt_on_datagram(moq_wasm_wt_managed_t *m, const uint8_t *d, int n)
{
    if (!m || m->released || !m->bridge) return;
    (void)moq_transport_bridge_on_peer_datagram(m->bridge, d, (size_t)n, wwm_now_us());
    moq_wasm_wt_managed_service(m);
}

/* The browser created the stream for creation call `id`. Returns 1 when the
 * facade takes it, to hand to the bridge; 0 when it no longer wants it (the
 * creation was given up, or the session ended or was stopped), and the
 * browser side then disposes of the stream. */
EMSCRIPTEN_KEEPALIVE int moq_wasm_wt_on_stream_created(moq_wasm_wt_managed_t *m, int id, int bidi)
{
    if (!m || m->released) return 0;
    wwm_create_t *c = &m->create[bidi ? 1 : 0];
    if (m->stopped || wwm_terminal(m) || c->state != WWM_CREATE_PENDING || c->id != id) return 0;
    c->state = WWM_CREATE_READY;
    moq_wasm_wt_managed_service(m);
    return 1;
}

/* The browser refused creation call `id`. `retryable`: the refusal can be a
 * spent stream credit (a NetworkError or a QuotaExceededError); the next call
 * is made after the retry delay. Any other refusal fails the session. A
 * refusal because the session is gone is not reported: the session's own end
 * is. */
EMSCRIPTEN_KEEPALIVE void moq_wasm_wt_on_stream_create_failed(moq_wasm_wt_managed_t *m, int id, int bidi,
                                                              int retryable)
{
    if (!m || m->released) return;
    wwm_create_t *c = &m->create[bidi ? 1 : 0];
    if (m->stopped || wwm_terminal(m) || c->state != WWM_CREATE_PENDING || c->id != id) return;
    if (!retryable) {
        wwm_fail(m, WWM_INTERNAL_ERROR);
        return;
    }
    uint32_t doublings = c->attempts > 4 ? 3 : c->attempts - 1;
    uint64_t delay = (uint64_t)WWM_CREATE_RETRY_MIN_US << doublings;
    if (delay > WWM_CREATE_RETRY_MAX_US) delay = WWM_CREATE_RETRY_MAX_US;
    c->state = WWM_CREATE_RETRY;
    c->id = 0;
    c->retry_at_us = wwm_now_us() + delay;
    moq_wasm_wt_managed_service(m);
}

/* True while the bridge holds retry state for the stream: JavaScript does not
 * deliver more bytes for it until this clears. */
EMSCRIPTEN_KEEPALIVE int moq_wasm_wt_stream_pending(moq_wasm_wt_managed_t *m, int id)
{
    if (!m || m->released || !m->bridge) return 0;
    return moq_transport_bridge_stream_has_pending(m->bridge, (uint64_t)id) ? 1 : 0;
}

EMSCRIPTEN_KEEPALIVE void moq_wasm_wt_on_timer(moq_wasm_wt_managed_t *m)
{
    if (m) moq_wasm_wt_managed_service(m);
}

/* -- Public API ---------------------------------------------------------- */

void moq_wasm_wt_managed_cfg_init_sized(moq_wasm_wt_managed_cfg_t *cfg, size_t cfg_size)
{
    if (!cfg || cfg_size < sizeof(uint32_t)) return;
    size_t n = cfg_size < sizeof(*cfg) ? cfg_size : sizeof(*cfg);
    memset(cfg, 0, n);
    uint32_t stamp = (uint32_t)n;
    memcpy(&cfg->struct_size, &stamp, sizeof(stamp));
}

static void wwm_free_all(moq_wasm_wt_managed_t *m)
{
    const moq_alloc_t *a = &m->alloc;
    if (m->host) a->free(m->host, strlen(m->host) + 1, a->ctx);
    if (m->path) a->free(m->path, strlen(m->path) + 1, a->ctx);
    if (m->wt_protocols) a->free(m->wt_protocols, strlen(m->wt_protocols) + 1, a->ctx);
    if (m->target_bytes) a->free(m->target_bytes, m->target_bytes_len, a->ctx);
    moq_setup_tokens_free(a, &m->setup_tokens);
    a->free(m, sizeof(*m), a->ctx);
}

moq_result_t moq_wasm_wt_managed_create(const moq_wasm_wt_managed_cfg_t *cfg, moq_wasm_wt_managed_t **out)
{
    if (!out) return MOQ_ERR_INVAL;
    *out = NULL;
    if (!cfg) return MOQ_ERR_INVAL;
    /* Every field read below is in the first release's layout; a caller's
     * object that does not reach its end is refused before any of them is
     * read. */
    uint32_t size;
    memcpy(&size, cfg, sizeof(size));
    if (size < MOQ_WASM_WT_MANAGED_CFG_V0_SIZE) return MOQ_ERR_INVAL;
    if (!cfg->alloc || !cfg->alloc->alloc ||
        !cfg->alloc->realloc || !cfg->alloc->free || !cfg->host || !cfg->host[0] ||
        cfg->port < 1 || cfg->port > 65535 || !cfg->wt_protocols || !cfg->wt_protocols[0] || !cfg->on_pump)
        return MOQ_ERR_INVAL;
    if (!moq_wasm_wt_js_supported()) return MOQ_ERR_UNSUPPORTED;

    const moq_alloc_t *a = cfg->alloc;
    moq_wasm_wt_managed_t *m = (moq_wasm_wt_managed_t *)a->alloc(sizeof(*m), a->ctx);
    if (!m) return MOQ_ERR_NOMEM;
    memset(m, 0, sizeof(*m));
    m->alloc = *a;
    m->host = wwm_strdup(a, cfg->host);
    m->path = wwm_strdup(a, cfg->path && cfg->path[0] ? cfg->path : "/moq");
    m->wt_protocols = wwm_strdup(a, cfg->wt_protocols);
    if (!m->host || !m->path || !m->wt_protocols) { wwm_free_all(m); return MOQ_ERR_NOMEM; }
    m->port = cfg->port;
    m->send_request_capacity = cfg->send_request_capacity;
    m->initial_request_capacity = cfg->initial_request_capacity;
    m->goaway_timeout_us = cfg->goaway_timeout_us;
    m->on_pump = cfg->on_pump;
    m->on_pump_ctx = cfg->on_pump_ctx;
    m->app_deadline_us = cfg->app_deadline_us;
    m->app_deadline_ctx = cfg->app_deadline_ctx;

    moq_result_t rc = moq_setup_tokens_copy(a, cfg->setup_auth_tokens, cfg->setup_auth_token_count, &m->setup_tokens);
    if (rc != MOQ_OK) { wwm_free_all(m); return rc; }

    if (cfg->target) {
        rc = moq_adapter_target_copy(a, cfg->target, &m->target, &m->target_bytes, &m->target_bytes_len);
        if (rc != MOQ_OK) { wwm_free_all(m); return rc; }
    } else {
        char buf[512];
        moq_connection_target_t t;
        if (!moq_adapter_target_from_dial(buf, sizeof(buf), cfg->host, cfg->port, m->path, &t)) {
            wwm_free_all(m);
            return MOQ_ERR_INVAL;
        }
        rc = moq_adapter_target_copy(a, &t, &m->target, &m->target_bytes, &m->target_bytes_len);
        if (rc != MOQ_OK) { wwm_free_all(m); return rc; }
    }

    char url[640];
    char auth[512];
    if (!moq_adapter_connect_authority(auth, sizeof(auth), &m->target, m->host, m->port) ||
        snprintf(url, sizeof(url), "https://%s%s", auth, m->path) >= (int)sizeof(url)) {
        wwm_free_all(m);
        return MOQ_ERR_INVAL;
    }
    *out = m;
    moq_wasm_wt_js_connect(m, url, m->wt_protocols);   /* asynchronous; callbacks follow */
    return MOQ_OK;
}

moq_result_t moq_wasm_wt_managed_stop(moq_wasm_wt_managed_t *m)
{
    if (!m) return MOQ_ERR_INVAL;
    if (m->stopped) return MOQ_OK;
    m->stopped = true;
    wwm_close(m, WWM_NO_ERROR);
    m->closed = true;
    return MOQ_OK;
}

void moq_wasm_wt_managed_destroy(moq_wasm_wt_managed_t *m)
{
    if (!m) return;
    m->released = true;
    moq_wasm_wt_js_release(m);          /* closes the connection, clears its timer, forgets the facade */
    if (m->bridge) moq_transport_bridge_destroy(m->bridge);   /* before its session */
    if (m->session) moq_session_destroy(m->session);
    wwm_free_all(m);
}

moq_session_t *moq_wasm_wt_managed_session(moq_wasm_wt_managed_t *m) { return m ? m->session : NULL; }
moq_version_t moq_wasm_wt_managed_negotiated_version(const moq_wasm_wt_managed_t *m) { return m ? m->version : (moq_version_t)0; }
bool moq_wasm_wt_managed_is_fatal(const moq_wasm_wt_managed_t *m) { return m && m->fatal; }
uint64_t moq_wasm_wt_managed_fatal_code(const moq_wasm_wt_managed_t *m) { return m ? m->fatal_code : 0; }
bool moq_wasm_wt_managed_is_closed(const moq_wasm_wt_managed_t *m) { return m && m->closed; }
uint64_t moq_wasm_wt_managed_close_code(const moq_wasm_wt_managed_t *m) { return m ? m->close_code : 0; }

#ifdef MOQ_WASM_WT_TESTING
/* The facade's bridge, for its host test only (never built into the library). */
moq_transport_bridge_t *moq_wasm_wt_test_bridge(moq_wasm_wt_managed_t *m);
moq_transport_bridge_t *moq_wasm_wt_test_bridge(moq_wasm_wt_managed_t *m) { return m->bridge; }
#endif

moq_result_t moq_wasm_wt_managed_wake(moq_wasm_wt_managed_t *m)
{
    if (!m) return MOQ_ERR_INVAL;
    if (m->released || wwm_terminal(m)) return MOQ_ERR_CLOSED;
    moq_wasm_wt_js_schedule(m, 0.0);
    return MOQ_OK;
}

moq_result_t moq_wasm_wt_managed_wait(moq_wasm_wt_managed_t *m, uint64_t timeout_us)
{
    (void)m; (void)timeout_us;
    return MOQ_ERR_UNSUPPORTED;
}
