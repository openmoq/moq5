/*
 * The browser facade's C side (wasm_wt_managed.c), run natively. The browser
 * side, wasm_wt_browser.js, is replaced by a fake that records every call the
 * facade makes into it and drives the facade's entry points the way the
 * browser's events would, on a clock the test sets. A real session and
 * transport bridge sit behind the facade. For the stream rows a peer joins
 * it: a server session behind its own bridge over a fake endpoint, the two
 * linked through the fake browser side.
 */
#include <moq/wasm_wt_managed.h>
#include <moq/session.h>
#include <moq/transport_bridge.h>
#include <moq/rcbuf.h>
#include <moq/transport_binding.h>

#include "wasm_wt_js.h"
#include "test_support.h"
#include "fake_endpoint.h"

#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

static int failures;

#define WT_ALPN_ERROR 0x0817b3ddu

/* -- Clock ------------------------------------------------------------ */

static double g_now_ms = 1000.0;
double emscripten_get_now(void) { return g_now_ms; }

/* -- The fake browser side ---------------------------------------------- */

enum {
    EV_CONNECT = 1, EV_CREATE, EV_WRITE, EV_RESET, EV_STOP, EV_DATAGRAM,
    EV_CLOSE, EV_SCHEDULE, EV_RELEASE
};

typedef struct {
    int      kind;
    int      id;
    int      bidi;
    uint32_t code;
    int      len;
    int      fin;
    int      rc;        /* EV_WRITE: the fake's answer */
    uint32_t sum;       /* EV_WRITE: a checksum of the bytes offered */
    double   delay_ms;
} ev_t;

#define MAX_EV 512
static ev_t g_ev[MAX_EV];
static int  g_nev;
static int  g_next_id;
static char g_url[700];
static char g_protocols[256];

/* What the fake's write answers: MOQ_WASM_WT_JS_WRITE_OK, or FULL or GONE
 * for every page-opened unidirectional stream but the first, which on drafts
 * 18 and 22 is the control stream. */
static int g_data_write_rc;
static int g_first_uni;

static void peer_reset(void);

static void fake_browser_reset(void)
{
    g_nev = 0;
    g_next_id = 1;
    g_url[0] = g_protocols[0] = '\0';
    g_data_write_rc = MOQ_WASM_WT_JS_WRITE_OK;
    g_first_uni = 0;
    peer_reset();
}

static void rec(ev_t e)
{
    if (g_nev < MAX_EV) g_ev[g_nev++] = e;
    else failures++;                     /* a lost record would hide a call */
}

static int count(int kind)
{
    int n = 0;
    for (int i = 0; i < g_nev; i++) n += g_ev[i].kind == kind;
    return n;
}

static int count_for(int kind, int id)
{
    int n = 0;
    for (int i = 0; i < g_nev; i++) n += g_ev[i].kind == kind && g_ev[i].id == id;
    return n;
}

/* The latest record of `kind`, or an all-zero record when there is none (so a
 * missing call fails the checks on its fields instead of the test). */
static const ev_t *last(int kind)
{
    static const ev_t none;
    for (int i = g_nev - 1; i >= 0; i--)
        if (g_ev[i].kind == kind) return &g_ev[i];
    return &none;
}

/* -- The peer ----------------------------------------------------------- */

/* The fake browser side carries what the page writes, resets and stops to the
 * peer (`up`), and the peer's endpoint operations back to the facade, as the
 * browser would deliver them. Page-opened streams keep the fake's ids (1, 2,
 * ...); the peer's endpoint numbers its own from 1000 (unidirectional) and
 * 2000 (bidirectional), so one id names a stream on both sides. */
#define PEER_UP_MAX 256
#define MAX_IDS     128      /* page-opened ids */
#define ID_SPACE    4096     /* every id, the peer's included */

typedef struct peer {
    bool                    on;
    moq_session_t          *s;
    fake_endpoint_t         ep;
    moq_transport_bridge_t *b;
    fake_op_t               up[PEER_UP_MAX];
    size_t                  nup;
    bool                    lost;            /* an operation or byte not carried */
    int                     unexpected_rc;   /* a delivery that failed */
    int                     page_bidi[MAX_IDS];  /* page-opened ids: 1 bidi */
    bool                    page_stopped[ID_SPACE];  /* the page stopped reading */
    bool                    page_ended[ID_SPACE];    /* the page reset or FIN'd its half */
    int                     answered;        /* EV_CREATE records answered */
    int                     last_open_uni;   /* the peer's latest streams */
    int                     last_open_bidi;
} peer_t;

static peer_t g_peer;

static void peer_reset(void)
{
    g_peer.on = false;
    g_peer.nup = 0;
    g_peer.lost = false;
    g_peer.unexpected_rc = 0;
    g_peer.answered = 0;
    memset(g_peer.page_bidi, 0, sizeof(g_peer.page_bidi));
    memset(g_peer.page_stopped, 0, sizeof(g_peer.page_stopped));
    memset(g_peer.page_ended, 0, sizeof(g_peer.page_ended));
    g_peer.last_open_uni = g_peer.last_open_bidi = 0;
}

static void peer_push(fake_op_kind_t kind, int id, const uint8_t *p, int len, int fin, uint32_t code)
{
    if (!g_peer.on) return;
    if (g_peer.nup >= PEER_UP_MAX || len < 0 || (size_t)len > sizeof(g_peer.up[0].data)) {
        g_peer.lost = true;
        return;
    }
    fake_op_t *o = &g_peer.up[g_peer.nup++];
    memset(o, 0, sizeof(*o));
    o->kind = kind;
    o->stream_id = (uint64_t)id;
    if (len > 0) memcpy(o->data, p, (size_t)len);
    o->data_len = (size_t)len;
    o->fin = fin != 0;
    o->error_code = code;
}

static bool page_stopped(int id) { return id >= 0 && id < ID_SPACE && g_peer.page_stopped[id]; }
static bool page_ended(int id) { return id >= 0 && id < ID_SPACE && g_peer.page_ended[id]; }
static void page_end(int id) { if (g_peer.on && id >= 0 && id < ID_SPACE) g_peer.page_ended[id] = true; }

static uint32_t checksum(const uint8_t *p, int len)
{
    uint32_t h = 2166136261u;
    for (int i = 0; i < len; i++) h = (h ^ p[i]) * 16777619u;
    return h;
}

int moq_wasm_wt_js_supported(void) { return 1; }

void moq_wasm_wt_js_connect(moq_wasm_wt_managed_t *m, const char *url, const char *protocols)
{
    (void)m;
    snprintf(g_url, sizeof(g_url), "%s", url);
    snprintf(g_protocols, sizeof(g_protocols), "%s", protocols);
    rec((ev_t){ .kind = EV_CONNECT });
}

int moq_wasm_wt_js_create_stream(moq_wasm_wt_managed_t *m, int bidi)
{
    (void)m;
    int id = g_next_id++;
    if (id < MAX_IDS) g_peer.page_bidi[id] = bidi;
    if (!bidi && !g_first_uni) g_first_uni = id;
    rec((ev_t){ .kind = EV_CREATE, .id = id, .bidi = bidi });
    return id;
}

int moq_wasm_wt_js_write(moq_wasm_wt_managed_t *m, int id, const uint8_t *p, int len, int fin)
{
    (void)m;
    bool data = id < MAX_IDS && !g_peer.page_bidi[id] && id != g_first_uni;
    int rc = data ? g_data_write_rc : MOQ_WASM_WT_JS_WRITE_OK;
    rec((ev_t){ .kind = EV_WRITE, .id = id, .len = len, .fin = fin, .rc = rc, .sum = checksum(p, len) });
    if (rc == MOQ_WASM_WT_JS_WRITE_OK) {
        peer_push(FAKE_OP_WRITE, id, p, len, fin, 0);
        if (fin) page_end(id);
    }
    return rc;
}

void moq_wasm_wt_js_reset(moq_wasm_wt_managed_t *m, int id, int code)
{
    (void)m;
    rec((ev_t){ .kind = EV_RESET, .id = id, .code = (uint32_t)code });
    peer_push(FAKE_OP_RESET, id, NULL, 0, 0, (uint32_t)code);
    page_end(id);
}

/* The page stops reading: a browser then shows nothing more of the peer's
 * half, neither bytes nor its FIN or reset. */
void moq_wasm_wt_js_stop(moq_wasm_wt_managed_t *m, int id, int code)
{
    (void)m;
    rec((ev_t){ .kind = EV_STOP, .id = id, .code = (uint32_t)code });
    if (id >= 0 && id < ID_SPACE) g_peer.page_stopped[id] = true;
    peer_push(FAKE_OP_STOP, id, NULL, 0, 0, (uint32_t)code);
}

void moq_wasm_wt_js_datagram(moq_wasm_wt_managed_t *m, const uint8_t *p, int len)
{
    (void)m; (void)p;
    rec((ev_t){ .kind = EV_DATAGRAM, .len = len });
}

int moq_wasm_wt_js_datagram_max(moq_wasm_wt_managed_t *m) { (void)m; return 1200; }

void moq_wasm_wt_js_close(moq_wasm_wt_managed_t *m, int code)
{
    (void)m;
    rec((ev_t){ .kind = EV_CLOSE, .code = (uint32_t)code });
}

void moq_wasm_wt_js_schedule(moq_wasm_wt_managed_t *m, double delay_ms)
{
    (void)m;
    rec((ev_t){ .kind = EV_SCHEDULE, .delay_ms = delay_ms });
}

void moq_wasm_wt_js_release(moq_wasm_wt_managed_t *m)
{
    (void)m;
    rec((ev_t){ .kind = EV_RELEASE });
}

/* -- Allocator that can refuse --------------------------------------- */

static long g_allocs_left = -1;          /* -1: never refuse */

static void *t_alloc(size_t n, void *ctx)
{
    (void)ctx;
    if (g_allocs_left == 0) return NULL;
    if (g_allocs_left > 0) g_allocs_left--;
    return malloc(n ? n : 1);
}

static void *t_realloc(void *p, size_t old_size, size_t n, void *ctx)
{
    (void)old_size; (void)ctx;
    if (g_allocs_left == 0) return NULL;
    if (g_allocs_left > 0) g_allocs_left--;
    return realloc(p, n ? n : 1);
}

static void t_free(void *p, size_t n, void *ctx) { (void)n; (void)ctx; free(p); }

static const moq_alloc_t k_alloc = { NULL, t_alloc, t_realloc, t_free };

/* -- Facade under test ------------------------------------------------ */

static int g_pump_rc;
static int g_pumps;

static void app_pump(moq_session_t *s, uint64_t now_us);
static bool g_app_on;

static int on_pump(moq_wasm_wt_managed_t *m, uint64_t now_us, void *ctx)
{
    (void)ctx;
    if (++g_pumps > 100000) {
        fprintf(stderr, "FAIL: the pump does not settle\n");
        exit(1);
    }
    if (g_app_on && moq_wasm_wt_managed_session(m)) app_pump(moq_wasm_wt_managed_session(m), now_us);
    return g_pump_rc;
}

static moq_wasm_wt_managed_t *make_cfg(const char *offer, bool request_capacity)
{
    fake_browser_reset();
    g_pump_rc = 0;
    g_pumps = 0;
    g_allocs_left = -1;
    g_app_on = false;
    moq_wasm_wt_managed_cfg_t cfg;
    moq_wasm_wt_managed_cfg_init(&cfg);
    cfg.alloc = &k_alloc;
    cfg.host = "relay.test";
    cfg.port = 4433;
    cfg.wt_protocols = offer;
    cfg.on_pump = on_pump;
    cfg.send_request_capacity = request_capacity;
    moq_wasm_wt_managed_t *m = NULL;
    MOQ_TEST_CHECK_EQ_INT(moq_wasm_wt_managed_create(&cfg, &m), MOQ_OK);
    MOQ_TEST_CHECK(m != NULL);
    MOQ_TEST_CHECK_EQ_INT(count(EV_CONNECT), 1);
    return m;
}

static moq_wasm_wt_managed_t *make(const char *offer) { return make_cfg(offer, false); }

/* -- Negotiation -------------------------------------------------------- */

/* A relay that names no protocol, one that was not offered, or an offered
 * token this build cannot serve: the session is closed with WT_ALPN_ERROR,
 * and the facade fails as a transport failure (no MoQ code), without a
 * session or a stream. */
static void test_negotiation_refused(void)
{
    static const struct { const char *offer; const char *answer; } rows[] = {
        { "\"moqt-22\", \"moqt-18\"", "" },
        { "\"moqt-22\", \"moqt-18\"", "moqt-16" },
        { "moqt-18,moqt-99", "moqt-99" },
        { "\"moqt-18\"", "\"moqt-18\"" },
    };
    for (size_t i = 0; i < sizeof(rows) / sizeof(rows[0]); i++) {
        int f0 = failures;
        moq_wasm_wt_managed_t *m = make(rows[i].offer);
        moq_wasm_wt_on_ready(m, rows[i].answer, 0);
        MOQ_TEST_CHECK_EQ_INT(count(EV_CLOSE), 1);
        MOQ_TEST_CHECK_EQ_HEX(last(EV_CLOSE)->code, WT_ALPN_ERROR);
        MOQ_TEST_CHECK(moq_wasm_wt_managed_is_fatal(m));
        MOQ_TEST_CHECK_EQ_U64(moq_wasm_wt_managed_fatal_code(m), 0);
        MOQ_TEST_CHECK(moq_wasm_wt_managed_session(m) == NULL);
        MOQ_TEST_CHECK_EQ_INT(count(EV_CREATE), 0);
        /* stop after the failure closes nothing more */
        MOQ_TEST_CHECK_EQ_INT(moq_wasm_wt_managed_stop(m), MOQ_OK);
        MOQ_TEST_CHECK_EQ_INT(count(EV_CLOSE), 1);
        moq_wasm_wt_managed_destroy(m);
        MOQ_TEST_CHECK_EQ_INT(count(EV_RELEASE), 1);
        if (failures != f0) fprintf(stderr, "  (negotiation row %zu)\n", i);
    }
}

/* An offered token, quoted and space-padded in the offer, selects its draft;
 * the session starts and asks for its control stream. */
static void test_negotiation_selects_offered(void)
{
    moq_wasm_wt_managed_t *m = make("\"moqt-22\", \"moqt-18\"");
    MOQ_TEST_CHECK(strcmp(g_url, "https://relay.test:4433/moq") == 0);
    moq_wasm_wt_on_ready(m, "moqt-18", 0);
    MOQ_TEST_CHECK(!moq_wasm_wt_managed_is_fatal(m));
    MOQ_TEST_CHECK(moq_wasm_wt_managed_session(m) != NULL);
    MOQ_TEST_CHECK_EQ_INT((int)moq_wasm_wt_managed_negotiated_version(m), (int)MOQ_VERSION_DRAFT_18);
    MOQ_TEST_CHECK_EQ_INT(count(EV_CLOSE), 0);
    MOQ_TEST_CHECK_EQ_INT(count(EV_CREATE), 1);
    MOQ_TEST_CHECK(g_pumps > 0);
    moq_wasm_wt_managed_destroy(m);
}

/* -- Local failures and teardown ------------------------------------------ */

/* A session that cannot be set up after the relay answered: the browser
 * session is closed with INTERNAL_ERROR and the failure is a transport one. */
static void test_setup_failure_closes(void)
{
    moq_wasm_wt_managed_t *m = make("moqt-18");
    g_allocs_left = 0;
    moq_wasm_wt_on_ready(m, "moqt-18", 0);
    g_allocs_left = -1;
    MOQ_TEST_CHECK(moq_wasm_wt_managed_is_fatal(m));
    MOQ_TEST_CHECK_EQ_U64(moq_wasm_wt_managed_fatal_code(m), 0);
    MOQ_TEST_CHECK_EQ_INT(count(EV_CLOSE), 1);
    MOQ_TEST_CHECK_EQ_HEX(last(EV_CLOSE)->code, 0x1);
    moq_wasm_wt_managed_destroy(m);
}

/* A connection that never came up is a transport failure, whatever step of
 * the browser's connect failed, and leaves nothing to close. */
static void test_connect_failure(void)
{
    moq_wasm_wt_managed_t *m = make("moqt-18");
    moq_wasm_wt_on_failed(m, 2);
    moq_wasm_wt_on_closed(m, 0, 0);
    MOQ_TEST_CHECK(moq_wasm_wt_managed_is_fatal(m));
    MOQ_TEST_CHECK_EQ_U64(moq_wasm_wt_managed_fatal_code(m), 0);
    MOQ_TEST_CHECK_EQ_INT(moq_wasm_wt_managed_stop(m), MOQ_OK);
    MOQ_TEST_CHECK_EQ_INT(count(EV_CLOSE), 0);
    MOQ_TEST_CHECK_EQ_INT(moq_wasm_wt_managed_wake(m), MOQ_ERR_CLOSED);
    moq_wasm_wt_managed_destroy(m);
}

/* An application pump that returns nonzero ends the facade: it reports
 * closed and closes the browser session, once. */
static void test_pump_exit_closes(void)
{
    moq_wasm_wt_managed_t *m = make("moqt-18");
    g_pump_rc = 1;
    moq_wasm_wt_on_ready(m, "moqt-18", 0);
    MOQ_TEST_CHECK(moq_wasm_wt_managed_is_closed(m));
    MOQ_TEST_CHECK(!moq_wasm_wt_managed_is_fatal(m));
    MOQ_TEST_CHECK_EQ_INT(count(EV_CLOSE), 1);
    MOQ_TEST_CHECK_EQ_HEX(last(EV_CLOSE)->code, 0x0);
    int pumps = g_pumps;
    moq_wasm_wt_managed_service(m);
    MOQ_TEST_CHECK_EQ_INT(g_pumps, pumps);
    MOQ_TEST_CHECK_EQ_INT(moq_wasm_wt_managed_stop(m), MOQ_OK);
    MOQ_TEST_CHECK_EQ_INT(count(EV_CLOSE), 1);
    moq_wasm_wt_managed_destroy(m);
}

/* stop closes a live session once; a session the peer already closed is not
 * closed again. */
static void test_stop_closes_once(void)
{
    moq_wasm_wt_managed_t *m = make("moqt-18");
    moq_wasm_wt_on_ready(m, "moqt-18", 0);
    MOQ_TEST_CHECK_EQ_INT(moq_wasm_wt_managed_stop(m), MOQ_OK);
    MOQ_TEST_CHECK_EQ_INT(moq_wasm_wt_managed_stop(m), MOQ_OK);
    MOQ_TEST_CHECK_EQ_INT(count(EV_CLOSE), 1);
    MOQ_TEST_CHECK_EQ_HEX(last(EV_CLOSE)->code, 0x0);
    MOQ_TEST_CHECK(moq_wasm_wt_managed_is_closed(m));
    moq_wasm_wt_managed_destroy(m);

    m = make("moqt-18");
    moq_wasm_wt_on_ready(m, "moqt-18", 0);
    moq_wasm_wt_on_closed(m, 0, 1);
    MOQ_TEST_CHECK(moq_wasm_wt_managed_is_closed(m));
    MOQ_TEST_CHECK_EQ_INT(moq_wasm_wt_managed_stop(m), MOQ_OK);
    MOQ_TEST_CHECK_EQ_INT(count(EV_CLOSE), 0);
    moq_wasm_wt_managed_destroy(m);
}

/* -- Stream creation ------------------------------------------------------ */

static void advance_ms(double ms)
{
    g_now_ms += ms;
}

/* A session started on `answer`, whose control stream creation (the first
 * stream it asks for: unidirectional on drafts 18 and 22, bidirectional on
 * draft 16) is the one browser call in flight. Returns that call's id. */
static int start(moq_wasm_wt_managed_t **out, const char *answer, int bidi)
{
    *out = make(answer);
    moq_wasm_wt_on_ready(*out, answer, 1);
    MOQ_TEST_CHECK(!moq_wasm_wt_managed_is_fatal(*out));
    MOQ_TEST_CHECK_EQ_INT(count(EV_CREATE), 1);
    MOQ_TEST_CHECK_EQ_INT(last(EV_CREATE)->bidi, bidi);
    MOQ_TEST_CHECK_EQ_INT(count(EV_WRITE), 0);
    return last(EV_CREATE)->id;
}

/* Nothing is written to a stream before the browser has created it; once it
 * has, the stream the browser made carries the session's first bytes. */
static void test_create_then_write(void)
{
    static const struct { const char *answer; int bidi; } rows[] = {
        { "moqt-18", 0 }, { "moqt-22", 0 }, { "moqt-16", 1 },
    };
    for (size_t i = 0; i < sizeof(rows) / sizeof(rows[0]); i++) {
        int f0 = failures;
        moq_wasm_wt_managed_t *m;
        int id = start(&m, rows[i].answer, rows[i].bidi);
        moq_wasm_wt_managed_service(m);
        MOQ_TEST_CHECK_EQ_INT(count(EV_CREATE), 1);      /* one call in flight */
        MOQ_TEST_CHECK_EQ_INT(moq_wasm_wt_on_stream_created(m, id, rows[i].bidi), 1);
        MOQ_TEST_CHECK_EQ_INT(count_for(EV_WRITE, id), 1);
        MOQ_TEST_CHECK(last(EV_WRITE)->len > 0);
        MOQ_TEST_CHECK_EQ_INT(count(EV_RESET) + count(EV_CLOSE), 0);
        MOQ_TEST_CHECK(!moq_wasm_wt_managed_is_fatal(m));
        moq_wasm_wt_managed_destroy(m);
        if (failures != f0) fprintf(stderr, "  (create row %zu)\n", i);
    }
}

/* A retryable refusal (a browser that refuses while stream credit is spent)
 * does not end anything: the facade calls again after 25, 50, 100, 200, 200
 * ms, never two calls at once, and the stream from the call that succeeds
 * carries the bytes. A refused call's id is never written. */
static void test_refusal_retried(void)
{
    for (int bidi = 0; bidi < 2; bidi++) {
        int f0 = failures;
        moq_wasm_wt_managed_t *m;
        int id = start(&m, bidi ? "moqt-16" : "moqt-18", bidi);
        static const double delays[] = { 25, 50, 100, 200, 200 };
        for (size_t k = 0; k < sizeof(delays) / sizeof(delays[0]); k++) {
            moq_wasm_wt_on_stream_create_failed(m, id, bidi, 1);
            MOQ_TEST_CHECK(!moq_wasm_wt_managed_is_fatal(m));
            MOQ_TEST_CHECK(last(EV_SCHEDULE)->delay_ms > delays[k] - 0.001 &&
                           last(EV_SCHEDULE)->delay_ms < delays[k] + 0.001);
            int calls = count(EV_CREATE);
            advance_ms(delays[k] - 1);
            moq_wasm_wt_on_timer(m);
            MOQ_TEST_CHECK_EQ_INT(count(EV_CREATE), calls);
            advance_ms(1);
            moq_wasm_wt_on_timer(m);
            MOQ_TEST_CHECK_EQ_INT(count(EV_CREATE), calls + 1);
            MOQ_TEST_CHECK_EQ_INT(last(EV_CREATE)->bidi, bidi);
            MOQ_TEST_CHECK_EQ_INT(count_for(EV_WRITE, id), 0);
            id = last(EV_CREATE)->id;
        }
        MOQ_TEST_CHECK_EQ_INT(moq_wasm_wt_on_stream_created(m, id, bidi), 1);
        MOQ_TEST_CHECK_EQ_INT(count(EV_WRITE), 1);
        MOQ_TEST_CHECK_EQ_INT(count_for(EV_WRITE, id), 1);
        MOQ_TEST_CHECK_EQ_INT(count(EV_CLOSE) + count(EV_RESET), 0);
        MOQ_TEST_CHECK(!moq_wasm_wt_managed_is_fatal(m));
        moq_wasm_wt_managed_destroy(m);
        if (failures != f0) fprintf(stderr, "  (refusal bidi=%d)\n", bidi);
    }
}

/* A creation that has not completed 10 s after its first call, whether the
 * browser keeps it pending or keeps refusing it, fails the session as a
 * transport failure and closes it with INTERNAL_ERROR; nothing is written,
 * and a stream that arrives afterwards is refused, for the browser side to
 * dispose of. */
static void test_creation_bounded(void)
{
    for (int refusing = 0; refusing < 2; refusing++) {
        int f0 = failures;
        moq_wasm_wt_managed_t *m;
        int id = start(&m, "moqt-18", 0);
        const ev_t *armed = last(EV_SCHEDULE);
        MOQ_TEST_CHECK(armed->delay_ms <= 10000.0);
        double elapsed = 0;
        while (elapsed < 9999) {
            if (refusing) {
                moq_wasm_wt_on_stream_create_failed(m, id, 0, 1);
                double d = last(EV_SCHEDULE)->delay_ms;
                if (elapsed + d > 9999) d = 9999 - elapsed;
                advance_ms(d);
                elapsed += d;
                moq_wasm_wt_on_timer(m);
                id = last(EV_CREATE)->id;
            } else {
                advance_ms(1000);
                elapsed += 1000;
                if (elapsed > 9999) { advance_ms(9999 - elapsed); elapsed = 9999; }
                moq_wasm_wt_on_timer(m);
            }
            MOQ_TEST_CHECK(!moq_wasm_wt_managed_is_fatal(m));
            if (failures != f0) break;
        }
        if (!refusing) MOQ_TEST_CHECK_EQ_INT(count(EV_CREATE), 1);
        advance_ms(1);
        moq_wasm_wt_on_timer(m);
        MOQ_TEST_CHECK(moq_wasm_wt_managed_is_fatal(m));
        MOQ_TEST_CHECK_EQ_U64(moq_wasm_wt_managed_fatal_code(m), 0);
        MOQ_TEST_CHECK_EQ_INT(count(EV_CLOSE), 1);
        MOQ_TEST_CHECK_EQ_HEX(last(EV_CLOSE)->code, 0x1);
        MOQ_TEST_CHECK_EQ_INT(moq_wasm_wt_on_stream_created(m, id, 0), 0);
        moq_wasm_wt_on_stream_create_failed(m, id, 0, 1);
        int calls = count(EV_CREATE);
        advance_ms(1000);
        moq_wasm_wt_on_timer(m);
        MOQ_TEST_CHECK_EQ_INT(count(EV_CREATE), calls);
        MOQ_TEST_CHECK_EQ_INT(count(EV_WRITE), 0);
        MOQ_TEST_CHECK_EQ_INT(count(EV_CLOSE), 1);
        moq_wasm_wt_managed_destroy(m);
        if (failures != f0) fprintf(stderr, "  (bound refusing=%d)\n", refusing);
    }
}

/* A refusal that cannot be spent credit fails the session at once. */
static void test_refusal_not_retryable(void)
{
    moq_wasm_wt_managed_t *m;
    int id = start(&m, "moqt-18", 0);
    moq_wasm_wt_on_stream_create_failed(m, id, 0, 0);
    MOQ_TEST_CHECK(moq_wasm_wt_managed_is_fatal(m));
    MOQ_TEST_CHECK_EQ_U64(moq_wasm_wt_managed_fatal_code(m), 0);
    MOQ_TEST_CHECK_EQ_INT(count(EV_CLOSE), 1);
    MOQ_TEST_CHECK_EQ_HEX(last(EV_CLOSE)->code, 0x1);
    MOQ_TEST_CHECK_EQ_INT(count(EV_CREATE), 1);
    MOQ_TEST_CHECK_EQ_INT(count(EV_WRITE), 0);
    moq_wasm_wt_managed_destroy(m);
}

/* A result for a call the facade is not waiting on (an earlier, refused
 * call's id, or the other direction) changes nothing; a stream that arrives
 * after stop, or after the peer closed the session, is refused. */
static void test_stale_and_late_results(void)
{
    moq_wasm_wt_managed_t *m;
    int id = start(&m, "moqt-18", 0);
    moq_wasm_wt_on_stream_create_failed(m, id, 0, 1);
    advance_ms(25);
    moq_wasm_wt_on_timer(m);
    int id2 = last(EV_CREATE)->id;
    MOQ_TEST_CHECK(id2 != id);
    MOQ_TEST_CHECK_EQ_INT(moq_wasm_wt_on_stream_created(m, id, 0), 0);
    MOQ_TEST_CHECK_EQ_INT(moq_wasm_wt_on_stream_created(m, id2, 1), 0);
    moq_wasm_wt_on_stream_create_failed(m, id, 0, 0);
    MOQ_TEST_CHECK(!moq_wasm_wt_managed_is_fatal(m));
    MOQ_TEST_CHECK_EQ_INT(count(EV_WRITE), 0);
    MOQ_TEST_CHECK_EQ_INT(moq_wasm_wt_managed_stop(m), MOQ_OK);
    MOQ_TEST_CHECK_EQ_INT(moq_wasm_wt_on_stream_created(m, id2, 0), 0);
    MOQ_TEST_CHECK_EQ_INT(count(EV_WRITE), 0);
    MOQ_TEST_CHECK_EQ_INT(count(EV_CLOSE), 1);
    moq_wasm_wt_managed_destroy(m);

    id = start(&m, "moqt-18", 0);
    moq_wasm_wt_on_closed(m, 0, 1);
    MOQ_TEST_CHECK(moq_wasm_wt_managed_is_closed(m));
    MOQ_TEST_CHECK_EQ_INT(moq_wasm_wt_on_stream_created(m, id, 0), 0);
    MOQ_TEST_CHECK_EQ_INT(count(EV_WRITE), 0);
    advance_ms(20000);
    moq_wasm_wt_on_timer(m);
    MOQ_TEST_CHECK(!moq_wasm_wt_managed_is_fatal(m));
    MOQ_TEST_CHECK_EQ_INT(count(EV_CLOSE), 0);
    moq_wasm_wt_managed_destroy(m);
}

/* -- Streams, against the peer ------------------------------------------- */

/* Compiled into this test only (MOQ_WASM_WT_TESTING): the facade's bridge. */
moq_transport_bridge_t *moq_wasm_wt_test_bridge(moq_wasm_wt_managed_t *m);

static const uint8_t k_body[16] = { 0x10, 0x21, 0x32, 0x43, 0x54, 0x65, 0x76, 0x87,
                                    0x98, 0xa9, 0xba, 0xcb, 0xdc, 0xed, 0xfe, 0x0f };

static moq_rcbuf_t *body(void)
{
    moq_rcbuf_t *b = NULL;
    if (moq_rcbuf_create(moq_alloc_default(), k_body, sizeof(k_body), &b) != MOQ_OK) return NULL;
    return b;
}

static moq_subscribe_cfg_t track_cfg(void)
{
    static moq_bytes_t parts[1];          /* borrowed by the cfg: static */
    parts[0] = MOQ_BYTES_LITERAL("live");
    moq_subscribe_cfg_t cfg;
    moq_subscribe_cfg_init(&cfg);
    cfg.track_namespace = (moq_namespace_t){ parts, 1 };
    cfg.track_name = MOQ_BYTES_LITERAL("a");
    return cfg;
}

/* The page's application, run from on_pump: it accepts every subscription,
 * opens the subgroups asked for (one whole object each), subscribes and
 * unsubscribes when asked, and counts what it sees. */
typedef struct app {
    moq_subscription_t    served;          /* the peer's subscription the page serves */
    int                   accepted;
    int                   open_subgroups;  /* to open on the next pump */
    int                   nsg;
    int                   unsubscribed;
    bool                  subscribe, unsubscribe;
    moq_subscription_t    sub;             /* the page's own subscription */
    int                   subscribe_ok, objects;
    bool                  close;           /* close the session on the next pump */
    int                   closed;          /* SESSION_CLOSED events seen */
    int                   failed_calls;
} app_t;

static app_t g_app;

static void app_pump(moq_session_t *s, uint64_t now)
{
    moq_event_t ev;
    while (moq_session_poll_events(s, &ev, 1) > 0) {
        if (ev.kind == MOQ_EVENT_SUBSCRIBE_REQUEST) {
            moq_accept_subscribe_cfg_t acc;
            moq_accept_subscribe_cfg_init(&acc);
            if (moq_session_accept_subscribe(s, ev.u.subscribe_request.sub, &acc, now) == MOQ_OK) {
                g_app.served = ev.u.subscribe_request.sub;
                g_app.accepted++;
            } else {
                g_app.failed_calls++;
            }
        } else if (ev.kind == MOQ_EVENT_UNSUBSCRIBED) {
            g_app.unsubscribed++;
        } else if (ev.kind == MOQ_EVENT_SUBSCRIBE_OK) {
            g_app.subscribe_ok++;
        } else if (ev.kind == MOQ_EVENT_OBJECT_RECEIVED) {
            g_app.objects++;
        } else if (ev.kind == MOQ_EVENT_SESSION_CLOSED) {
            g_app.closed++;
        }
        moq_event_cleanup(&ev);
    }
    for (; g_app.open_subgroups > 0; g_app.open_subgroups--) {
        moq_subgroup_cfg_t c;
        moq_subgroup_cfg_init(&c);
        c.group_id = (uint64_t)(10 + g_app.nsg++);
        moq_subgroup_handle_t h = MOQ_SUBGROUP_INVALID;
        moq_rcbuf_t *b = body();
        if (!b || moq_session_open_subgroup(s, g_app.served, &c, now, &h) != MOQ_OK ||
            moq_session_write_object(s, h, 0, b, now) != MOQ_OK)
            g_app.failed_calls++;
        if (b) moq_rcbuf_decref(b);    /* the session keeps its own reference */
    }
    if (g_app.subscribe) {
        g_app.subscribe = false;
        moq_subscribe_cfg_t cfg = track_cfg();
        if (moq_session_subscribe(s, &cfg, now, &g_app.sub) != MOQ_OK) g_app.failed_calls++;
    }
    if (g_app.unsubscribe) {
        g_app.unsubscribe = false;
        if (moq_session_unsubscribe(s, g_app.sub, now) != MOQ_OK) g_app.failed_calls++;
    }
    if (g_app.close) {
        g_app.close = false;
        if (moq_session_close(s, 0, NULL, now) != MOQ_OK) g_app.failed_calls++;
    }
}

/* The peer's application: it counts its subscription's answer and objects
 * (each must carry k_body), and serves a subscription from the page with one
 * subgroup of one object. */
typedef struct peer_app {
    moq_subscription_t sub;
    int                subscribe_ok, objects, bad_payloads, served;
    int                failed_calls;
} peer_app_t;

static peer_app_t g_papp;

static uint64_t peer_now(void) { return (uint64_t)(g_now_ms * 1000.0); }

static void peer_events(void)
{
    moq_event_t ev;
    uint64_t now = peer_now();
    while (moq_session_poll_events(g_peer.s, &ev, 1) > 0) {
        if (ev.kind == MOQ_EVENT_SUBSCRIBE_OK) {
            g_papp.subscribe_ok++;
        } else if (ev.kind == MOQ_EVENT_OBJECT_RECEIVED) {
            const moq_rcbuf_t *p = ev.u.object_received.payload;
            g_papp.objects++;
            if (!p || moq_rcbuf_len(p) != sizeof(k_body) ||
                memcmp(moq_rcbuf_data(p), k_body, sizeof(k_body)) != 0)
                g_papp.bad_payloads++;
        } else if (ev.kind == MOQ_EVENT_SUBSCRIBE_REQUEST) {
            moq_accept_subscribe_cfg_t acc;
            moq_accept_subscribe_cfg_init(&acc);
            moq_subgroup_cfg_t c;
            moq_subgroup_cfg_init(&c);
            c.group_id = 1;
            moq_subgroup_handle_t h = MOQ_SUBGROUP_INVALID;
            moq_rcbuf_t *b = body();
            if (!b || moq_session_accept_subscribe(g_peer.s, ev.u.subscribe_request.sub, &acc, now) != MOQ_OK ||
                moq_session_open_subgroup(g_peer.s, ev.u.subscribe_request.sub, &c, now, &h) != MOQ_OK ||
                moq_session_write_object(g_peer.s, h, 0, b, now) != MOQ_OK)
                g_papp.failed_calls++;
            else
                g_papp.served++;
            if (b) moq_rcbuf_decref(b);
        }
        moq_event_cleanup(&ev);
    }
}

static void note_rc(int rc)
{
    if (rc < 0 && rc != MOQ_ERR_WOULD_BLOCK && g_peer.unexpected_rc == 0) g_peer.unexpected_rc = rc;
}

static int stream_kind(uint64_t id)
{
    if (id < MAX_IDS) return g_peer.page_bidi[id];
    return id >= 2000 ? 1 : 0;
}

/* One round: answers the page's stream creations, carries the page's
 * operations to the peer, runs the peer's application and bridge, and
 * delivers the peer's operations to the facade as a browser would: bytes, a
 * FIN or a reset only while the page still reads that half, a STOP_SENDING
 * as the failure of a writer the page has not ended itself. Returns how many
 * things moved. */
static size_t peer_round(moq_wasm_wt_managed_t *m)
{
    size_t moved = 0;
    while (g_peer.answered < g_nev) {
        const ev_t e = g_ev[g_peer.answered++];
        if (e.kind != EV_CREATE) continue;
        (void)moq_wasm_wt_on_stream_created(m, e.id, e.bidi);
        moved++;
    }

    static fake_op_t up[PEER_UP_MAX];
    size_t n = g_peer.nup;
    memcpy(up, g_peer.up, n * sizeof(up[0]));
    g_peer.nup = 0;
    uint64_t now = peer_now();
    for (size_t i = 0; i < n; i++, moved++) {
        const fake_op_t *o = &up[i];
        if (o->kind == FAKE_OP_WRITE)
            note_rc(stream_kind(o->stream_id)
                    ? moq_transport_bridge_on_peer_bidi_bytes(g_peer.b, o->stream_id, o->data, o->data_len,
                                                              o->fin, now)
                    : moq_transport_bridge_on_peer_uni_bytes(g_peer.b, o->stream_id, o->data, o->data_len,
                                                             o->fin, now));
        else if (o->kind == FAKE_OP_RESET)
            note_rc(moq_transport_bridge_on_peer_stream_reset(g_peer.b, o->stream_id, o->error_code, now));
        else if (o->kind == FAKE_OP_STOP)
            note_rc(moq_transport_bridge_on_peer_stop_sending(g_peer.b, o->stream_id, o->error_code, now));
    }
    peer_events();
    note_rc(moq_transport_bridge_service(g_peer.b, now));

    if (g_peer.ep.overflowed || g_peer.ep.truncated) g_peer.lost = true;
    static fake_op_t down[FAKE_EP_MAX_OPS];
    size_t nd = g_peer.ep.count;
    memcpy(down, g_peer.ep.ops, nd * sizeof(down[0]));
    fake_endpoint_clear_ops(&g_peer.ep);
    for (size_t i = 0; i < nd; i++, moved++) {
        const fake_op_t *o = &down[i];
        int id = (int)o->stream_id;
        if (o->kind == FAKE_OP_OPEN_UNI) g_peer.last_open_uni = id;
        else if (o->kind == FAKE_OP_OPEN_BIDI) g_peer.last_open_bidi = id;
        else if (o->kind == FAKE_OP_WRITE && !page_stopped(id))
            note_rc(moq_wasm_wt_on_stream_bytes(m, id, stream_kind(o->stream_id), o->data, (int)o->data_len,
                                                o->fin));
        else if (o->kind == FAKE_OP_RESET && !page_stopped(id))
            moq_wasm_wt_on_stream_reset(m, id, (int)o->error_code);
        else if (o->kind == FAKE_OP_STOP && !page_ended(id))
            moq_wasm_wt_on_stream_stop(m, id, (int)o->error_code);
        else if (o->kind == FAKE_OP_CLOSE)
            moq_wasm_wt_on_closed(m, (int)o->error_code, 1);
    }
    return moved;
}

static void shuttle(moq_wasm_wt_managed_t *m)
{
    for (int i = 0; i < 64; i++)
        if (peer_round(m) == 0) return;
    MOQ_TEST_CHECK(!"the pair did not settle");
}

/* A facade started on `answer` against the peer, both sessions established. */
static moq_wasm_wt_managed_t *pair_start(const char *answer, moq_version_t v)
{
    moq_wasm_wt_managed_t *m = make_cfg(answer, true);
    memset(&g_app, 0, sizeof(g_app));
    memset(&g_papp, 0, sizeof(g_papp));
    g_app_on = true;
    moq_session_cfg_t sc;
    moq_session_cfg_init_sized(&sc, sizeof(sc), moq_alloc_default(), MOQ_PERSPECTIVE_SERVER);
    sc.version = v;
    sc.send_request_capacity = true;
    sc.initial_request_capacity = 64;
    g_peer.s = NULL;
    g_peer.b = NULL;
    MOQ_TEST_CHECK_EQ_INT(moq_session_create(&sc, peer_now(), &g_peer.s), MOQ_OK);
    fake_endpoint_init(&g_peer.ep, 1000, 2000);
    g_peer.ep.vtable.capabilities |= MOQ_TRANSPORT_CAP_HOLD_INPUT;
    moq_transport_bridge_cfg_t bc;
    moq_transport_bridge_cfg_init(&bc, moq_alloc_default());
    if (g_peer.s)
        MOQ_TEST_CHECK_EQ_INT(moq_transport_bridge_create(&bc, g_peer.s, &g_peer.ep.vtable, &g_peer.ep, &g_peer.b),
                              MOQ_OK);
    if (!g_peer.s || !g_peer.b) return m;
    /* A profile that must be told how it is carried is bound as a
     * WebTransport server is: with the CONNECT's target, and datagrams as the
     * page has them. */
    if (moq_session_binding_requirements(g_peer.s) != 0) {
        static const uint8_t authority[] = "relay.test:4433", path[] = "/moq";
        moq_transport_binding_t tb;
        moq_transport_binding_init(&tb);
        tb.kind = MOQ_BINDING_WEBTRANSPORT_H3;
        tb.facts_known = MOQ_BINDING_FACTS_ALL;
        tb.facts_supported = MOQ_BINDING_HANDSHAKE_COMPLETE | MOQ_BINDING_LOCAL_QUIC_DATAGRAM |
                             MOQ_BINDING_PEER_QUIC_DATAGRAM | MOQ_BINDING_DATAGRAM_SEND |
                             MOQ_BINDING_DATAGRAM_RECEIVE;
        tb.target_present = MOQ_BINDING_TARGET_COMPLETE;
        tb.authority = (moq_bytes_t){ authority, sizeof(authority) - 1 };
        tb.path_query = (moq_bytes_t){ path, sizeof(path) - 1 };
        MOQ_TEST_CHECK_EQ_INT(moq_session_bind_transport(g_peer.s, &tb, sizeof(tb)), MOQ_OK);
    }
    MOQ_TEST_CHECK_EQ_INT(moq_session_start(g_peer.s, peer_now()), MOQ_OK);
    g_peer.on = true;
    moq_wasm_wt_on_ready(m, answer, 1);
    shuttle(m);
    MOQ_TEST_CHECK_EQ_INT((int)moq_session_state(g_peer.s), (int)MOQ_SESS_ESTABLISHED);
    MOQ_TEST_CHECK(moq_wasm_wt_managed_session(m) != NULL);
    if (moq_wasm_wt_managed_session(m))
        MOQ_TEST_CHECK_EQ_INT((int)moq_session_state(moq_wasm_wt_managed_session(m)), (int)MOQ_SESS_ESTABLISHED);
    return m;
}

static bool pair_ok(void) { return g_peer.on && g_peer.s && g_peer.b; }

static void pair_end(moq_wasm_wt_managed_t *m)
{
    MOQ_TEST_CHECK(!g_peer.lost);
    MOQ_TEST_CHECK_EQ_INT(g_peer.unexpected_rc, 0);
    MOQ_TEST_CHECK_EQ_INT(g_app.failed_calls, 0);
    MOQ_TEST_CHECK_EQ_INT(g_papp.failed_calls, 0);
    g_peer.on = false;
    g_app_on = false;
    moq_wasm_wt_managed_destroy(m);
    if (g_peer.b) moq_transport_bridge_destroy(g_peer.b);
    if (g_peer.s) moq_session_destroy(g_peer.s);
    g_peer.b = NULL;
    g_peer.s = NULL;
}

static int count_since(int from, int kind, int id)
{
    int n = 0;
    for (int i = from; i < g_nev; i++) n += g_ev[i].kind == kind && g_ev[i].id == id;
    return n;
}

static int writes_with(int from, int id, int rc)
{
    int n = 0;
    for (int i = from; i < g_nev; i++) n += g_ev[i].kind == EV_WRITE && g_ev[i].id == id && g_ev[i].rc == rc;
    return n;
}

static const ev_t *first_since(int from, int kind, int id)
{
    static const ev_t none;
    for (int i = from; i < g_nev; i++)
        if (g_ev[i].kind == kind && g_ev[i].id == id) return &g_ev[i];
    return &none;
}

/* The page-opened unidirectional data streams (every one but the control
 * stream), in creation order. */
static int data_streams(int *ids, int max)
{
    int n = 0;
    for (int i = 0; i < g_nev && n < max; i++)
        if (g_ev[i].kind == EV_CREATE && !g_ev[i].bidi && g_ev[i].id != g_first_uni) ids[n++] = g_ev[i].id;
    return n;
}

/* The peer subscribes to the page and the page accepts: the page is the
 * publisher. Returns the request stream (the peer's first bidi). */
static int peer_subscribes(moq_wasm_wt_managed_t *m)
{
    moq_subscribe_cfg_t cfg = track_cfg();
    MOQ_TEST_CHECK_EQ_INT(moq_session_subscribe(g_peer.s, &cfg, peer_now(), &g_papp.sub), MOQ_OK);
    shuttle(m);
    MOQ_TEST_CHECK_EQ_INT(g_app.accepted, 1);
    MOQ_TEST_CHECK_EQ_INT(g_papp.subscribe_ok, 1);
    MOQ_TEST_CHECK(g_peer.last_open_bidi >= 2000);
    return g_peer.last_open_bidi;
}

/* A subscriber unsubscribes on drafts 18 and 22 by STOP_SENDING on the
 * request stream, and "the Publisher ... MUST reset any open streams
 * associated with the SUBSCRIBE" (draft-18 section 5.1.1, draft-22 section
 * 3.1.2). The browser shows that STOP only as the failure of the request
 * stream's writer, which the page reports through on_stream_stop, the only
 * signal here: no reset of the request stream accompanies it. Each of the
 * subscription's open subgroup streams is then reset once with CANCELLED and
 * written to no more, the request stream's own half is reset in answer to the
 * STOP, and the publisher sees UNSUBSCRIBED; the session stays up. */
static void test_peer_stop_cancels_subscription(void)
{
    static const struct { const char *answer; moq_version_t v; } rows[] = {
        { "moqt-18", MOQ_VERSION_DRAFT_18 }, { "moqt-22", MOQ_VERSION_DRAFT_22 },
    };
    for (size_t i = 0; i < sizeof(rows) / sizeof(rows[0]); i++) {
        int f0 = failures;
        moq_wasm_wt_managed_t *m = pair_start(rows[i].answer, rows[i].v);
        if (pair_ok()) {
            int req = peer_subscribes(m);
            g_app.open_subgroups = 2;
            moq_wasm_wt_managed_service(m);
            shuttle(m);
            MOQ_TEST_CHECK_EQ_INT(g_papp.objects, 2);
            MOQ_TEST_CHECK_EQ_INT(g_papp.bad_payloads, 0);
            int sg[2] = { 0, 0 };
            MOQ_TEST_CHECK_EQ_INT(data_streams(sg, 2), 2);

            int mark = g_nev;
            moq_wasm_wt_on_stream_stop(m, req, 0x1);
            shuttle(m);
            for (int k = 0; k < 2; k++) {
                MOQ_TEST_CHECK_EQ_INT(count_since(mark, EV_RESET, sg[k]), 1);
                MOQ_TEST_CHECK_EQ_HEX(first_since(mark, EV_RESET, sg[k])->code, 0x1);
                MOQ_TEST_CHECK_EQ_INT(count_since(mark, EV_WRITE, sg[k]), 0);
            }
            MOQ_TEST_CHECK_EQ_INT(count_since(mark, EV_RESET, req), 1);
            MOQ_TEST_CHECK_EQ_HEX(first_since(mark, EV_RESET, req)->code, 0x1);
            MOQ_TEST_CHECK_EQ_INT(g_app.unsubscribed, 1);
            MOQ_TEST_CHECK(!moq_wasm_wt_managed_is_fatal(m));
            MOQ_TEST_CHECK(!moq_wasm_wt_managed_is_closed(m));
            MOQ_TEST_CHECK_EQ_INT((int)moq_session_state(moq_wasm_wt_managed_session(m)),
                                  (int)MOQ_SESS_ESTABLISHED);
        }
        pair_end(m);
        if (failures != f0) fprintf(stderr, "  (peer stop %s)\n", rows[i].answer);
    }
}

/* A stream whose queue is at its bound in the browser takes nothing: the
 * facade answers the bridge WOULD_BLOCK, the bridge keeps the write (an rcbuf
 * payload with it) and offers the same bytes again at each service, and once
 * the browser side reports the stream writable the kept writes are taken,
 * each once: the peer receives the object once, intact. */
static void test_full_write_kept(void)
{
    int f0 = failures;
    moq_wasm_wt_managed_t *m = pair_start("moqt-18", MOQ_VERSION_DRAFT_18);
    if (pair_ok()) {
        (void)peer_subscribes(m);
        g_data_write_rc = MOQ_WASM_WT_JS_WRITE_FULL;
        g_app.open_subgroups = 1;
        moq_wasm_wt_managed_service(m);
        shuttle(m);
        int sg = 0;
        MOQ_TEST_CHECK_EQ_INT(data_streams(&sg, 1), 1);
        int refused = writes_with(0, sg, MOQ_WASM_WT_JS_WRITE_FULL);
        const ev_t first = *first_since(0, EV_WRITE, sg);
        MOQ_TEST_CHECK(refused >= 1);
        MOQ_TEST_CHECK_EQ_INT(writes_with(0, sg, MOQ_WASM_WT_JS_WRITE_OK), 0);
        MOQ_TEST_CHECK_EQ_INT(g_papp.objects, 0);

        int mark = g_nev;
        moq_wasm_wt_on_timer(m);
        MOQ_TEST_CHECK(writes_with(mark, sg, MOQ_WASM_WT_JS_WRITE_FULL) >= 1);
        MOQ_TEST_CHECK_EQ_INT(first_since(mark, EV_WRITE, sg)->len, first.len);
        MOQ_TEST_CHECK_EQ_HEX(first_since(mark, EV_WRITE, sg)->sum, first.sum);
        MOQ_TEST_CHECK_EQ_INT(writes_with(mark, sg, MOQ_WASM_WT_JS_WRITE_OK), 0);

        g_data_write_rc = MOQ_WASM_WT_JS_WRITE_OK;
        mark = g_nev;
        moq_wasm_wt_on_writable(m);
        shuttle(m);
        MOQ_TEST_CHECK(writes_with(mark, sg, MOQ_WASM_WT_JS_WRITE_OK) >= 1);
        MOQ_TEST_CHECK_EQ_INT(first_since(mark, EV_WRITE, sg)->len, first.len);
        MOQ_TEST_CHECK_EQ_HEX(first_since(mark, EV_WRITE, sg)->sum, first.sum);
        MOQ_TEST_CHECK_EQ_INT(g_papp.objects, 1);
        MOQ_TEST_CHECK_EQ_INT(g_papp.bad_payloads, 0);
        MOQ_TEST_CHECK_EQ_INT(count(EV_RESET) + count(EV_CLOSE), 0);
        MOQ_TEST_CHECK(!moq_wasm_wt_managed_is_fatal(m));
    }
    pair_end(m);
    if (failures != f0) fprintf(stderr, "  (full write)\n");
}

/* A stream whose half has failed in the browser takes nothing either: the
 * refused write is not reported done, and is offered again until the peer's
 * STOP_SENDING, which the browser shows as that failure, reaches the bridge;
 * the bridge then resets the stream and writes nothing more to it. */
static void test_gone_write_not_taken(void)
{
    int f0 = failures;
    moq_wasm_wt_managed_t *m = pair_start("moqt-18", MOQ_VERSION_DRAFT_18);
    if (pair_ok()) {
        (void)peer_subscribes(m);
        g_data_write_rc = MOQ_WASM_WT_JS_WRITE_GONE;
        g_app.open_subgroups = 1;
        moq_wasm_wt_managed_service(m);
        shuttle(m);
        int sg = 0;
        MOQ_TEST_CHECK_EQ_INT(data_streams(&sg, 1), 1);
        MOQ_TEST_CHECK(writes_with(0, sg, MOQ_WASM_WT_JS_WRITE_GONE) >= 1);
        int mark = g_nev;
        moq_wasm_wt_on_timer(m);
        MOQ_TEST_CHECK(writes_with(mark, sg, MOQ_WASM_WT_JS_WRITE_GONE) >= 1);

        mark = g_nev;
        moq_wasm_wt_on_stream_stop(m, sg, 0x1);
        shuttle(m);
        MOQ_TEST_CHECK_EQ_INT(count_since(mark, EV_RESET, sg), 1);
        int after = g_nev;
        moq_wasm_wt_on_timer(m);
        shuttle(m);
        MOQ_TEST_CHECK_EQ_INT(count_since(after, EV_WRITE, sg), 0);
        MOQ_TEST_CHECK_EQ_INT(g_papp.objects, 0);
        MOQ_TEST_CHECK(!moq_wasm_wt_managed_is_fatal(m));
        MOQ_TEST_CHECK_EQ_INT((int)moq_session_state(moq_wasm_wt_managed_session(m)), (int)MOQ_SESS_ESTABLISHED);
    }
    pair_end(m);
    if (failures != f0) fprintf(stderr, "  (gone write)\n");
}

/* The page stops reading a data stream when it unsubscribes, and cancels its
 * request stream (STOP_SENDING and a reset, draft-18 section 3.3.2). A
 * browser then shows neither the peer's FIN nor its reset on either, so the
 * browser side reports each stream's end (on_stream_terminal) instead of a
 * FIN once both of its halves have ended: the bridge releases each stopped
 * stream's mapping on it, once, and nothing reaches the application. */
static void test_local_stop_terminal(void)
{
    int f0 = failures;
    moq_wasm_wt_managed_t *m = pair_start("moqt-18", MOQ_VERSION_DRAFT_18);
    if (pair_ok()) {
        g_app.subscribe = true;
        moq_wasm_wt_managed_service(m);
        shuttle(m);
        MOQ_TEST_CHECK_EQ_INT(g_papp.served, 1);
        MOQ_TEST_CHECK_EQ_INT(g_app.subscribe_ok, 1);
        MOQ_TEST_CHECK_EQ_INT(g_app.objects, 1);
        int data = g_peer.last_open_uni;
        int req = 0;
        for (int i = 0; i < g_nev && !req; i++)
            if (g_ev[i].kind == EV_CREATE && g_ev[i].bidi) req = g_ev[i].id;
        MOQ_TEST_CHECK(req != 0);

        int mark = g_nev;
        g_app.unsubscribe = true;
        moq_wasm_wt_managed_service(m);
        shuttle(m);
        MOQ_TEST_CHECK_EQ_INT(count_since(mark, EV_STOP, data), 1);
        MOQ_TEST_CHECK_EQ_INT(count_since(mark, EV_STOP, req), 1);
        MOQ_TEST_CHECK_EQ_INT(count_since(mark, EV_RESET, req), 1);
        moq_transport_bridge_t *b = moq_wasm_wt_test_bridge(m);
        size_t mapped = moq_transport_bridge_stream_count(b);
        int objects = g_app.objects;
        moq_wasm_wt_on_stream_terminal(m, data);
        MOQ_TEST_CHECK_EQ_SIZE(moq_transport_bridge_stream_count(b), mapped - 1);
        moq_wasm_wt_on_stream_terminal(m, data);
        MOQ_TEST_CHECK_EQ_SIZE(moq_transport_bridge_stream_count(b), mapped - 1);
        moq_wasm_wt_on_stream_terminal(m, req);
        MOQ_TEST_CHECK_EQ_SIZE(moq_transport_bridge_stream_count(b), mapped - 2);
        MOQ_TEST_CHECK_EQ_INT(g_app.objects, objects);
        MOQ_TEST_CHECK(!moq_wasm_wt_managed_is_fatal(m));
        MOQ_TEST_CHECK_EQ_INT((int)moq_session_state(moq_wasm_wt_managed_session(m)), (int)MOQ_SESS_ESTABLISHED);
    }
    pair_end(m);
    if (failures != f0) fprintf(stderr, "  (local stop)\n");
}

/* A session that ends after the application's pump of a cycle still gets one
 * more: its last event would otherwise never be read, for nothing else brings
 * a pump once the session is over. Pumping then stops. */
static void test_end_is_pumped(void)
{
    int f0 = failures;
    moq_wasm_wt_managed_t *m = pair_start("moqt-18", MOQ_VERSION_DRAFT_18);
    if (pair_ok()) {
        g_app.close = true;
        moq_wasm_wt_managed_service(m);
        MOQ_TEST_CHECK(moq_wasm_wt_managed_is_closed(m));
        MOQ_TEST_CHECK_EQ_INT(g_app.closed, 1);
        MOQ_TEST_CHECK_EQ_INT(count(EV_CLOSE), 1);
    }
    pair_end(m);
    m = pair_start("moqt-18", MOQ_VERSION_DRAFT_18);
    if (pair_ok()) {
        moq_wasm_wt_on_closed(m, 0, 1);
        MOQ_TEST_CHECK_EQ_INT(g_app.closed, 1);
    }
    pair_end(m);
    /* An application that reads nothing leaves the event queued, and is not
     * pumped for ever because of it. */
    m = pair_start("moqt-18", MOQ_VERSION_DRAFT_18);
    if (pair_ok()) {
        g_app_on = false;
        int pumps = g_pumps;
        moq_wasm_wt_on_closed(m, 0, 1);
        moq_wasm_wt_managed_service(m);
        MOQ_TEST_CHECK(moq_transport_bridge_has_events(moq_wasm_wt_test_bridge(m)));
        MOQ_TEST_CHECK(g_pumps > pumps && g_pumps <= pumps + 4);
        MOQ_TEST_CHECK_EQ_INT(g_app.closed, 0);
    }
    pair_end(m);
    if (failures != f0) fprintf(stderr, "  (end is pumped)\n");
}

/* -- Configuration size ------------------------------------------------ */

/* A caller object shorter than the first release's layout is refused, and
 * nothing past its struct_size is read (a 4-byte object under ASan); the
 * exact first-release size is accepted. The sized initializer writes
 * min(cfg_size, sizeof) bytes and nothing below struct_size's own size. */
static void test_cfg_size(void)
{
    fake_browser_reset();
    moq_wasm_wt_managed_t *m = NULL;
    uint32_t four = 4;
    uint8_t *tiny = malloc(sizeof(four));
    memcpy(tiny, &four, sizeof(four));
    MOQ_TEST_CHECK_EQ_INT(moq_wasm_wt_managed_create((const moq_wasm_wt_managed_cfg_t *)(void *)tiny, &m),
                          MOQ_ERR_INVAL);
    MOQ_TEST_CHECK(m == NULL);
    free(tiny);

    moq_wasm_wt_managed_cfg_t cfg;
    moq_wasm_wt_managed_cfg_init(&cfg);
    MOQ_TEST_CHECK_EQ_SIZE(cfg.struct_size, sizeof(cfg));
    cfg.alloc = &k_alloc;
    cfg.host = "relay.test";
    cfg.port = 4433;
    cfg.wt_protocols = "moqt-18";
    cfg.on_pump = on_pump;
    cfg.struct_size = (uint32_t)MOQ_WASM_WT_MANAGED_CFG_V0_SIZE - 1;
    MOQ_TEST_CHECK_EQ_INT(moq_wasm_wt_managed_create(&cfg, &m), MOQ_ERR_INVAL);
    MOQ_TEST_CHECK_EQ_INT(count(EV_CONNECT), 0);
    cfg.struct_size = (uint32_t)MOQ_WASM_WT_MANAGED_CFG_V0_SIZE;
    MOQ_TEST_CHECK_EQ_INT(moq_wasm_wt_managed_create(&cfg, &m), MOQ_OK);
    MOQ_TEST_CHECK_EQ_INT(count(EV_CONNECT), 1);
    moq_wasm_wt_managed_destroy(m);

    uint8_t buf[sizeof(moq_wasm_wt_managed_cfg_t) + 8];
    static const size_t sizes[] = { 3, 4, 9, sizeof(moq_wasm_wt_managed_cfg_t),
                                    sizeof(moq_wasm_wt_managed_cfg_t) + 8 };
    for (size_t i = 0; i < sizeof(sizes) / sizeof(sizes[0]); i++) {
        memset(buf, 0xA5, sizeof(buf));
        moq_wasm_wt_managed_cfg_init_sized((moq_wasm_wt_managed_cfg_t *)(void *)buf, sizes[i]);
        size_t written = sizes[i] < 4 ? 0 : (sizes[i] < sizeof(cfg) ? sizes[i] : sizeof(cfg));
        uint32_t stamp;
        memcpy(&stamp, buf, sizeof(stamp));
        if (written) MOQ_TEST_CHECK_EQ_SIZE(stamp, written);
        else MOQ_TEST_CHECK_EQ_HEX(stamp, 0xA5A5A5A5u);
        for (size_t b = 4; b < sizeof(buf); b++)
            if (buf[b] != (b < written ? 0x00 : 0xA5)) { MOQ_TEST_CHECK(!"byte"); break; }
    }
}

/* -- Codes ---------------------------------------------------------------- */

/* A peer's close code is a 32-bit application error code: one with the top
 * bit set keeps its value (it crosses from JavaScript as an int), whether
 * the session exists yet or not. */
static void test_close_code_unsigned(void)
{
    moq_wasm_wt_managed_t *m = make("moqt-18");
    moq_wasm_wt_on_closed(m, (int)0x80000001u, 1);
    MOQ_TEST_CHECK(moq_wasm_wt_managed_is_closed(m));
    MOQ_TEST_CHECK_EQ_HEX(moq_wasm_wt_managed_close_code(m), 0x80000001u);
    moq_wasm_wt_managed_destroy(m);

    m = make("moqt-18");
    moq_wasm_wt_on_ready(m, "moqt-18", 0);
    moq_wasm_wt_on_closed(m, (int)0xfffffffeu, 1);
    MOQ_TEST_CHECK(moq_wasm_wt_managed_is_closed(m));
    MOQ_TEST_CHECK_EQ_HEX(moq_wasm_wt_managed_close_code(m), 0xfffffffeu);
    moq_wasm_wt_managed_destroy(m);
}

int main(void)
{
    test_negotiation_refused();
    test_negotiation_selects_offered();
    test_setup_failure_closes();
    test_connect_failure();
    test_pump_exit_closes();
    test_stop_closes_once();
    test_create_then_write();
    test_refusal_retried();
    test_creation_bounded();
    test_refusal_not_retryable();
    test_stale_and_late_results();
    test_peer_stop_cancels_subscription();
    test_full_write_kept();
    test_gone_write_not_taken();
    test_local_stop_terminal();
    test_end_is_pumped();
    test_cfg_size();
    test_close_code_unsigned();
    MOQ_TEST_PASS("wasm_wt_facade");
    return failures ? 1 : 0;
}
