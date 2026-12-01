/*
 * The browser facade's C side (wasm_wt_managed.c), run natively. The browser
 * side, wasm_wt_browser.js, is replaced by a fake that records every call the
 * facade makes into it and drives the facade's entry points the way the
 * browser's events would, on a clock the test sets. A real session and
 * transport bridge sit behind the facade.
 */
#include <moq/wasm_wt_managed.h>
#include <moq/session.h>

#include "wasm_wt_js.h"
#include "test_support.h"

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
    double   delay_ms;
} ev_t;

#define MAX_EV 512
static ev_t g_ev[MAX_EV];
static int  g_nev;
static int  g_next_id;
static char g_url[700];
static char g_protocols[256];

static void fake_reset(void)
{
    g_nev = 0;
    g_next_id = 1;
    g_url[0] = g_protocols[0] = '\0';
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
    rec((ev_t){ .kind = EV_CREATE, .id = id, .bidi = bidi });
    return id;
}

void moq_wasm_wt_js_write(moq_wasm_wt_managed_t *m, int id, const uint8_t *p, int len, int fin)
{
    (void)m; (void)p;
    rec((ev_t){ .kind = EV_WRITE, .id = id, .len = len, .fin = fin });
}

void moq_wasm_wt_js_reset(moq_wasm_wt_managed_t *m, int id, int code)
{
    (void)m;
    rec((ev_t){ .kind = EV_RESET, .id = id, .code = (uint32_t)code });
}

void moq_wasm_wt_js_stop(moq_wasm_wt_managed_t *m, int id, int code)
{
    (void)m;
    rec((ev_t){ .kind = EV_STOP, .id = id, .code = (uint32_t)code });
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

static int on_pump(moq_wasm_wt_managed_t *m, uint64_t now_us, void *ctx)
{
    (void)m; (void)now_us; (void)ctx;
    g_pumps++;
    return g_pump_rc;
}

static moq_wasm_wt_managed_t *make(const char *offer)
{
    fake_reset();
    g_pump_rc = 0;
    g_pumps = 0;
    g_allocs_left = -1;
    moq_wasm_wt_managed_cfg_t cfg;
    moq_wasm_wt_managed_cfg_init(&cfg);
    cfg.alloc = &k_alloc;
    cfg.host = "relay.test";
    cfg.port = 4433;
    cfg.wt_protocols = offer;
    cfg.on_pump = on_pump;
    moq_wasm_wt_managed_t *m = NULL;
    MOQ_TEST_CHECK_EQ_INT(moq_wasm_wt_managed_create(&cfg, &m), MOQ_OK);
    MOQ_TEST_CHECK(m != NULL);
    MOQ_TEST_CHECK_EQ_INT(count(EV_CONNECT), 1);
    return m;
}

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

/* -- Configuration size ------------------------------------------------ */

/* A caller object shorter than the first release's layout is refused, and
 * nothing past its struct_size is read (a 4-byte object under ASan); the
 * exact first-release size is accepted. The sized initializer writes
 * min(cfg_size, sizeof) bytes and nothing below struct_size's own size. */
static void test_cfg_size(void)
{
    fake_reset();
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
    test_cfg_size();
    test_close_code_unsigned();
    MOQ_TEST_PASS("wasm_wt_facade");
    return failures ? 1 : 0;
}
