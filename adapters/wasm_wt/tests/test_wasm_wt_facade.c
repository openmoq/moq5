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
    EV_CONNECT = 1, EV_OPEN, EV_WRITE, EV_RESET, EV_STOP, EV_DATAGRAM,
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

int moq_wasm_wt_js_open_stream(moq_wasm_wt_managed_t *m, int bidi)
{
    (void)m;
    int id = g_next_id++;
    rec((ev_t){ .kind = EV_OPEN, .id = id, .bidi = bidi });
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

int moq_wasm_wt_js_datagram_max(moq_wasm_wt_managed_t *m) { (void)m; return 0; }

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
        moq_wasm_wt_managed_t *m = make(rows[i].offer);
        moq_wasm_wt_on_ready(m, rows[i].answer, 0);
        MOQ_TEST_CHECK_EQ_INT(count(EV_CLOSE), 1);
        MOQ_TEST_CHECK_EQ_HEX(last(EV_CLOSE)->code, WT_ALPN_ERROR);
        MOQ_TEST_CHECK(moq_wasm_wt_managed_is_fatal(m));
        MOQ_TEST_CHECK_EQ_U64(moq_wasm_wt_managed_fatal_code(m), 0);
        MOQ_TEST_CHECK(moq_wasm_wt_managed_session(m) == NULL);
        MOQ_TEST_CHECK_EQ_INT(count(EV_OPEN), 0);
        /* stop after the failure closes nothing more */
        MOQ_TEST_CHECK_EQ_INT(moq_wasm_wt_managed_stop(m), MOQ_OK);
        MOQ_TEST_CHECK_EQ_INT(count(EV_CLOSE), 1);
        moq_wasm_wt_managed_destroy(m);
        MOQ_TEST_CHECK_EQ_INT(count(EV_RELEASE), 1);
        if (failures) fprintf(stderr, "  (negotiation row %zu)\n", i);
    }
}

/* An offered token, quoted and space-padded in the offer, selects its draft;
 * the session starts and opens its control stream. */
static void test_negotiation_selects_offered(void)
{
    moq_wasm_wt_managed_t *m = make("\"moqt-22\", \"moqt-18\"");
    MOQ_TEST_CHECK(strcmp(g_url, "https://relay.test:4433/moq") == 0);
    moq_wasm_wt_on_ready(m, "moqt-18", 0);
    MOQ_TEST_CHECK(!moq_wasm_wt_managed_is_fatal(m));
    MOQ_TEST_CHECK(moq_wasm_wt_managed_session(m) != NULL);
    MOQ_TEST_CHECK_EQ_INT((int)moq_wasm_wt_managed_negotiated_version(m), (int)MOQ_VERSION_DRAFT_18);
    MOQ_TEST_CHECK_EQ_INT(count(EV_CLOSE), 0);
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

int main(void)
{
    test_negotiation_refused();
    test_negotiation_selects_offered();
    test_setup_failure_closes();
    test_connect_failure();
    test_pump_exit_closes();
    test_stop_closes_once();
    MOQ_TEST_PASS("wasm_wt_facade");
    return failures ? 1 : 0;
}
