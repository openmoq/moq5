/*
 * The managed server's MoQ version decision for a WebTransport CONNECT, driven
 * through the facade's own server path callback in the deterministic sim.
 *
 * Pinned here, for a server facade with supported list `wt_protocols`:
 *   - a client offer (WT-Available-Protocols) is matched in the client's
 *     order; the pick is the response's WT-Protocol and the session's version;
 *   - an offer with no overlap is refused with a non-2xx response and no
 *     session;
 *   - a client that sends no offer gets draft-16 when the list names moqt-16:
 *     a 2xx with no WT-Protocol, and a draft-16 session whose SETUP completes
 *     against a draft-16 client;
 *   - a client that sends no offer is refused with a non-2xx response, and no
 *     session is created, when the list does not name moqt-16; the facade is
 *     not failed by the refusal;
 *   - with no list, there is no negotiation: every client gets draft-16 and
 *     no WT-Protocol.
 *
 * The facade source is compiled in with MOQ_PICO_WT_TESTING. The server facade
 * is a shell holding what its CONNECT callback reads; the client is a plain
 * picowt client whose session takes the version the response selected, or
 * draft-16 when it selected none.
 */
#include "../pico_wt_managed.c"
#include "pico_wt_harness.h"
#include <demoserver.h>

#include <stdio.h>

static int failures;
static char row[96];               /* the CONNECT under test, for FAIL lines */
#define CHECK(e) do { if (!(e)) { \
    fprintf(stderr, "FAIL [%s]: %s:%d: %s\n", row, __FILE__, __LINE__, #e); \
    failures++; } } while (0)

typedef struct {
    pico_wt_harness_t h;
    moq_pico_wt_managed_t *m;      /* the server facade shell */
    int accepted;                  /* client: 2xx */
    int refused;                   /* client: non-2xx */
    int status;                    /* client: the response's :status */
    char selected[64];             /* client: the response's WT-Protocol */
    moq_version_t client_version;  /* the client session's version */
} fixture_t;

static moq_pico_wt_managed_t *server_shell(const char *wt_protocols)
{
    moq_pico_wt_managed_t *m = calloc(1, sizeof(*m));
    if (!m) return NULL;
    m->alloc = *moq_alloc_default();
    m->perspective = MOQ_PERSPECTIVE_SERVER;
    m->wt_protocols = (char *)(uintptr_t)wt_protocols;
    m->send_request_capacity = true;
    m->initial_request_capacity = 16;
    pthread_mutex_init(&m->mutex, NULL);
    pthread_cond_init(&m->cond, NULL);
    return m;
}

/* The client side of the CONNECT: record the outcome; on a 2xx, create a
 * session at the selected version (draft-16 when none was selected) and
 * attach it, as a client that falls back to draft-16 does. */
static int client_cb(picoquic_cnx_t *cnx, uint8_t *bytes, size_t length,
                     picohttp_call_back_event_t event,
                     h3zero_stream_ctx_t *sc, void *ctx)
{
    fixture_t *f = ctx;
    (void)bytes; (void)length;
    if (event == picohttp_callback_connect_refused) {
        f->refused = 1;
        f->status = sc->ps.stream_state.header.status;
        return 0;
    }
    if (event != picohttp_callback_connect_accepted)
        return 0;
    f->accepted = 1;
    f->status = sc->ps.stream_state.header.status;
    const char *tok = (const char *)sc->ps.stream_state.header.wt_protocol;
    if (tok)
        snprintf(f->selected, sizeof(f->selected), "%s", tok);

    moq_version_t v = MOQ_VERSION_DRAFT_16;
    if (tok && tok[0] != '\0' && !moq_alpn_to_version(tok, strlen(tok), &v))
        return 0;
    moq_session_cfg_t scfg;
    moq_session_cfg_init_sized(&scfg, sizeof(scfg), moq_alloc_default(),
                               MOQ_PERSPECTIVE_CLIENT);
    scfg.send_request_capacity = true;
    scfg.initial_request_capacity = 16;
    scfg.version = v;
    moq_session_t *s = NULL;
    if (moq_session_create(&scfg, f->h.now, &s) != MOQ_OK)
        return 0;
    moq_pico_wt_conn_cfg_t wc;
    moq_pico_wt_conn_cfg_init_sized(&wc, sizeof(wc));
    wc.session = s;
    wc.cnx = cnx;
    wc.h3_ctx = f->h.client_h3_ctx;
    wc.ctrl_ctx = sc;
    wc.alloc = moq_alloc_default();
    moq_pico_wt_conn_t *conn = NULL;
    if (moq_pico_wt_conn_create(&wc, &conn) != 0) {
        moq_session_destroy(s);
        return 0;
    }
    f->h.client_session = s;
    f->h.client_conn = conn;
    f->client_version = v;
    return 0;
}

/* Run one CONNECT: a client offering `offer` (NULL: no WT-Available-Protocols
 * header) against a managed server facade supporting `server_list` (NULL: no
 * list). Returns 0 once the client saw a terminal CONNECT outcome. */
static int run(fixture_t *f, uint8_t cid_byte, const char *offer,
               const char *server_list)
{
    snprintf(row, sizeof(row), "offer %s%s%s, list %s", offer ? "'" : "",
             offer ? offer : "(none)", offer ? "'" : "",
             server_list ? server_list : "(none)");
    memset(f, 0, sizeof(*f));
    f->m = server_shell(server_list);
    if (!f->m) return -1;
    picoquic_solution_dir = PICOQUIC_SOURCE_DIR;
    picoquic_connection_id_t cid = {
        .id = {0x77, 0x74, 0x0f, cid_byte, 0, 0, 0, 0}, .id_len = 8};
    f->h.path_table[0] = (picohttp_server_path_item_t){
        .path = "/moq", .path_length = 4,
        .path_callback = managed_server_wt_cb, .path_app_ctx = f->m,
        .connect_protocol = H3ZERO_WEBTRANSPORT_H3_PROTOCOL,
        .connect_protocol_length = sizeof(H3ZERO_WEBTRANSPORT_H3_PROTOCOL) - 1};
    f->h.server_param.path_table = f->h.path_table;
    f->h.server_param.path_table_nb = 1;
    if (tls_api_init_ctx_ex(&f->h.test_ctx, PICOQUIC_INTERNAL_TEST_VERSION_1,
            PICOQUIC_TEST_SNI, "h3", &f->h.now, NULL, NULL, 0, 1, 0, &cid) != 0)
        return -1;
    picoquic_set_default_idle_timeout(f->h.test_ctx->qclient, 30000);
    picoquic_set_default_idle_timeout(f->h.test_ctx->qserver, 30000);
    picowt_set_default_transport_parameters(f->h.test_ctx->qserver);
    picowt_set_transport_parameters(f->h.test_ctx->cnx_client);
    if (picowt_prepare_client_cnx(f->h.test_ctx->qclient, NULL,
            &f->h.test_ctx->cnx_client, &f->h.client_h3_ctx,
            &f->h.client_ctrl_ctx, f->h.now, PICOQUIC_TEST_SNI) != 0)
        return -1;
    if (picowt_connect(f->h.test_ctx->cnx_client, f->h.client_h3_ctx,
            f->h.client_ctrl_ctx, PICOQUIC_TEST_SNI, "/moq", client_cb, f,
            offer) != 0)
        return -1;
    picoquic_set_alpn_select_fn_v2(f->h.test_ctx->qserver,
        picoquic_demo_server_callback_select_alpn);
    picoquic_set_default_callback(f->h.test_ctx->qserver, h3zero_callback,
        &f->h.server_param);
    if (picoquic_start_client_cnx(f->h.test_ctx->cnx_client) != 0 ||
        tls_api_connection_loop(f->h.test_ctx, &f->h.loss_mask, 0,
            &f->h.now) != 0)
        return -1;
    for (int i = 0; i < 2048 && !f->accepted && !f->refused; i++) {
        int wa = 0;
        if (tls_api_one_sim_round(f->h.test_ctx, &f->h.now,
                f->h.now + 25000, &wa) != 0)
            return -1;
    }
    /* The adapter the facade attached is serviced with the client's. */
    f->h.server_conn = f->m->conn;
    f->h.server_session = f->m->session;
    return f->accepted || f->refused ? 0 : -1;
}

/* Start the client session and pump until both ends report SETUP_COMPLETE. */
static bool setup_completes(fixture_t *f)
{
    if (!f->h.client_session || !f->h.server_session) return false;
    if (moq_session_start(f->h.client_session, f->h.now) != MOQ_OK)
        return false;
    bool cd = false, sd = false;
    uint64_t limit = f->h.now + 5000000;
    for (int i = 0; i < 100000 && !(cd && sd) && f->h.now <= limit; i++) {
        int wa = 0;
        if (pico_wt_harness_sim_round(&f->h, limit, &wa) != 0) break;
        moq_event_t ev;
        while (moq_session_poll_events(f->h.client_session, &ev, 1) > 0) {
            if (ev.kind == MOQ_EVENT_SETUP_COMPLETE) cd = true;
            moq_event_cleanup(&ev);
        }
        while (moq_session_poll_events(f->h.server_session, &ev, 1) > 0) {
            if (ev.kind == MOQ_EVENT_SETUP_COMPLETE) sd = true;
            moq_event_cleanup(&ev);
        }
    }
    return cd && sd;
}

static void cleanup(fixture_t *f)
{
    /* The harness destroys the adapters and sessions it was handed, the
     * facade's included. */
    if (f->m) {
        f->m->conn = NULL;
        f->m->session = NULL;
    }
    pico_wt_harness_cleanup(&f->h);
    if (f->m) {
        pthread_cond_destroy(&f->m->cond);
        pthread_mutex_destroy(&f->m->mutex);
        free(f->m);
    }
    f->m = NULL;
}

/* A 2xx carrying no WT-Protocol, a server session at draft-16, and a SETUP
 * that completes with a draft-16 client. */
static void expect_draft16_without_selection(fixture_t *f)
{
    CHECK(f->accepted && !f->refused);
    CHECK(f->status >= 200 && f->status < 300);
    CHECK(f->selected[0] == '\0');
    CHECK(f->m->session != NULL && f->m->conn != NULL);
    CHECK(f->m->session &&
          moq_session_version(f->m->session) == MOQ_VERSION_DRAFT_16);
    CHECK(f->m->negotiated == MOQ_VERSION_DRAFT_16);
    CHECK(!f->m->fatal);
    CHECK(f->client_version == MOQ_VERSION_DRAFT_16);
    CHECK(setup_completes(f));
}

/* A non-2xx, no session, no adapter, no negotiated version, and a facade the
 * refusal did not fail. */
static void expect_refused(fixture_t *f)
{
    CHECK(f->refused && !f->accepted);
    CHECK(f->status >= 300);
    CHECK(f->selected[0] == '\0');
    CHECK(f->m->session == NULL && f->m->conn == NULL);
    CHECK(f->m->negotiated == 0);
    CHECK(!f->m->fatal);
    CHECK(f->h.client_session == NULL);
}

static void test_no_offer_listed(void)
{
    static const char *const lists[] = {
        "moqt-18, moqt-16", "moqt-16", "moqt-16, moqt-18" };
    for (size_t i = 0; i < sizeof(lists) / sizeof(lists[0]); i++) {
        fixture_t f;
        CHECK(run(&f, (uint8_t)(0x10 + i), NULL, lists[i]) == 0);
        expect_draft16_without_selection(&f);
        cleanup(&f);
    }
    /* A field that names no member is an empty List: no offer. */
    fixture_t f;
    CHECK(run(&f, 0x18, "", "moqt-18, moqt-16") == 0);
    expect_draft16_without_selection(&f);
    cleanup(&f);
}

static void test_no_offer_unlisted(void)
{
    static const char *const offers[] = { NULL, "" };
    for (size_t i = 0; i < sizeof(offers) / sizeof(offers[0]); i++) {
        fixture_t f;
        CHECK(run(&f, (uint8_t)(0x20 + i), offers[i], "moqt-18") == 0);
        expect_refused(&f);
        cleanup(&f);
    }
}

static void test_no_offer_no_list(void)
{
    fixture_t f;
    CHECK(run(&f, 0x30, NULL, NULL) == 0);
    expect_draft16_without_selection(&f);
    cleanup(&f);
}

static void test_offer_matched_in_client_order(void)
{
    fixture_t f;
    CHECK(run(&f, 0x40, "moqt-18, moqt-16", "moqt-16, moqt-18") == 0);
    CHECK(f.accepted && !f.refused);
    CHECK(f.status >= 200 && f.status < 300);
    CHECK(strcmp(f.selected, "moqt-18") == 0);
    CHECK(f.m->session &&
          moq_session_version(f.m->session) == MOQ_VERSION_DRAFT_18);
    CHECK(f.m->negotiated == MOQ_VERSION_DRAFT_18);
    cleanup(&f);

    CHECK(run(&f, 0x41, "moqt-18, moqt-16", "moqt-16") == 0);
    CHECK(strcmp(f.selected, "moqt-16") == 0);
    CHECK(f.m->session &&
          moq_session_version(f.m->session) == MOQ_VERSION_DRAFT_16);
    CHECK(f.client_version == MOQ_VERSION_DRAFT_16);
    CHECK(setup_completes(&f));
    cleanup(&f);
}

static void test_offer_without_overlap(void)
{
    fixture_t f;
    CHECK(run(&f, 0x50, "moqt-18", "moqt-16") == 0);
    expect_refused(&f);
    cleanup(&f);
}

static void test_offer_without_list(void)
{
    fixture_t f;
    CHECK(run(&f, 0x60, "moqt-18, moqt-16", NULL) == 0);
    expect_draft16_without_selection(&f);
    cleanup(&f);
}

int main(void)
{
    test_no_offer_listed();
    test_no_offer_unlisted();
    test_no_offer_no_list();
    test_offer_matched_in_client_order();
    test_offer_without_overlap();
    test_offer_without_list();
    if (failures == 0)
        printf("test_pico_wt_managed_server_offer: PASS\n");
    return failures ? 1 : 0;
}
