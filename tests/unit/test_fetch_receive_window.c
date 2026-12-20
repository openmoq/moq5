/*
 * moq_session_set_fetch_receive_window: a fetcher surfaces its response only
 * within the window it set, in items and in object bytes; the rest of the
 * stream is held, not lost, and surfaces in order as soon as a call widens
 * the window. The first object after a call surfaces whatever its size, so a
 * response always progresses. On every profile; a publisher-role handle is
 * refused.
 */
#include <moq/moq.h>
#include <moq/sim.h>
#include "test_support.h"
#include "test_session_support.h"
#include "../../core/src/session/session_internal.h"
#include <string.h>

#define N_OBJECTS 5u

static void drain_events(moq_session_t *s)
{
    moq_event_t ev;
    while (moq_session_poll_events(s, &ev, 1) > 0) moq_event_cleanup(&ev);
}

/* Append the FETCH_OBJECT object ids that surfaced to ids[*n..]. */
static void collect_objects(moq_session_t *s, uint64_t *ids, size_t *n)
{
    moq_event_t ev;
    while (moq_session_poll_events(s, &ev, 1) > 0) {
        if (ev.kind == MOQ_EVENT_FETCH_OBJECT && *n < N_OBJECTS)
            ids[(*n)++] = ev.u.fetch_object.object_id;
        moq_event_cleanup(&ev);
    }
}

static int run(moq_version_t version)
{
    int failures = 0;
    test_alloc_state_t as = { 0 };
    moq_alloc_t alloc = test_allocator(&as);
    moq_simpair_cfg_t scfg = MOQ_SIMPAIR_CFG_INIT;
    scfg.alloc = &alloc;
    scfg.version = version;
    scfg.client_send_request_capacity = scfg.server_send_request_capacity = true;
    scfg.client_initial_request_capacity = scfg.server_initial_request_capacity = 64;
    moq_simpair_t *sp = NULL;
    if (moq_simpair_create(&scfg, &sp) < 0) return 1;
    if (moq_simpair_start(sp) < 0) { moq_simpair_destroy(sp); return 1; }
    moq_simpair_run_until_quiescent(sp, 32, NULL);
    moq_session_t *c = moq_simpair_client(sp), *sv = moq_simpair_server(sp);
    drain_events(c); drain_events(sv);

    moq_bytes_t parts[] = { MOQ_BYTES_LITERAL("live") };
    moq_fetch_cfg_t fcfg; moq_fetch_cfg_init(&fcfg);
    fcfg.track_namespace = (moq_namespace_t){ parts, 1 };
    fcfg.track_name = MOQ_BYTES_LITERAL("v");
    fcfg.start_group = 0; fcfg.start_object = 0;
    fcfg.end_group = 1; fcfg.end_object = 0;
    moq_fetch_t cf;
    MOQ_TEST_CHECK(moq_session_fetch(c, &fcfg, 0, &cf) == MOQ_OK);
    /* Two items, any size: the window is in place before anything arrives. */
    MOQ_TEST_CHECK(moq_session_set_fetch_receive_window(c, cf, 2, 1000, 0) == MOQ_OK);
    moq_simpair_run_until_quiescent(sp, 32, NULL);
    moq_fetch_t sf = { 0 };
    moq_event_t ev;
    while (moq_session_poll_events(sv, &ev, 1) > 0) {
        if (ev.kind == MOQ_EVENT_FETCH_REQUEST) sf = ev.u.fetch_request.fetch;
        moq_event_cleanup(&ev);
    }
    MOQ_TEST_CHECK(moq_session_set_fetch_receive_window(sv, sf, 1, 1, 0) ==
                   MOQ_ERR_WRONG_STATE);
    moq_accept_fetch_cfg_t acc; moq_accept_fetch_cfg_init(&acc);
    acc.end_group = 0; acc.end_object = N_OBJECTS;
    MOQ_TEST_CHECK(moq_session_accept_fetch(sv, sf, &acc, 0) == MOQ_OK);
    for (uint64_t k = 0; k < N_OBJECTS; k++) {
        moq_rcbuf_t *p = NULL;
        moq_rcbuf_create(&alloc, (const uint8_t *)"payload", 7, &p);
        moq_fetch_object_cfg_t oc; moq_fetch_object_cfg_init(&oc);
        oc.group_id = 0; oc.object_id = k; oc.payload = p;
        MOQ_TEST_CHECK(moq_session_write_fetch_object(sv, sf, &oc, 0) == MOQ_OK);
        moq_rcbuf_decref(p);
    }
    moq_simpair_run_until_quiescent(sp, 64, NULL);
    uint64_t ids[N_OBJECTS] = { 0 };
    size_t n = 0;
    collect_objects(c, ids, &n);
    MOQ_TEST_CHECK(n == 2);

    /* Widening by one item surfaces exactly one more, at once. */
    MOQ_TEST_CHECK(moq_session_set_fetch_receive_window(c, cf, 1, 1000, 0) == MOQ_OK);
    collect_objects(c, ids, &n);
    MOQ_TEST_CHECK(n == 3);

    /* Items to spare, but bytes for none of the 7-byte objects: the first
     * object after the call surfaces all the same, so the response
     * progresses; the window then has no bytes left and holds the next. */
    MOQ_TEST_CHECK(moq_session_set_fetch_receive_window(c, cf, 8, 6, 0) == MOQ_OK);
    moq_simpair_run_until_quiescent(sp, 16, NULL);
    collect_objects(c, ids, &n);
    MOQ_TEST_CHECK(n == 4);

    /* Room for the rest: everything surfaces, in order, exactly once. */
    MOQ_TEST_CHECK(moq_session_set_fetch_receive_window(c, cf, 8, 100, 0) == MOQ_OK);
    moq_simpair_run_until_quiescent(sp, 16, NULL);
    collect_objects(c, ids, &n);
    MOQ_TEST_CHECK(n == N_OBJECTS);
    for (size_t k = 0; k < n; k++) MOQ_TEST_CHECK(ids[k] == k);
    MOQ_TEST_CHECK(c->state != MOQ_SESS_CLOSED);

    moq_fetch_t stale = cf;
    stale._opaque ^= 0x1;
    MOQ_TEST_CHECK(moq_session_set_fetch_receive_window(c, stale, 1, 1, 0) ==
                   MOQ_ERR_STALE_HANDLE);
    if (failures)
        fprintf(stderr, "  version 0x%x: %zu objects\n", (unsigned)version, n);
    moq_simpair_destroy(sp);
    return failures;
}

int main(void)
{
    int failures = 0;
    const moq_version_t versions[] = {
        MOQ_VERSION_DRAFT_16, MOQ_VERSION_DRAFT_18, MOQ_VERSION_DRAFT_22 };
    for (size_t v = 0; v < sizeof(versions) / sizeof(versions[0]); v++)
        failures += run(versions[v]);
    if (failures == 0) MOQ_TEST_PASS("fetch_receive_window");
    return failures != 0;
}
