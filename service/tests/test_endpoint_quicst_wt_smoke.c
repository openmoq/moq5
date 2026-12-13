/*
 * Service-tier endpoint over quicst WebTransport (https://), explicitly
 * selected, against an independent stack: the managed pico_wt SERVER facade
 * (picoquic, h3zero). Each flow is SETUP both sides, a SUBSCRIBE, one object
 * received byte-exact, and a clean close. The version is the one the server
 * picks from the endpoint's WT protocol offer. A path the server does not
 * serve must end the endpoint without ever establishing it.
 */

#if defined(__linux__) && !defined(_POSIX_C_SOURCE)
#define _POSIX_C_SOURCE 200809L
#endif
#if defined(__linux__) && !defined(_DEFAULT_SOURCE)
#define _DEFAULT_SOURCE 1
#endif

#include <moq/endpoint.h>
#include <moq/pico_wt_managed.h>
#include <moq/rcbuf.h>
#include "test_support.h"

#include <pthread.h>
#include <stdatomic.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <time.h>
#include <unistd.h>

static int failures = 0;

enum { OBJECT_SIZE = 1024 };

static void payload_fill(uint8_t *dst, size_t size)
{
    for (size_t i = 0; i < size; i++)
        dst[i] = (uint8_t)(i * 131u + 47u);
}

static const moq_bytes_t k_ns_parts[] = { { (const uint8_t *)"msq", 3 } };
static const moq_bytes_t k_track = { (const uint8_t *)"track", 5 };

/* -- server side (direct managed facade) ----------------------------- */

struct srv {
    pthread_mutex_t mu;
    int setup;
    bool have_sub;
    bool published;
    int publish_errors;
    int session_closed;
    moq_subscription_t sub;
};

static int server_pump(moq_pico_wt_managed_t *m, uint64_t now, void *ctx)
{
    struct srv *sv = ctx;
    moq_session_t *s = moq_pico_wt_managed_session(m);
    moq_event_t ev;

    pthread_mutex_lock(&sv->mu);
    while (s != NULL && moq_session_poll_events(s, &ev, 1) > 0) {
        switch (ev.kind) {
        case MOQ_EVENT_SETUP_COMPLETE:    sv->setup++; break;
        case MOQ_EVENT_SUBSCRIBE_REQUEST:
            sv->sub = ev.u.subscribe_request.sub;
            sv->have_sub = true;
            break;
        case MOQ_EVENT_SESSION_CLOSED:    sv->session_closed++; break;
        default: break;
        }
        moq_event_cleanup(&ev);
    }
    if (s != NULL && sv->have_sub && !sv->published) {
        sv->published = true;

        moq_accept_subscribe_cfg_t ac;
        moq_accept_subscribe_cfg_init(&ac);
        if (moq_session_accept_subscribe(s, sv->sub, &ac, now) < 0)
            sv->publish_errors++;

        moq_subgroup_cfg_t sgc;
        moq_subgroup_handle_t sg;
        moq_subgroup_cfg_init(&sgc);
        sgc.group_id = 0;
        sgc.publisher_priority = 200;
        if (moq_session_open_subgroup(s, sv->sub, &sgc, now, &sg) < 0) {
            sv->publish_errors++;
        } else {
            uint8_t *bytes = malloc(OBJECT_SIZE);
            moq_rcbuf_t *buf = NULL;
            if (bytes != NULL)
                payload_fill(bytes, OBJECT_SIZE);
            if (bytes == NULL ||
                moq_rcbuf_create(moq_alloc_default(), bytes,
                                 OBJECT_SIZE, &buf) < 0) {
                sv->publish_errors++;
            } else {
                if (moq_session_write_object(s, sg, 0, buf, now) < 0)
                    sv->publish_errors++;
                moq_rcbuf_decref(buf);
                if (moq_session_close_subgroup(s, sg, now) < 0)
                    sv->publish_errors++;
            }
            free(bytes);
        }
    }
    pthread_mutex_unlock(&sv->mu);
    return 0;
}

/* -- client side (service endpoint, driven via post()) ---------------- */

struct client_drive {
    moq_endpoint_t *ep;
    bool            subscribed;
    bool            close_sent;
    atomic_int      setup;
    atomic_int      sub_ok;
    atomic_int      objects;
    atomic_int      object_errors;
    atomic_bool     done;      /* object seen (or session gone): stop reposting */
};

static void observe_object(struct client_drive *cd, const moq_event_t *ev)
{
    const moq_rcbuf_t *payload = ev->u.object_received.payload;
    if (payload == NULL || moq_rcbuf_len(payload) != OBJECT_SIZE) {
        atomic_fetch_add(&cd->object_errors, 1);
        return;
    }
    const uint8_t *data = moq_rcbuf_data(payload);
    for (size_t i = 0; i < OBJECT_SIZE; i++)
        if (data[i] != (uint8_t)(i * 131u + 47u)) {
            atomic_fetch_add(&cd->object_errors, 1);
            return;
        }
}

static moq_result_t drive_task(moq_endpoint_t *ep, moq_session_t *s,
                               uint64_t now, void *ctx)
{
    struct client_drive *cd = ctx;
    moq_event_t ev;

    (void)ep;
    while (s != NULL && moq_session_poll_events(s, &ev, 1) > 0) {
        switch (ev.kind) {
        case MOQ_EVENT_SETUP_COMPLETE:  atomic_fetch_add(&cd->setup, 1); break;
        case MOQ_EVENT_SUBSCRIBE_OK:    atomic_fetch_add(&cd->sub_ok, 1); break;
        case MOQ_EVENT_OBJECT_RECEIVED:
            observe_object(cd, &ev);
            atomic_fetch_add(&cd->objects, 1);
            break;
        case MOQ_EVENT_SESSION_CLOSED:
            atomic_store(&cd->done, true);
            break;
        default: break;
        }
        moq_event_cleanup(&ev);
    }
    if (s != NULL && atomic_load(&cd->setup) > 0 && !cd->subscribed) {
        moq_subscribe_cfg_t sc;
        moq_subscription_t sub;
        moq_subscribe_cfg_init(&sc);
        sc.track_namespace.parts = (moq_bytes_t *)k_ns_parts;
        sc.track_namespace.count = 1;
        sc.track_name = k_track;
        sc.filter = MOQ_SUBSCRIBE_FILTER_NEXT_GROUP;
        cd->subscribed = true;
        (void)moq_session_subscribe(s, &sc, now, &sub);
    }
    if (s != NULL && atomic_load(&cd->objects) >= 1 && !cd->close_sent) {
        cd->close_sent = true;
        (void)moq_session_close(s, 0, NULL, now);
        atomic_store(&cd->done, true);
    }
    return MOQ_OK;
}

/* The pico_wt server needs a port of its own; try a few, apart for parallel runs. */
static moq_pico_wt_managed_t *start_server(moq_pico_wt_managed_cfg_t *cfg)
{
    static int next;
    for (int i = 0; i < 20; i++) {
        cfg->port = 20000 + (int)(((unsigned)getpid() * 8u + (unsigned)next++) % 20000u);
        moq_pico_wt_managed_t *srv = NULL;
        if (moq_pico_wt_managed_create(cfg, &srv) == MOQ_OK) return srv;
    }
    return NULL;
}

/* -- one flow --------------------------------------------------------- */

static void run_flow(const char *cert, const char *key, const moq_version_t *only,
                     moq_version_t want)
{
    struct srv sv;
    memset(&sv, 0, sizeof(sv));
    pthread_mutex_init(&sv.mu, NULL);

    moq_pico_wt_managed_cfg_t scfg;
    moq_pico_wt_managed_cfg_init(&scfg);
    scfg.alloc = moq_alloc_default();
    scfg.perspective = MOQ_PERSPECTIVE_SERVER;
    scfg.cert_path = cert;
    scfg.key_path = key;
    scfg.send_request_capacity = true;
    scfg.initial_request_capacity = 16;
    scfg.on_pump = server_pump;
    scfg.on_pump_ctx = &sv;
    scfg.wt_protocols = "moqt-18, moqt-16";
    moq_pico_wt_managed_t *srv = start_server(&scfg);
    MOQ_TEST_CHECK(srv != NULL);
    if (!srv) return;
    usleep(200000);

    char url[64];
    snprintf(url, sizeof(url), "https://127.0.0.1:%d/moq",
             moq_pico_wt_managed_local_port(srv));
    moq_endpoint_cfg_t c;
    moq_endpoint_cfg_init_sized(&c, sizeof(c));
    c.url = (moq_bytes_t){ (const uint8_t *)url, strlen(url) };
    c.insecure_skip_verify = true;
    c.backend = MOQ_TRANSPORT_BACKEND_QUICST;
    c.wt_profile = MOQ_WT_PROFILE_CURRENT;
    if (only) {
        c.versions.struct_size = sizeof(moq_version_offer_t);
        c.versions.policy = MOQ_VERSION_POLICY_EXACT;
        c.versions.versions = only;
        c.versions.version_count = 1;
    }
    moq_endpoint_t *ep = NULL;
    MOQ_TEST_CHECK_EQ_INT((int)moq_endpoint_connect(&c, &ep), (int)MOQ_OK);
    if (ep) {
        bool established = false;
        for (int i = 0; i < 100 && !established; i++) {
            if (moq_endpoint_state(ep) == MOQ_ENDPOINT_ESTABLISHED) { established = true; break; }
            if (moq_endpoint_wait(ep, 100000) == MOQ_ERR_CLOSED) break;
        }
        MOQ_TEST_CHECK(established);
        MOQ_TEST_CHECK_EQ_INT((int)moq_endpoint_negotiated_version(ep), (int)want);
        MOQ_TEST_CHECK(!moq_endpoint_is_fatal(ep));

        struct client_drive cd;
        memset(&cd, 0, sizeof(cd));
        cd.ep = ep;
        atomic_init(&cd.setup, 0);
        atomic_init(&cd.sub_ok, 0);
        atomic_init(&cd.objects, 0);
        atomic_init(&cd.object_errors, 0);
        atomic_init(&cd.done, false);

        time_t deadline = time(NULL) + 10;
        while (established && atomic_load(&cd.objects) < 1 && time(NULL) < deadline) {
            (void)moq_endpoint_post(ep, drive_task, &cd);
            usleep(50000);
        }
        MOQ_TEST_CHECK_EQ_INT(atomic_load(&cd.setup), 1);
        MOQ_TEST_CHECK_EQ_INT(atomic_load(&cd.sub_ok), 1);
        MOQ_TEST_CHECK_EQ_INT(atomic_load(&cd.objects), 1);
        MOQ_TEST_CHECK_EQ_INT(atomic_load(&cd.object_errors), 0);
        for (int i = 0; i < 40 && !atomic_load(&cd.done); i++) {
            (void)moq_endpoint_post(ep, drive_task, &cd);
            usleep(25000);
        }
        MOQ_TEST_CHECK_EQ_INT((int)moq_endpoint_stop(ep), (int)MOQ_OK);
        MOQ_TEST_CHECK(moq_endpoint_is_closed(ep));
        moq_endpoint_destroy(ep);
    }
    moq_pico_wt_managed_stop(srv);
    moq_pico_wt_managed_destroy(srv);
    MOQ_TEST_CHECK_EQ_INT(sv.setup, 1);
    MOQ_TEST_CHECK_EQ_INT(sv.publish_errors, 0);
    pthread_mutex_destroy(&sv.mu);
}

/* The server answers an unserved path with a non-2xx status. */
static void run_refused(const char *cert, const char *key)
{
    struct srv sv;
    memset(&sv, 0, sizeof(sv));
    pthread_mutex_init(&sv.mu, NULL);
    moq_pico_wt_managed_cfg_t scfg;
    moq_pico_wt_managed_cfg_init(&scfg);
    scfg.alloc = moq_alloc_default();
    scfg.perspective = MOQ_PERSPECTIVE_SERVER;
    scfg.cert_path = cert;
    scfg.key_path = key;
    scfg.on_pump = server_pump;
    scfg.on_pump_ctx = &sv;
    moq_pico_wt_managed_t *srv = start_server(&scfg);
    MOQ_TEST_CHECK(srv != NULL);
    if (!srv) return;
    usleep(200000);

    char url[64];
    snprintf(url, sizeof(url), "https://127.0.0.1:%d/nowhere",
             moq_pico_wt_managed_local_port(srv));
    moq_endpoint_cfg_t c;
    moq_endpoint_cfg_init_sized(&c, sizeof(c));
    c.url = (moq_bytes_t){ (const uint8_t *)url, strlen(url) };
    c.insecure_skip_verify = true;
    c.backend = MOQ_TRANSPORT_BACKEND_QUICST;
    moq_endpoint_t *ep = NULL;
    MOQ_TEST_CHECK_EQ_INT((int)moq_endpoint_connect(&c, &ep), (int)MOQ_OK);
    if (ep) {
        bool closed = false;
        for (int i = 0; i < 100 && !closed; i++) {
            MOQ_TEST_CHECK(moq_endpoint_state(ep) != MOQ_ENDPOINT_ESTABLISHED);
            closed = moq_endpoint_wait(ep, 100000) == MOQ_ERR_CLOSED;
        }
        MOQ_TEST_CHECK(closed);
        MOQ_TEST_CHECK(moq_endpoint_is_fatal(ep));
        MOQ_TEST_CHECK_EQ_INT((int)moq_endpoint_negotiated_version(ep), 0);
        moq_endpoint_stop(ep);
        moq_endpoint_destroy(ep);
    }
    moq_pico_wt_managed_stop(srv);
    moq_pico_wt_managed_destroy(srv);
    pthread_mutex_destroy(&sv.mu);
}

int main(int argc, char **argv)
{
    const char *cert = NULL, *key = NULL;
    for (int i = 1; i < argc; i++) {
        if (!strcmp(argv[i], "--cert") && i + 1 < argc) cert = argv[++i];
        else if (!strcmp(argv[i], "--key") && i + 1 < argc) key = argv[++i];
    }
    if (!cert || !key) {
        fprintf(stderr, "usage: --cert <pem> --key <pem>\n");
        return 1;
    }

    /* quicst speaks the current dialect only. */
    {
        moq_endpoint_cfg_t wc;
        moq_endpoint_cfg_init_sized(&wc, sizeof(wc));
        static const char *wurl = "https://127.0.0.1:4433/moq";
        wc.url = (moq_bytes_t){ (const uint8_t *)wurl, strlen(wurl) };
        wc.backend = MOQ_TRANSPORT_BACKEND_QUICST;
        wc.wt_profile = MOQ_WT_PROFILE_D13_14_COMPAT;
        moq_endpoint_t *wep = NULL;
        MOQ_TEST_CHECK_EQ_INT((int)moq_endpoint_connect(&wc, &wep),
                              (int)MOQ_ERR_UNSUPPORTED);
        MOQ_TEST_CHECK(wep == NULL);
    }

    static const moq_version_t v16 = MOQ_VERSION_DRAFT_16;
    run_flow(cert, key, NULL, MOQ_VERSION_DRAFT_18);
    run_flow(cert, key, &v16, MOQ_VERSION_DRAFT_16);
    run_refused(cert, key);

    MOQ_TEST_PASS("endpoint_quicst_wt_smoke");
    return failures != 0;
}
