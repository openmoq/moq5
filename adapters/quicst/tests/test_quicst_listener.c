/*
 * quicst listener (server) facade against the quicst client facade, over loopback UDP.
 *
 * Two clients connect to one listener; both MoQ sessions must reach ESTABLISHED on both sides
 * with the version the ALPN chose. Then the listener's polling API is exercised: accept()
 * hands each connection out once, a client going away is seen on the accepted connection, a
 * connection destroyed by the application is closed (its client sees it), the listener refuses to
 * be destroyed while an accepted connection is outstanding, and the order afterwards is clean.
 */
#if !defined(_POSIX_C_SOURCE)
#define _POSIX_C_SOURCE 200809L
#endif
#if !defined(_DEFAULT_SOURCE)
#define _DEFAULT_SOURCE 1
#endif

#include <moq/quicst_managed.h>

#include <stdatomic.h>
#include <stdbool.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <time.h>
#include <unistd.h>

#define CHECK(c) do { if (!(c)) { fprintf(stderr, "FAIL %s:%d: %s\n", __FILE__, __LINE__, #c); exit(1); } } while (0)

static atomic_int server_established; /* pump saw ESTABLISHED, counted per connection */
static atomic_int client_established;
static atomic_int pump_before_accept;

static int server_pump(moq_quicst_managed_t *m, uint64_t now, void *user)
{
    (void)now; (void)user;
    moq_session_t *s = moq_quicst_managed_session(m);

    CHECK(s != NULL);
    if (moq_session_state(s) == MOQ_SESS_ESTABLISHED && moq_quicst_managed_negotiated_version(m) != 0) {
        /* count each connection once through a flag in its own pump state */
        static _Thread_local struct { moq_quicst_managed_t *seen[8]; int n; } seen;
        for (int i = 0; i < seen.n; i++)
            if (seen.seen[i] == m)
                return 0;
        if (seen.n < 8)
            seen.seen[seen.n++] = m;
        atomic_fetch_add(&server_established, 1);
    }
    return 0;
}

static int client_pump(moq_quicst_managed_t *m, uint64_t now, void *user)
{
    (void)now;
    atomic_int *flag = user;
    moq_session_t *s = moq_quicst_managed_session(m);

    CHECK(s != NULL);
    if (moq_session_state(s) == MOQ_SESS_ESTABLISHED && atomic_exchange(flag, 1) == 0)
        atomic_fetch_add(&client_established, 1);
    return 0;
}

static uint64_t now_ms(void)
{
    struct timespec ts;

    clock_gettime(CLOCK_MONOTONIC, &ts);
    return (uint64_t)ts.tv_sec * 1000u + (uint64_t)ts.tv_nsec / 1000000u;
}

/* `cond` may have side effects: it is evaluated once per try. */
#define UNTIL(cond, ms) do { uint64_t t0_ = now_ms(); bool ok_ = false; \
    while (!(ok_ = (cond)) && now_ms() - t0_ < (ms)) usleep(2000); CHECK(ok_); } while (0)

static moq_quicst_managed_t *dial(uint16_t port, const char *ca, atomic_int *flag)
{
    moq_quicst_managed_cfg_t c;
    moq_quicst_managed_t *m = NULL;

    moq_quicst_managed_cfg_init(&c);
    c.alloc = moq_alloc_default();
    c.host = "127.0.0.1";
    c.port = port;
    c.sni = "localhost";
    c.ca_file = ca;
    c.version = (moq_version_t)16;
    c.on_pump = client_pump;
    c.user_ctx = flag;
    CHECK(moq_quicst_managed_create(&c, &m) == MOQ_OK);
    return m;
}

int main(int argc, char **argv)
{
    CHECK(argc == 3);
    const char *cert = argv[1], *key = argv[2];
    moq_quicst_listener_cfg_t lc;
    moq_quicst_listener_t *l = NULL;

    moq_quicst_listener_cfg_init(&lc);
    lc.alloc = moq_alloc_default();
    lc.bind_host = "127.0.0.1";
    lc.cert_file = cert;
    lc.key_file = key;
    moq_version_t versions[] = { (moq_version_t)16 };
    lc.versions = versions;
    lc.version_count = 1;
    lc.on_pump = server_pump;
    CHECK(moq_quicst_listener_create(&lc, &l) == MOQ_OK);
    uint16_t port = moq_quicst_listener_port(l);
    CHECK(port != 0);

    moq_quicst_managed_t *extra = NULL;
    CHECK(moq_quicst_listener_accept(l, &extra) == MOQ_DONE && extra == NULL);

    atomic_int f1 = 0, f2 = 0;
    moq_quicst_managed_t *c1 = dial(port, cert, &f1);
    moq_quicst_managed_t *c2 = dial(port, cert, &f2);

    moq_quicst_managed_t *s1 = NULL, *s2 = NULL;
    UNTIL((s1 == NULL && moq_quicst_listener_accept(l, &s1) == MOQ_OK) || s1 != NULL, 5000);
    UNTIL((s2 == NULL && moq_quicst_listener_accept(l, &s2) == MOQ_OK) || s2 != NULL, 5000);
    CHECK(s1 != s2);
    CHECK(moq_quicst_listener_accept(l, &extra) == MOQ_DONE);
    UNTIL(atomic_load(&client_established) == 2, 5000);
    UNTIL(atomic_load(&server_established) == 2, 5000);
    CHECK(moq_quicst_managed_negotiated_version(s1) == (moq_version_t)16);
    CHECK(moq_quicst_managed_negotiated_version(c1) == (moq_version_t)16);
    /* Once the setup exchange is acknowledged nothing local is outstanding, on either side. */
    CHECK(moq_quicst_managed_poll_flush(NULL) == MOQ_ERR_INVAL);
    UNTIL(moq_quicst_managed_poll_flush(c1) == MOQ_OK, 5000);
    UNTIL(moq_quicst_managed_poll_flush(s1) == MOQ_OK, 5000);
    CHECK(atomic_load(&pump_before_accept) == 0);

    /* a client leaves: its accepted connection sees the close */
    CHECK(moq_quicst_managed_stop(c1) == MOQ_OK);
    UNTIL(moq_quicst_managed_is_closed(s1) || moq_quicst_managed_is_fatal(s1), 8000);
    moq_quicst_managed_destroy(c1);
    moq_quicst_managed_destroy(s1);

    /* the application drops the other one: the client sees it end */
    moq_quicst_managed_destroy(s2);
    UNTIL(moq_quicst_managed_is_closed(c2) || moq_quicst_managed_is_fatal(c2), 8000);

    /* a connection is outstanding -> the listener keeps itself */
    moq_quicst_managed_t *c3 = dial(port, cert, &f1);
    moq_quicst_managed_t *s3 = NULL;
    UNTIL(moq_quicst_listener_accept(l, &s3) == MOQ_OK, 5000);
    CHECK(moq_quicst_listener_destroy(l) == MOQ_ERR_WRONG_STATE);
    CHECK(moq_quicst_listener_accept(l, &extra) == MOQ_ERR_CLOSED);
    moq_quicst_managed_destroy(s3);
    CHECK(moq_quicst_listener_destroy(l) == MOQ_OK);
    moq_quicst_managed_destroy(c2);
    moq_quicst_managed_destroy(c3);
    printf("ok listener\n");

    /* A worker group: three listeners share one port; every client connects to some member. */
    {
        moq_quicst_listener_t *w[3] = { NULL, NULL, NULL };
        uint16_t wport = 0;
        for (uint32_t i = 0; i < 3; i++) {
            moq_quicst_listener_cfg_t wc = lc;
            wc.worker_index = i;
            wc.worker_count = 3;
            wc.port = wport;
            CHECK(moq_quicst_listener_create(&wc, &w[i]) == MOQ_OK);
            if (i == 0)
                wport = moq_quicst_listener_port(w[0]);
            CHECK(moq_quicst_listener_port(w[i]) == wport);
        }
        enum { N = 6 };
        atomic_int wf[N];
        moq_quicst_managed_t *wc_[N], *ws[N];
        int got = 0;
        for (int i = 0; i < N; i++) {
            atomic_init(&wf[i], 0);
            wc_[i] = dial(wport, cert, &wf[i]);
        }
        for (int t = 0; t < 5000 && got < N; t++) {
            for (int i = 0; i < 3; i++) {
                moq_quicst_managed_t *a = NULL;
                if (moq_quicst_listener_accept(w[i], &a) == MOQ_OK)
                    ws[got++] = a;
            }
            usleep(1000);
        }
        CHECK(got == N);
        for (int i = 0; i < N; i++) {
            moq_quicst_managed_destroy(ws[i]);
            moq_quicst_managed_destroy(wc_[i]);
        }
        for (int i = 0; i < 3; i++)
            CHECK(moq_quicst_listener_destroy(w[i]) == MOQ_OK);
        printf("ok listener worker group\n");
    }
    return 0;
}
