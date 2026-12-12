/*
 * Managed MsQuic wait() and stop() with more than one caller.
 *
 *   - Two waits blocked on a quiet facade both return MOQ_OK on one activity
 *     bump; a bump no wait was blocked for is kept for the next wait.
 *   - A stop that finds another holding the teardown (the doorbell joins and
 *     the connection frees) waits for it: it neither returns early nor runs
 *     the teardown a second time, and both return MOQ_OK.
 *   - A stop releases a wait blocked with no deadline as soon as it begins.
 *
 * NETWORK-FREE: the lanes-only facade with its doorbells suppressed, so no
 * pump produces activity the rows did not ask for. The managed source is
 * compiled into this file with every condition wait in it counted under the
 * mutex its caller holds, so "both waits are blocked" and "the second stop
 * waits" are observed, never slept on. The existing stop-latched hook holds
 * the first stop right after it publishes the stop, before any lane lock.
 * Waits on the counts are bounded as hang guards. Run under ASan, a second
 * teardown or an early return followed by destroy is a memory error as well
 * as a failed check.
 */

#if defined(__linux__) && !defined(_POSIX_C_SOURCE)
#define _POSIX_C_SOURCE 200809L
#endif

#include <moq/msquic_managed.h>

#include <pthread.h>
#include <stdatomic.h>
#include <stdbool.h>
#include <stdint.h>
#include <stdio.h>
#include <string.h>
#include <time.h>

/* Condition waits in progress in the facade below, each counted under the
 * mutex its caller holds (only the facade's own m->mu ones occur here). */
static unsigned cond_waits;
static int counted_wait(pthread_cond_t *c, pthread_mutex_t *m)
{
    cond_waits++;
    int rc = pthread_cond_wait(c, m);
    cond_waits--;
    return rc;
}
static int counted_timedwait(pthread_cond_t *c, pthread_mutex_t *m,
                             const struct timespec *deadline)
{
    cond_waits++;
    int rc = pthread_cond_timedwait(c, m, deadline);
    cond_waits--;
    return rc;
}
#define pthread_cond_wait counted_wait
#define pthread_cond_timedwait counted_timedwait
#include "../msquic_managed.c"
#undef pthread_cond_wait
#undef pthread_cond_timedwait

static int failures;
#define CHECK(expr) do { if (!(expr)) { \
    fprintf(stderr, "FAIL: %s:%d: %s\n", __FILE__, __LINE__, #expr); \
    failures++; \
} } while (0)

#define BOUND_MS 5000
#define WAIT_US  (5u * 1000u * 1000u)

static void nap_ms(long ms)
{
    struct timespec ts = { 0, ms * 1000000L };
    nanosleep(&ts, NULL);
}

static int idle_pump(moq_msquic_managed_t *m, moq_msquic_managed_lane_t *lane,
                     uint64_t now_us, void *ctx)
{
    (void)m; (void)lane; (void)now_us; (void)ctx;
    return 0;
}

static moq_msquic_managed_t *make_quiet(void)
{
    moq_msquic_managed_cfg_t cfg;
    moq_msquic_managed_cfg_init_sized(&cfg, sizeof(cfg));
    cfg.alloc = moq_alloc_default();
    cfg.perspective = MOQ_PERSPECTIVE_SERVER;
    cfg.max_connections = 4;
    cfg.lane_count = 2;
    cfg.on_lane_pump = idle_pump;
    moq_msq_test_no_doorbell = true;
    moq_msquic_managed_t *m = NULL;
    moq_result_t rc = moq_msq_test_managed_create_lanes_only(&cfg, &m);
    moq_msq_test_no_doorbell = false;
    CHECK(rc == MOQ_OK && m != NULL);
    return rc == MOQ_OK ? m : NULL;
}

static unsigned blocked(moq_msquic_managed_t *m)
{
    pthread_mutex_lock(&m->mu);
    unsigned n = cond_waits;
    pthread_mutex_unlock(&m->mu);
    return n;
}

/* `n` condition waits are in progress on the facade (bounded); gives up
 * early once `early` is set. */
static bool until_blocked(moq_msquic_managed_t *m, unsigned n,
                          const atomic_bool *early)
{
    for (int i = 0; i < BOUND_MS; i++) {
        if (blocked(m) >= n) return true;
        if (early && atomic_load(early)) return false;
        nap_ms(1);
    }
    return false;
}

typedef struct {
    moq_msquic_managed_t *m;
    uint64_t              timeout_us;
    pthread_t             th;
    bool                  started;
    atomic_bool           done;
    moq_result_t          rc;
} call_t;

static void *wait_main(void *arg)
{
    call_t *c = arg;
    c->rc = moq_msquic_managed_wait(c->m, c->timeout_us);
    atomic_store(&c->done, true);
    return NULL;
}

static void *stop_main(void *arg)
{
    call_t *c = arg;
    c->rc = moq_msquic_managed_stop(c->m);
    atomic_store(&c->done, true);
    return NULL;
}

static void call_start(call_t *c, moq_msquic_managed_t *m, uint64_t timeout_us,
                       void *(*fn)(void *))
{
    memset(c, 0, sizeof(*c));
    c->m = m;
    c->timeout_us = timeout_us;
    c->rc = MOQ_ERR_INTERNAL;
    atomic_init(&c->done, false);
    c->started = pthread_create(&c->th, NULL, fn, c) == 0;
    CHECK(c->started);
}

static void call_join(call_t *c)
{
    if (c->started) pthread_join(c->th, NULL);
    c->started = false;
}

/* One bump, two blocked waits: both see it. */
static void test_two_waiters_one_bump(void)
{
    moq_msquic_managed_t *m = make_quiet();
    if (!m) return;

    /* A bump with no wait blocked is kept for the next wait, once. */
    mgd_bump_activity(m);
    CHECK(moq_msquic_managed_wait(m, 0) == MOQ_OK);
    CHECK(moq_msquic_managed_wait(m, 0) == MOQ_DONE);

    call_t a, b;
    call_start(&a, m, WAIT_US, wait_main);
    call_start(&b, m, WAIT_US, wait_main);
    CHECK(until_blocked(m, 2, NULL));
    mgd_bump_activity(m);
    call_join(&a);
    call_join(&b);
    CHECK(a.rc == MOQ_OK);
    CHECK(b.rc == MOQ_OK);
    CHECK(moq_msquic_managed_wait(m, 0) == MOQ_DONE);

    CHECK(moq_msquic_managed_stop(m) == MOQ_OK);
    moq_msquic_managed_destroy(m);
}

/* The stop hook: the first stop parks until released; a later entry (a
 * second caller running the teardown) is only counted and passes. */
static pthread_mutex_t hk_mu = PTHREAD_MUTEX_INITIALIZER;
static pthread_cond_t  hk_cv = PTHREAD_COND_INITIALIZER;
static int  hk_entries;
static bool hk_release;

static void stop_latched_hold(moq_msquic_managed_t *m)
{
    (void)m;
    pthread_mutex_lock(&hk_mu);
    int n = ++hk_entries;
    pthread_cond_broadcast(&hk_cv);
    while (n == 1 && !hk_release) pthread_cond_wait(&hk_cv, &hk_mu);
    pthread_mutex_unlock(&hk_mu);
}

static bool hook_wait_entries(int n)
{
    struct timespec abs;
    clock_gettime(CLOCK_REALTIME, &abs);
    abs.tv_sec += BOUND_MS / 1000;
    pthread_mutex_lock(&hk_mu);
    while (hk_entries < n)
        if (pthread_cond_timedwait(&hk_cv, &hk_mu, &abs) != 0) break;
    bool ok = hk_entries >= n;
    pthread_mutex_unlock(&hk_mu);
    return ok;
}

static int hook_entries(void)
{
    pthread_mutex_lock(&hk_mu);
    int n = hk_entries;
    pthread_mutex_unlock(&hk_mu);
    return n;
}

static void hook_release(void)
{
    pthread_mutex_lock(&hk_mu);
    hk_release = true;
    pthread_cond_broadcast(&hk_cv);
    pthread_mutex_unlock(&hk_mu);
}

/* Two stops: the second waits for the first's teardown, then both return
 * and only then is the facade destroyed. */
static void test_concurrent_stop(void)
{
    moq_msquic_managed_t *m = make_quiet();
    if (!m) return;
    hk_entries = 0;
    hk_release = false;
    moq_msq_test_stop_latched = stop_latched_hold;

    call_t a, b;
    call_start(&a, m, 0, stop_main);
    CHECK(hook_wait_entries(1));                 /* a holds the teardown */
    call_start(&b, m, 0, stop_main);
    CHECK(until_blocked(m, 1, &b.done));
    CHECK(!atomic_load(&b.done));                /* b did not return early */
    CHECK(hook_entries() == 1);                  /* nor start a teardown */

    hook_release();
    call_join(&a);
    call_join(&b);
    CHECK(a.rc == MOQ_OK);
    CHECK(b.rc == MOQ_OK);
    CHECK(hook_entries() == 1);
    CHECK(moq_msquic_managed_stop(m) == MOQ_OK); /* stopped: returns at once */
    CHECK(hook_entries() == 1);

    moq_msq_test_stop_latched = NULL;
    moq_msquic_managed_destroy(m);
}

/* A stop releases a wait that has no deadline as soon as it begins: the
 * wait returns while the stop is still held after its latch, before any
 * lane is told to stop. */
static void test_stop_releases_waiter(void)
{
    moq_msquic_managed_t *m = make_quiet();
    if (!m) return;
    hk_entries = 0;
    hk_release = false;
    moq_msq_test_stop_latched = stop_latched_hold;

    call_t w, s;
    call_start(&w, m, UINT64_MAX, wait_main);
    CHECK(until_blocked(m, 1, NULL));
    call_start(&s, m, 0, stop_main);
    CHECK(hook_wait_entries(1));                 /* stop has begun, is held */
    for (int i = 0; i < BOUND_MS && !atomic_load(&w.done); i++) nap_ms(1);
    bool released = atomic_load(&w.done);
    CHECK(released);

    hook_release();
    call_join(&s);
    CHECK(s.rc == MOQ_OK);
    for (int i = 0; i < BOUND_MS && !atomic_load(&w.done); i++) nap_ms(1);
    if (!atomic_load(&w.done)) mgd_bump_activity(m);   /* unblock it to join */
    call_join(&w);
    CHECK(w.rc == MOQ_ERR_CLOSED);
    moq_msq_test_stop_latched = NULL;
    moq_msquic_managed_destroy(m);
}

int main(void)
{
    test_two_waiters_one_bump();
    test_concurrent_stop();
    test_stop_releases_waiter();
    if (failures) {
        fprintf(stderr, "FAILED: %d check(s)\n", failures);
        return 1;
    }
    printf("PASS: msquic_stop_wait\n");
    return 0;
}
