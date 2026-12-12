/*
 * The threaded facade's wait() and stop() with more than one caller.
 *
 *   - Two waits blocked on a quiet facade both return MOQ_OK on one activity
 *     mark; a mark no wait was blocked for is kept for the next wait.
 *   - A stop that finds another holding the teardown waits for it: it does
 *     not return before the first stop has finished, and both return MOQ_OK.
 *   - A stop releases a wait blocked with no deadline.
 *
 * The facade source is compiled into this file, as the host models do, so a
 * bare client facade (no context, no network thread) runs the real wait,
 * mark and stop code and every condition wait in it is counted under the
 * facade mutex its caller holds: "both waits are blocked" is observed, never
 * slept on. The first stop is held where it waits for wakes in flight to
 * leave (one is left in flight), after it has published stopped. Waits on
 * the counts are bounded as hang guards. No socket or thread is started.
 */
#include <moq/picoquic_threaded.h>
#include <pthread.h>
#include <stdatomic.h>
#include <stdio.h>
#include <string.h>
#include <time.h>

/* Condition waits in progress in the facade below (under the facade mutex). */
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
#include "../moq_picoquic_threaded.c"
#include "../pq_lane_group_unsupported.c"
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

static void bare_init(moq_pq_threaded_t *t)
{
    memset(t, 0, sizeof(*t));
    t->alloc = *moq_alloc_default();
    t->perspective = MOQ_PERSPECTIVE_CLIENT;
    t->lane.owner = t;
    pthread_mutex_init(&t->mutex, NULL);
    pthread_cond_init(&t->cond, NULL);
}

static void bare_fini(moq_pq_threaded_t *t)
{
    pthread_cond_destroy(&t->cond);
    pthread_mutex_destroy(&t->mutex);
}

static unsigned blocked(moq_pq_threaded_t *t)
{
    pthread_mutex_lock(&t->mutex);
    unsigned n = cond_waits;
    pthread_mutex_unlock(&t->mutex);
    return n;
}

/* `n` condition waits are in progress on the facade (bounded); gives up
 * early once `early` is set. */
static bool until_blocked(moq_pq_threaded_t *t, unsigned n,
                          const atomic_bool *early)
{
    for (int i = 0; i < BOUND_MS; i++) {
        if (blocked(t) >= n) return true;
        if (early && atomic_load(early)) return false;
        nap_ms(1);
    }
    return false;
}

typedef struct {
    moq_pq_threaded_t *t;
    uint64_t           timeout_us;
    pthread_t          th;
    bool               started;
    atomic_bool        done;
    moq_result_t       rc;
} call_t;

static void *wait_main(void *arg)
{
    call_t *c = arg;
    c->rc = moq_pq_threaded_wait(c->t, c->timeout_us);
    atomic_store(&c->done, true);
    return NULL;
}

static void *stop_main(void *arg)
{
    call_t *c = arg;
    c->rc = moq_pq_threaded_stop(c->t);
    atomic_store(&c->done, true);
    return NULL;
}

static void call_start(call_t *c, moq_pq_threaded_t *t, uint64_t timeout_us,
                       void *(*fn)(void *))
{
    memset(c, 0, sizeof(*c));
    c->t = t;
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

/* One mark, two blocked waits: both see it. */
static void test_two_waiters_one_mark(void)
{
    moq_pq_threaded_t t;
    bare_init(&t);

    /* A mark with no wait blocked is kept for the next wait, once. */
    mark_activity(&t);
    CHECK(moq_pq_threaded_wait(&t, 0) == MOQ_OK);
    CHECK(moq_pq_threaded_wait(&t, 0) == MOQ_DONE);

    call_t a, b;
    call_start(&a, &t, WAIT_US, wait_main);
    call_start(&b, &t, WAIT_US, wait_main);
    CHECK(until_blocked(&t, 2, NULL));
    mark_activity(&t);
    call_join(&a);
    call_join(&b);
    CHECK(a.rc == MOQ_OK);
    CHECK(b.rc == MOQ_OK);
    /* The one mark was observed, not left pending for a third wait. */
    CHECK(moq_pq_threaded_wait(&t, 0) == MOQ_DONE);

    bare_fini(&t);
}

/* Two stops: the second waits for the first to finish. */
static void test_concurrent_stop(void)
{
    moq_pq_threaded_t t;
    bare_init(&t);
    t.wake_in_flight = 1;            /* holds the first stop after it latches */

    call_t a, b;
    call_start(&a, &t, 0, stop_main);
    CHECK(until_blocked(&t, 1, &a.done));
    pthread_mutex_lock(&t.mutex);
    CHECK(t.stopped);                /* a has published stopped and waits */
    pthread_mutex_unlock(&t.mutex);
    call_start(&b, &t, 0, stop_main);
    CHECK(until_blocked(&t, 2, &b.done));
    CHECK(!atomic_load(&b.done));    /* b waits instead of returning early */

    pthread_mutex_lock(&t.mutex);
    t.wake_in_flight = 0;            /* the wake leaves; a finishes */
    pthread_cond_broadcast(&t.cond);
    pthread_mutex_unlock(&t.mutex);
    call_join(&a);
    call_join(&b);
    CHECK(a.rc == MOQ_OK);
    CHECK(b.rc == MOQ_OK);
    CHECK(t.stop_done);
    CHECK(moq_pq_threaded_stop(&t) == MOQ_OK);   /* stopped: returns at once */

    bare_fini(&t);
}

/* A stop releases a wait that has no deadline. */
static void test_stop_releases_waiter(void)
{
    moq_pq_threaded_t t;
    bare_init(&t);
    call_t w;
    call_start(&w, &t, UINT64_MAX, wait_main);
    CHECK(until_blocked(&t, 1, NULL));
    CHECK(moq_pq_threaded_stop(&t) == MOQ_OK);
    for (int i = 0; i < BOUND_MS && !atomic_load(&w.done); i++) nap_ms(1);
    bool released = atomic_load(&w.done);
    CHECK(released);
    if (!released) mark_activity(&t);   /* unblock it to join */
    call_join(&w);
    CHECK(w.rc == MOQ_ERR_CLOSED);
    bare_fini(&t);
}

int main(void)
{
    test_two_waiters_one_mark();
    test_concurrent_stop();
    test_stop_releases_waiter();
    if (failures) {
        fprintf(stderr, "FAILED: %d check(s)\n", failures);
        return 1;
    }
    printf("PASS: threaded_stop_wait\n");
    return 0;
}
