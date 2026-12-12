/*
 * moq_endpoint_stop from several threads at once, and attach against stop.
 *
 * The facade stand-in parks every facade stop on a gate the test releases, so
 * a first stop is held inside the teardown while the rows act:
 *   - a second stop runs no facade stop of its own: it waits for the first,
 *     and both then return MOQ_OK;
 *   - an attach made while the stop is held is refused, so the endpoint
 *     never stops with an attachment;
 *   - a stop from a post() task (the managed context, which a real stop
 *     joins) is refused at once instead of waiting for that join;
 *   - a stop refused by the facade (as from the managed context) hands the
 *     teardown to the caller that was waiting, which then runs it itself;
 *   - the second stop also waits out the first's terminal drain of post()
 *     tasks, and a task's own stop inside that drain returns at once.
 * Every wait is on an observed count, bounded as a hang guard; no sleep
 * carries an ordering.
 */
#include "test_support.h"
#include "endpoint_internal.h"
#include <moq/endpoint.h>
#include <moq/session.h>
#include <moq/types.h>

#include <pthread.h>
#include <stdatomic.h>
#include <string.h>
#include <time.h>

moq_endpoint_t *moq_endpoint_test_make_bare(void);
void moq_endpoint_test_free_bare(moq_endpoint_t *ep);
void moq_endpoint_test_set_join_facade(moq_endpoint_t *ep,
                                       moq_result_t (*stop_fn)(void *), void *ctx);
void moq_endpoint_test_pump_cycle(moq_endpoint_t *ep, moq_session_t *session,
                                  uint64_t now_us);
int moq_endpoint_test_stop_waiters(moq_endpoint_t *ep);
int moq_endpoint_test_attachments(moq_endpoint_t *ep);

static int failures = 0;

#define BOUND_MS 5000

/* -- The gated facade stop ------------------------------------------------ */

typedef struct {
    pthread_mutex_t mu;
    pthread_cond_t  cv;
    int             calls;      /* facade stops entered */
    bool            release;    /* parked stops may return */
    moq_result_t    first_rc;   /* the first call's result; later ones MOQ_OK */
} gate_t;

static void gate_init(gate_t *g, moq_result_t first_rc)
{
    memset(g, 0, sizeof(*g));
    pthread_mutex_init(&g->mu, NULL);
    pthread_cond_init(&g->cv, NULL);
    g->first_rc = first_rc;
}

static void gate_fini(gate_t *g)
{
    pthread_cond_destroy(&g->cv);
    pthread_mutex_destroy(&g->mu);
}

static moq_result_t gated_stop(void *ctx)
{
    gate_t *g = (gate_t *)ctx;
    pthread_mutex_lock(&g->mu);
    int n = ++g->calls;
    pthread_cond_broadcast(&g->cv);
    while (!g->release) pthread_cond_wait(&g->cv, &g->mu);
    pthread_mutex_unlock(&g->mu);
    return n == 1 ? g->first_rc : MOQ_OK;
}

static int gate_calls(gate_t *g)
{
    pthread_mutex_lock(&g->mu);
    int n = g->calls;
    pthread_mutex_unlock(&g->mu);
    return n;
}

static void gate_release(gate_t *g)
{
    pthread_mutex_lock(&g->mu);
    g->release = true;
    pthread_cond_broadcast(&g->cv);
    pthread_mutex_unlock(&g->mu);
}

/* The gate has seen `n` facade stops (bounded). */
static bool gate_wait_calls(gate_t *g, int n)
{
    struct timespec abs;
    clock_gettime(CLOCK_REALTIME, &abs);
    abs.tv_sec += BOUND_MS / 1000;
    pthread_mutex_lock(&g->mu);
    while (g->calls < n)
        if (pthread_cond_timedwait(&g->cv, &g->mu, &abs) != 0) break;
    bool ok = g->calls >= n;
    pthread_mutex_unlock(&g->mu);
    return ok;
}

static void nap_ms(long ms)
{
    struct timespec ts = { 0, ms * 1000000L };
    nanosleep(&ts, NULL);
}

/* -- Calls on their own threads ------------------------------------------- */

typedef struct {
    moq_endpoint_t *ep;
    moq_session_t  *session;    /* pump calls only */
    pthread_t       th;
    bool            started;
    atomic_bool     done;
    moq_result_t    rc;
} call_t;

static void *stop_main(void *arg)
{
    call_t *c = (call_t *)arg;
    c->rc = moq_endpoint_stop(c->ep);
    atomic_store(&c->done, true);
    return NULL;
}

static void *pump_main(void *arg)
{
    call_t *c = (call_t *)arg;
    moq_endpoint_test_pump_cycle(c->ep, c->session, 1000);
    atomic_store(&c->done, true);
    return NULL;
}

static void call_start(call_t *c, moq_endpoint_t *ep, moq_session_t *session,
                       void *(*fn)(void *))
{
    memset(c, 0, sizeof(*c));
    c->ep = ep;
    c->session = session;
    c->rc = MOQ_ERR_INTERNAL;
    atomic_init(&c->done, false);
    c->started = pthread_create(&c->th, NULL, fn, c) == 0;
    MOQ_TEST_CHECK(c->started);
}

static void call_join(call_t *c)
{
    if (c->started) pthread_join(c->th, NULL);
    c->started = false;
}

/* Polls a condition read under the endpoint's own lock (bounded). */
static bool until_stop_waiters(moq_endpoint_t *ep, int n, gate_t *g, int max_calls)
{
    for (int i = 0; i < BOUND_MS; i++) {
        if (moq_endpoint_test_stop_waiters(ep) >= n) return true;
        if (gate_calls(g) > max_calls) return false;   /* a second facade stop */
        nap_ms(1);
    }
    return false;
}

static bool until_done(call_t *c)
{
    for (int i = 0; i < BOUND_MS && !atomic_load(&c->done); i++) nap_ms(1);
    return atomic_load(&c->done);
}

/* -- Rows ----------------------------------------------------------------- */

/* Two stops at once: one facade stop; the second caller waits for it. */
static void test_concurrent_stop(void)
{
    gate_t g;
    gate_init(&g, MOQ_OK);
    moq_endpoint_t *ep = moq_endpoint_test_make_bare();
    MOQ_TEST_CHECK(ep != NULL);
    if (!ep) { gate_fini(&g); return; }
    moq_endpoint_test_set_join_facade(ep, gated_stop, &g);

    call_t a, b;
    call_start(&a, ep, NULL, stop_main);
    MOQ_TEST_CHECK(gate_wait_calls(&g, 1));        /* a holds the teardown */
    call_start(&b, ep, NULL, stop_main);
    bool parked = until_stop_waiters(ep, 1, &g, 1);
    MOQ_TEST_CHECK(parked);
    MOQ_TEST_CHECK_EQ_INT(gate_calls(&g), 1);       /* b ran no facade stop */
    MOQ_TEST_CHECK_EQ_INT(moq_endpoint_test_stop_waiters(ep), 1);
    MOQ_TEST_CHECK(!atomic_load(&b.done));          /* nor returned early */

    gate_release(&g);
    call_join(&a);
    call_join(&b);
    MOQ_TEST_CHECK_EQ_INT(a.rc, MOQ_OK);
    MOQ_TEST_CHECK_EQ_INT(b.rc, MOQ_OK);
    MOQ_TEST_CHECK_EQ_INT(gate_calls(&g), 1);
    MOQ_TEST_CHECK_EQ_INT(moq_endpoint_test_stop_waiters(ep), 0);

    /* Stopped: a later stop returns at once, with no facade stop. */
    MOQ_TEST_CHECK_EQ_INT(moq_endpoint_stop(ep), MOQ_OK);
    MOQ_TEST_CHECK_EQ_INT(gate_calls(&g), 1);

    moq_endpoint_test_free_bare(ep);
    gate_fini(&g);
}

static void hook_pump(moq_endpoint_t *ep, moq_session_t *s, uint64_t now, void *ctx)
{ (void)ep; (void)s; (void)now; (void)ctx; }

/* An attach while a stop holds the teardown is refused. */
static void test_attach_refused_while_stopping(void)
{
    gate_t g;
    gate_init(&g, MOQ_OK);
    moq_endpoint_t *ep = moq_endpoint_test_make_bare();
    MOQ_TEST_CHECK(ep != NULL);
    if (!ep) { gate_fini(&g); return; }
    moq_endpoint_test_set_join_facade(ep, gated_stop, &g);

    call_t a;
    call_start(&a, ep, NULL, stop_main);
    MOQ_TEST_CHECK(gate_wait_calls(&g, 1));
    moq_endpoint_hook_ops_t ops;
    memset(&ops, 0, sizeof(ops));
    ops.pump = hook_pump;
    int tag = 0;
    moq_result_t arc = moq_endpoint_attach_hook(ep, MOQ_ENDPOINT_HOOK_RECEIVER,
                                                &ops, &tag);
    MOQ_TEST_CHECK_EQ_INT(arc, MOQ_ERR_WRONG_STATE);

    gate_release(&g);
    call_join(&a);
    MOQ_TEST_CHECK_EQ_INT(a.rc, MOQ_OK);
    /* The endpoint stopped with nothing attached. */
    MOQ_TEST_CHECK_EQ_INT(moq_endpoint_test_attachments(ep), 0);
    if (arc == MOQ_OK)
        moq_endpoint_detach_hook(ep, MOQ_ENDPOINT_HOOK_RECEIVER, &tag);

    moq_endpoint_test_free_bare(ep);
    gate_fini(&g);
}

typedef struct {
    atomic_int   runs;
    moq_result_t stop_rc;
} task_rec_t;

static moq_result_t stop_task(moq_endpoint_t *ep, moq_session_t *s,
                              uint64_t now, void *ctx)
{
    (void)s; (void)now;
    task_rec_t *r = (task_rec_t *)ctx;
    r->stop_rc = moq_endpoint_stop(ep);
    atomic_fetch_add(&r->runs, 1);
    return MOQ_OK;
}

/* A post() task's stop, while another stop holds the teardown, is refused
 * without waiting: a real stop is joining the very thread the task runs on. */
static void test_task_stop_refused_while_stopping(moq_session_t *live)
{
    gate_t g;
    gate_init(&g, MOQ_OK);
    moq_endpoint_t *ep = moq_endpoint_test_make_bare();
    MOQ_TEST_CHECK(ep != NULL);
    if (!ep) { gate_fini(&g); return; }
    moq_endpoint_test_set_join_facade(ep, gated_stop, &g);
    task_rec_t rec;
    atomic_init(&rec.runs, 0);
    rec.stop_rc = MOQ_ERR_INTERNAL;
    MOQ_TEST_CHECK_EQ_INT(moq_endpoint_post(ep, stop_task, &rec), MOQ_OK);

    call_t a, n;
    call_start(&a, ep, NULL, stop_main);
    MOQ_TEST_CHECK(gate_wait_calls(&g, 1));
    call_start(&n, ep, live, pump_main);           /* runs the task */
    MOQ_TEST_CHECK(until_done(&n));                /* while a is still held */
    MOQ_TEST_CHECK_EQ_INT(atomic_load(&rec.runs), 1);
    MOQ_TEST_CHECK_EQ_INT(rec.stop_rc, MOQ_ERR_WRONG_STATE);
    MOQ_TEST_CHECK_EQ_INT(gate_calls(&g), 1);

    gate_release(&g);
    call_join(&a);
    call_join(&n);
    MOQ_TEST_CHECK_EQ_INT(a.rc, MOQ_OK);
    MOQ_TEST_CHECK_EQ_INT(atomic_load(&rec.runs), 1);   /* exactly once */

    moq_endpoint_test_free_bare(ep);
    gate_fini(&g);
}

/* A facade stop refused as from the managed context leaves the endpoint
 * running; the stop that was waiting then runs the teardown itself. */
static void test_refused_stop_hands_over(void)
{
    gate_t g;
    gate_init(&g, MOQ_ERR_WRONG_STATE);
    moq_endpoint_t *ep = moq_endpoint_test_make_bare();
    MOQ_TEST_CHECK(ep != NULL);
    if (!ep) { gate_fini(&g); return; }
    moq_endpoint_test_set_join_facade(ep, gated_stop, &g);

    call_t a, b;
    call_start(&a, ep, NULL, stop_main);
    MOQ_TEST_CHECK(gate_wait_calls(&g, 1));
    call_start(&b, ep, NULL, stop_main);
    MOQ_TEST_CHECK(until_stop_waiters(ep, 1, &g, 1));
    MOQ_TEST_CHECK_EQ_INT(gate_calls(&g), 1);

    gate_release(&g);
    call_join(&a);
    call_join(&b);
    MOQ_TEST_CHECK_EQ_INT(a.rc, MOQ_ERR_WRONG_STATE);
    MOQ_TEST_CHECK_EQ_INT(b.rc, MOQ_OK);
    MOQ_TEST_CHECK_EQ_INT(gate_calls(&g), 2);       /* a's refused, b's own */

    moq_endpoint_test_free_bare(ep);
    gate_fini(&g);
}

/* A task the terminal drain runs, held until the test releases it. */
typedef struct {
    pthread_mutex_t mu;
    pthread_cond_t  cv;
    bool            entered, release;
} hold_t;

static moq_result_t hold_task(moq_endpoint_t *ep, moq_session_t *s,
                              uint64_t now, void *ctx)
{
    (void)ep; (void)s; (void)now;
    hold_t *h = (hold_t *)ctx;
    pthread_mutex_lock(&h->mu);
    h->entered = true;
    pthread_cond_broadcast(&h->cv);
    while (!h->release) pthread_cond_wait(&h->cv, &h->mu);
    pthread_mutex_unlock(&h->mu);
    return MOQ_OK;
}

/* The second stop returns only after the first's terminal drain, the
 * teardown of the tasks posted before it. */
static void test_second_stop_waits_for_drain(void)
{
    gate_t g;
    gate_init(&g, MOQ_OK);
    gate_release(&g);                              /* the facade stop is quick */
    moq_endpoint_t *ep = moq_endpoint_test_make_bare();
    MOQ_TEST_CHECK(ep != NULL);
    if (!ep) { gate_fini(&g); return; }
    moq_endpoint_test_set_join_facade(ep, gated_stop, &g);
    hold_t h;
    memset(&h, 0, sizeof(h));
    pthread_mutex_init(&h.mu, NULL);
    pthread_cond_init(&h.cv, NULL);
    MOQ_TEST_CHECK_EQ_INT(moq_endpoint_post(ep, hold_task, &h), MOQ_OK);

    call_t a, b;
    call_start(&a, ep, NULL, stop_main);
    struct timespec abs;
    clock_gettime(CLOCK_REALTIME, &abs);
    abs.tv_sec += BOUND_MS / 1000;
    pthread_mutex_lock(&h.mu);
    while (!h.entered)
        if (pthread_cond_timedwait(&h.cv, &h.mu, &abs) != 0) break;
    bool draining = h.entered;
    pthread_mutex_unlock(&h.mu);
    MOQ_TEST_CHECK(draining);                      /* a is in its drain */
    call_start(&b, ep, NULL, stop_main);
    MOQ_TEST_CHECK(until_stop_waiters(ep, 1, &g, 1));
    MOQ_TEST_CHECK(!atomic_load(&b.done));         /* b waits for the drain */

    pthread_mutex_lock(&h.mu);
    h.release = true;
    pthread_cond_broadcast(&h.cv);
    pthread_mutex_unlock(&h.mu);
    call_join(&a);
    call_join(&b);
    MOQ_TEST_CHECK_EQ_INT(a.rc, MOQ_OK);
    MOQ_TEST_CHECK_EQ_INT(b.rc, MOQ_OK);
    MOQ_TEST_CHECK_EQ_INT(gate_calls(&g), 1);

    moq_endpoint_test_free_bare(ep);
    pthread_cond_destroy(&h.cv);
    pthread_mutex_destroy(&h.mu);
    gate_fini(&g);
}

/* A task that calls stop from inside the terminal drain is told stopped at
 * once; it does not wait for the drain it is part of. */
static void test_task_stop_in_drain(void)
{
    gate_t g;
    gate_init(&g, MOQ_OK);
    gate_release(&g);
    moq_endpoint_t *ep = moq_endpoint_test_make_bare();
    MOQ_TEST_CHECK(ep != NULL);
    if (!ep) { gate_fini(&g); return; }
    moq_endpoint_test_set_join_facade(ep, gated_stop, &g);
    task_rec_t rec;
    atomic_init(&rec.runs, 0);
    rec.stop_rc = MOQ_ERR_INTERNAL;
    MOQ_TEST_CHECK_EQ_INT(moq_endpoint_post(ep, stop_task, &rec), MOQ_OK);

    call_t a;
    call_start(&a, ep, NULL, stop_main);
    MOQ_TEST_CHECK(until_done(&a));
    call_join(&a);
    MOQ_TEST_CHECK_EQ_INT(a.rc, MOQ_OK);
    MOQ_TEST_CHECK_EQ_INT(atomic_load(&rec.runs), 1);
    MOQ_TEST_CHECK_EQ_INT(rec.stop_rc, MOQ_OK);

    moq_endpoint_test_free_bare(ep);
    gate_fini(&g);
}

int main(void)
{
    moq_session_cfg_t scfg;
    moq_session_cfg_init_sized(&scfg, sizeof(scfg), moq_alloc_default(),
                               MOQ_PERSPECTIVE_CLIENT);
    moq_session_t *live = NULL;
    MOQ_TEST_CHECK(moq_session_create(&scfg, 0, &live) == MOQ_OK);

    test_concurrent_stop();
    test_attach_refused_while_stopping();
    if (live) test_task_stop_refused_while_stopping(live);
    test_refused_stop_hands_over();
    test_second_stop_waits_for_drain();
    test_task_stop_in_drain();

    moq_session_destroy(live);
    if (failures) {
        fprintf(stderr, "FAILED: %d check(s)\n", failures);
        return 1;
    }
    printf("PASS: endpoint_stop_concurrency\n");
    return 0;
}
