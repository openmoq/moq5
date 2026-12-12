/*
 * The managed mvfst facade's create(), wait() and stop() against the network
 * thread and against each other.
 *
 *   init     the network thread reports its result while create() is between
 *            finding no result and sleeping: create() still returns.
 *   stop     stop() runs while a wait() is between its predicate check and
 *            its sleep: the wait returns MOQ_ERR_CLOSED (no deadline set).
 *   waiters  two waits blocked on a quiet facade both return MOQ_OK on the
 *            one activity signal of a single pump pass.
 *   stops    a stop that finds another holding the teardown waits for it
 *            instead of joining the network thread a second time.
 *
 * Lifecycle-only clients (host == NULL: a network thread with no transport)
 * run the production create/pump/wait/stop code. The test-only interleaving
 * hooks hold one side at the exact point it must respect while the other side
 * acts; a hook's own wait for the other side is bounded and is never the
 * verdict. A call that never returns is reported and the process exits.
 */
#include <moq/mvfst.h>

#include "../src/mvfst_managed_testing.h"

#include <atomic>
#include <chrono>
#include <condition_variable>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <mutex>
#include <thread>
#include <unistd.h>

static int g_fail = 0;
#define MVFST_CHECK(e) do { \
    if (!(e)) { std::fprintf(stderr, "FAIL %s:%d: %s\n", __FILE__, __LINE__, #e); \
                g_fail++; } } while (0)

using namespace std::chrono_literals;
static constexpr auto BOUND = 5s;        /* hang guard for a call to return */
static constexpr auto HOLD = 300ms;      /* how long a hook holds its side */

/* -- The pump: counts passes, parks while its budget is spent ------------ */

static std::mutex p_mu;
static std::condition_variable p_cv;
static int p_budget = -1;     /* passes left before parking; -1 unlimited */
static int p_parked = 0;
static int p_passes = 0;

static int pump(moq_mvfst_managed_t *, moq_mvfst_managed_lane_t *, uint64_t, void *)
{
    std::unique_lock<std::mutex> lk(p_mu);
    p_passes++;
    p_cv.notify_all();
    while (p_budget == 0) {
        p_parked++;
        p_cv.notify_all();
        p_cv.wait(lk);
        p_parked--;
    }
    if (p_budget > 0) p_budget--;
    return 0;
}

static void pump_budget(int n)
{
    std::lock_guard<std::mutex> lk(p_mu);
    p_budget = n;
    p_cv.notify_all();
}

static bool pump_until(bool (*pred)())
{
    std::unique_lock<std::mutex> lk(p_mu);
    return p_cv.wait_for(lk, BOUND, pred);
}

static void cfg_idle(moq_mvfst_managed_cfg_t *cfg)
{
    moq_mvfst_managed_cfg_init_sized(cfg, sizeof(*cfg));
    cfg->alloc = moq_alloc_default();
    cfg->perspective = MOQ_PERSPECTIVE_CLIENT;
    cfg->host = nullptr;                 /* lifecycle-only: no transport */
    cfg->on_lane_pump = pump;
}

static moq_mvfst_managed_t *make_idle()
{
    moq_mvfst_managed_cfg_t cfg;
    cfg_idle(&cfg);
    moq_mvfst_managed_t *m = nullptr;
    MVFST_CHECK(moq_mvfst_managed_create(&cfg, &m) == MOQ_OK);
    return m;
}

/* A call on its own thread, with a hang guard. */
struct call {
    std::thread th;
    std::atomic<bool> done{false};
    moq_result_t rc = MOQ_ERR_INTERNAL;
    template <class F> void start(F f)
    {
        th = std::thread([this, f]() { rc = f(); done.store(true); });
    }
    bool finished_within(std::chrono::milliseconds limit)
    {
        auto end = std::chrono::steady_clock::now() + limit;
        while (!done.load() && std::chrono::steady_clock::now() < end)
            std::this_thread::sleep_for(1ms);
        return done.load();
    }
    void join() { if (th.joinable()) th.join(); }
};

/* A call that cannot be unblocked any more: report it and stop here. */
static void must_return(call &c, const char *what)
{
    if (c.finished_within(std::chrono::duration_cast<std::chrono::milliseconds>(BOUND)))
        return;
    std::fprintf(stderr, "FAIL: %s did not return within %lld s\n", what,
                 (long long)std::chrono::duration_cast<std::chrono::seconds>(BOUND).count());
    std::fflush(stderr);
    _exit(1);
}

/* -- init: the result lands while create() is about to sleep ------------- */

static std::mutex h_mu;
static std::condition_variable h_cv;
static bool creator_waiting = false;

static void init_signalling(moq_mvfst_managed_t *)
{
    std::unique_lock<std::mutex> lk(h_mu);
    h_cv.wait_for(lk, BOUND, [] { return creator_waiting; });
}

static void init_sleeping(moq_mvfst_managed_t *)
{
    {
        std::lock_guard<std::mutex> lk(h_mu);
        creator_waiting = true;
    }
    h_cv.notify_all();
    /* Hold create() here until the network thread has passed its report and
     * reached its first pump, or for HOLD if the report needs this lock. */
    std::unique_lock<std::mutex> lk(p_mu);
    p_cv.wait_for(lk, HOLD, [] { return p_passes > 0; });
}

static void test_init()
{
    p_passes = 0;
    p_budget = -1;
    creator_waiting = false;
    moq_mvfst_test_init_signalling = init_signalling;
    moq_mvfst_test_init_sleeping = init_sleeping;

    moq_mvfst_managed_t *m = nullptr;
    moq_mvfst_managed_cfg_t cfg;
    cfg_idle(&cfg);
    call c;
    c.start([&]() { return moq_mvfst_managed_create(&cfg, &m); });
    must_return(c, "create");
    c.join();
    moq_mvfst_test_init_signalling = nullptr;
    moq_mvfst_test_init_sleeping = nullptr;
    MVFST_CHECK(c.rc == MOQ_OK);
    MVFST_CHECK(creator_waiting);       /* the ordering under test happened */
    if (m) {
        MVFST_CHECK(moq_mvfst_managed_stop(m) == MOQ_OK);
        moq_mvfst_managed_destroy(m);
    }
}

/* -- stop: lands while a wait() is about to sleep ------------------------ */

static moq_mvfst_managed_t *s_m = nullptr;
static bool w_at_sleep = false, s_done = false;
static bool w_hook_armed = false;

static void wait_sleeping_hold_for_stop(moq_mvfst_managed_t *)
{
    std::unique_lock<std::mutex> lk(h_mu);
    if (!w_hook_armed) return;
    w_hook_armed = false;
    w_at_sleep = true;
    h_cv.notify_all();
    /* Hold the wait here while stop() runs, until it has returned or for
     * HOLD if it needs this wait's lock. */
    h_cv.wait_for(lk, HOLD, [] { return s_done; });
}

static void test_stop_during_wait()
{
    p_budget = -1;                       /* pumps run: activity every pass */
    moq_mvfst_managed_t *m = make_idle();
    if (!m) return;
    s_m = m;
    w_at_sleep = false;
    s_done = false;
    w_hook_armed = true;
    moq_mvfst_test_wait_sleeping = wait_sleeping_hold_for_stop;

    call w;
    w.start([m]() {
        moq_result_t rc;
        while ((rc = moq_mvfst_managed_wait(m, UINT64_MAX)) == MOQ_OK) {}
        return rc;
    });
    {
        std::unique_lock<std::mutex> lk(h_mu);
        MVFST_CHECK(h_cv.wait_for(lk, BOUND, [] { return w_at_sleep; }));
    }
    call s;
    s.start([m]() {
        moq_result_t rc = moq_mvfst_managed_stop(m);
        {
            std::lock_guard<std::mutex> lk(h_mu);
            s_done = true;
        }
        h_cv.notify_all();
        return rc;
    });
    must_return(w, "wait across stop");
    must_return(s, "stop");
    w.join();
    s.join();
    moq_mvfst_test_wait_sleeping = nullptr;
    MVFST_CHECK(w.rc == MOQ_ERR_CLOSED);
    MVFST_CHECK(s.rc == MOQ_OK);
    moq_mvfst_managed_destroy(m);
}

/* -- waiters: one pump pass releases both -------------------------------- */

static int w_sleeping = 0;

static void wait_sleeping_count(moq_mvfst_managed_t *)
{
    std::lock_guard<std::mutex> lk(h_mu);
    w_sleeping++;
    h_cv.notify_all();
}

static void test_two_waiters_one_signal()
{
    p_budget = 0;                        /* the first pass parks: quiet */
    p_parked = 0;
    moq_mvfst_managed_t *m = make_idle();
    if (!m) return;
    MVFST_CHECK(pump_until([] { return p_parked == 1; }));
    (void)moq_mvfst_managed_wait(m, 0);  /* nothing pending from before */
    w_sleeping = 0;
    moq_mvfst_test_wait_sleeping = wait_sleeping_count;

    call a, b;
    a.start([m]() { return moq_mvfst_managed_wait(m, 5000000); });
    b.start([m]() { return moq_mvfst_managed_wait(m, 5000000); });
    {
        std::unique_lock<std::mutex> lk(h_mu);
        MVFST_CHECK(h_cv.wait_for(lk, BOUND, [] { return w_sleeping >= 2; }));
    }
    int passes = 0;
    {
        std::lock_guard<std::mutex> lk(p_mu);
        passes = p_passes;
    }
    pump_budget(1);                      /* exactly one pass, then park */
    a.join();
    b.join();
    moq_mvfst_test_wait_sleeping = nullptr;
    MVFST_CHECK(a.rc == MOQ_OK);
    MVFST_CHECK(b.rc == MOQ_OK);
    {
        std::unique_lock<std::mutex> lk(p_mu);
        MVFST_CHECK(p_cv.wait_for(lk, BOUND,
            [passes] { return p_passes == passes + 1 && p_parked == 1; }));
    }

    pump_budget(-1);
    MVFST_CHECK(moq_mvfst_managed_stop(m) == MOQ_OK);
    moq_mvfst_managed_destroy(m);
}

/* -- stops: the second waits for the first ------------------------------- */

static int st_entries = 0;
static bool st_release = false;

static void stop_entered_hold(moq_mvfst_managed_t *)
{
    std::unique_lock<std::mutex> lk(h_mu);
    int n = ++st_entries;
    h_cv.notify_all();
    if (n == 1) h_cv.wait(lk, [] { return st_release; });
}

static void test_concurrent_stop()
{
    p_budget = -1;
    moq_mvfst_managed_t *m = make_idle();
    if (!m) return;
    st_entries = 0;
    st_release = false;
    moq_mvfst_test_stop_entered = stop_entered_hold;

    call a, b;
    a.start([m]() { return moq_mvfst_managed_stop(m); });
    {
        std::unique_lock<std::mutex> lk(h_mu);
        MVFST_CHECK(h_cv.wait_for(lk, BOUND, [] { return st_entries >= 1; }));
    }
    b.start([m]() { return moq_mvfst_managed_stop(m); });
    /* b blocks behind a: it neither enters the teardown nor returns. */
    {
        std::unique_lock<std::mutex> lk(h_mu);
        (void)h_cv.wait_for(lk, HOLD, [] { return st_entries >= 2; });
    }
    MVFST_CHECK(!b.done.load());
    {
        std::lock_guard<std::mutex> lk(h_mu);
        MVFST_CHECK(st_entries == 1);
        st_release = true;
    }
    h_cv.notify_all();
    must_return(a, "first stop");
    must_return(b, "second stop");
    a.join();
    b.join();
    moq_mvfst_test_stop_entered = nullptr;
    MVFST_CHECK(a.rc == MOQ_OK);
    MVFST_CHECK(b.rc == MOQ_OK);
    MVFST_CHECK(st_entries == 1);
    moq_mvfst_managed_destroy(m);
}

/* No argument runs every row; one names a single row (init, stop, waiters,
 * stops), so a row that never returns cannot hide the others. */
int main(int argc, char **argv)
{
    const char *only = argc > 1 ? argv[1] : nullptr;
    auto run = [only](const char *name, void (*fn)()) {
        if (!only || std::strcmp(only, name) == 0) fn();
    };
    run("init", test_init);
    run("stop", test_stop_during_wait);
    run("waiters", test_two_waiters_one_signal);
    run("stops", test_concurrent_stop);
    if (g_fail == 0) { std::printf("PASS: mvfst_managed_stop_wait\n"); return 0; }
    std::fprintf(stderr, "%d failure(s)\n", g_fail);
    return 1;
}
