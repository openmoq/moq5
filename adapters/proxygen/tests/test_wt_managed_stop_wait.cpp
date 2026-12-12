/*
 * The managed proxygen facade's wait() and stop() against the network thread
 * and against each other.
 *
 *   stop     stop() runs while a wait() is between its predicate check and
 *            its sleep: the wait returns MOQ_ERR_CLOSED (no deadline set).
 *   waiters  two waits blocked on a quiet facade both return MOQ_OK on the
 *            one activity mark of a single pump.
 *   stops    a stop that finds another holding the teardown waits for it
 *            instead of joining the network thread a second time.
 *
 * The facade runs its production pump loop over a fake WebTransport (the
 * compile-guarded moq_proxygen_wt_test_start seam: no dial). The test-only
 * interleaving hooks hold one side at the exact point it must respect while
 * the other side acts; a hook's own wait for the other side is bounded and is
 * never the verdict. A call that never returns is reported and the process
 * exits.
 */
#include "wt_managed_testing.h"
#include "fake_webtransport.h"

#include <moq/proxygen_wt_managed.h>
#include <moq/moq.h>

#include <atomic>
#include <chrono>
#include <condition_variable>
#include <cstdint>
#include <cstdio>
#include <cstring>
#include <mutex>
#include <thread>
#include <unistd.h>

using moq::wt::testing::FakeWebTransport;
using namespace std::chrono_literals;

static int g_fail = 0;
#define WT_CHECK(e) do { \
    if (!(e)) { std::fprintf(stderr, "FAIL %s:%d: %s\n", __FILE__, __LINE__, #e); \
                g_fail++; } } while (0)

static constexpr auto BOUND = 5s;        /* hang guard for a call to return */
static constexpr auto HOLD = 300ms;      /* how long a hook holds its side */

/* -- The pump: counts passes, parks while its budget is spent ------------ */

static std::mutex p_mu;
static std::condition_variable p_cv;
static int p_budget = -1;     /* pumps left before parking; -1 unlimited */
static int p_parked = 0;
static int p_passes = 0;

static int pump(moq_proxygen_wt_managed_t *, uint64_t, void *)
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

static moq_proxygen_wt_managed_t *start(FakeWebTransport *fake)
{
    moq_proxygen_wt_managed_cfg_t c;
    moq_proxygen_wt_managed_cfg_init(&c);
    c.alloc = moq_alloc_default();
    c.host = "127.0.0.1";   /* unused: the seam never dials */
    c.port = 4433;
    c.on_pump = pump;
    moq_proxygen_wt_managed_t *m = moq_proxygen_wt_test_start(&c, fake);
    WT_CHECK(m != nullptr);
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
    void join() { if (th.joinable()) th.join(); }
};

/* A call that cannot be unblocked any more: report it and stop here. */
static void must_return(call &c, const char *what)
{
    auto end = std::chrono::steady_clock::now() + BOUND;
    while (!c.done.load() && std::chrono::steady_clock::now() < end)
        std::this_thread::sleep_for(1ms);
    if (c.done.load()) return;
    std::fprintf(stderr, "FAIL: %s did not return within %lld s\n", what,
                 (long long)std::chrono::duration_cast<std::chrono::seconds>(BOUND).count());
    std::fflush(stderr);
    _exit(1);
}

static std::mutex h_mu;
static std::condition_variable h_cv;

/* -- stop: lands while a wait() is about to sleep ------------------------ */

static bool w_hook_armed = false, w_at_sleep = false, s_done = false;

static void wait_sleeping_hold_for_stop(moq_proxygen_wt_managed_t *)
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
    p_budget = -1;                       /* pumps run: activity every 5 ms */
    FakeWebTransport fake;
    moq_proxygen_wt_managed_t *m = start(&fake);
    if (!m) return;
    w_at_sleep = false;
    s_done = false;
    w_hook_armed = true;
    moq_proxygen_wt_test_wait_sleeping = wait_sleeping_hold_for_stop;

    call w;
    w.start([m]() {
        moq_result_t rc;
        while ((rc = moq_proxygen_wt_managed_wait(m, UINT64_MAX)) == MOQ_OK) {}
        return rc;
    });
    {
        std::unique_lock<std::mutex> lk(h_mu);
        WT_CHECK(h_cv.wait_for(lk, BOUND, [] { return w_at_sleep; }));
    }
    call s;
    s.start([m]() {
        moq_result_t rc = moq_proxygen_wt_managed_stop(m);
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
    moq_proxygen_wt_test_wait_sleeping = nullptr;
    WT_CHECK(w.rc == MOQ_ERR_CLOSED);
    WT_CHECK(s.rc == MOQ_OK);
    moq_proxygen_wt_managed_destroy(m);
}

/* -- waiters: one pump releases both ------------------------------------- */

static int w_sleeping = 0;

static void wait_sleeping_count(moq_proxygen_wt_managed_t *)
{
    std::lock_guard<std::mutex> lk(h_mu);
    w_sleeping++;
    h_cv.notify_all();
}

static void test_two_waiters_one_mark()
{
    p_budget = 0;                        /* the first pump parks: quiet */
    p_parked = 0;
    FakeWebTransport fake;
    moq_proxygen_wt_managed_t *m = start(&fake);
    if (!m) return;
    {
        std::unique_lock<std::mutex> lk(p_mu);
        WT_CHECK(p_cv.wait_for(lk, BOUND, [] { return p_parked == 1; }));
    }
    (void)moq_proxygen_wt_managed_wait(m, 0);   /* nothing pending from before */
    w_sleeping = 0;
    moq_proxygen_wt_test_wait_sleeping = wait_sleeping_count;

    call a, b;
    a.start([m]() { return moq_proxygen_wt_managed_wait(m, 5000000); });
    b.start([m]() { return moq_proxygen_wt_managed_wait(m, 5000000); });
    {
        std::unique_lock<std::mutex> lk(h_mu);
        WT_CHECK(h_cv.wait_for(lk, BOUND, [] { return w_sleeping >= 2; }));
    }
    int passes = 0;
    {
        std::lock_guard<std::mutex> lk(p_mu);
        passes = p_passes;
    }
    pump_budget(1);                      /* exactly one pump, then park */
    a.join();
    b.join();
    moq_proxygen_wt_test_wait_sleeping = nullptr;
    WT_CHECK(a.rc == MOQ_OK);
    WT_CHECK(b.rc == MOQ_OK);
    {
        std::unique_lock<std::mutex> lk(p_mu);
        WT_CHECK(p_cv.wait_for(lk, BOUND,
            [passes] { return p_passes == passes + 1 && p_parked == 1; }));
    }

    pump_budget(-1);
    WT_CHECK(moq_proxygen_wt_managed_stop(m) == MOQ_OK);
    moq_proxygen_wt_managed_destroy(m);
}

/* -- stops: the second waits for the first ------------------------------- */

static int st_entries = 0;
static bool st_release = false;

static void stop_entered_hold(moq_proxygen_wt_managed_t *)
{
    std::unique_lock<std::mutex> lk(h_mu);
    int n = ++st_entries;
    h_cv.notify_all();
    if (n == 1) h_cv.wait(lk, [] { return st_release; });
}

static void test_concurrent_stop()
{
    p_budget = -1;
    FakeWebTransport fake;
    moq_proxygen_wt_managed_t *m = start(&fake);
    if (!m) return;
    st_entries = 0;
    st_release = false;
    moq_proxygen_wt_test_stop_entered = stop_entered_hold;

    call a, b;
    a.start([m]() { return moq_proxygen_wt_managed_stop(m); });
    {
        std::unique_lock<std::mutex> lk(h_mu);
        WT_CHECK(h_cv.wait_for(lk, BOUND, [] { return st_entries >= 1; }));
    }
    b.start([m]() { return moq_proxygen_wt_managed_stop(m); });
    /* b blocks behind a: it neither enters the teardown nor returns. */
    {
        std::unique_lock<std::mutex> lk(h_mu);
        (void)h_cv.wait_for(lk, HOLD, [] { return st_entries >= 2; });
    }
    WT_CHECK(!b.done.load());
    {
        std::lock_guard<std::mutex> lk(h_mu);
        WT_CHECK(st_entries == 1);
        st_release = true;
    }
    h_cv.notify_all();
    must_return(a, "first stop");
    must_return(b, "second stop");
    a.join();
    b.join();
    moq_proxygen_wt_test_stop_entered = nullptr;
    WT_CHECK(a.rc == MOQ_OK);
    WT_CHECK(b.rc == MOQ_OK);
    WT_CHECK(st_entries == 1);
    moq_proxygen_wt_managed_destroy(m);
}

/* No argument runs every row; one names a single row (stop, waiters, stops),
 * so a row that never returns cannot hide the others. */
int main(int argc, char **argv)
{
    const char *only = argc > 1 ? argv[1] : nullptr;
    auto run = [only](const char *name, void (*fn)()) {
        if (!only || std::strcmp(only, name) == 0) fn();
    };
    run("stop", test_stop_during_wait);
    run("waiters", test_two_waiters_one_mark);
    run("stops", test_concurrent_stop);
    if (g_fail == 0) { std::printf("PASS: proxygen_wt_managed_stop_wait\n"); return 0; }
    std::fprintf(stderr, "%d failure(s)\n", g_fail);
    return 1;
}
