/*
 * The two moments at which an end can be cut short, on a facade stand-in.
 *
 * Sending: once a sender has ended something, moq_endpoint_drain holds its
 * success for the settle time after the flush, so that the close which usually
 * follows does not overtake the peer's reading. A drain with nothing ended, or
 * one after a settled end, does not wait.
 *
 * Receiving: a facade that reports its transport's end does so before the pump
 * cycle that hands over what the session still holds. Until that cycle, reads
 * are not over; without one, they are after a bounded wait. A media receiver
 * says so in all its polls and in its wait, which neither ends nor spins.
 */
#include "test_support.h"
#include "endpoint_internal.h"
#include <moq/endpoint.h>
#include <moq/media_receiver.h>
#include <moq/session.h>
#include <moq/sim.h>

#include <pthread.h>
#include <stdalign.h>
#include <stdatomic.h>
#include <stdint.h>
#include <string.h>
#include <time.h>

moq_endpoint_t *moq_endpoint_test_make_bare(void);
void moq_endpoint_test_free_bare(moq_endpoint_t *ep);
void moq_endpoint_test_pump_cycle(moq_endpoint_t *ep, moq_session_t *session,
                                  uint64_t now_us);
size_t moq_endpoint_test_probe_size(void);
moq_result_t moq_endpoint_test_install_probe(moq_endpoint_t *ep, void *storage,
                                             size_t size, int report);
void moq_endpoint_test_probe_set_terminal(void *probe, bool fatal, uint64_t code);
void moq_endpoint_test_probe_set_service(void *probe, void (*fn)(void *), void *ctx);
void moq_endpoint_test_probe_set_report(void *probe, int report);
uint64_t moq_endpoint_test_drain_req(moq_endpoint_t *ep);

enum { CLOSED = -3, PENDING = 0, DRAINED = 1 };   /* a facade's flush report */
#define SETTLE_MS 250u       /* as endpoint.h documents it */
#define LONG_US   5000000u

static int failures = 0;

typedef struct {
    alignas(max_align_t) unsigned char probe[512];
    moq_endpoint_t *ep;
    moq_simpair_t  *sp;
    int             cycles;
    int             close_at;       /* the transport ends on this cycle */
    int             drain_closed_at; /* only the facade's flush report does */
    int             busy_from, busy_to; /* cycles with new output to flush */
    int             interrupt_at;
} fix_t;

static uint64_t now_ms(void)
{
    struct timespec t;
    clock_gettime(CLOCK_MONOTONIC, &t);
    return (uint64_t)t.tv_sec * 1000u + (uint64_t)t.tv_nsec / 1000000u;
}
static void nap_ms(long ms)
{
    struct timespec t = { ms / 1000, (ms % 1000) * 1000000 };
    nanosleep(&t, NULL);
}

/* The managed loop: one pump cycle for each wait after a wake. */
static void cycle(void *ctx)
{
    fix_t *f = (fix_t *)ctx;
    f->cycles++;
    moq_endpoint_test_pump_cycle(f->ep, moq_simpair_client(f->sp), 1000);
    if (f->cycles == f->interrupt_at) moq_endpoint_set_interrupted(f->ep, true);
    if (f->cycles == f->drain_closed_at)
        moq_endpoint_test_probe_set_report(f->probe, CLOSED);
    if (f->busy_to)
        moq_endpoint_test_probe_set_report(f->probe,
            f->cycles >= f->busy_from && f->cycles < f->busy_to ? PENDING : DRAINED);
    if (f->cycles == f->close_at)
        moq_endpoint_test_probe_set_terminal(f->probe, true, 0);
    nap_ms(2);
    moq_endpoint_wake(f->ep);   /* a loop that keeps turning by itself */
}

static bool make(fix_t *f)
{
    memset(f, 0, sizeof(*f));
    moq_simpair_cfg_t cfg = MOQ_SIMPAIR_CFG_INIT;
    cfg.alloc = moq_alloc_default();
    MOQ_TEST_CHECK(moq_simpair_create(&cfg, &f->sp) == MOQ_OK);
    if (!f->sp) return false;
    moq_simpair_start(f->sp);
    (void)moq_simpair_run_until_quiescent(f->sp, 64, NULL);
    f->ep = moq_endpoint_test_make_bare();
    MOQ_TEST_CHECK(moq_endpoint_test_probe_size() <= sizeof(f->probe));
    MOQ_TEST_CHECK(moq_endpoint_test_install_probe(f->ep, f->probe,
                       sizeof(f->probe), DRAINED) == MOQ_OK);
    moq_endpoint_test_probe_set_service(f->probe, cycle, f);
    moq_endpoint_test_pump_cycle(f->ep, moq_simpair_client(f->sp), 1000);
    MOQ_TEST_CHECK(moq_endpoint_state(f->ep) == MOQ_ENDPOINT_ESTABLISHED);
    return true;
}
static void unmake(fix_t *f)
{
    moq_endpoint_test_free_bare(f->ep);
    moq_simpair_destroy(f->sp);
}
static uint64_t drain_ms(fix_t *f, uint64_t timeout_us, moq_result_t want)
{
    uint64_t t = now_ms();
    MOQ_TEST_CHECK_EQ_INT((int)moq_endpoint_drain(f->ep, timeout_us), (int)want);
    return now_ms() - t;
}

static void drain_settles_an_end_once(void)
{
    fix_t f;
    if (!make(&f)) return;
    MOQ_TEST_CHECK(drain_ms(&f, LONG_US, MOQ_OK) < SETTLE_MS);   /* nothing ended */
    moq_endpoint_note_end(f.ep);
    MOQ_TEST_CHECK(drain_ms(&f, LONG_US, MOQ_OK) >= SETTLE_MS - 1);
    MOQ_TEST_CHECK(drain_ms(&f, LONG_US, MOQ_OK) < SETTLE_MS);
    moq_endpoint_note_end(f.ep);                       /* another end, again */
    MOQ_TEST_CHECK(drain_ms(&f, LONG_US, MOQ_OK) >= SETTLE_MS - 1);
    unmake(&f);
}

/* The caller's bound ends it first: not a success yet. A caller draining in
 * slices has the whole of it between them, and once. */
static void drain_settles_across_slices(void)
{
    fix_t f;
    if (!make(&f)) return;
    moq_endpoint_note_end(f.ep);
    uint64_t t = now_ms();
    int slices = 1;
    while (slices < 100 && moq_endpoint_drain(f.ep, 50000) == MOQ_DONE) slices++;
    MOQ_TEST_CHECK(slices > 2 && slices < 100);
    MOQ_TEST_CHECK(now_ms() - t >= SETTLE_MS - 1);
    MOQ_TEST_CHECK(now_ms() - t < 4 * SETTLE_MS);
    MOQ_TEST_CHECK(drain_ms(&f, 50000, MOQ_OK) < 50);
    unmake(&f);
}

static atomic_bool g_owed;
static void quiet_pump(moq_endpoint_t *ep, moq_session_t *s, uint64_t now, void *ctx)
{ (void)ep; (void)s; (void)now; (void)ctx; }
static bool owed(void *ctx) { (void)ctx; return atomic_load(&g_owed); }

/* Output queued between two slices, which the facade does not know of yet and
 * so still reports all flushed: the next slice asks afresh and waits for it,
 * however long the end before it has had. */
static void slices_do_not_skip_new_output(void)
{
    fix_t f;
    if (!make(&f)) return;
    moq_endpoint_hook_ops_t ops;
    memset(&ops, 0, sizeof(ops));
    ops.pump = quiet_pump;
    ops.has_pending_output = owed;
    atomic_store(&g_owed, false);
    MOQ_TEST_CHECK(moq_endpoint_attach_hook(f.ep, MOQ_ENDPOINT_HOOK_SENDER,
                                            &ops, NULL) == MOQ_OK);
    moq_endpoint_note_end(f.ep);
    MOQ_TEST_CHECK_EQ_INT((int)moq_endpoint_drain(f.ep, 50000), (int)MOQ_DONE);
    uint64_t asked = moq_endpoint_test_drain_req(f.ep);
    atomic_store(&g_owed, true);
    nap_ms(SETTLE_MS);
    MOQ_TEST_CHECK_EQ_INT((int)moq_endpoint_drain(f.ep, 100000), (int)MOQ_DONE);
    MOQ_TEST_CHECK_EQ_U64(moq_endpoint_test_drain_req(f.ep), asked + 1);
    atomic_store(&g_owed, false);
    (void)drain_ms(&f, LONG_US, MOQ_OK);
    moq_endpoint_detach_hook(f.ep, MOQ_ENDPOINT_HOOK_SENDER, NULL);
    unmake(&f);
}

/* New output while it settles is given the whole time again. */
static void drain_settles_after_the_last_output(void)
{
    fix_t f;
    if (!make(&f)) return;
    moq_endpoint_note_end(f.ep);
    f.busy_from = 40;
    f.busy_to = 60;
    uint64_t t = now_ms();
    MOQ_TEST_CHECK_EQ_INT((int)moq_endpoint_drain(f.ep, 50000), (int)MOQ_DONE);
    while (f.cycles < f.busy_to) cycle(&f);
    uint64_t busy_end = now_ms();
    MOQ_TEST_CHECK(busy_end > t);
    f.busy_to = 0;
    moq_endpoint_test_probe_set_report(f.probe, PENDING);
    MOQ_TEST_CHECK_EQ_INT((int)moq_endpoint_drain(f.ep, 5000), (int)MOQ_DONE);
    moq_endpoint_test_probe_set_report(f.probe, DRAINED);
    MOQ_TEST_CHECK(drain_ms(&f, LONG_US, MOQ_OK) >= SETTLE_MS - 1);
    unmake(&f);
}

/* The peer closes while it settles: everything was flushed. Before that, a
 * close is still a failed drain. The interrupt latch wins over the wait. */
static void drain_settle_ends_early(void)
{
    fix_t f;
    if (!make(&f)) return;
    moq_endpoint_note_end(f.ep);
    f.close_at = 8;
    MOQ_TEST_CHECK(drain_ms(&f, LONG_US, MOQ_OK) < SETTLE_MS);
    MOQ_TEST_CHECK_EQ_INT((int)moq_endpoint_drain(f.ep, LONG_US), (int)MOQ_ERR_CLOSED);
    unmake(&f);
    /* The same when the flush report says it before the closed state does. */
    if (!make(&f)) return;
    moq_endpoint_note_end(f.ep);
    f.drain_closed_at = 8;
    MOQ_TEST_CHECK(drain_ms(&f, LONG_US, MOQ_OK) < SETTLE_MS);
    unmake(&f);
    if (!make(&f)) return;
    moq_endpoint_note_end(f.ep);
    f.interrupt_at = 8;
    MOQ_TEST_CHECK(drain_ms(&f, LONG_US, MOQ_ERR_INTERRUPTED) < SETTLE_MS);
    unmake(&f);
}

static void reads_end_with_the_last_cycle(void)
{
    fix_t f;
    if (!make(&f)) return;
    MOQ_TEST_CHECK(!moq_endpoint_reads_over(f.ep));
    moq_endpoint_test_probe_set_terminal(f.probe, true, 0);
    MOQ_TEST_CHECK(moq_endpoint_is_closed(f.ep));
    MOQ_TEST_CHECK(!moq_endpoint_reads_over(f.ep));
    MOQ_TEST_CHECK(moq_session_on_transport_close(moq_simpair_client(f.sp), 0,
                                                  1000) == MOQ_OK);
    moq_endpoint_test_pump_cycle(f.ep, moq_simpair_client(f.sp), 1000);
    MOQ_TEST_CHECK(moq_endpoint_reads_over(f.ep));
    unmake(&f);
    /* No further cycle comes: over after a bounded wait, not before. */
    if (!make(&f)) return;
    moq_endpoint_test_probe_set_terminal(f.probe, true, 0);
    uint64_t t = now_ms();
    while (!moq_endpoint_reads_over(f.ep) && now_ms() - t < 5000u) nap_ms(10);
    MOQ_TEST_CHECK(moq_endpoint_reads_over(f.ep));
    MOQ_TEST_CHECK(now_ms() - t >= 500u && now_ms() - t < 5000u);
    unmake(&f);
}

typedef struct { fix_t *f; } last_t;
static void *last_cycle(void *arg)
{
    fix_t *f = ((last_t *)arg)->f;
    nap_ms(50);
    (void)moq_session_on_transport_close(moq_simpair_client(f->sp), 0, 1000);
    moq_endpoint_test_pump_cycle(f->ep, moq_simpair_client(f->sp), 1000);
    return NULL;
}

static void receiver_polls(moq_media_receiver_t *r, moq_result_t want)
{
    moq_media_object_t obj;
    moq_media_track_event_t ev;
    moq_media_sap_record_t sap;
    moq_media_timeline_record_t tl;
    moq_media_event_object_t eo;
    MOQ_TEST_CHECK_EQ_INT((int)moq_media_receiver_poll_object(r, &obj, sizeof(obj)), (int)want);
    MOQ_TEST_CHECK_EQ_INT((int)moq_media_receiver_poll_track(r, &ev, sizeof(ev)), (int)want);
    MOQ_TEST_CHECK_EQ_INT((int)moq_media_receiver_poll_sap(r, &sap, sizeof(sap)), (int)want);
    MOQ_TEST_CHECK_EQ_INT((int)moq_media_receiver_poll_media_timeline(r, &tl, sizeof(tl)), (int)want);
    MOQ_TEST_CHECK_EQ_INT((int)moq_media_receiver_poll_event(r, &eo, sizeof(eo)), (int)want);
}

/* The usual loop is poll, then wait: between the transport's end and the last
 * cycle neither may say CLOSED, and the wait takes its time. */
static void receiver_reads_to_the_last_cycle(void)
{
    fix_t f;
    if (!make(&f)) return;
    moq_bytes_t ns[] = { { (const uint8_t *)"live", 4 } };
    moq_media_receiver_cfg_t cfg;
    moq_media_receiver_cfg_init_live(&cfg);
    cfg.namespace_ = (moq_namespace_t){ ns, 1 };
    moq_media_receiver_t *r = NULL;
    MOQ_TEST_CHECK(moq_media_receiver_attach(f.ep, &cfg, &r) == MOQ_OK);
    if (r) {
        moq_endpoint_test_probe_set_service(f.probe, NULL, NULL);
        moq_endpoint_test_probe_set_terminal(f.probe, true, 0);
        receiver_polls(r, MOQ_DONE);
        uint64_t t = now_ms();
        MOQ_TEST_CHECK_EQ_INT((int)moq_media_receiver_wait(r, 30000), (int)MOQ_DONE);
        MOQ_TEST_CHECK(now_ms() - t >= 29);
        last_t last = { &f };
        pthread_t th;
        MOQ_TEST_CHECK(pthread_create(&th, NULL, last_cycle, &last) == 0);
        t = now_ms();
        moq_result_t rc;
        while ((rc = moq_media_receiver_wait(r, LONG_US)) == MOQ_OK) {
            moq_media_track_event_t ev;
            while (moq_media_receiver_poll_track(r, &ev, sizeof(ev)) == MOQ_OK) {}
        }
        MOQ_TEST_CHECK_EQ_INT((int)rc, (int)MOQ_ERR_CLOSED);
        MOQ_TEST_CHECK(now_ms() - t >= 40 && now_ms() - t < 900);
        pthread_join(th, NULL);
        receiver_polls(r, MOQ_ERR_CLOSED);
        moq_media_receiver_destroy(r);
    }
    unmake(&f);
}

int main(void)
{
    drain_settles_an_end_once();
    drain_settles_across_slices();
    slices_do_not_skip_new_output();
    drain_settles_after_the_last_output();
    drain_settle_ends_early();
    reads_end_with_the_last_cycle();
    receiver_reads_to_the_last_cycle();
    MOQ_TEST_PASS("endpoint_end_settle");
    return failures != 0;
}
