/*
 * Private test seam for the managed proxygen facade's pump scheduler. Exists
 * ONLY in a build with MOQ_PROXYGEN_WT_TESTING defined (the scheduler test
 * recompiles wt_managed.cpp with it). NEVER compiled into the shipped adapter
 * and never exported.
 *
 * Starts a managed facade whose network thread, instead of dialing, builds a
 * real libmoq session + attach Adapter over the caller's (fake) WebTransport and
 * then drives the PRODUCTION pump_once/schedule_pump_soon loop. The WebTransport
 * must outlive the facade (the normal stop/destroy tears the adapter down first).
 * Returns the started facade (use the public stop/destroy), or nullptr on error.
 */
#ifndef MOQ_PROXYGEN_WT_MANAGED_TESTING_H
#define MOQ_PROXYGEN_WT_MANAGED_TESTING_H

#include <moq/proxygen_wt_managed.h>

namespace proxygen { class WebTransport; }

moq_proxygen_wt_managed_t *moq_proxygen_wt_test_start(
    const moq_proxygen_wt_managed_cfg_t *cfg, proxygen::WebTransport *fake_wt);

/* Serial test-only probe. Set before public create(), read after stop().
 * Captures the actual transport after installation in connect_coro and stops
 * before QUIC start or H3 session construction. No DNS lookup with numeric host. */
struct moq_proxygen_keepalive_probe {
    bool observed = false;
    bool enabled = false;
    uint64_t interval_ms = 0;
    uint64_t bidi = 0, uni = 0;
    bool datagrams = false, drop_old = false;
};
void moq_proxygen_wt_test_set_keepalive_probe(moq_proxygen_keepalive_probe *probe);

/* Interleaving hooks, process-wide; nullptr (the default) is off. Each runs on
 * the calling thread: stop_entered inside the stop() that will join, holding
 * the facade's stop lock, before it asks the thread to stop; wait_sleeping
 * inside wait(), holding the facade's wait lock, when the wait has found
 * nothing to return for and is about to sleep. */
extern void (*moq_proxygen_wt_test_stop_entered)(moq_proxygen_wt_managed_t *m);
extern void (*moq_proxygen_wt_test_wait_sleeping)(moq_proxygen_wt_managed_t *m);

#endif
