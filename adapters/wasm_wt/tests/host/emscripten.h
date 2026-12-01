#ifndef MOQ_WASM_WT_TEST_HOST_EMSCRIPTEN_H
#define MOQ_WASM_WT_TEST_HOST_EMSCRIPTEN_H

/* Host stand-in for <emscripten.h>, with only what wasm_wt_managed.c uses,
 * so the facade builds and runs natively under test_wasm_wt_facade. */

#define EMSCRIPTEN_KEEPALIVE

/* The page's monotonic clock in milliseconds: the test's own clock. */
double emscripten_get_now(void);

#endif /* MOQ_WASM_WT_TEST_HOST_EMSCRIPTEN_H */
