#ifndef MOQ_WASM_WT_JS_H
#define MOQ_WASM_WT_JS_H

/*
 * The boundary between moq_wasm_wt_managed (C) and its browser side
 * (wasm_wt_browser.js). Private: nothing outside this adapter calls these.
 *
 * moq_wasm_wt_js_* are implemented in JavaScript and called from C.
 * moq_wasm_wt_on_* and the other entry points below are implemented in C and
 * called from JavaScript, always on the page's one thread and never from
 * inside a moq_wasm_wt_js_* call. Stream ids are opaque keys that
 * JavaScript assigns, unique for the connection and never reused.
 */

#include <moq/wasm_wt_managed.h>

#include <stdint.h>

#ifdef __cplusplus
extern "C" {
#endif

/* -- Implemented in JavaScript -------------------------------------- */

int  moq_wasm_wt_js_supported(void);
void moq_wasm_wt_js_connect(moq_wasm_wt_managed_t *m, const char *url, const char *protocols);
/* Starts creating an outgoing stream (bidi: bidirectional) and returns the id
 * of this call. The result arrives later through moq_wasm_wt_on_stream_created
 * or moq_wasm_wt_on_stream_create_failed with that id. */
int  moq_wasm_wt_js_create_stream(moq_wasm_wt_managed_t *m, int bidi);
/* Hands a write to stream `id`, all or nothing. A write that is taken has
 * its bytes copied before the call returns. */
enum {
    MOQ_WASM_WT_JS_WRITE_OK   = 0,   /* taken, behind the stream's earlier writes */
    MOQ_WASM_WT_JS_WRITE_FULL = 1,   /* nothing taken: the stream's queue is at its
                                      * bound; moq_wasm_wt_on_writable follows */
    MOQ_WASM_WT_JS_WRITE_GONE = 2    /* nothing taken: our half of the stream has
                                      * ended or failed */
};
int  moq_wasm_wt_js_write(moq_wasm_wt_managed_t *m, int id, const uint8_t *p, int len, int fin);
void moq_wasm_wt_js_reset(moq_wasm_wt_managed_t *m, int id, int code);
void moq_wasm_wt_js_stop(moq_wasm_wt_managed_t *m, int id, int code);
void moq_wasm_wt_js_datagram(moq_wasm_wt_managed_t *m, const uint8_t *p, int len);
int  moq_wasm_wt_js_datagram_max(moq_wasm_wt_managed_t *m);
/* Closes the session with a 32-bit application error code. */
void moq_wasm_wt_js_close(moq_wasm_wt_managed_t *m, int code);
void moq_wasm_wt_js_schedule(moq_wasm_wt_managed_t *m, double delay_ms);
void moq_wasm_wt_js_release(moq_wasm_wt_managed_t *m);

/* -- Implemented in C, called from JavaScript ----------------------- */

uint8_t *moq_wasm_wt_alloc(int n);
void     moq_wasm_wt_free(uint8_t *p);
void moq_wasm_wt_on_ready(moq_wasm_wt_managed_t *m, const char *protocol, int datagrams);
void moq_wasm_wt_on_failed(moq_wasm_wt_managed_t *m, int code);
void moq_wasm_wt_on_closed(moq_wasm_wt_managed_t *m, int code, int clean);
int  moq_wasm_wt_on_stream_created(moq_wasm_wt_managed_t *m, int id, int bidi);
void moq_wasm_wt_on_stream_create_failed(moq_wasm_wt_managed_t *m, int id, int bidi, int retryable);
int  moq_wasm_wt_on_stream_bytes(moq_wasm_wt_managed_t *m, int id, int kind,
                                 const uint8_t *d, int n, int fin);
void moq_wasm_wt_on_stream_reset(moq_wasm_wt_managed_t *m, int id, int code);
void moq_wasm_wt_on_stream_stop(moq_wasm_wt_managed_t *m, int id, int code);
void moq_wasm_wt_on_stream_terminal(moq_wasm_wt_managed_t *m, int id);
void moq_wasm_wt_on_writable(moq_wasm_wt_managed_t *m);
void moq_wasm_wt_on_datagram(moq_wasm_wt_managed_t *m, const uint8_t *d, int n);
int  moq_wasm_wt_stream_pending(moq_wasm_wt_managed_t *m, int id);
void moq_wasm_wt_on_timer(moq_wasm_wt_managed_t *m);

#ifdef __cplusplus
}
#endif

#endif /* MOQ_WASM_WT_JS_H */
