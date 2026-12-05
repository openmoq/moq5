/*
 * Stream admission depends on retained bytes, not the number of priority
 * levels. Ranking may coalesce the least urgent keys at the transport's last
 * even level, but must not prevent a more urgent stream from starting.
 *
 * Rows: copy/rcbuf x 126/127 peers x shared/distinct keys, plus byte-cap
 * refusal, bare-FIN controls, one stream's share of the budget and the part
 * paced streams share. These
 * exercise the actual adapter queue; they do not model native transport flow
 * control or packet transmission.
 */
#include "moq_pq_send_queue.h"

#include <stdio.h>
#include <stdlib.h>
#include <string.h>

static unsigned failures;
static size_t live_bytes;
static uint8_t observed[1024];
static const uint8_t byte = 0x5a;

#define CHECK(expr) do { \
    if (!(expr)) { \
        fprintf(stderr, "FAIL line %d: %s\n", __LINE__, #expr); \
        failures++; \
    } \
} while (0)

static void *allocate(size_t n, void *ctx)
{
    (void)ctx;
    void *p = malloc(n);
    if (p) live_bytes += n;
    return p;
}

static void *resize(void *p, size_t old, size_t n, void *ctx)
{
    (void)ctx;
    void *r = realloc(p, n);
    if (r) live_bytes = live_bytes - old + n;
    return r;
}

static void release(void *p, size_t n, void *ctx)
{
    (void)ctx;
    if (p) { live_bytes -= n; free(p); }
}

static const moq_alloc_t alloc = {
    .alloc = allocate, .realloc = resize, .free = release,
};

static int apply(void *ctx, uint64_t sid, uint8_t priority)
{
    (void)ctx;
    if (sid >= sizeof(observed)) return -1;
    observed[sid] = priority;
    return 0;
}

static bool open_key(moq_pq_send_queue_t *q, uint64_t sid, uint32_t key)
{
    return moq_pq_send_queue_opened(q, sid) == 0 &&
           moq_pq_send_queue_set_key(q, sid, key) == 0;
}

static int push(moq_pq_send_queue_t *q, uint64_t sid, moq_rcbuf_t *buf)
{
    return buf ? moq_pq_send_queue_push_rcbuf(q, sid, buf, false) :
                 moq_pq_send_queue_push_copy(q, sid, &byte, 1, false);
}

static void row_admission(bool retained, unsigned peers, bool distinct)
{
    const unsigned before = failures;
    moq_pq_send_queue_t *q = moq_pq_send_queue_create(&alloc, 4096);
    moq_rcbuf_t *buf = NULL;
    CHECK(q != NULL);
    if (!q) goto done;
    if (retained) {
        CHECK(moq_rcbuf_create(&alloc, &byte, 1, &buf) == MOQ_OK);
        if (!buf) goto done;
    }
    memset(observed, 0xff, sizeof(observed));
    for (unsigned i = 0; i < peers; ++i) {
        const uint64_t sid = 4u * i + 3u;
        CHECK(open_key(q, sid, UINT32_C(0x80800001) + (distinct ? i : 0)));
        CHECK(push(q, sid, buf) == 1);
    }
    CHECK(moq_pq_send_queue_queued_bytes(q) == peers);
    CHECK(moq_pq_send_queue_apply_priorities(q, apply, NULL) == 0);
    const uint64_t urgent = 4u * peers + 3u;
    CHECK(open_key(q, urgent, UINT32_C(0x00800001)));
    CHECK(push(q, urgent, buf) == 1);
    CHECK(moq_pq_send_queue_queued_bytes(q) == peers + 1u);
    CHECK(moq_pq_send_queue_would_block_count(q) == 0);
    if (buf) CHECK(moq_rcbuf_refcount(buf) == peers + 2u);
    CHECK(moq_pq_send_queue_apply_priorities(q, apply, NULL) == 0);
    CHECK(observed[urgent] < observed[3]);
    for (unsigned i = 0; i < peers; ++i) {
        const uint64_t sid = 4u * i + 3u;
        CHECK((observed[sid] & 1u) == 0);
        if (i) {
            CHECK(observed[sid] >= observed[sid - 4]);
            if (!distinct) CHECK(observed[sid] == observed[sid - 4]);
        }
    }
    /* A queued stream can become more urgent without changing byte or
     * reference ownership, even when every native rank is occupied. */
    CHECK(moq_pq_send_queue_set_key(q, 3, 1) == 0);
    CHECK(moq_pq_send_queue_apply_priorities(q, apply, NULL) == 0);
    CHECK(observed[3] < observed[urgent]);
    CHECK(moq_pq_send_queue_queued_bytes(q) == peers + 1u);
    size_t nbytes = 0;
    bool fin = false, active = false;
    uint8_t out = 0;
    CHECK(moq_pq_send_queue_plan(q, urgent, 1, &nbytes, &fin, &active));
    CHECK(nbytes == 1 && !fin && !active);
    if (nbytes == 1) moq_pq_send_queue_commit(q, urgent, &out, nbytes);
    CHECK(out == byte);
    CHECK(!moq_pq_send_queue_has_data(q, urgent));
    if (buf) CHECK(moq_rcbuf_refcount(buf) == peers + 1u);
done:
    moq_pq_send_queue_destroy(q);
    if (buf) {
        CHECK(moq_rcbuf_refcount(buf) == 1);
        moq_rcbuf_decref(buf);
    }
    CHECK(live_bytes == 0);
    printf("admission retained=%u peers=%u distinct=%u failures=%u\n",
           retained, peers, distinct, failures - before);
}

static void row_byte_cap(bool retained)
{
    const unsigned before = failures;
    moq_pq_send_queue_t *q = moq_pq_send_queue_create(&alloc, 2);
    moq_rcbuf_t *buf = NULL;
    CHECK(q != NULL);
    if (!q) goto done;
    if (retained) {
        CHECK(moq_rcbuf_create(&alloc, &byte, 1, &buf) == MOQ_OK);
        if (!buf) goto done;
    }
    CHECK(open_key(q, 3, 20) && open_key(q, 7, 20) && open_key(q, 11, 1));
    CHECK(push(q, 3, buf) == 1 && push(q, 7, buf) == 1);
    CHECK(push(q, 11, buf) == 0);
    CHECK(moq_pq_send_queue_queued_bytes(q) == 2);
    CHECK(moq_pq_send_queue_would_block_count(q) == 1);
    if (buf) CHECK(moq_rcbuf_refcount(buf) == 3);
    /* FIN on an existing chunk needs no new marker. A fresh standalone FIN
     * consumes metadata capacity and must wait while the budget is full. */
    CHECK(moq_pq_send_queue_push_copy(q, 3, NULL, 0, true) == 1);
    CHECK(open_key(q, 15, 30));
    CHECK(moq_pq_send_queue_push_copy(q, 15, NULL, 0, true) == 0);
    moq_pq_send_queue_drop(q, 3);
    CHECK(moq_pq_send_queue_push_copy(q, 15, NULL, 0, true) == 1);
    CHECK(push(q, 11, buf) == 0);
    size_t nbytes = 0;
    bool fin = false, active = false;
    CHECK(moq_pq_send_queue_plan(q, 15, 1, &nbytes, &fin, &active));
    CHECK(nbytes == 0 && fin && !active);
    moq_pq_send_queue_commit(q, 15, NULL, 0);
    CHECK(!moq_pq_send_queue_has_data(q, 15));
    CHECK(push(q, 11, buf) == 1);
    CHECK(moq_pq_send_queue_queued_bytes(q) == 2);
    if (buf) CHECK(moq_rcbuf_refcount(buf) == 3);
done:
    moq_pq_send_queue_destroy(q);
    if (buf) {
        CHECK(moq_rcbuf_refcount(buf) == 1);
        moq_rcbuf_decref(buf);
    }
    CHECK(live_bytes == 0);
    printf("byte_cap retained=%u failures=%u\n", retained, failures - before);
}

static void row_fin_capacity(bool retained)
{
    const unsigned before = failures;
    moq_pq_send_queue_t *q = moq_pq_send_queue_create(&alloc, 4);
    moq_rcbuf_t *buf = NULL;
    CHECK(q != NULL);
    if (!q) goto done;
    if (retained) {
        CHECK(moq_rcbuf_create(&alloc, NULL, 0, &buf) == MOQ_OK);
        if (!buf) goto done;
    }
    for (unsigned i = 0; i < 5; ++i) {
        const uint64_t sid = 4u * i + 3u;
        CHECK(open_key(q, sid, 10));
        const int rc = retained ? moq_pq_send_queue_push_rcbuf(q, sid, buf, true)
                                : moq_pq_send_queue_push_copy(q, sid, NULL, 0, true);
        CHECK(rc == (i < 4 ? 1 : 0));
    }
    CHECK(moq_pq_send_queue_queued_bytes(q) == 0);
    if (buf) CHECK(moq_rcbuf_refcount(buf) == 1);
    const size_t held = live_bytes;
    for (unsigned i = 0; i < 10; ++i)
        CHECK(moq_pq_send_queue_push_copy(q, 19, NULL, 0, true) == 0);
    CHECK(live_bytes == held);
    moq_pq_send_queue_drop(q, 3);
    CHECK(moq_pq_send_queue_push_copy(q, 19, NULL, 0, true) == 1);
    CHECK(moq_pq_send_queue_truncate(q, 7, 0) == 0);
    CHECK(open_key(q, 23, 1));
    CHECK(moq_pq_send_queue_push_copy(q, 23, &byte, 1, false) == 1);
    CHECK(moq_pq_send_queue_push_copy(q, 27, &byte, 1, false) == 0);
done:
    moq_pq_send_queue_destroy(q);
    if (buf) moq_rcbuf_decref(buf);
    CHECK(live_bytes == 0);
    printf("fin_capacity retained=%u failures=%u\n", retained, failures - before);
}

static int push_n(moq_pq_send_queue_t *q, uint64_t sid, size_t n, bool retained)
{
    static uint8_t bytes[65536];
    memset(bytes, byte, sizeof(bytes));
    if (n > sizeof(bytes)) return -2;
    if (!retained) return moq_pq_send_queue_push_copy(q, sid, bytes, n, false);
    moq_rcbuf_t *buf = NULL;
    if (moq_rcbuf_create(&alloc, bytes, n, &buf) != MOQ_OK) return -2;
    const int rc = moq_pq_send_queue_push_rcbuf(q, sid, buf, false);
    moq_rcbuf_decref(buf);
    return rc;
}

/* Take `n` bytes of `sid`, as the transport does when it sends them. */
static void take(moq_pq_send_queue_t *q, uint64_t sid, size_t n)
{
    static uint8_t out[65536];
    size_t nbytes = 0;
    bool fin = false, active = false;
    CHECK(n <= sizeof(out));
    CHECK(moq_pq_send_queue_plan(q, sid, n, &nbytes, &fin, &active));
    CHECK(nbytes == n);
    moq_pq_send_queue_commit(q, sid, out, nbytes);
}

/* One stream holds at most a quarter of the budget, so a stream the
 * transport takes nothing from (its peer stopped reading) cannot hold the
 * whole budget and refuse every other stream. The refusal is the stream's
 * own: the budget is not spent, another stream is admitted, and a FIN still
 * goes onto the bytes the stream holds. A stream holding nothing takes its
 * first write whatever its size, as an empty budget does, and a stream the
 * transport takes bytes from again is admitted again. The default budget:
 * 128 KiB, a share of 32 KiB. */
static void row_stream_share(bool retained)
{
    const unsigned before = failures;
    moq_pq_send_queue_t *q = moq_pq_send_queue_create(&alloc, 0);
    CHECK(q != NULL);
    if (!q) goto done;
    CHECK(open_key(q, 3, 20) && open_key(q, 7, 20) && open_key(q, 11, 20));
    CHECK(push_n(q, 3, 30000, retained) == 1);
    CHECK(push_n(q, 3, 2768, retained) == 1);          /* 32768: the share */
    CHECK(push_n(q, 3, 1, retained) == 0);
    CHECK(!moq_pq_send_queue_budget_full(q));
    CHECK(moq_pq_send_queue_would_block_count(q) == 1);
    CHECK(push_n(q, 7, 30000, retained) == 1);
    CHECK(push_n(q, 11, 40000, retained) == 1);        /* first write: whole */
    CHECK(push_n(q, 11, 1, retained) == 0);
    CHECK(!moq_pq_send_queue_budget_full(q));
    CHECK(moq_pq_send_queue_queued_bytes(q) == 102768);
    take(q, 3, 3000);                                  /* 29768 held */
    CHECK(push_n(q, 3, 6000, retained) == 1);          /* crosses the share */
    CHECK(push_n(q, 3, 1, retained) == 0);
    CHECK(moq_pq_send_queue_push_copy(q, 3, NULL, 0, true) == 1);
    CHECK(moq_pq_send_queue_queued_bytes(q) == 105768);
    CHECK(moq_pq_send_queue_would_block_count(q) == 3);
done:
    moq_pq_send_queue_destroy(q);
    CHECK(live_bytes == 0);
    printf("stream_share retained=%u failures=%u\n", retained, failures - before);
}

/* A budget of four times the least share or less leaves each stream, paced
 * or not, the whole of it: one stream fills it, and only the budget
 * refuses. */
static void row_small_budget_share(bool retained)
{
    const unsigned before = failures;
    moq_pq_send_queue_t *q = moq_pq_send_queue_create(&alloc, 4096);
    CHECK(q != NULL);
    if (!q) goto done;
    CHECK(open_key(q, 3, 20) && open_key(q, 7, 20));
    CHECK(moq_pq_send_queue_set_paced(q, 3) == 0);
    CHECK(push_n(q, 3, 2000, retained) == 1);
    CHECK(push_n(q, 3, 2000, retained) == 1);
    CHECK(push_n(q, 3, 95, retained) == 1);            /* 4095 */
    CHECK(push_n(q, 3, 10, retained) == 1);            /* crosses the cap */
    CHECK(moq_pq_send_queue_budget_full(q));
    CHECK(push_n(q, 7, 1, retained) == 0);
    CHECK(moq_pq_send_queue_would_block_count(q) == 1);
done:
    moq_pq_send_queue_destroy(q);
    CHECK(live_bytes == 0);
    printf("small_budget_share retained=%u failures=%u\n", retained, failures - before);
}

/* Streams marked paced (FETCH responses and fills) hold at most half the
 * budget together, and one of them a quarter of that half. A paced stream's
 * write adding bytes is refused once it holds its share, or, even its
 * first, once paced streams hold their half; the budget is not spent then,
 * and an unmarked stream, whose share is larger, is still admitted. A mark
 * counts the bytes the stream already holds; bytes the transport takes and
 * a drop leave the half, and three paced streams at their share leave room
 * for a fourth. The default budget: 128 KiB, so 64 KiB for paced streams
 * and 16 KiB for one of them. */
static void row_paced_part(bool retained)
{
    const unsigned before = failures;
    moq_pq_send_queue_t *q = moq_pq_send_queue_create(&alloc, 0);
    CHECK(q != NULL);
    if (!q) goto done;
    for (uint64_t sid = 3; sid <= 23; sid += 4) CHECK(open_key(q, sid, 20));
    CHECK(push_n(q, 3, 16000, retained) == 1);
    CHECK(moq_pq_send_queue_set_paced(q, 3) == 0);     /* 16000 paced */
    CHECK(push_n(q, 3, 1000, retained) == 1);          /* crosses its share */
    CHECK(push_n(q, 3, 1, retained) == 0);
    CHECK(!moq_pq_send_queue_budget_full(q));
    CHECK(push_n(q, 19, 17000, retained) == 1);        /* unmarked */
    CHECK(push_n(q, 19, 1, retained) == 1);
    for (uint64_t sid = 7; sid <= 15; sid += 4) {
        CHECK(moq_pq_send_queue_set_paced(q, sid) == 0);
        CHECK(push_n(q, sid, 17000, retained) == 1);   /* 68000: crosses half */
    }
    CHECK(moq_pq_send_queue_set_paced(q, 23) == 0);
    CHECK(push_n(q, 23, 1, retained) == 0);            /* the half refuses */
    CHECK(!moq_pq_send_queue_budget_full(q));
    CHECK(push_n(q, 19, 1000, retained) == 1);
    take(q, 7, 17000);                                 /* three at 51000 */
    CHECK(push_n(q, 23, 1, retained) == 1);
    moq_pq_send_queue_drop(q, 11);                     /* 34001 */
    CHECK(moq_pq_send_queue_queued_bytes(q) == 17000 + 18001 + 17000 + 1);
    CHECK(moq_pq_send_queue_would_block_count(q) == 2);
done:
    moq_pq_send_queue_destroy(q);
    CHECK(live_bytes == 0);
    printf("paced_part retained=%u failures=%u\n", retained, failures - before);
}

int main(void)
{
    for (unsigned retained = 0; retained < 2; ++retained) {
        for (unsigned distinct = 0; distinct < 2; ++distinct) {
            row_admission(retained != 0, 126, distinct != 0);
            row_admission(retained != 0, 127, distinct != 0);
        }
        row_byte_cap(retained != 0);
        row_fin_capacity(retained != 0);
        row_stream_share(retained != 0);
        row_small_budget_share(retained != 0);
        row_paced_part(retained != 0);
    }
    printf("18 rows, failures=%u, live_bytes=%zu\n", failures, live_bytes);
    return failures ? 1 : 0;
}
