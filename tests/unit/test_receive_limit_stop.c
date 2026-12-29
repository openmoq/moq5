/* A subgroup this side stops for a receive limit is reported to the
 * application once, as a subgroup the peer reset is, with the cause saying
 * whose doing it was; and an application that is only behind loses nothing:
 * the stream waits for it. */
#include "test_session_support.h"

typedef struct {
    test_alloc_state_t as;
    moq_alloc_t alloc;
    moq_session_t *c, *sv;
    moq_subgroup_handle_t sg;
    moq_subscription_t ss;   /* the publisher's side */
    moq_stream_ref_t ref;
    uint8_t wire[8192];
    size_t len;
} fix_t;

/* Everything the publisher queued for the stream, as one run of bytes. */
static void capture(fix_t *f)
{
    moq_action_t a;
    f->len = 0;
    while (moq_session_poll_actions(f->sv, &a, 1) == 1) {
        if (a.kind == MOQ_ACTION_SEND_DATA) {
            memcpy(f->wire + f->len, a.u.send_data.header, a.u.send_data.header_len);
            f->len += a.u.send_data.header_len;
            if (a.u.send_data.payload) {
                size_t n = moq_rcbuf_len(a.u.send_data.payload);
                memcpy(f->wire + f->len, moq_rcbuf_data(a.u.send_data.payload), n);
                f->len += n;
            }
        }
        moq_action_cleanup(&a);
    }
}

static void write_n(fix_t *f, uint64_t id, size_t n)
{
    static const uint8_t bytes[4096];
    moq_rcbuf_t *p = NULL;
    moq_rcbuf_create(&f->alloc, bytes, n, &p);
    (void)moq_session_write_object(f->sv, f->sg, id, p, 0);
    moq_rcbuf_decref(p);
}

static int setup(fix_t *f, uint32_t budget, uint32_t max_object,
                 uint32_t max_events, bool streaming)
{
    int failures = 0;
    memset(f, 0, sizeof(*f));
    f->alloc = test_allocator(&f->as);
    f->ref = moq_stream_ref_from_u64(0xA1);
    moq_session_cfg_t x = MOQ_SESSION_CFG_INIT;
    x.max_receive_buffer_bytes = budget;
    x.max_object_payload_size = max_object;
    x.max_events = max_events;
    x.streaming_objects = streaming;
    establish_pair(&f->alloc, 10, 10, &f->c, &f->sv, &x, NULL);
    moq_bytes_t parts[] = { MOQ_BYTES_LITERAL("live") };
    moq_subscribe_cfg_t sc;
    moq_subscribe_cfg_init(&sc);
    sc.track_namespace = (moq_namespace_t){ parts, 1 };
    sc.track_name = MOQ_BYTES_LITERAL("video");
    moq_subscription_t sub;
    MOQ_TEST_CHECK(moq_session_subscribe(f->c, &sc, 0, &sub) == MOQ_OK);
    pump_actions_to_peer(f->c, f->sv, 0);
    moq_event_t ev;
    MOQ_TEST_CHECK(moq_session_poll_events(f->sv, &ev, 1) == 1);
    moq_accept_subscribe_cfg_t acc;
    moq_accept_subscribe_cfg_init(&acc);
    moq_subscription_t ss = ev.u.subscribe_request.sub;
    f->ss = ss;
    MOQ_TEST_CHECK(moq_session_accept_subscribe(f->sv, ss, &acc, 0) == MOQ_OK);
    pump_actions_to_peer(f->sv, f->c, 0);
    MOQ_TEST_CHECK(moq_session_poll_events(f->c, &ev, 1) == 1);
    MOQ_TEST_CHECK(ev.kind == MOQ_EVENT_SUBSCRIBE_OK);
    moq_subgroup_cfg_t g;
    moq_subgroup_cfg_init(&g);
    g.group_id = 7;
    MOQ_TEST_CHECK(moq_session_open_subgroup(f->sv, ss, &g, 0, &f->sg) == MOQ_OK);
    return failures;
}

static int teardown(fix_t *f)
{
    int failures = 0;
    moq_session_destroy(f->c);
    moq_session_destroy(f->sv);
    MOQ_TEST_CHECK(f->as.balance == 0);
    return failures;
}

static moq_result_t deliver(fix_t *f, size_t from, size_t to)
{
    return moq_session_on_data_bytes(f->c, f->ref, f->wire + from, to - from,
                                     false, 0);
}

static moq_result_t drive(fix_t *f)
{
    return moq_session_on_data_bytes(f->c, f->ref, NULL, 0, false, 0);
}

/* The next event is the subgroup's end, with this cause, code and last
 * complete Object (-1: none). */
static int expect_end(fix_t *f, moq_subgroup_reset_cause_t cause,
                      uint64_t code, int last)
{
    int failures = 0;
    moq_event_t ev;
    memset(&ev, 0, sizeof(ev));
    size_t n = moq_session_poll_events(f->c, &ev, 1);
    MOQ_TEST_CHECK(n == 1);
    if (n != 1) return failures;
    MOQ_TEST_CHECK(ev.kind == MOQ_EVENT_SUBGROUP_RESET);
    if (ev.kind == MOQ_EVENT_SUBGROUP_RESET) {
        const moq_subgroup_reset_event_t *r = &ev.u.subgroup_reset;
        MOQ_TEST_CHECK(ev.detail_size >=
            offsetof(moq_subgroup_reset_event_t, cause) + sizeof(r->cause));
        MOQ_TEST_CHECK(r->cause == cause);
        MOQ_TEST_CHECK(r->error_code == code);
        MOQ_TEST_CHECK(r->group_id == 7);
        MOQ_TEST_CHECK(r->has_last_object == (last >= 0));
        if (last >= 0) MOQ_TEST_CHECK(r->last_object_id == (uint64_t)last);
    }
    moq_event_cleanup(&ev);
    return failures;
}

static int expect_object(fix_t *f, uint64_t id)
{
    int failures = 0;
    moq_event_t ev;
    memset(&ev, 0, sizeof(ev));
    size_t n = moq_session_poll_events(f->c, &ev, 1);
    MOQ_TEST_CHECK(n == 1);
    if (n != 1) return failures;
    MOQ_TEST_CHECK(ev.kind == MOQ_EVENT_OBJECT_RECEIVED);
    if (ev.kind == MOQ_EVENT_OBJECT_RECEIVED)
        MOQ_TEST_CHECK(ev.u.object_received.object_id == id);
    moq_event_cleanup(&ev);
    return failures;
}

static int expect_no_event(fix_t *f)
{
    int failures = 0;
    moq_event_t ev;
    MOQ_TEST_CHECK(moq_session_poll_events(f->c, &ev, 1) == 0);
    return failures;
}

/* How many STOPs are queued; each must say CANCELLED. */
static int stops(fix_t *f, int want)
{
    int failures = 0, n = 0;
    moq_action_t a;
    while (moq_session_poll_actions(f->c, &a, 1) == 1) {
        if (a.kind == MOQ_ACTION_STOP_DATA) {
            n++;
            MOQ_TEST_CHECK(a.u.stop_data.error_code == MOQ_STREAM_ERROR_CANCELLED);
        }
        moq_action_cleanup(&a);
    }
    MOQ_TEST_CHECK(n == want);
    return failures;
}

#define MANY 48
#define MANY_OBJS 3

/* MANY subgroups under one budget, delivered in turn as a transport does,
 * while the application polls nothing until every stream is refused or whole
 * and then reads normally. `budget` for all of them: every Object arrives and
 * nothing is stopped. Too little: each subgroup is whole, or its end is
 * reported once. */
static int many_streams(uint32_t budget, bool ample)
{
    int failures = 0;
    fix_t f;
    static uint8_t wire[MANY][2048];
    size_t len[MANY] = {0}, at[MANY] = {0};
    bool blocked[MANY] = {false};
    int got[MANY] = {0}, ended[MANY] = {0};
    failures += setup(&f, budget, 1024, 256, false);
    moq_subscription_t ss = f.ss;
    capture(&f);   /* the stream setup() opened: not one of these */
    for (int i = 0; i < MANY; i++) {
        moq_subgroup_cfg_t g;
        moq_subgroup_cfg_init(&g);
        g.group_id = 100 + (uint64_t)i;
        MOQ_TEST_CHECK(moq_session_open_subgroup(f.sv, ss, &g, 0, &f.sg) == MOQ_OK);
        for (uint64_t o = 0; o < MANY_OBJS; o++) {
            write_n(&f, o, 400);
            size_t before = len[i];
            capture(&f);
            MOQ_TEST_CHECK(before + f.len <= sizeof(wire[i]));
            memcpy(wire[i] + before, f.wire, f.len);
            len[i] += f.len;
        }
    }
    bool reading = false;
    for (int round = 0; round < 4000; round++) {
        bool moved = false;
        for (int i = 0; i < MANY; i++) {
            size_t n = blocked[i] ? 0 : len[i] - at[i];
            if (!blocked[i] && n == 0) continue;
            if (n > 100) n = 100;
            moq_result_t rc = moq_session_on_data_bytes(f.c,
                moq_stream_ref_from_u64(0x1000 + (uint64_t)i),
                n ? wire[i] + at[i] : NULL, n, false, 0);
            MOQ_TEST_CHECK(rc == MOQ_OK || rc == MOQ_ERR_WOULD_BLOCK);
            at[i] += n;
            if (n || rc == MOQ_OK) moved = true;
            blocked[i] = rc == MOQ_ERR_WOULD_BLOCK;
        }
        if (!moved) reading = true;
        moq_event_t ev;
        while (reading && moq_session_poll_events(f.c, &ev, 1) == 1) {
            moved = true;
            if (ev.kind == MOQ_EVENT_OBJECT_RECEIVED) {
                int i = (int)(ev.u.object_received.group_id - 100);
                MOQ_TEST_CHECK(ev.u.object_received.object_id == (uint64_t)got[i]);
                MOQ_TEST_CHECK(ended[i] == 0);
                got[i]++;
            } else if (ev.kind == MOQ_EVENT_SUBGROUP_RESET) {
                MOQ_TEST_CHECK(ev.u.subgroup_reset.cause ==
                               MOQ_SUBGROUP_RESET_LOCAL_STOP);
                ended[ev.u.subgroup_reset.group_id - 100]++;
            }
            moq_event_cleanup(&ev);
        }
        if (reading && !moved) break;
        moq_action_t a;
        while (moq_session_poll_actions(f.c, &a, 1) == 1) moq_action_cleanup(&a);
    }
    int stopped = 0;
    for (int i = 0; i < MANY; i++) {
        MOQ_TEST_CHECK(at[i] == len[i] && !blocked[i]);
        MOQ_TEST_CHECK(ended[i] ? ended[i] == 1 && got[i] < MANY_OBJS
                                : got[i] == MANY_OBJS);
        stopped += ended[i];
    }
    MOQ_TEST_CHECK(ample ? stopped == 0 : stopped > 0);
    failures += teardown(&f);
    return failures;
}

int main(void)
{
    int failures = 0;
    fix_t f;

    failures += many_streams(128 * 1024, true);
    failures += many_streams(48 * 1024, true);
    failures += many_streams(8 * 1024, false);

    /* An object over max_object_payload_size, after one that fits. */
    failures += setup(&f, 4096, 256, 16, false);
    write_n(&f, 0, 64);
    write_n(&f, 1, 300);
    capture(&f);
    MOQ_TEST_CHECK(deliver(&f, 0, f.len) == MOQ_OK);
    failures += expect_object(&f, 0);
    failures += expect_end(&f, MOQ_SUBGROUP_RESET_LOCAL_STOP,
                           MOQ_STREAM_ERROR_CANCELLED, 0);
    failures += expect_no_event(&f);
    failures += stops(&f, 1);
    /* What the peer still sends, and its answer to the STOP, say no more. */
    MOQ_TEST_CHECK(deliver(&f, 0, 32) == MOQ_OK);
    MOQ_TEST_CHECK(moq_session_on_data_reset(f.c, f.ref, 0x5, 0) == MOQ_OK);
    failures += expect_no_event(&f);
    failures += teardown(&f);

    /* An object the receive budget cannot take, with nothing to wait for. */
    failures += setup(&f, 512, 4096, 16, false);
    write_n(&f, 0, 1000);
    capture(&f);
    MOQ_TEST_CHECK(deliver(&f, 0, 100) == MOQ_OK);
    failures += expect_end(&f, MOQ_SUBGROUP_RESET_LOCAL_STOP,
                           MOQ_STREAM_ERROR_CANCELLED, -1);
    failures += expect_no_event(&f);
    failures += stops(&f, 1);
    failures += teardown(&f);

    /* The same in a first delivery that is itself over the budget: the
     * stream's header is still read. */
    failures += setup(&f, 512, 4096, 16, false);
    write_n(&f, 0, 1000);
    capture(&f);
    MOQ_TEST_CHECK(deliver(&f, 0, f.len) == MOQ_OK);
    failures += expect_end(&f, MOQ_SUBGROUP_RESET_LOCAL_STOP,
                           MOQ_STREAM_ERROR_CANCELLED, -1);
    failures += stops(&f, 1);
    failures += teardown(&f);

    /* A full event queue: the report waits for room, and the STOP for the
     * report. */
    failures += setup(&f, 4096, 256, 1, false);
    write_n(&f, 0, 64);
    write_n(&f, 1, 300);
    capture(&f);
    MOQ_TEST_CHECK(deliver(&f, 0, f.len) == MOQ_ERR_WOULD_BLOCK);
    failures += stops(&f, 0);
    MOQ_TEST_CHECK(drive(&f) == MOQ_ERR_WOULD_BLOCK);
    failures += expect_object(&f, 0);
    MOQ_TEST_CHECK(drive(&f) == MOQ_OK);
    failures += expect_end(&f, MOQ_SUBGROUP_RESET_LOCAL_STOP,
                           MOQ_STREAM_ERROR_CANCELLED, 0);
    failures += expect_no_event(&f);
    failures += stops(&f, 1);
    failures += teardown(&f);

    /* The peer resets while the report waits: one end, the peer's. */
    failures += setup(&f, 4096, 256, 1, false);
    write_n(&f, 0, 64);
    write_n(&f, 1, 300);
    capture(&f);
    MOQ_TEST_CHECK(deliver(&f, 0, f.len) == MOQ_ERR_WOULD_BLOCK);
    MOQ_TEST_CHECK(moq_session_on_data_reset(f.c, f.ref, 0x5, 0) ==
                   MOQ_ERR_WOULD_BLOCK);
    failures += expect_object(&f, 0);
    MOQ_TEST_CHECK(moq_session_on_data_reset(f.c, f.ref, 0x5, 0) == MOQ_OK);
    failures += expect_end(&f, MOQ_SUBGROUP_RESET_PEER_RESET, 0x5, 0);
    failures += expect_no_event(&f);
    failures += stops(&f, 0);
    failures += teardown(&f);

    /* A streaming object in flight carries the end itself. */
    failures += setup(&f, 512, 2048, 2, true);
    write_n(&f, 0, 400);
    write_n(&f, 1, 400);
    capture(&f);
    MOQ_TEST_CHECK(deliver(&f, 0, 100) == MOQ_OK);
    MOQ_TEST_CHECK(deliver(&f, 100, 200) == MOQ_OK);
    MOQ_TEST_CHECK(deliver(&f, 200, 300) == MOQ_ERR_WOULD_BLOCK);
    MOQ_TEST_CHECK(moq_session_on_data_bytes(f.c, f.ref, f.wire, 600, false, 0) ==
                   MOQ_ERR_WOULD_BLOCK);
    {
        moq_event_t ev;
        int chunks = 0, ends = 0, resets = 0;
        for (int i = 0; i < 8; i++) {
            while (moq_session_poll_events(f.c, &ev, 1) == 1) {
                if (ev.kind == MOQ_EVENT_SUBGROUP_RESET) resets++;
                if (ev.kind == MOQ_EVENT_OBJECT_CHUNK) {
                    chunks++;
                    if (ev.u.object_chunk.end) {
                        ends++;
                        MOQ_TEST_CHECK(ev.u.object_chunk.terminal ==
                                       MOQ_OBJECT_TERMINAL_STOP);
                        MOQ_TEST_CHECK(ev.u.object_chunk.object_id == 0);
                    }
                }
                moq_event_cleanup(&ev);
            }
            (void)drive(&f);
        }
        MOQ_TEST_CHECK(chunks >= 3 && ends == 1 && resets == 0);
    }
    failures += stops(&f, 1);
    failures += teardown(&f);

    /* An application that is behind: the next object waits for it, and is
     * delivered once it polls. */
    failures += setup(&f, 1024, 512, 16, false);
    write_n(&f, 0, 400);
    write_n(&f, 1, 400);
    capture(&f);
    {
        /* As a transport delivers: nothing more after a WOULD_BLOCK until the
         * session has room again. */
        size_t at = 0;
        moq_result_t rc = MOQ_OK;
        while (rc == MOQ_OK && at < f.len) {
            size_t to = at + 100 < f.len ? at + 100 : f.len;
            rc = deliver(&f, at, to);
            at = to;
        }
        MOQ_TEST_CHECK(rc == MOQ_ERR_WOULD_BLOCK);
        MOQ_TEST_CHECK(at < f.len);
        MOQ_TEST_CHECK(drive(&f) == MOQ_ERR_WOULD_BLOCK);
        failures += stops(&f, 0);
        failures += expect_object(&f, 0);
        failures += expect_no_event(&f);
        MOQ_TEST_CHECK(drive(&f) == MOQ_OK);
        MOQ_TEST_CHECK(deliver(&f, at, f.len) == MOQ_OK);
    }
    failures += expect_object(&f, 1);
    failures += stops(&f, 0);
    failures += teardown(&f);

    /* The peer's own reset says so. */
    failures += setup(&f, 4096, 256, 16, false);
    write_n(&f, 0, 64);
    capture(&f);
    MOQ_TEST_CHECK(deliver(&f, 0, f.len) == MOQ_OK);
    MOQ_TEST_CHECK(moq_session_on_data_reset(f.c, f.ref, 0x9, 0) == MOQ_OK);
    failures += expect_object(&f, 0);
    failures += expect_end(&f, MOQ_SUBGROUP_RESET_PEER_RESET, 0x9, 0);
    failures += teardown(&f);

    MOQ_TEST_PASS("receive_limit_stop");
    return failures != 0;
}
