/* When the transport closes, what this side had already received is still
 * polled, in order, and SESSION_CLOSED comes last: an acknowledged Object is
 * not lost because the application had not read it yet. Requests nobody can
 * answer any more are dropped. */
#include "test_session_support.h"
#include "../../core/src/session/session_transport.h"

#define CLOSE_CODE 0x77u

typedef struct {
    test_alloc_state_t as;
    moq_alloc_t alloc;
    moq_session_t *c, *sv;
    moq_subgroup_handle_t sg;
} fix_t;

static int setup(fix_t *f, uint32_t max_events, bool streaming)
{
    int failures = 0;
    memset(f, 0, sizeof(*f));
    f->alloc = test_allocator(&f->as);
    moq_session_cfg_t x = MOQ_SESSION_CFG_INIT;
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
    MOQ_TEST_CHECK(moq_session_accept_subscribe(f->sv, ss, &acc, 0) == MOQ_OK);
    pump_actions_to_peer(f->sv, f->c, 0);
    MOQ_TEST_CHECK(moq_session_poll_events(f->c, &ev, 1) == 1);
    MOQ_TEST_CHECK(ev.kind == MOQ_EVENT_SUBSCRIBE_OK);
    moq_subgroup_cfg_t g;
    moq_subgroup_cfg_init(&g);
    MOQ_TEST_CHECK(moq_session_open_subgroup(f->sv, ss, &g, 0, &f->sg) == MOQ_OK);
    return failures;
}

/* Objects [from, to) reach the subscriber, which polls none of them. */
static void send_objects(fix_t *f, uint64_t from, uint64_t to)
{
    for (uint64_t id = from; id < to; id++) {
        uint8_t byte = (uint8_t)('a' + id);
        moq_rcbuf_t *p = NULL;
        moq_rcbuf_create(&f->alloc, &byte, 1, &p);
        (void)moq_session_write_object(f->sv, f->sg, id, p, 0);
        moq_rcbuf_decref(p);
    }
    moq_action_t a;
    while (moq_session_poll_actions(f->sv, &a, 1) == 1) {
        if (a.kind == MOQ_ACTION_SEND_DATA) {
            const moq_send_data_action_t *d = &a.u.send_data;
            const moq_stream_ref_t ref = moq_stream_ref_from_u64(0xA1);
            if (d->header_len > 0)
                (void)moq_session_on_data_bytes(f->c, ref, d->header,
                                                d->header_len, false, 0);
            if (d->payload)
                (void)moq_session_on_data_bytes(f->c, ref,
                    moq_rcbuf_data(d->payload), moq_rcbuf_len(d->payload),
                    false, 0);
        }
        moq_action_cleanup(&a);
    }
}

/* Poll `batch` at a time until nothing is left: Objects 0..want-1 with their
 * bytes, then SESSION_CLOSED, and nothing else but chunk framing. */
static int expect_tail(fix_t *f, uint64_t want, size_t batch)
{
    int failures = 0, closed = 0;
    uint64_t next = 0;
    moq_event_t ev[8];
    size_t n;
    while ((n = moq_session_poll_events(f->c, ev, batch)) > 0) {
        for (size_t i = 0; i < n; i++) {
            MOQ_TEST_CHECK(!closed);
            const moq_rcbuf_t *body = NULL;
            uint64_t id = UINT64_MAX;
            if (ev[i].kind == MOQ_EVENT_OBJECT_RECEIVED) {
                body = ev[i].u.object_received.payload;
                id = ev[i].u.object_received.object_id;
            } else if (ev[i].kind == MOQ_EVENT_OBJECT_CHUNK) {
                body = ev[i].u.object_chunk.chunk;
                id = ev[i].u.object_chunk.object_id;
            } else if (ev[i].kind == MOQ_EVENT_SESSION_CLOSED) {
                closed = 1;
                MOQ_TEST_CHECK_EQ_U64(ev[i].u.closed.code, CLOSE_CODE);
            } else {
                MOQ_TEST_CHECK(!"an event that does not outlive the transport");
            }
            if (body && moq_rcbuf_len(body) > 0) {
                MOQ_TEST_CHECK_EQ_U64(id, next);
                MOQ_TEST_CHECK(moq_rcbuf_data(body)[0] == (uint8_t)('a' + next));
                next++;
            }
            moq_event_cleanup(&ev[i]);
        }
        MOQ_TEST_CHECK(moq_session_terminal_observed(f->c) == (closed != 0));
        MOQ_TEST_CHECK(moq_session_has_events(f->c) == !closed);
    }
    MOQ_TEST_CHECK(closed);
    MOQ_TEST_CHECK_EQ_U64(next, want);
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

static int received_objects(bool streaming, size_t batch)
{
    int failures = 0;
    fix_t f;
    failures += setup(&f, 32, streaming);
    send_objects(&f, 0, 5);
    MOQ_TEST_CHECK(moq_session_on_transport_close(f.c, CLOSE_CODE, 0) == MOQ_OK);
    MOQ_TEST_CHECK(moq_session_state(f.c) == MOQ_SESS_CLOSED);
    MOQ_TEST_CHECK(moq_session_terminal_enqueued(f.c));
    MOQ_TEST_CHECK(!moq_session_terminal_observed(f.c));
    /* Again changes nothing. */
    MOQ_TEST_CHECK(moq_session_on_transport_close(f.c, 0x1, 0) == MOQ_OK);
    failures += expect_tail(&f, 5, batch);
    return failures + teardown(&f);
}

/* No room for SESSION_CLOSED at the close: it takes the first a poll makes. */
static int full_queue(uint32_t max_events, size_t batch)
{
    int failures = 0;
    fix_t f;
    failures += setup(&f, max_events, false);
    send_objects(&f, 0, max_events);
    MOQ_TEST_CHECK(moq_session_on_transport_close(f.c, CLOSE_CODE, 0) == MOQ_OK);
    MOQ_TEST_CHECK(moq_session_terminal_enqueued(f.c));
    failures += expect_tail(&f, max_events, batch);
    return failures + teardown(&f);
}

/* A peer's request between two Objects goes; both Objects stay. */
static int unanswered_request(void)
{
    int failures = 0;
    fix_t f;
    failures += setup(&f, 32, false);
    send_objects(&f, 0, 1);
    moq_bytes_t parts[] = { MOQ_BYTES_LITERAL("other") };
    moq_subscribe_cfg_t sc;
    moq_subscribe_cfg_init(&sc);
    sc.track_namespace = (moq_namespace_t){ parts, 1 };
    sc.track_name = MOQ_BYTES_LITERAL("audio");
    moq_subscription_t sub;
    MOQ_TEST_CHECK(moq_session_subscribe(f.sv, &sc, 0, &sub) == MOQ_OK);
    pump_actions_to_peer(f.sv, f.c, 0);
    send_objects(&f, 1, 2);
    MOQ_TEST_CHECK(moq_session_on_transport_close(f.c, CLOSE_CODE, 0) == MOQ_OK);
    failures += expect_tail(&f, 2, 8);
    return failures + teardown(&f);
}

/* Told where to go, then closed: the URI is still there to read, though the
 * events before it moved up over a dropped request. */
static int goaway(void)
{
    int failures = 0;
    static const char uri[] = "moqt://elsewhere.example:4443/live";
    fix_t f;
    failures += setup(&f, 32, false);
    send_objects(&f, 0, 1);
    moq_bytes_t parts[] = { MOQ_BYTES_LITERAL("other") };
    moq_subscribe_cfg_t sc;
    moq_subscribe_cfg_init(&sc);
    sc.track_namespace = (moq_namespace_t){ parts, 1 };
    sc.track_name = MOQ_BYTES_LITERAL("audio");
    moq_subscription_t sub;
    MOQ_TEST_CHECK(moq_session_subscribe(f.sv, &sc, 0, &sub) == MOQ_OK);
    MOQ_TEST_CHECK(moq_session_goaway(f.sv, (const uint8_t *)uri,
                                      sizeof(uri) - 1, 0) == MOQ_OK);
    pump_actions_to_peer(f.sv, f.c, 0);
    MOQ_TEST_CHECK(moq_session_on_transport_close(f.c, CLOSE_CODE, 0) == MOQ_OK);
    static const uint32_t want[] = { MOQ_EVENT_OBJECT_RECEIVED, MOQ_EVENT_GOAWAY,
                                     MOQ_EVENT_SESSION_CLOSED };
    for (size_t i = 0; i < 3; i++) {
        moq_event_t ev;
        memset(&ev, 0, sizeof(ev));
        MOQ_TEST_CHECK(moq_session_poll_events(f.c, &ev, 1) == 1);
        MOQ_TEST_CHECK_EQ_U64(ev.kind, want[i]);
        if (ev.kind == MOQ_EVENT_GOAWAY) {
            const moq_bytes_t got = ev.u.goaway.new_session_uri;
            MOQ_TEST_CHECK(got.len == sizeof(uri) - 1);
            MOQ_TEST_CHECK(got.len == sizeof(uri) - 1 &&
                           memcmp(got.data, uri, got.len) == 0);
        }
        moq_event_cleanup(&ev);
    }
    return failures + teardown(&f);
}

/* Never polled: destroy releases what was kept. */
static int unread(void)
{
    int failures = 0;
    fix_t f;
    failures += setup(&f, 32, false);
    send_objects(&f, 0, 5);
    MOQ_TEST_CHECK(moq_session_on_transport_close(f.c, CLOSE_CODE, 0) == MOQ_OK);
    return failures + teardown(&f);
}

int main(void)
{
    int failures = 0;
    failures += received_objects(false, 1);
    failures += received_objects(false, 8);
    failures += received_objects(true, 1);
    failures += full_queue(4, 1);
    failures += full_queue(4, 8);
    failures += full_queue(1, 1);
    failures += unanswered_request();
    failures += goaway();
    failures += unread();
    MOQ_TEST_PASS("transport_close_events");
    return failures != 0;
}
