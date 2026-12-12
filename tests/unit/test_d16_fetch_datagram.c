/*
 * Draft-16 FETCH carries each Object's Forwarding Preference (§10.4.4.1):
 * "When encoding an Object with a Forwarding Preference of "Datagram" ...
 * the object has no Subgroup ID. The publisher MUST SET bit 0x40 to '1'.
 * When 0x40 is set, it SHOULD set the two least significant bits to zero
 * and the subscriber MUST ignore the bits."
 *
 * A publisher's Datagram object leaves with 0x40 and reaches the fetcher as
 * a Datagram object, distinct from an actual Subgroup ID zero, with and
 * without Object Extensions; an inbound 0x40 surfaces as datagram whatever
 * the two subgroup bits say. Public API only.
 */
#include <moq/codec.h>
#include "test_support.h"
#include "test_alloc_support.h"
#include <string.h>

enum { MAX_STEPS = 64, MAX_WIRE = 512 };

static moq_bytes_t ns_parts[] = { { (const uint8_t *)"live", 4 } };

typedef struct pair {
    test_alloc_state_t memory;
    moq_alloc_t alloc;
    moq_session_t *client;   /* the fetcher */
    moq_session_t *server;   /* the publisher */
    /* Every SEND_DATA byte the publisher wrote, in order. */
    uint8_t wire[MAX_WIRE];
    size_t wire_len;
} pair_t;

static moq_session_t *make_session(moq_alloc_t *alloc, moq_perspective_t p)
{
    moq_session_cfg_t cfg = MOQ_SESSION_CFG_INIT;
    cfg.alloc = alloc;
    cfg.version = MOQ_VERSION_DRAFT_16;
    cfg.perspective = p;
    cfg.send_request_capacity = true;
    cfg.initial_request_capacity = 8;
    moq_session_t *s = NULL;
    return moq_session_create(&cfg, 0, &s) == MOQ_OK ? s : NULL;
}

static void record(pair_t *p, const uint8_t *b, size_t n)
{
    if (n > MAX_WIRE - p->wire_len) n = MAX_WIRE - p->wire_len;
    memcpy(p->wire + p->wire_len, b, n);
    p->wire_len += n;
}

/* Deliver every action `from` has queued to `to`; bounded. */
static int pump(pair_t *p, moq_session_t *from, moq_session_t *to, uint64_t now)
{
    int failures = 0;
    for (int step = 0; step < MAX_STEPS; step++) {
        moq_action_t a;
        if (moq_session_poll_actions(from, &a, 1) == 0) return failures;
        if (a.kind == MOQ_ACTION_SEND_CONTROL) {
            MOQ_TEST_CHECK(moq_session_on_control_bytes(to, a.u.send_control.data,
                a.u.send_control.len, now) == MOQ_OK);
        } else if (a.kind == MOQ_ACTION_SEND_DATA) {
            const moq_send_data_action_t *d = &a.u.send_data;
            bool has_payload = d->payload != NULL;
            if (from == p->server) {
                record(p, d->header, d->header_len);
                if (has_payload)
                    record(p, moq_rcbuf_data(d->payload), moq_rcbuf_len(d->payload));
            }
            if (d->header_len > 0)
                MOQ_TEST_CHECK(moq_session_on_data_bytes(to, d->stream_ref, d->header,
                    d->header_len, d->fin && !has_payload, now) == MOQ_OK);
            if (has_payload)
                MOQ_TEST_CHECK(moq_session_on_data_bytes(to, d->stream_ref,
                    moq_rcbuf_data(d->payload), moq_rcbuf_len(d->payload),
                    d->fin, now) == MOQ_OK);
            if (!has_payload && d->header_len == 0 && d->fin)
                MOQ_TEST_CHECK(moq_session_on_data_bytes(to, d->stream_ref, NULL, 0,
                    true, now) == MOQ_OK);
        }
        moq_action_cleanup(&a);
    }
    MOQ_TEST_CHECK(false);   /* output must be finite */
    return failures;
}

static int drain_events(moq_session_t *s)
{
    moq_event_t e;
    int n = 0;
    while (n < MAX_STEPS && moq_session_poll_events(s, &e, 1) == 1) {
        moq_event_cleanup(&e);
        n++;
    }
    return n;
}

static bool pair_open(pair_t *p)
{
    memset(p, 0, sizeof(*p));
    p->alloc = test_allocator(&p->memory);
    p->client = make_session(&p->alloc, MOQ_PERSPECTIVE_CLIENT);
    p->server = make_session(&p->alloc, MOQ_PERSPECTIVE_SERVER);
    if (!p->client || !p->server) return false;
    if (moq_session_start(p->client, 0) != MOQ_OK) return false;
    int failures = pump(p, p->client, p->server, 0) + pump(p, p->server, p->client, 0);
    drain_events(p->client);
    drain_events(p->server);
    p->wire_len = 0;
    return failures == 0 &&
        moq_session_state(p->client) == MOQ_SESS_ESTABLISHED &&
        moq_session_state(p->server) == MOQ_SESS_ESTABLISHED;
}

static int pair_close(pair_t *p)
{
    int failures = 0;
    moq_session_destroy(p->client);
    moq_session_destroy(p->server);
    MOQ_TEST_CHECK(p->memory.balance == 0);
    return failures;
}

/* The client fetches from group 1 into group 2; the server accepts.
 * Returns the server's fetch handle and the client's. */
static int fetch_open(pair_t *p, moq_fetch_t *sv_fetch, moq_fetch_t *c_fetch)
{
    int failures = 0;
    moq_fetch_cfg_t f;
    moq_fetch_cfg_init(&f);
    f.track_namespace = (moq_namespace_t){ ns_parts, 1 };
    f.track_name = MOQ_BYTES_LITERAL("v");
    f.start_group = 1;
    f.end_group = 2;
    MOQ_TEST_CHECK(moq_session_fetch(p->client, &f, 1000, c_fetch) == MOQ_OK);
    failures += pump(p, p->client, p->server, 1000);
    moq_event_t e;
    MOQ_TEST_CHECK(moq_session_poll_events(p->server, &e, 1) == 1);
    MOQ_TEST_CHECK(e.kind == MOQ_EVENT_FETCH_REQUEST);
    *sv_fetch = e.u.fetch_request.fetch;
    moq_event_cleanup(&e);
    moq_accept_fetch_cfg_t a;
    moq_accept_fetch_cfg_init(&a);
    a.end_group = 2;
    MOQ_TEST_CHECK(moq_session_accept_fetch(p->server, *sv_fetch, &a, 1000) == MOQ_OK);
    failures += pump(p, p->server, p->client, 1000);
    MOQ_TEST_CHECK(moq_session_poll_events(p->client, &e, 1) == 1);
    MOQ_TEST_CHECK(e.kind == MOQ_EVENT_FETCH_OK);
    moq_event_cleanup(&e);
    return failures;
}

static moq_result_t write_object(pair_t *p, moq_fetch_t fetch, uint64_t object,
                                 uint64_t subgroup, bool datagram,
                                 const uint8_t *props, size_t props_len)
{
    moq_rcbuf_t *payload = NULL, *properties = NULL;
    uint8_t body = (uint8_t)('a' + object);
    moq_result_t rc = moq_rcbuf_create(&p->alloc, &body, 1, &payload);
    if (rc == MOQ_OK && props_len > 0)
        rc = moq_rcbuf_create(&p->alloc, props, props_len, &properties);
    if (rc == MOQ_OK) {
        moq_fetch_object_cfg_t cfg;
        moq_fetch_object_cfg_init(&cfg);
        cfg.group_id = 1;
        cfg.subgroup_id = subgroup;
        cfg.object_id = object;
        cfg.publisher_priority = 9;
        cfg.datagram = datagram;
        cfg.payload = payload;
        cfg.properties = properties;
        rc = moq_session_write_fetch_object(p->server, fetch, &cfg, 1000);
    }
    moq_rcbuf_decref(payload);
    moq_rcbuf_decref(properties);
    return rc;
}

/* A publisher's Datagram objects reach the fetcher as Datagram objects;
 * subgroup objects, Subgroup ID zero included, as subgroup objects. */
static int round_trip(void)
{
    int failures = 0;
    pair_t p;
    MOQ_TEST_CHECK(pair_open(&p));
    MOQ_TEST_CHECK(moq_session_supports_fetch_datagram(p.client));
    MOQ_TEST_CHECK(moq_session_supports_fetch_datagram(p.server));
    moq_fetch_t sv_fetch, c_fetch;
    failures += fetch_open(&p, &sv_fetch, &c_fetch);
    p.wire_len = 0;

    static const uint8_t ext[] = { 0x04, 0x05 };   /* even Type 0x04 = 5 */
    /* object 0: Subgroup ID 0; 1: Datagram (its subgroup_id is ignored);
     * 2: Subgroup ID 2; 3: Datagram with Object Extensions. */
    MOQ_TEST_CHECK_EQ_INT((int)write_object(&p, sv_fetch, 0, 0, false, NULL, 0),
                          (int)MOQ_OK);
    failures += pump(&p, p.server, p.client, 1000);
    size_t dg_at = p.wire_len;
    MOQ_TEST_CHECK_EQ_INT((int)write_object(&p, sv_fetch, 1, 5, true, NULL, 0),
                          (int)MOQ_OK);
    failures += pump(&p, p.server, p.client, 1000);
    /* Same group and priority, next Object ID: the flags are 0x40 alone
     * (two-byte varint 40 40) and no Subgroup ID follows. */
    const uint8_t dg_wire[] = { 0x40, 0x40, 0x01, 'b' };
    MOQ_TEST_CHECK_EQ_SIZE(p.wire_len - dg_at, sizeof(dg_wire));
    MOQ_TEST_CHECK(memcmp(p.wire + dg_at, dg_wire, sizeof(dg_wire)) == 0);
    MOQ_TEST_CHECK_EQ_INT((int)write_object(&p, sv_fetch, 2, 2, false, NULL, 0),
                          (int)MOQ_OK);
    failures += pump(&p, p.server, p.client, 1000);
    size_t ext_at = p.wire_len;
    MOQ_TEST_CHECK_EQ_INT((int)write_object(&p, sv_fetch, 3, 7, true, ext,
                                            sizeof(ext)), (int)MOQ_OK);
    failures += pump(&p, p.server, p.client, 1000);
    /* Datagram | Extensions (0x60), extensions length 2, the extension,
     * payload length 1, payload. */
    const uint8_t ext_wire[] = { 0x40, 0x60, 0x02, 0x04, 0x05, 0x01, 'd' };
    MOQ_TEST_CHECK_EQ_SIZE(p.wire_len - ext_at, sizeof(ext_wire));
    MOQ_TEST_CHECK(memcmp(p.wire + ext_at, ext_wire, sizeof(ext_wire)) == 0);
    MOQ_TEST_CHECK(moq_session_end_fetch(p.server, sv_fetch, 1000) == MOQ_OK);
    failures += pump(&p, p.server, p.client, 1000);

    const bool want_dg[] = { false, true, false, true };
    const uint64_t want_sg[] = { 0, 0, 2, 0 };
    unsigned objects = 0, completes = 0;
    moq_event_t e;
    for (int i = 0; i < MAX_STEPS && moq_session_poll_events(p.client, &e, 1) == 1; i++) {
        if (e.kind == MOQ_EVENT_FETCH_OBJECT) {
            const moq_fetch_object_event_t *o = &e.u.fetch_object;
            MOQ_TEST_CHECK(objects < 4 && o->object_id == objects);
            if (objects < 4) {
                MOQ_TEST_CHECK(o->datagram == want_dg[objects]);
                MOQ_TEST_CHECK_EQ_U64(o->subgroup_id, want_sg[objects]);
            }
            MOQ_TEST_CHECK_EQ_U64(o->group_id, 1);
            MOQ_TEST_CHECK(o->publisher_priority == 9);
            MOQ_TEST_CHECK(o->payload != NULL && moq_rcbuf_len(o->payload) == 1 &&
                           moq_rcbuf_data(o->payload)[0] == (uint8_t)('a' + objects));
            if (objects == 3)
                MOQ_TEST_CHECK(o->properties != NULL &&
                               moq_rcbuf_len(o->properties) == sizeof(ext));
            objects++;
        } else if (e.kind == MOQ_EVENT_FETCH_COMPLETE) {
            completes++;
        }
        moq_event_cleanup(&e);
    }
    MOQ_TEST_CHECK_EQ_INT((int)objects, 4);
    MOQ_TEST_CHECK_EQ_INT((int)completes, 1);
    MOQ_TEST_CHECK_EQ_INT((int)moq_session_state(p.client), (int)MOQ_SESS_ESTABLISHED);
    failures += pair_close(&p);
    return failures;
}

/* Raw inbound objects: a fetch stream from a peer that set 0x40, once with
 * the subgroup bits zero and once with them set to "field present", which
 * the subscriber must ignore (no Subgroup ID is read). */
static int inbound(uint8_t flags_low)
{
    int failures = 0;
    pair_t p;
    MOQ_TEST_CHECK(pair_open(&p));
    moq_fetch_cfg_t f;
    moq_fetch_cfg_init(&f);
    f.track_namespace = (moq_namespace_t){ ns_parts, 1 };
    f.track_name = MOQ_BYTES_LITERAL("v");
    f.start_group = 1;
    f.end_group = 2;
    moq_fetch_t h;
    MOQ_TEST_CHECK(moq_session_fetch(p.client, &f, 1000, &h) == MOQ_OK);
    moq_action_t a;
    while (moq_session_poll_actions(p.client, &a, 1) == 1) moq_action_cleanup(&a);

    /* FETCH_HEADER for request 0, then two objects of group 1: a Datagram
     * object 0 (0x5C | flags_low), then object 1 at Subgroup ID zero
     * (flags 0x00: every field from the prior object). */
    const uint8_t data[] = {
        MOQ_D16_FETCH_HEADER_TYPE, 0x00,
        0x40, (uint8_t)(0x5C | flags_low), 0x01, 0x00, 0x09, 0x01, 'a',
        0x00, 0x01, 'b',
    };
    MOQ_TEST_CHECK_EQ_INT((int)moq_session_on_data_bytes(p.client,
        moq_stream_ref_from_u64(0xD16), data, sizeof(data), false, 1000),
        (int)MOQ_OK);
    MOQ_TEST_CHECK_EQ_INT((int)moq_session_state(p.client), (int)MOQ_SESS_ESTABLISHED);
    unsigned objects = 0;
    moq_event_t e;
    for (int i = 0; i < MAX_STEPS && moq_session_poll_events(p.client, &e, 1) == 1; i++) {
        if (e.kind == MOQ_EVENT_FETCH_OBJECT) {
            const moq_fetch_object_event_t *o = &e.u.fetch_object;
            MOQ_TEST_CHECK_EQ_U64(o->group_id, 1);
            MOQ_TEST_CHECK_EQ_U64(o->object_id, objects);
            MOQ_TEST_CHECK_EQ_U64(o->subgroup_id, 0);
            MOQ_TEST_CHECK(o->datagram == (objects == 0));
            MOQ_TEST_CHECK(o->payload != NULL && moq_rcbuf_len(o->payload) == 1 &&
                           moq_rcbuf_data(o->payload)[0] == (uint8_t)('a' + objects));
            objects++;
        }
        moq_event_cleanup(&e);
    }
    MOQ_TEST_CHECK_EQ_INT((int)objects, 2);
    failures += pair_close(&p);
    return failures;
}

int main(void)
{
    int failures = 0;
    failures += round_trip();
    failures += inbound(0x00);
    failures += inbound(0x03);
    MOQ_TEST_PASS("d16_fetch_datagram");
    return failures ? 1 : 0;
}
