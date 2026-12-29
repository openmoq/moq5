/*
 * moq_media_sender_t: cfg validation, attach/create ownership and
 * endpoint attachment gating, add_track gating, the sync-anchored
 * pre-ready queue, terminal behavior, and a live loopback against a
 * raw-session picoquic server that accepts the namespace so the sender
 * reaches ready. Reaching ready already proves the catalog encoded and
 * published; verifying its CONTENT end to end needs a subscriber pulling
 * the track (a relay topology) and is deferred to the interop runner.
 */
#include <moq/media_sender.h>
#include <moq/picoquic_threaded.h>
#include <moq/msf.h>
#include <moq/loc.h>
#include <moq/wire.h>   /* MOQ_QUIC_VARINT_MAX */
#include "test_support.h"
#include "media_sender_cmaf_init.h"
#include "endpoint_offer_expect.h"
#include "media_builders.h"  /* shared CENC-protected init builder */

#include <pthread.h>
#include <stdatomic.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>

static int failures = 0;

/* -- raw-session server: accept the namespace and subscribe to "v" ----- *
 * The sender is a client publisher; readiness requires the peer to accept
 * its PUBLISH_NAMESPACE, and the endpoint now grants the peer request
 * capacity so this server can SUBSCRIBE and pull the media track. The
 * server records each delivered object (group/object IDs, end-of-group,
 * and the round-tripped LOC timestamp + video sync marking) so the test
 * can verify the sender's emission and LOC-01 generation. */

#define SRV_MAX_OBJ 64
typedef struct {
    uint64_t group, object;
    bool     end_of_group;
    bool     has_ts;
    uint64_t ts;
    bool     keyframe;        /* video_frame_marking.independent */
    uint8_t  first_byte;
    uint8_t  priority;        /* publisher priority on the wire */
    moq_object_status_t status;   /* NORMAL / END_OF_TRACK (reliable terminal) */
} srv_obj_t;

/* One captured SAP timeline object: its Location + verbatim JSON payload. */
typedef struct {
    uint64_t group, object;
    uint8_t  buf[1024];
    size_t   len;
} srv_sap_obj_t;

/* One captured catalog object (generation): Location + verbatim JSON. */
typedef struct {
    uint64_t group, object;
    uint8_t  buf[4096];
    size_t   len;
    uint64_t seq;        /* monotonic observation order (see srv_state.ev_seq) */
} srv_cat_obj_t;

typedef struct {
    atomic_bool  ns_accepted;
    atomic_bool  no_subscribe;    /* main thread flips it mid-test while the
                                     server pump reads it: atomic, like
                                     ns_accepted. Gates the MEDIA ("v")
                                     subscription only --
                                     the catalog is always subscribed, so the
                                     network pump stays active and the drain
                                     runs even while "v" has no subscriber */
    bool         want_a;          /* also subscribe the "a" track (multi-track
                                     end_track test) */
    bool         want_sap;        /* also subscribe the generated "v.sap" track */
    int          sap_subscribe_after; /* delay v.sap SUBSCRIBE until this many
                                         "v" objects have arrived (late-join);
                                         0 = subscribe immediately */
    bool         cat_hold;        /* delay the catalog SUBSCRIBE (late joiner) */
    bool         push_mode;       /* PUSH consumer: accept every PUBLISH, never
                                     SUBSCRIBE anything -- catalog generations
                                     must arrive via publication-forward demand */
    bool         pub_cat_ok;      /* accepted the catalog track's PUBLISH */
    moq_publication_t pub_cat;    /* its handle (capture key in push mode) */
    /* Push mode, the media track "v": its publication and what arrived on it
     * (under mu): normal objects, END_OF_TRACK status objects, and its
     * completion message. */
    bool         pub_v_ok;
    moq_publication_t pub_v;
    int          pv_objs, pv_eot, pv_finished;
    uint64_t     pv_fin_status, pv_fin_streams;
    int          pv_fin_cause;
    /* Push mode, the catalog publication's completion message. */
    int          pc_finished;
    uint64_t     pc_fin_status;
    /* Push-mode bootstrap (draft-18 10.2.11): the catalog PUBLISH's advertised
     * LARGEST_OBJECT, and the FETCH the consumer pulls the retained catalog
     * with -- standalone by default, or keyed on the publication when
     * push_join is set (draft-18 5.1 + 10.12.2). Neither is MSF-01 5, which
     * requires SUBSCRIBE plus a Joining FETCH. */
    bool         push_fetch;      /* enable the bootstrap FETCH */
    bool         push_join;       /* issue it as a Joining FETCH(offset 0) */
    bool         offer_d18;       /* server ALPN list carries moqt-18 first */
    bool         offer_d22;       /* server ALPN list carries moqt-22, then
                                     moqt-18 and moqt-16, so the client's
                                     single exact offer decides the draft */
    atomic_uint  session_version; /* the established session's draft,
                                     latched by the pump (0 until then) */
    /* Deterministic ordering barrier for the publication-keyed join: one
     * benign REQUEST_UPDATE on the PUBLISH request bidi, whose ACK proves the
     * remote publisher processed our PUBLISH_OK. */
    /* PUMP-OWNED terminal state: written and read only on the pump thread, so
     * no cross-thread access and no lock is involved. */
    bool         cat_upd_issued;  /* the one successful update went out */
    bool         cat_upd_done;    /* stop attempting (success, or hard error) */
    bool         cat_upd_acked;   /* the ACK arrived: the join may go out */
    /* REPORT inventory: written by the pump under st->mu, read by the test
     * under st->mu. Never read across threads without it. */
    int          cat_upd_sent;    /* successful moq_session_update_publication */
    int          cat_upd_hard;    /* non-OK, non-WOULD_BLOCK results */
    int          cat_upd_last_rc; /* the exact result of the last hard error */
    int          cat_upd_ok;      /* MOQ_EVENT_PUBLICATION_UPDATE_OK count */
    int          jfetch_errs;     /* FETCH_ERROR count on the join */
    bool         cat_pub_has_lg;  /* LARGEST_OBJECT present on the catalog PUBLISH */
    uint64_t     cat_pub_lg_group;
    uint64_t     cat_pub_lg_object;
    int          cat_pub_reqs;    /* catalog PUBLISH_REQUESTs seen (expect 1) */
    bool         cat_sfetch_issued;
    moq_fetch_t  cat_sfetch;
    int          sfetch_ok;       /* FETCH_OK count for that fetch */
    int          sfetch_obj;      /* FETCH_OBJECT count */
    int          sfetch_done;     /* FETCH_COMPLETE count */
    uint64_t     sfetch_end_group, sfetch_end_object;   /* from FETCH_OK */
    uint64_t     sfetch_obj_group, sfetch_obj_object;   /* from FETCH_OBJECT */
    uint8_t      sfetch_buf[4096];
    size_t       sfetch_len;
    bool         cat_subscribed;
    bool         cat_fetch_issued; /* Joining FETCH(offset 0) for the catalog --
                                      how a joiner obtains the retained generation
                                      (gen 0); subsequent generations arrive live
                                      on the SUBSCRIBE. */
    moq_fetch_t  cat_fetch;
    bool         v_subscribed;
    atomic_bool  unsub_v_request;  /* test asks the peer to drop "v" (demand) */
    bool         v_unsubscribed;   /* pump unsubscribed "v"; do not resubscribe */
    uint64_t     goaway_timeout_us; /* server GOAWAY drain timeout (0 = off) */
    atomic_bool  goaway_request;   /* test asks the peer to GOAWAY + close */
    atomic_bool  goaway_sent;      /* pump sent GOAWAY once (read by the test) */
    bool         a_subscribed;
    bool         sap_subscribed;
    moq_subscription_t sub_cat, sub_v, sub_a, sub_sap;
    pthread_mutex_t mu;
    srv_obj_t    objs[SRV_MAX_OBJ];   /* "v" objects only */
    int          n;
    int          v_eot;           /* count of END_OF_TRACK status objects on "v" */
    int          a_count;         /* count of "a" objects (any status) */
    uint8_t      a_priority;      /* publisher priority of the last "a" object */
    bool         v_ok, a_ok;      /* SUBSCRIBE_OK seen on "v" / "a" */
    moq_group_order_t v_pub_order, a_pub_order;  /* publisher preference
                                                    carried by those OKs */
    int          v_done;          /* count of SUBSCRIBE_DONE on "v" */
    uint64_t     v_done_status;   /* status code of the last "v" SUBSCRIBE_DONE */
    uint64_t     v_done_streams;  /* stream count of the last "v" done */
    uint64_t     v_finite_end;    /* nonzero: subscribe "v" ABSOLUTE_RANGE
                                     {0,0}..end (finite-window completion) */
    int          a_done;          /* count of SUBSCRIBE_DONE on "a" */
    uint64_t     a_done_status;   /* status code of the last "a" SUBSCRIBE_DONE */
    uint64_t     ev_seq;          /* monotonic observation counter (catalog
                                     objects + media SUBSCRIBE_DONEs) -- pins the
                                     order events were seen on the wire */
    uint64_t     v_done_seq;      /* ev_seq when "v" SUBSCRIBE_DONE was observed */
    uint64_t     a_done_seq;      /* ev_seq when "a" SUBSCRIBE_DONE was observed */
    srv_sap_obj_t saps[SRV_MAX_OBJ];  /* captured "v.sap" objects */
    int          sap_n;
    bool         want_timeline;   /* also subscribe the generated "v.timeline" */
    int          timeline_subscribe_after; /* delay "v.timeline" SUBSCRIBE until
                                              this many "v" objects arrive */
    bool         tl_subscribed;
    moq_subscription_t sub_tl;
    srv_sap_obj_t tls[SRV_MAX_OBJ];   /* captured "v.timeline" objects */
    int          tl_n;
    bool         want_ev;         /* also subscribe the app event track
                                     "v.events" (add_event_track) */
    int          ev_subscribe_after; /* delay it until this many "v" objects
                                        arrive (late subscriber) */
    bool         ev_subscribed;
    moq_subscription_t sub_ev;
    srv_sap_obj_t evs[SRV_MAX_OBJ];   /* captured "v.events" objects */
    int          ev_n;
    int          ev_eog;          /* of those, how many ended their Group */
    uint8_t      cat_buf[4096];   /* captured catalog payload (JSON), latest */
    size_t       cat_len;         /* 0 until the catalog object is received */
    srv_cat_obj_t cats[SRV_MAX_OBJ];  /* catalog generation sequence */
    int          cat_n;
} srv_state_t;

static srv_state_t g_srv;

static int srv_count(srv_state_t *st);   /* defined below; used in the pump */

static bool srv_do_subscribe_filtered(moq_session_t *session, const char *name,
                                      uint64_t now_us, uint64_t finite_end,
                                      moq_subscription_t *out)
{
    moq_bytes_t parts[] = {
        MOQ_BYTES_LITERAL("svc"), MOQ_BYTES_LITERAL("demo") };
    moq_subscribe_cfg_t scfg;
    memset(&scfg, 0, sizeof(scfg));
    scfg.struct_size = sizeof(scfg);
    scfg.track_namespace = (moq_namespace_t){ parts, 2 };
    scfg.track_name = (moq_bytes_t){ (const uint8_t *)name, strlen(name) };
    if (finite_end) {
        scfg.filter = MOQ_SUBSCRIBE_FILTER_ABSOLUTE_RANGE;
        scfg.start_group = 0; scfg.start_object = 0;
        scfg.end_group = finite_end;
    } else {
        scfg.filter = MOQ_SUBSCRIBE_FILTER_LARGEST_OBJECT;
    }
    return moq_session_subscribe(session, &scfg, now_us, out) == MOQ_OK;
}

static bool srv_do_subscribe(moq_session_t *session, const char *name,
                             uint64_t now_us, moq_subscription_t *out)
{
    return srv_do_subscribe_filtered(session, name, now_us, 0, out);
}

/* Record one catalog generation (group/object + verbatim JSON). Shared by the
 * SUBSCRIBE delivery path (live generations) and the Joining-FETCH path (the
 * retained gen 0). Caller holds no lock. */
static void srv_capture_catalog(srv_state_t *st, uint64_t group, uint64_t object,
                                moq_rcbuf_t *payload)
{
    if (!payload) return;
    size_t plen = moq_rcbuf_len(payload);
    if (plen == 0) return;
    pthread_mutex_lock(&st->mu);
    if (plen <= sizeof(st->cat_buf)) {
        memcpy(st->cat_buf, moq_rcbuf_data(payload), plen);
        st->cat_len = plen;
    }
    if (st->cat_n < SRV_MAX_OBJ) {
        srv_cat_obj_t *c = &st->cats[st->cat_n++];
        memset(c, 0, sizeof(*c));
        c->group = group;
        c->object = object;
        size_t pl = plen > sizeof(c->buf) ? sizeof(c->buf) : plen;
        memcpy(c->buf, moq_rcbuf_data(payload), pl);
        c->len = pl;
        c->seq = ++st->ev_seq;
    }
    pthread_mutex_unlock(&st->mu);
}

static int server_pump(moq_pq_threaded_t *t, moq_pq_threaded_lane_t *lane,
                       uint64_t now_us, void *ctx)
{
    (void)lane;
    srv_state_t *st = (srv_state_t *)ctx;
    moq_session_t *session = moq_pq_threaded_session(t);
    if (!session) return 0;
    if (moq_session_state(session) != MOQ_SESS_ESTABLISHED) return 0;
    /* Delivered LOC properties are parsed in the codec and revision of the
     * draft this session actually negotiated. */
    const moq_version_t sess_ver = moq_session_version(session);
    atomic_store(&st->session_version, (unsigned)sess_ver);

    moq_event_t ev;
    while (moq_session_poll_events(session, &ev, 1) == 1) {
        if (ev.kind == MOQ_EVENT_NAMESPACE_PUBLISHED) {
            moq_accept_namespace_cfg_t acc;
            moq_accept_namespace_cfg_init(&acc);
            moq_session_accept_namespace(session,
                ev.u.namespace_published.ann, &acc, now_us);
            atomic_store(&st->ns_accepted, true);
        } else if (st->push_mode && ev.kind == MOQ_EVENT_PUBLISH_REQUEST) {
            /* Push consumer: accept every PUBLISH; remember the catalog
             * track's publication handle so its live generations (delivered
             * WITHOUT any SUBSCRIBE) can be captured below. */
            const moq_publish_request_event_t *pr = &ev.u.publish_request;
            const bool is_catalog =
                pr->track_name.len == strlen(MOQ_MSF_CATALOG_TRACK_NAME) &&
                memcmp(pr->track_name.data, MOQ_MSF_CATALOG_TRACK_NAME,
                       pr->track_name.len) == 0;
            const moq_publication_t cand = pr->pub;
            /* Read every borrowed/inline field BEFORE the advancing accept. */
            const bool  lg_present = pr->has_largest;
            const uint64_t lg_group = pr->largest_group;
            const uint64_t lg_object = pr->largest_object;
            const bool is_v = pr->track_name.len == 1 && pr->track_name.data[0] == 'v';
            moq_accept_publish_cfg_t acc;
            moq_accept_publish_cfg_init(&acc);
            moq_result_t arc = moq_session_accept_publish(session, cand, &acc, now_us);
            if (arc == MOQ_OK && is_v) {
                st->pub_v = cand;
                st->pub_v_ok = true;
            }
            if (arc == MOQ_OK && is_catalog) {
                st->pub_cat = cand;
                st->pub_cat_ok = true;
                pthread_mutex_lock(&st->mu);
                st->cat_pub_reqs++;
                st->cat_pub_has_lg = lg_present;
                st->cat_pub_lg_group = lg_group;
                st->cat_pub_lg_object = lg_object;
                pthread_mutex_unlock(&st->mu);
            }
        } else if (ev.kind == MOQ_EVENT_SUBSCRIBE_OK) {
            const moq_subscribe_ok_event_t *ok = &ev.u.subscribe_ok;
            pthread_mutex_lock(&st->mu);
            if (st->v_subscribed && moq_subscription_eq(ok->sub, st->sub_v)) {
                st->v_ok = true;
                st->v_pub_order = ok->publisher_group_order;
            } else if (st->a_subscribed &&
                       moq_subscription_eq(ok->sub, st->sub_a)) {
                st->a_ok = true;
                st->a_pub_order = ok->publisher_group_order;
            }
            pthread_mutex_unlock(&st->mu);
        } else if (ev.kind == MOQ_EVENT_OBJECT_RECEIVED) {
            const moq_object_received_event_t *o = &ev.u.object_received;
            /* Capture the catalog payload (so a test can verify what the sender
             * published, e.g. that init_data survives into the catalog); record
             * "v" objects (incl. the reliable END_OF_TRACK terminal); count "a"
             * objects. */
            if (st->cat_subscribed && moq_subscription_eq(o->sub, st->sub_cat)) {
                /* Live catalog generations (republishes) arrive here. */
                srv_capture_catalog(st, o->group_id, o->object_id, o->payload);
            } else if (st->pub_cat_ok &&
                       moq_publication_eq(o->pub, st->pub_cat)) {
                /* Push mode: catalog generations ride the PUBLICATION. */
                srv_capture_catalog(st, o->group_id, o->object_id, o->payload);
            } else if (st->pub_v_ok && moq_publication_eq(o->pub, st->pub_v)) {
                pthread_mutex_lock(&st->mu);
                if (o->status == MOQ_OBJECT_NORMAL) st->pv_objs++;
                else if (o->status == MOQ_OBJECT_END_OF_TRACK) st->pv_eot++;
                pthread_mutex_unlock(&st->mu);
            } else if (st->a_subscribed && moq_subscription_eq(o->sub, st->sub_a)) {
                pthread_mutex_lock(&st->mu);
                st->a_count++;
                st->a_priority = o->publisher_priority;
                pthread_mutex_unlock(&st->mu);
            } else if (st->sap_subscribed &&
                moq_subscription_eq(o->sub, st->sub_sap)) {
                pthread_mutex_lock(&st->mu);
                if (st->sap_n < SRV_MAX_OBJ) {
                    srv_sap_obj_t *r = &st->saps[st->sap_n++];
                    memset(r, 0, sizeof(*r));
                    r->group = o->group_id;
                    r->object = o->object_id;
                    if (o->payload) {
                        size_t pl = moq_rcbuf_len(o->payload);
                        if (pl > sizeof(r->buf)) pl = sizeof(r->buf);
                        memcpy(r->buf, moq_rcbuf_data(o->payload), pl);
                        r->len = pl;
                    }
                }
                pthread_mutex_unlock(&st->mu);
            } else if (st->ev_subscribed &&
                moq_subscription_eq(o->sub, st->sub_ev)) {
                pthread_mutex_lock(&st->mu);
                if (o->end_of_group) st->ev_eog++;
                if (o->payload && st->ev_n < SRV_MAX_OBJ) {
                    srv_sap_obj_t *r = &st->evs[st->ev_n++];
                    memset(r, 0, sizeof(*r));
                    r->group = o->group_id;
                    r->object = o->object_id;
                    size_t pl = moq_rcbuf_len(o->payload);
                    if (pl > sizeof(r->buf)) pl = sizeof(r->buf);
                    memcpy(r->buf, moq_rcbuf_data(o->payload), pl);
                    r->len = pl;
                }
                pthread_mutex_unlock(&st->mu);
            } else if (st->tl_subscribed &&
                moq_subscription_eq(o->sub, st->sub_tl)) {
                pthread_mutex_lock(&st->mu);
                if (st->tl_n < SRV_MAX_OBJ) {
                    srv_sap_obj_t *r = &st->tls[st->tl_n++];
                    memset(r, 0, sizeof(*r));
                    r->group = o->group_id;
                    r->object = o->object_id;
                    if (o->payload) {
                        size_t pl = moq_rcbuf_len(o->payload);
                        if (pl > sizeof(r->buf)) pl = sizeof(r->buf);
                        memcpy(r->buf, moq_rcbuf_data(o->payload), pl);
                        r->len = pl;
                    }
                }
                pthread_mutex_unlock(&st->mu);
            } else if (st->v_subscribed &&
                moq_subscription_eq(o->sub, st->sub_v)) {
                pthread_mutex_lock(&st->mu);
                if (o->status == MOQ_OBJECT_END_OF_TRACK) st->v_eot++;
                if (st->n < SRV_MAX_OBJ) {
                    srv_obj_t *r = &st->objs[st->n++];
                    memset(r, 0, sizeof(*r));
                    r->group = o->group_id;
                    r->object = o->object_id;
                    r->end_of_group = o->end_of_group;
                    r->status = o->status;
                    r->priority = o->publisher_priority;
                    if (o->payload && moq_rcbuf_len(o->payload) > 0)
                        r->first_byte = moq_rcbuf_data(o->payload)[0];
                    if (o->properties && sess_ver == MOQ_VERSION_DRAFT_22) {
                        /* Draft 22 carries LOC-04 metadata. */
                        moq_loc_metadata_t md;
                        moq_bytes_t pb = { moq_rcbuf_data(o->properties),
                                           moq_rcbuf_len(o->properties) };
                        if (moq_loc_parse_metadata(sess_ver,
                                moq_loc_profile_for_version(sess_ver), pb,
                                &md, sizeof(md)) == MOQ_OK) {
                            r->has_ts = (md.present &
                                         MOQ_LOC_METADATA_HAS_TIMESTAMP) != 0;
                            r->ts = md.timestamp;
                        }
                    } else if (o->properties) {
                        moq_loc_headers_t h;
                        moq_loc_headers_init(&h);
                        moq_bytes_t pb = { moq_rcbuf_data(o->properties),
                                           moq_rcbuf_len(o->properties) };
                        if (moq_loc_parse(sess_ver,
                                          moq_loc_profile_for_version(sess_ver),
                                          pb, &h) == MOQ_OK) {
                            r->has_ts = h.has_timestamp;
                            r->ts = h.timestamp;
                            r->keyframe = h.has_video_frame_marking &&
                                          h.video_frame_marking.independent;
                        }
                    }
                }
                pthread_mutex_unlock(&st->mu);
            }
        } else if (ev.kind == MOQ_EVENT_PUBLISH_FINISHED && st->pub_v_ok &&
                   moq_publication_eq(ev.u.publish_finished.pub, st->pub_v)) {
            pthread_mutex_lock(&st->mu);
            st->pv_finished++;
            st->pv_fin_status = ev.u.publish_finished.status_code;
            st->pv_fin_streams = ev.u.publish_finished.stream_count;
            st->pv_fin_cause = (int)ev.u.publish_finished.cause;
            pthread_mutex_unlock(&st->mu);
        } else if (ev.kind == MOQ_EVENT_PUBLISH_FINISHED && st->pub_cat_ok &&
                   moq_publication_eq(ev.u.publish_finished.pub, st->pub_cat)) {
            pthread_mutex_lock(&st->mu);
            st->pc_finished++;
            st->pc_fin_status = ev.u.publish_finished.status_code;
            pthread_mutex_unlock(&st->mu);
        } else if (ev.kind == MOQ_EVENT_SUBSCRIBE_DONE) {
            /* MSF §11.3 step 1: a converting track's live subscription is
             * completed with a status code (Track Ended = 0x2). Capture it per
             * media track so a test can assert the done was sent. */
            const moq_subscribe_done_event_t *dn = &ev.u.subscribe_done;
            pthread_mutex_lock(&st->mu);
            if (st->v_subscribed && moq_subscription_eq(dn->sub, st->sub_v)) {
                st->v_done++;
                st->v_done_status = dn->status_code;
                st->v_done_streams = dn->stream_count;
                st->v_done_seq = ++st->ev_seq;
            } else if (st->a_subscribed &&
                       moq_subscription_eq(dn->sub, st->sub_a)) {
                st->a_done++;
                st->a_done_status = dn->status_code;
                st->a_done_seq = ++st->ev_seq;
            }
            pthread_mutex_unlock(&st->mu);
        } else if (ev.kind == MOQ_EVENT_FETCH_OBJECT) {
            /* The catalog's Joining FETCH(offset 0) delivers the retained
             * generation (gen 0) -- capture it as a catalog generation. */
            const moq_fetch_object_event_t *fo = &ev.u.fetch_object;
            if (st->cat_fetch_issued &&
                moq_fetch_eq(fo->fetch, st->cat_fetch)) {
                srv_capture_catalog(st, fo->group_id, fo->object_id, fo->payload);
            } else if (st->cat_sfetch_issued &&
                       moq_fetch_eq(fo->fetch, st->cat_sfetch)) {
                /* Push bootstrap: the retained catalog. This capture serves
                 * BOTH forms -- the standalone FETCH over the advertised
                 * Largest range, and the publication-keyed Joining FETCH whose
                 * range the session derives. */
                pthread_mutex_lock(&st->mu);
                st->sfetch_obj++;
                st->sfetch_obj_group = fo->group_id;
                st->sfetch_obj_object = fo->object_id;
                if (fo->payload) {
                    size_t n = moq_rcbuf_len(fo->payload);
                    if (n && n <= sizeof(st->sfetch_buf)) {
                        memcpy(st->sfetch_buf, moq_rcbuf_data(fo->payload), n);
                        st->sfetch_len = n;
                    }
                }
                pthread_mutex_unlock(&st->mu);
            }
        } else if (ev.kind == MOQ_EVENT_FETCH_OK) {
            const moq_fetch_ok_event_t *fk = &ev.u.fetch_ok;
            if (st->cat_sfetch_issued &&
                moq_fetch_eq(fk->fetch, st->cat_sfetch)) {
                pthread_mutex_lock(&st->mu);
                st->sfetch_ok++;
                st->sfetch_end_group = fk->end_group;
                st->sfetch_end_object = fk->end_object;
                pthread_mutex_unlock(&st->mu);
            }
        } else if (ev.kind == MOQ_EVENT_FETCH_COMPLETE) {
            const moq_fetch_complete_event_t *fc = &ev.u.fetch_complete;
            if (st->cat_sfetch_issued &&
                moq_fetch_eq(fc->fetch, st->cat_sfetch)) {
                pthread_mutex_lock(&st->mu);
                st->sfetch_done++;
                pthread_mutex_unlock(&st->mu);
            }
        } else if (ev.kind == MOQ_EVENT_FETCH_ERROR) {
            /* Counted, never recovered from: the ordering barrier below is
             * what sequences this exchange, so any FETCH_ERROR is a failure to
             * report rather than something to retry around. */
            const moq_fetch_error_event_t *fe = &ev.u.fetch_error;
            if (st->cat_sfetch_issued &&
                moq_fetch_eq(fe->fetch, st->cat_sfetch)) {
                pthread_mutex_lock(&st->mu);
                st->jfetch_errs++;
                pthread_mutex_unlock(&st->mu);
            }
        } else if (ev.kind == MOQ_EVENT_PUBLICATION_UPDATE_OK) {
            if (st->pub_cat_ok &&
                moq_publication_eq(ev.u.publication_update_ok.pub,
                                   st->pub_cat)) {
                st->cat_upd_acked = true;    /* pump-owned gate */
                pthread_mutex_lock(&st->mu);
                st->cat_upd_ok++;            /* reported under the lock */
                pthread_mutex_unlock(&st->mu);
            }
        }
        moq_event_cleanup(&ev);
    }

    /* Push-mode bootstrap, two shapes over the same accounting. NEITHER is the
     * MSF-01 5 sequence, which requires SUBSCRIBE with a Joining FETCH
     * (offset = 0); both are transport/facade coverage of the push path.
     *
     * push_join: a JOINING FETCH with offset 0 keyed on the catalog
     * PUBLICATION. draft-18 5.1 names PUBLISH as a Joining Location source and
     * 10.12.2.1 derives the range from it, so the consumer supplies no range
     * of its own -- which is the point: it cannot ask for the wrong one.
     *
     * otherwise: a STANDALONE FETCH over exactly
     * [{lg.group,0} .. {lg.group,lg.object+1}), computed by the consumer from
     * the advertised Largest -- coverage of the retained-cache path. */
    /* The join's ordering barrier: one benign REQUEST_UPDATE on the SAME
     * PUBLISH request bidi. PUBLISH_OK was queued on that bidi first, so the
     * peer cannot process the update before it -- and its ACK is therefore
     * positive proof the remote publisher left Pending (Publisher). Only then
     * is the Joining FETCH issued, on its own bidi. Subscriber-priority is
     * chosen deliberately: it changes no Forward state, so the barrier cannot
     * be confused with the transition under test elsewhere. */
    if (st->push_mode && st->push_join && st->pub_cat_ok && !st->cat_upd_done) {
        moq_publication_update_cfg_t uc;
        moq_publication_update_cfg_init(&uc);
        uc.has_subscriber_priority = true;
        uc.subscriber_priority = 200;
        moq_result_t urc =
            moq_session_update_publication(session, st->pub_cat, &uc, now_us);
        if (urc == MOQ_OK) {
            st->cat_upd_issued = true;
            st->cat_upd_done = true;         /* exactly one, never repeated */
            pthread_mutex_lock(&st->mu);
            st->cat_upd_sent++;
            pthread_mutex_unlock(&st->mu);
        } else if (urc != MOQ_ERR_WOULD_BLOCK) {
            /* ONLY WOULD_BLOCK retries. A hard error stops attempting and is
             * recorded exactly -- retrying it forever would turn a real
             * failure into a hang. */
            st->cat_upd_done = true;
            pthread_mutex_lock(&st->mu);
            st->cat_upd_hard++;
            st->cat_upd_last_rc = (int)urc;
            pthread_mutex_unlock(&st->mu);
        }
    }

    if (st->push_mode && st->push_fetch && st->pub_cat_ok &&
        !st->cat_sfetch_issued &&
        (!st->push_join || st->cat_upd_acked)) {
        bool have; uint64_t g, o;
        pthread_mutex_lock(&st->mu);
        have = st->cat_pub_has_lg;
        g = st->cat_pub_lg_group;
        o = st->cat_pub_lg_object;
        pthread_mutex_unlock(&st->mu);
        if (have) {
            /* Same namespace fill_cfg() gives the sender. */
            moq_bytes_t nsparts[2] = {
                { (const uint8_t *)"svc", 3 }, { (const uint8_t *)"demo", 4 },
            };
            moq_fetch_cfg_t fcfg;
            /* sized init: joining_pub lives past the frozen v0 floor */
            moq_fetch_cfg_init_sized(&fcfg, sizeof(fcfg));
            fcfg.track_namespace = (moq_namespace_t){ nsparts, 2 };
            fcfg.track_name = (moq_bytes_t){
                (const uint8_t *)MOQ_MSF_CATALOG_TRACK_NAME,
                strlen(MOQ_MSF_CATALOG_TRACK_NAME) };
            if (st->push_join) {
                fcfg.is_joining = true;
                fcfg.joining_relative = true;
                fcfg.joining_start = 0;     /* offset = 0 */
                fcfg.joining_pub = st->pub_cat;
            } else {
                fcfg.start_group = g;
                fcfg.start_object = 0;
                fcfg.end_group = g;
                fcfg.end_object = o + 1; /* exclusive end == Largest.Object+1 */
            }
            if (moq_session_fetch(session, &fcfg, now_us,
                                  &st->cat_sfetch) == MOQ_OK)
                st->cat_sfetch_issued = true;
        }
    }

    if (atomic_load(&st->ns_accepted) && !st->push_mode) {
        /* Catalog first (always, unless held for a late-joiner test): drives
         * pump activity + discovery. */
        if (!st->cat_hold && !st->cat_subscribed &&
            srv_do_subscribe(session, MOQ_MSF_CATALOG_TRACK_NAME, now_us,
                             &st->sub_cat))
            st->cat_subscribed = true;
        /* Obtain the retained catalog generation via a Joining FETCH(offset 0)
         * (MSF-01 §5) -- a plain SUBSCRIBE delivers only subsequent live
         * generations, not the retained base. */
        if (st->cat_subscribed && !st->cat_fetch_issued) {
            moq_fetch_cfg_t fcfg;
            moq_fetch_cfg_init(&fcfg);
            fcfg.is_joining = true;
            fcfg.joining_relative = true;
            fcfg.joining_start = 0;
            fcfg.joining_sub = st->sub_cat;
            if (moq_session_fetch(session, &fcfg, now_us, &st->cat_fetch) == MOQ_OK)
                st->cat_fetch_issued = true;
        }
        /* Media: gated, so a test can keep "v" unsubscribed while the pump
         * stays live via the catalog. */
        if (!atomic_load(&st->no_subscribe) && !st->v_subscribed && !st->v_unsubscribed &&
            srv_do_subscribe_filtered(session, "v", now_us,
                                      st->v_finite_end, &st->sub_v))
            st->v_subscribed = true;
        /* Demand test: drop the "v" subscription so the sender sees a left. */
        if (atomic_load(&st->unsub_v_request) && st->v_subscribed &&
            !st->v_unsubscribed) {
            moq_session_unsubscribe(session, st->sub_v, now_us);
            st->v_unsubscribed = true;
            st->v_subscribed = false;
        }
        /* Demand test: gracefully close the whole connection (GOAWAY -> bounded
         * drain -> CONNECTION_CLOSE) so the publisher observes SESSION_CLOSED
         * promptly, without an explicit UNSUBSCRIBE. Needs goaway_timeout_us. */
        if (atomic_load(&st->goaway_request) &&
            !atomic_load(&st->goaway_sent)) {
            moq_session_goaway(session, NULL, 0, now_us);
            atomic_store(&st->goaway_sent, true);
        }
        if (st->want_a && !st->a_subscribed &&
            srv_do_subscribe(session, "a", now_us, &st->sub_a))
            st->a_subscribed = true;
        /* Generated SAP timeline track. Optionally delayed until some "v"
         * objects have arrived, to exercise the late-subscriber path (§8.3:
         * the first object must then be an immediate independent timeline). */
        if (st->want_sap && !st->sap_subscribed &&
            srv_count(st) >= st->sap_subscribe_after &&
            srv_do_subscribe(session, "v.sap", now_us, &st->sub_sap))
            st->sap_subscribed = true;
        /* Generated media-timeline track (MSF §7.3), same late-join option. */
        if (st->want_timeline && !st->tl_subscribed &&
            srv_count(st) >= st->timeline_subscribe_after &&
            srv_do_subscribe(session, "v.timeline", now_us, &st->sub_tl))
            st->tl_subscribed = true;
        /* App event timeline (add_event_track), same late-join option. */
        if (st->want_ev && !st->ev_subscribed &&
            srv_count(st) >= st->ev_subscribe_after &&
            srv_do_subscribe(session, "v.events", now_us, &st->sub_ev))
            st->ev_subscribed = true;
    }
    return 0;
}

static int srv_count(srv_state_t *st)
{
    pthread_mutex_lock(&st->mu);
    int n = st->n;
    pthread_mutex_unlock(&st->mu);
    return n;
}

static int srv_v_eot(srv_state_t *st)
{
    pthread_mutex_lock(&st->mu);
    int n = st->v_eot;
    pthread_mutex_unlock(&st->mu);
    return n;
}

static int srv_a_count(srv_state_t *st)
{
    pthread_mutex_lock(&st->mu);
    int n = st->a_count;
    pthread_mutex_unlock(&st->mu);
    return n;
}

static void srv_dones(srv_state_t *st, int *vd, uint64_t *vs,
                      int *ad, uint64_t *as)
{
    pthread_mutex_lock(&st->mu);
    if (vd) *vd = st->v_done;
    if (vs) *vs = st->v_done_status;
    if (ad) *ad = st->a_done;
    if (as) *as = st->a_done_status;
    pthread_mutex_unlock(&st->mu);
}

static void srv_done_seqs(srv_state_t *st, uint64_t *vseq, uint64_t *aseq)
{
    pthread_mutex_lock(&st->mu);
    if (vseq) *vseq = st->v_done_seq;
    if (aseq) *aseq = st->a_done_seq;
    pthread_mutex_unlock(&st->mu);
}

static moq_pq_threaded_t *start_server(const char *cert, const char *key,
                                       srv_state_t *st, int *out_port)
{
    pthread_mutex_init(&st->mu, NULL);   /* st was memset by the caller */
    /* Port range disjoint from the other service tests. */
    static int calls = 0;
    int base = 18900 + (int)(getpid() % 997) + (calls++ * 131);
    for (int attempt = 0; attempt < 8; attempt++) {
        int port = base + attempt * 13;
        moq_pq_threaded_cfg_t cfg;
        moq_pq_threaded_cfg_init_sized(&cfg, sizeof(cfg));
        cfg.alloc = moq_alloc_default();
        cfg.perspective = MOQ_PERSPECTIVE_SERVER;
        cfg.cert_path = cert;
        cfg.key_path = key;
        cfg.port = port;
        cfg.send_request_capacity = true;
        cfg.initial_request_capacity = 16;
        cfg.goaway_timeout_us = st->goaway_timeout_us;  /* 0 = off for most tests */
        cfg.on_lane_pump = server_pump;
        cfg.on_lane_pump_ctx = st;
        /* The default (alpn_count == 0) is the legacy single draft-16 ALPN.
         * A test that needs draft-18 opts in; the server then picks the first
         * of this list the client offers, so a draft-16 client is unaffected. */
        static const char *const alpn18[] = { "moqt-18", "moqt-16" };
        static const char *const alpn22[] = { "moqt-22", "moqt-18", "moqt-16" };
        if (st->offer_d18) {
            cfg.alpn_list = alpn18;
            cfg.alpn_count = 2;
        }
        if (st->offer_d22) {
            cfg.alpn_list = alpn22;
            cfg.alpn_count = 3;
        }
        moq_pq_threaded_t *srv = NULL;
        if (moq_pq_threaded_create(&cfg, &srv) == MOQ_OK) {
            *out_port = port;
            return srv;
        }
    }
    return NULL;
}

/* -- helpers ---------------------------------------------------------- */

static void fill_cfg(moq_media_sender_cfg_t *cfg, moq_bytes_t *parts)
{
    /* Sized preset: several tests set APPENDED fields (drop_without_demand,
     * the lifecycle callbacks) on this cfg; the pointer-only init's frozen
     * v0 struct_size would make production silently ignore them. */
    moq_media_sender_cfg_init_live_sized(cfg, sizeof(*cfg));
    parts[0] = MOQ_BYTES_LITERAL("svc");
    parts[1] = MOQ_BYTES_LITERAL("demo");
    cfg->namespace_ = (moq_namespace_t){ parts, 2 };
}

static moq_endpoint_cfg_t ep_cfg(char *urlbuf, size_t cap, int port)
{
    moq_endpoint_cfg_t c;
    moq_endpoint_cfg_init(&c);
    snprintf(urlbuf, cap, "moqt://127.0.0.1:%d", port);
    c.url = (moq_bytes_t){ (const uint8_t *)urlbuf, strlen(urlbuf) };
    c.insecure_skip_verify = true;
    return c;
}

static void add_video_track(moq_media_sender_t *s, moq_media_track_t **out)
{
    moq_media_track_cfg_t tc;
    moq_media_track_cfg_init(&tc);
    tc.name = MOQ_BYTES_LITERAL("v");
    tc.media_type = MOQ_MEDIA_TYPE_VIDEO;
    tc.packaging = MOQ_MEDIA_PACKAGING_RAW;
    tc.codec = MOQ_BYTES_LITERAL("av01");
    tc.bitrate = 1500000;              /* MSF-01 5.2.22: required for video */
    tc.width = 1280;
    tc.height = 720;
    tc.timescale = 1000000;
    MOQ_TEST_CHECK_EQ_INT((int)moq_media_sender_add_track(s, &tc, out),
                          (int)MOQ_OK);
}

/* As add_video_track, with the framerate MSF-02 5.2.4.1 also requires. */
static void add_video_track_msf02(moq_media_sender_t *s, moq_media_track_t **out)
{
    moq_media_track_cfg_t tc;
    moq_media_track_cfg_init(&tc);
    tc.name = MOQ_BYTES_LITERAL("v");
    tc.media_type = MOQ_MEDIA_TYPE_VIDEO;
    tc.packaging = MOQ_MEDIA_PACKAGING_RAW;
    tc.codec = MOQ_BYTES_LITERAL("av01");
    tc.bitrate = 1500000;
    tc.width = 1280;
    tc.height = 720;
    tc.framerate_millis = 30000;
    tc.timescale = 1000000;
    MOQ_TEST_CHECK_EQ_INT((int)moq_media_sender_add_track(s, &tc, out),
                          (int)MOQ_OK);
}

static void add_audio_track(moq_media_sender_t *s, moq_media_track_t **out)
{
    moq_media_track_cfg_t tc;
    moq_media_track_cfg_init(&tc);
    tc.name = MOQ_BYTES_LITERAL("a");
    tc.media_type = MOQ_MEDIA_TYPE_AUDIO;
    tc.packaging = MOQ_MEDIA_PACKAGING_RAW;
    tc.codec = MOQ_BYTES_LITERAL("opus");
    tc.samplerate = 48000;
    tc.channel_config = MOQ_BYTES_LITERAL("2");
    tc.bitrate = 32000;               /* MSF-01 5.2.22: required for audio */
    MOQ_TEST_CHECK_EQ_INT((int)moq_media_sender_add_track(s, &tc, out),
                          (int)MOQ_OK);
}

static moq_rcbuf_t *mkbuf(size_t n, uint8_t fill)
{
    uint8_t *tmp = (uint8_t *)malloc(n);
    memset(tmp, fill, n);
    moq_rcbuf_t *b = NULL;
    moq_rcbuf_create(moq_alloc_default(), tmp, n, &b);
    free(tmp);
    return b;
}

static moq_media_send_object_t mkobj(moq_rcbuf_t *p, bool sync,
                                     bool starts, bool ends)
{
    moq_media_send_object_t o;
    memset(&o, 0, sizeof(o));
    o.struct_size = sizeof(o);
    o.payload = p;
    o.is_sync = sync;
    o.starts_group = starts;
    o.ends_group = ends;
    return o;
}

/* mkobj + an app-declared SAP type and presentation time (for SAP timeline). */
static moq_media_send_object_t mkobj_sap(moq_rcbuf_t *p, bool sync, bool starts,
                                         bool ends, moq_sap_type_t sap,
                                         uint64_t pts_us)
{
    moq_media_send_object_t o = mkobj(p, sync, starts, ends);
    o.has_sap_type = true;
    o.sap_type = sap;
    o.presentation_time_us = pts_us;
    return o;
}

/* Add a RAW video track "v" with SAP timeline generation enabled. */
static void add_video_track_sap(moq_media_sender_t *s, uint32_t history_groups,
                                moq_media_track_t **out)
{
    moq_media_track_cfg_t tc;
    moq_media_track_cfg_init(&tc);
    tc.name = MOQ_BYTES_LITERAL("v");
    tc.media_type = MOQ_MEDIA_TYPE_VIDEO;
    tc.packaging = MOQ_MEDIA_PACKAGING_RAW;
    tc.codec = MOQ_BYTES_LITERAL("av01");
    tc.bitrate = 1500000;             /* MSF-01 5.2.22: required for video */
    tc.timescale = 1000000;
    tc.emit_sap_timeline = true;
    tc.sap_timeline_history_groups = history_groups;
    MOQ_TEST_CHECK_EQ_INT((int)moq_media_sender_add_track(s, &tc, out),
                          (int)MOQ_OK);
}

static int srv_sap_count(srv_state_t *st)
{
    pthread_mutex_lock(&st->mu);
    int n = st->sap_n;
    pthread_mutex_unlock(&st->mu);
    return n;
}

static int srv_ev_count(srv_state_t *st)
{
    pthread_mutex_lock(&st->mu);
    int n = st->ev_n;
    pthread_mutex_unlock(&st->mu);
    return n;
}

/* Captured "v.events" Object i is Object 0 of Group `group` and carries
 * exactly `rec`. */
static bool srv_ev_is(srv_state_t *st, int i, uint64_t group, const char *rec)
{
    pthread_mutex_lock(&st->mu);
    bool ok = i < st->ev_n && st->evs[i].object == 0 &&
              st->evs[i].group == group && st->evs[i].len == strlen(rec) &&
              memcmp(st->evs[i].buf, rec, strlen(rec)) == 0;
    pthread_mutex_unlock(&st->mu);
    return ok;
}

static void add_event_track(moq_media_sender_t *s, moq_media_track_t *v,
                            uint32_t history, moq_media_track_t **out)
{
    moq_media_event_track_cfg_t ec;
    memset(&ec, 0, sizeof(ec));
    ec.struct_size = sizeof(ec);
    ec.name = MOQ_BYTES_LITERAL("v.events");
    ec.event_type = MOQ_BYTES_LITERAL("urn:example:events");
    ec.history = history;
    MOQ_TEST_CHECK_EQ_INT((int)moq_media_sender_add_event_track(s, v, &ec, out),
                          (int)MOQ_OK);
}

static moq_result_t ev_write(moq_media_sender_t *s, moq_media_track_t *ev,
                             const char *rec)
{
    return moq_media_sender_write_event(s, ev, (const uint8_t *)rec,
                                        strlen(rec));
}

/* write() transfers payload ownership only on MOQ_OK; on any error the caller
 * still owns it. Decref on non-OK so the test never leaks. */
static moq_result_t sap_write(moq_media_sender_t *s, moq_media_track_t *v,
                              moq_media_send_object_t *o)
{
    moq_result_t rc = moq_media_sender_write(s, v, o);
    if (rc != MOQ_OK && o->payload) moq_rcbuf_decref(o->payload);
    return rc;
}

static bool buf_contains(const uint8_t *buf, size_t len, const char *needle)
{
    size_t nl = strlen(needle);
    if (len < nl) return false;
    for (size_t j = 0; j + nl <= len; j++)
        if (memcmp(buf + j, needle, nl) == 0) return true;
    return false;
}

/* True if any captured SAP object's payload contains `needle`. */
static bool srv_sap_any_contains(srv_state_t *st, const char *needle)
{
    bool found = false;
    pthread_mutex_lock(&st->mu);
    for (int i = 0; i < st->sap_n && !found; i++)
        found = buf_contains(st->saps[i].buf, st->saps[i].len, needle);
    pthread_mutex_unlock(&st->mu);
    return found;
}

/* True if a captured object 0 (independent) for timeline group `group` exists.
 * The timeline shares media group ids, so each media-group boundary emits its
 * own Object 0. */
static bool srv_sap_has_obj0(srv_state_t *st, uint64_t group)
{
    bool found = false;
    pthread_mutex_lock(&st->mu);
    for (int i = 0; i < st->sap_n && !found; i++)
        found = st->saps[i].object == 0 && st->saps[i].group == group;
    pthread_mutex_unlock(&st->mu);
    return found;
}

/* True if the independent Object 0 for timeline group `group` contains `a`
 * (and, when b != NULL, both). */
static bool srv_sap_obj0_has(srv_state_t *st, uint64_t group,
                             const char *a, const char *b)
{
    bool found = false;
    pthread_mutex_lock(&st->mu);
    for (int i = 0; i < st->sap_n && !found; i++) {
        if (st->saps[i].object != 0 || st->saps[i].group != group) continue;
        found = buf_contains(st->saps[i].buf, st->saps[i].len, a) &&
                (!b || buf_contains(st->saps[i].buf, st->saps[i].len, b));
    }
    pthread_mutex_unlock(&st->mu);
    return found;
}

/* Add a RAW video track "v" with MSF §7 media-timeline generation enabled. */
static void add_video_track_timeline(moq_media_sender_t *s,
                                     uint32_t history_groups, bool is_live,
                                     uint64_t dur_ms, moq_media_track_t **out)
{
    moq_media_track_cfg_t tc;
    moq_media_track_cfg_init(&tc);
    tc.name = MOQ_BYTES_LITERAL("v");
    tc.media_type = MOQ_MEDIA_TYPE_VIDEO;
    tc.packaging = MOQ_MEDIA_PACKAGING_RAW;
    tc.codec = MOQ_BYTES_LITERAL("av01");
    tc.bitrate = 1500000;             /* MSF-01 5.2.22: required for video */
    tc.timescale = 1000000;
    tc.is_live = is_live;
    tc.has_track_duration = !is_live && dur_ms > 0;
    tc.track_duration_ms = dur_ms;
    tc.emit_media_timeline = true;
    tc.media_timeline_history_groups = history_groups;
    MOQ_TEST_CHECK_EQ_INT((int)moq_media_sender_add_track(s, &tc, out),
                          (int)MOQ_OK);
}

/* True if a captured media-timeline object 0 (independent) for `group` exists. */
static bool srv_tl_has_obj0(srv_state_t *st, uint64_t group)
{
    bool found = false;
    pthread_mutex_lock(&st->mu);
    for (int i = 0; i < st->tl_n && !found; i++)
        found = st->tls[i].object == 0 && st->tls[i].group == group;
    pthread_mutex_unlock(&st->mu);
    return found;
}

/* Decode the captured media-timeline Object 0 for `group` into `out` (cap
 * records). Returns the decoded record count, or -1 if not found / malformed. */
static int srv_tl_decode_obj0(srv_state_t *st, uint64_t group,
                              moq_msf_media_timeline_record_t *out, size_t cap)
{
    int rc = -1;
    pthread_mutex_lock(&st->mu);
    for (int i = 0; i < st->tl_n; i++) {
        if (st->tls[i].object != 0 || st->tls[i].group != group) continue;
        size_t n = 0;
        if (moq_msf_media_timeline_decode(
                (moq_bytes_t){ st->tls[i].buf, st->tls[i].len },
                out, cap, &n) == MOQ_OK)
            rc = (int)n;
        break;
    }
    pthread_mutex_unlock(&st->mu);
    return rc;
}

/* Capture the published catalog JSON into out; returns its length (0 on
 * timeout). */
static size_t capture_catalog(uint8_t *out, size_t cap)
{
    size_t clen = 0;
    for (int i = 0; i < 200 && clen == 0; i++) {
        pthread_mutex_lock(&g_srv.mu);
        clen = g_srv.cat_len;
        if (clen > 0 && clen <= cap) memcpy(out, g_srv.cat_buf, clen);
        else clen = 0;
        pthread_mutex_unlock(&g_srv.mu);
        if (clen == 0) usleep(50000);
    }
    return clen;
}

static bool bytes_eq(moq_bytes_t b, const char *s);   /* defined below */

static const moq_msf_track_t *find_track(const moq_msf_catalog_t *c,
                                         const char *name)
{
    for (size_t i = 0; i < c->track_count; i++)
        if (bytes_eq(c->tracks[i].name, name)) return &c->tracks[i];
    return NULL;
}

/* Distinct objects captured for a catalog group (object 0 + deltas 1..N). */
static int group_obj_count(uint64_t group)
{
    int n = 0;
    pthread_mutex_lock(&g_srv.mu);
    for (int i = 0; i < g_srv.cat_n; i++) {
        if (g_srv.cats[i].group != group) continue;
        bool seen = false;
        for (int j = 0; j < i; j++)
            if (g_srv.cats[j].group == group &&
                g_srv.cats[j].object == g_srv.cats[i].object) { seen = true; break; }
        if (!seen) n++;
    }
    pthread_mutex_unlock(&g_srv.mu);
    return n;
}

/* Copy a captured object's bytes by (group, object); returns its length (0 if
 * not captured). */
static size_t cap_obj(uint64_t group, uint64_t object, uint8_t *out, size_t cap)
{
    size_t len = 0;
    pthread_mutex_lock(&g_srv.mu);
    for (int i = 0; i < g_srv.cat_n; i++)
        if (g_srv.cats[i].group == group && g_srv.cats[i].object == object) {
            len = g_srv.cats[i].len < cap ? g_srv.cats[i].len : cap;
            memcpy(out, g_srv.cats[i].buf, len);
            break;
        }
    pthread_mutex_unlock(&g_srv.mu);
    return len;
}

/* Observation seq of catalog generation `group` (object 0); 0 if not captured. */
static uint64_t cat_gen_seq(uint64_t group)
{
    uint64_t seq = 0;
    pthread_mutex_lock(&g_srv.mu);
    for (int i = 0; i < g_srv.cat_n; i++)
        if (g_srv.cats[i].group == group && g_srv.cats[i].object == 0) {
            seq = g_srv.cats[i].seq;
            break;
        }
    pthread_mutex_unlock(&g_srv.mu);
    return seq;
}

/* Count distinct catalog GROUPS captured (a generation is a group whose
 * object 0 is the independent base and objects 1..N are deltaUpdates). */
static int count_cat_groups(void)
{
    int n = 0;
    pthread_mutex_lock(&g_srv.mu);
    for (int i = 0; i < g_srv.cat_n; i++) {
        bool seen = false;
        for (int j = 0; j < i; j++)
            if (g_srv.cats[j].group == g_srv.cats[i].group) { seen = true; break; }
        if (!seen) n++;
    }
    pthread_mutex_unlock(&g_srv.mu);
    return n;
}

/* Poll until at least `want` distinct catalog groups (generations) captured. */
static int wait_cat_gens(int want, int ticks)
{
    for (int i = 0; i < ticks; i++) {
        if (count_cat_groups() >= want) return count_cat_groups();
        usleep(20000);
    }
    return count_cat_groups();
}

/* Reconstruct catalog GROUP `group` the way the receiver does: parse object 0
 * (the independent base) then apply objects 1..N (deltaUpdates) in order. On
 * success *out is owned (cleanup by caller). Returns false if the group's
 * object 0 was not captured. */
static bool reconstruct_group(uint64_t group, moq_msf_catalog_t *out)
{
    const moq_alloc_t *al = moq_alloc_default();
    memset(out, 0, sizeof(*out));
    /* Find the highest object id captured for the group. */
    long maxobj = -1;
    pthread_mutex_lock(&g_srv.mu);
    for (int i = 0; i < g_srv.cat_n; i++)
        if (g_srv.cats[i].group == group && (long)g_srv.cats[i].object > maxobj)
            maxobj = (long)g_srv.cats[i].object;
    pthread_mutex_unlock(&g_srv.mu);
    if (maxobj < 0) return false;

    bool have = false;
    for (long oid = 0; oid <= maxobj; oid++) {
        uint8_t buf[4096]; size_t len = 0;
        pthread_mutex_lock(&g_srv.mu);
        for (int i = 0; i < g_srv.cat_n; i++)
            if (g_srv.cats[i].group == group &&
                (long)g_srv.cats[i].object == oid) {
                len = g_srv.cats[i].len;
                if (len > sizeof(buf)) len = sizeof(buf);
                memcpy(buf, g_srv.cats[i].buf, len);
                break;
            }
        pthread_mutex_unlock(&g_srv.mu);
        if (!len) continue;
        if (oid == 0) {
            if (moq_msf_catalog_parse(al, (moq_bytes_t){ buf, len }, out) != MOQ_OK)
                return false;
            have = true;
        } else {
            moq_msf_catalog_t delta, next;
            if (moq_msf_catalog_parse(al, (moq_bytes_t){ buf, len }, &delta) != MOQ_OK)
                continue;
            if (moq_msf_catalog_apply_delta(al, out, &delta, &next) == MOQ_OK) {
                moq_msf_catalog_cleanup(al, out);
                *out = next;
            }
            moq_msf_catalog_cleanup(al, &delta);
        }
    }
    return have;
}

/* Reconstruct group `group`; report whether the resulting catalog declares
 * `name`. *object is reported as 0 (the generation's anchor object). */
static bool gen_has(uint64_t group, const char *name,
                    uint64_t *grp, uint64_t *object)
{
    if (grp) *grp = group;
    if (object) *object = 0;
    moq_msf_catalog_t c;
    if (!reconstruct_group(group, &c)) return false;
    bool found = find_track(&c, name) != NULL;
    moq_msf_catalog_cleanup(moq_alloc_default(), &c);
    return found;
}

/* Reconstruct group `group`; whether it is terminal (isComplete + empty). */
static bool gen_is_terminal(uint64_t group, uint64_t *grp, uint64_t *object)
{
    if (grp) *grp = group;
    if (object) *object = 0;
    moq_msf_catalog_t c;
    if (!reconstruct_group(group, &c)) return false;
    bool terminal = c.is_complete && c.track_count == 0;
    moq_msf_catalog_cleanup(moq_alloc_default(), &c);
    return terminal;
}

/* Reconstruct group `group`; whether `name` carries trackDuration == dur. */
static bool gen_track_duration_is(uint64_t group, const char *name, uint64_t dur)
{
    moq_msf_catalog_t c;
    if (!reconstruct_group(group, &c)) return false;
    const moq_msf_track_t *t = find_track(&c, name);
    bool ok = t && !t->is_live && t->has_track_duration &&
              t->track_duration_ms == dur;
    moq_msf_catalog_cleanup(moq_alloc_default(), &c);
    return ok;
}

static bool wait_ready(moq_media_sender_t *s, int ticks)
{
    for (int i = 0; i < ticks; i++) {
        if (moq_media_sender_is_ready(s)) return true;
        if (moq_media_sender_is_fatal(s)) return false;
        usleep(50000);
    }
    return moq_media_sender_is_ready(s);
}

static bool bytes_eq(moq_bytes_t b, const char *s)
{
    size_t n = strlen(s);
    return b.len == n && b.data && memcmp(b.data, s, n) == 0;
}

/* -- Demand-visibility (§7.2) callback capture ----------------------- *
 * The join/left callbacks fire on the sender's network thread; the test thread
 * observes via the seq-cst `joins`/`leaves` counters (a track pointer written
 * before the counter increment is visible once the increment is observed). */
typedef struct {
    atomic_int joins;
    atomic_int leaves;
    moq_media_track_t *last_join_track;
    atomic_int last_join_count;
    moq_media_track_t *last_left_track;
    atomic_int last_left_count;
} demand_state_t;
static demand_state_t g_demand;

static void demand_on_join(void *ctx, moq_media_sender_t *sender,
                           moq_media_track_t *track, size_t active)
{
    demand_state_t *d = (demand_state_t *)ctx;
    (void)sender;
    d->last_join_track = track;
    atomic_store(&d->last_join_count, (int)active);
    atomic_fetch_add(&d->joins, 1);
}

static void demand_on_left(void *ctx, moq_media_sender_t *sender,
                           moq_media_track_t *track, size_t active)
{
    demand_state_t *d = (demand_state_t *)ctx;
    (void)sender;
    d->last_left_track = track;
    atomic_store(&d->last_left_count, (int)active);
    atomic_fetch_add(&d->leaves, 1);
}

/* -- Lifecycle (on_ready / on_closed) callback capture ---------------- *
 * Same memory-ordering scheme as the demand capture: the payload fields are
 * written before the seq-cst counter increment, so the test thread reads
 * them safely once it observes the increment. */
typedef struct {
    atomic_int ready_calls;
    atomic_int closed_calls;
    bool       closed_is_fatal;
    uint64_t   closed_code;
} lifecycle_state_t;
static lifecycle_state_t g_life;

static void life_on_ready(void *ctx, moq_media_sender_t *sender)
{
    (void)sender;
    atomic_fetch_add(&((lifecycle_state_t *)ctx)->ready_calls, 1);
}

static void life_on_closed(void *ctx, moq_media_sender_t *sender,
                           bool is_fatal, uint64_t fatal_code)
{
    lifecycle_state_t *l = (lifecycle_state_t *)ctx;
    (void)sender;
    l->closed_is_fatal = is_fatal;
    l->closed_code = fatal_code;
    atomic_fetch_add(&l->closed_calls, 1);
}

/* -- CMAF object/init builders for the validate_cmaf tests ----------- */

static void wr32be(uint8_t *p, uint32_t v)
{
    p[0] = (uint8_t)(v >> 24); p[1] = (uint8_t)(v >> 16);
    p[2] = (uint8_t)(v >> 8);  p[3] = (uint8_t)v;
}
static size_t box_hdr_(uint8_t *p, uint32_t size, const char *type)
{
    wr32be(p, size); memcpy(p + 4, type, 4); return 8;
}
static size_t put_fb_u32(uint8_t *b, const char *type, uint32_t v)
{
    size_t p = box_hdr_(b, 16, type);
    wr32be(b + p, 0); p += 4;   /* version+flags */
    wr32be(b + p, v); p += 4;   /* payload word */
    return p;
}

/* One CMAF chunk: moof(mfhd traf(tfhd[track_id] tfdt trun[1 sample,flags])) + mdat. */
static size_t build_cmaf_obj(uint8_t *out, uint32_t track_id, uint32_t sflags)
{
    uint8_t traf_in[64]; size_t ti = 0;
    ti += put_fb_u32(traf_in + ti, "tfhd", track_id);
    ti += put_fb_u32(traf_in + ti, "tfdt", 0);
    ti += box_hdr_(traf_in + ti, 20, "trun");
    wr32be(traf_in + ti, 0x00000400); ti += 4;   /* sample-flags present */
    wr32be(traf_in + ti, 1); ti += 4;            /* 1 sample */
    wr32be(traf_in + ti, sflags); ti += 4;
    uint8_t traf[80]; size_t tp = 0;
    tp += box_hdr_(traf + tp, (uint32_t)(8 + ti), "traf");
    memcpy(traf + tp, traf_in, ti); tp += ti;
    uint8_t moofc[128]; size_t mc = 0;
    mc += put_fb_u32(moofc + mc, "mfhd", 1);
    memcpy(moofc + mc, traf, tp); mc += tp;
    size_t p = 0;
    p += box_hdr_(out + p, (uint32_t)(8 + mc), "moof");
    memcpy(out + p, moofc, mc); p += mc;
    p += box_hdr_(out + p, 9, "mdat"); out[p++] = 0xAA;
    return p;
}

/* Minimal AVC init segment whose tkhd carries track_id. */
static size_t build_cmaf_init(uint8_t *buf, uint32_t track_id)
{
    return sender_test_cmaf_init(buf, track_id);
}

static moq_rcbuf_t *mkbuf_bytes(const uint8_t *d, size_t n)
{
    moq_rcbuf_t *b = NULL;
    moq_rcbuf_create(moq_alloc_default(), d, n, &b);
    return b;
}

/* Open a group on CMAF track `v` with a valid sync object (declared TYPE_1
 * when `declare`), so the next object continues that open group. An object
 * written while the track has no open group opens one itself, and is held to
 * the group-start rules. */
static bool open_cmaf_group(moq_media_sender_t *s, moq_media_track_t *v,
                            uint32_t track_id, bool declare)
{
    uint8_t objbuf[256];
    size_t objlen = build_cmaf_obj(objbuf, track_id, 0x02000000);
    moq_rcbuf_t *b = mkbuf_bytes(objbuf, objlen);
    moq_media_send_object_t o = mkobj(b, true, true, false);
    o.has_sap_type = declare;
    o.sap_type = MOQ_SAP_TYPE_1;
    moq_result_t rc = moq_media_sender_write(s, v, &o);
    MOQ_TEST_CHECK_EQ_INT((int)rc, (int)MOQ_OK);
    if (rc != MOQ_OK) moq_rcbuf_decref(b);
    return rc == MOQ_OK;
}

/* Create a pre-ready CMAF sender with a required header. A targeted init_tid
 * tests ID matching; otherwise use the object ID. Return the write result.
 * With starts_group false the object continues a group a valid sync object
 * opened first. */
static moq_result_t try_cmaf_write(bool validate, bool targeted_init_id,
                                   uint32_t init_tid, uint32_t obj_tid,
                                   uint32_t obj_sflags, bool starts_group,
                                   bool malformed)
{
    char url[64];
    moq_endpoint_cfg_t ec = ep_cfg(url, sizeof(url), 1);  /* dead port; pre-ready */
    moq_bytes_t parts[2];
    moq_media_sender_cfg_t cfg;
    fill_cfg(&cfg, parts);
    cfg.endpoint = &ec;
    cfg.validate_cmaf = validate;
    moq_media_sender_t *s = NULL;
    if (moq_media_sender_create(&cfg, &s) != MOQ_OK) return MOQ_ERR_INTERNAL;

    uint8_t initbuf[256];
    moq_media_track_cfg_t tc;
    moq_media_track_cfg_init(&tc);
    tc.name = MOQ_BYTES_LITERAL("v");
    tc.media_type = MOQ_MEDIA_TYPE_VIDEO;
    tc.packaging = MOQ_MEDIA_PACKAGING_CMAF;
    tc.codec = MOQ_BYTES_LITERAL("avc1.640028");
    tc.bitrate = 1500000;             /* MSF-01 5.2.22: required for video */
    tc.timescale = 90000;
    tc.init_data = (moq_bytes_t){ initbuf,
        build_cmaf_init(initbuf, targeted_init_id ? init_tid : obj_tid) };
    moq_media_track_t *v = NULL;
    moq_result_t added = moq_media_sender_add_track(s, &tc, &v);
    MOQ_TEST_CHECK_EQ_INT((int)added, (int)MOQ_OK);
    MOQ_TEST_CHECK(v != NULL);
    if (added != MOQ_OK || !v) {
        moq_media_sender_destroy(s);
        return MOQ_ERR_INTERNAL;
    }

    if (!starts_group && !open_cmaf_group(s, v, obj_tid, false)) {
        moq_media_sender_destroy(s);
        return MOQ_ERR_INTERNAL;
    }
    moq_rcbuf_t *b;
    if (malformed) {
        b = mkbuf(16, 0xEE);   /* not a moof+mdat object */
    } else {
        uint8_t objbuf[256];
        size_t objlen = build_cmaf_obj(objbuf, obj_tid, obj_sflags);
        b = mkbuf_bytes(objbuf, objlen);
    }
    moq_media_send_object_t o = mkobj(b, true, starts_group, false);
    moq_result_t rc = moq_media_sender_write(s, v, &o);
    if (rc != MOQ_OK) moq_rcbuf_decref(b);   /* not queued: caller still owns */

    moq_media_sender_destroy(s);
    return rc;
}

/* Like try_cmaf_write but leaves cfg.validate_cmaf at its cfg_init DEFAULT
 * (no explicit set) -- exercises the default policy. set_passthrough opts out
 * explicitly (validate_cmaf=false). */
static moq_result_t cmaf_write_default_cfg(bool set_passthrough, bool malformed)
{
    char url[64];
    moq_endpoint_cfg_t ec = ep_cfg(url, sizeof(url), 1);  /* dead port; pre-ready */
    moq_bytes_t parts[2];
    moq_media_sender_cfg_t cfg;
    fill_cfg(&cfg, parts);             /* cfg_init default: validate_cmaf = true */
    if (set_passthrough) cfg.validate_cmaf = false;       /* explicit opt-out */
    cfg.endpoint = &ec;
    moq_media_sender_t *s = NULL;
    if (moq_media_sender_create(&cfg, &s) != MOQ_OK) return MOQ_ERR_INTERNAL;

    moq_media_track_cfg_t tc;
    moq_media_track_cfg_init(&tc);
    tc.name = MOQ_BYTES_LITERAL("v");
    tc.media_type = MOQ_MEDIA_TYPE_VIDEO;
    tc.packaging = MOQ_MEDIA_PACKAGING_CMAF;
    tc.codec = MOQ_BYTES_LITERAL("avc1.640028");
    tc.bitrate = 1500000;
    tc.timescale = 90000;
    uint8_t initbuf[256];
    tc.init_data = (moq_bytes_t){ initbuf, build_cmaf_init(initbuf, 1) };
    moq_media_track_t *v = NULL;
    moq_result_t added = moq_media_sender_add_track(s, &tc, &v);
    MOQ_TEST_CHECK_EQ_INT((int)added, (int)MOQ_OK);
    MOQ_TEST_CHECK(v != NULL);
    if (added != MOQ_OK || !v) {
        moq_media_sender_destroy(s);
        return MOQ_ERR_INTERNAL;
    }

    moq_rcbuf_t *b;
    if (malformed) {
        b = mkbuf(16, 0xEE);   /* not a moof+mdat object */
    } else {
        uint8_t objbuf[256];
        size_t objlen = build_cmaf_obj(objbuf, 1, 0x02000000);  /* valid sync */
        b = mkbuf_bytes(objbuf, objlen);
    }
    moq_media_send_object_t o = mkobj(b, true, true, false);
    moq_result_t rc = moq_media_sender_write(s, v, &o);
    if (rc != MOQ_OK) moq_rcbuf_decref(b);   /* not queued: caller still owns */
    moq_media_sender_destroy(s);
    return rc;
}

/* Write one structurally-valid CMAF object with an app-declared SAP type
 * (CMSF §3.6.1) and return the write result. With starts_group false the
 * object continues a group a declared TYPE_1 sync object opened first. */
static moq_result_t try_cmaf_write_sap(bool validate, bool starts_group,
                                       bool has_sap, moq_sap_type_t sap)
{
    char url[64];
    moq_endpoint_cfg_t ec = ep_cfg(url, sizeof(url), 1);  /* dead port; pre-ready */
    moq_bytes_t parts[2];
    moq_media_sender_cfg_t cfg;
    fill_cfg(&cfg, parts);
    cfg.endpoint = &ec;
    cfg.validate_cmaf = validate;
    moq_media_sender_t *s = NULL;
    if (moq_media_sender_create(&cfg, &s) != MOQ_OK) return MOQ_ERR_INTERNAL;

    moq_media_track_cfg_t tc;
    moq_media_track_cfg_init(&tc);
    tc.name = MOQ_BYTES_LITERAL("v");
    tc.media_type = MOQ_MEDIA_TYPE_VIDEO;
    tc.packaging = MOQ_MEDIA_PACKAGING_CMAF;
    tc.codec = MOQ_BYTES_LITERAL("avc1.640028");
    tc.bitrate = 1500000;             /* MSF-01 5.2.22: required for video */
    tc.timescale = 90000;
    uint8_t initbuf[256];
    tc.init_data = (moq_bytes_t){ initbuf, build_cmaf_init(initbuf, 1) };
    moq_media_track_t *v = NULL;
    moq_result_t added = moq_media_sender_add_track(s, &tc, &v);
    MOQ_TEST_CHECK_EQ_INT((int)added, (int)MOQ_OK);
    MOQ_TEST_CHECK(v != NULL);
    if (added != MOQ_OK || !v) {
        moq_media_sender_destroy(s);
        return MOQ_ERR_INTERNAL;
    }

    if (!starts_group && !open_cmaf_group(s, v, 1, true)) {
        moq_media_sender_destroy(s);
        return MOQ_ERR_INTERNAL;
    }
    uint8_t objbuf[256];
    size_t objlen = build_cmaf_obj(objbuf, 1, 0x02000000);  /* valid sync object */
    moq_rcbuf_t *b = mkbuf_bytes(objbuf, objlen);
    moq_media_send_object_t o = mkobj(b, true, starts_group, false);
    o.has_sap_type = has_sap;
    o.sap_type = sap;
    moq_result_t rc = moq_media_sender_write(s, v, &o);
    if (rc != MOQ_OK) moq_rcbuf_decref(b);

    moq_media_sender_destroy(s);
    return rc;
}

/* Index of the delivered "v" object whose payload starts with `marker`, or -1
 * if none arrives within the polling window. */
static int srv_wait_marker(srv_state_t *st, uint8_t marker)
{
    for (int i = 0; i < 200; i++) {
        int cnt = srv_count(st);
        pthread_mutex_lock(&st->mu);
        for (int j = 0; j < cnt; j++) {
            if (st->objs[j].first_byte == marker) {
                pthread_mutex_unlock(&st->mu);
                return j;
            }
        }
        pthread_mutex_unlock(&st->mu);
        usleep(50000);
    }
    return -1;
}

/* Write one RAW keyframe group carrying LOC timestamp `ts` (as
 * capture_time_us, or as the presentation_time_us fallback) and payload
 * marker `marker`. Ownership of the payload stays with this helper unless the
 * sender took it. */
static moq_result_t write_ts(moq_media_sender_t *s, moq_media_track_t *v,
                             uint8_t marker, bool as_capture, uint64_t ts)
{
    moq_rcbuf_t *b = mkbuf(16, marker);
    moq_media_send_object_t o = mkobj(b, true, true, true);
    if (as_capture) {
        o.has_capture_time = true;
        o.capture_time_us = ts;
        o.presentation_time_us = 1000u;
    } else {
        o.presentation_time_us = ts;
    }
    moq_result_t rc = moq_media_sender_write(s, v, &o);
    if (rc != MOQ_OK) moq_rcbuf_decref(b);
    return rc;
}

/* Draft 22 (LOC-04 companion): write one RAW keyframe group whose metadata
 * carries the LOC Timestamp `ts` in UNIX microseconds. */
static moq_result_t write_ts_d22(moq_media_sender_t *s, moq_media_track_t *v,
                                 uint8_t marker, uint64_t ts)
{
    moq_rcbuf_t *b = mkbuf(16, marker);
    moq_media_send_object_t o = mkobj(b, true, true, true);
    moq_media_metadata_t m;
    memset(&m, 0, sizeof(m));
    m.struct_size = sizeof(m);
    moq_loc_metadata_init_sized(&m.loc, sizeof(m.loc));
    m.loc.present = MOQ_LOC_METADATA_HAS_TIMESTAMP;
    m.loc.timestamp = ts;
    o.metadata = &m;
    moq_result_t rc = moq_media_sender_write(s, v, &o);
    if (rc != MOQ_OK) moq_rcbuf_decref(b);
    return rc;
}

/* The delivered "v" object carrying `marker` has LOC timestamp `want`. */
static void check_delivered_ts(uint8_t marker, uint64_t want)
{
    int idx = srv_wait_marker(&g_srv, marker);
    MOQ_TEST_CHECK(idx >= 0);
    if (idx < 0) return;
    pthread_mutex_lock(&g_srv.mu);
    MOQ_TEST_CHECK(g_srv.objs[idx].has_ts);
    MOQ_TEST_CHECK_EQ_U64(g_srv.objs[idx].ts, want);
    pthread_mutex_unlock(&g_srv.mu);
}

/* == RAW LOC timestamp bound on an ESTABLISHED session ================ *
 * Once the session's draft is known, moq_media_sender_write() admits exactly
 * the LOC timestamps that draft's property codec can encode. Draft 16 writes
 * its properties in the QUIC variable-length integer, so a value above
 * MOQ_QUIC_VARINT_MAX is MOQ_ERR_INVAL (payload not taken, sender not fatal)
 * and MOQ_QUIC_VARINT_MAX itself is delivered. Draft 18 writes vi64, which
 * carries the whole uint64 range, so UINT64_MAX is admitted and reaches the
 * subscriber as that exact timestamp -- through capture_time_us and through
 * the presentation_time_us fallback alike. Draft 22 is served by the LOC-04
 * companion, whose RAW objects carry the timestamp in their metadata record:
 * the same full range is admitted and delivered there. The client offers
 * exactly `ver`; the server accepts any of the three. Without picoquic's
 * stream terminal contract the draft-22 case checks the refusal instead: a
 * server offering moqt-22 and a sender whose endpoint offers exactly draft
 * 22 are refused with MOQ_ERR_UNSUPPORTED; the server of the other cases then
 * offers {18, 16}. */
static void loc_ts_bound_case(const char *cert, const char *key,
                              moq_version_t ver)
{
    int port = 0;
    memset(&g_srv, 0, sizeof(g_srv));
#if !TEST_DEFAULT_BACKEND_HOSTS_D22
    if (ver == MOQ_VERSION_DRAFT_22) {
        moq_pq_threaded_cfg_t sc;
        moq_pq_threaded_cfg_init_sized(&sc, sizeof(sc));
        static const char *const alpn22[] = { "moqt-22", "moqt-18", "moqt-16" };
        sc.alloc = moq_alloc_default();
        sc.perspective = MOQ_PERSPECTIVE_SERVER;
        sc.cert_path = cert;
        sc.key_path = key;
        sc.port = 18899;
        sc.on_lane_pump = server_pump;
        sc.on_lane_pump_ctx = &g_srv;
        sc.alpn_list = alpn22;
        sc.alpn_count = 3;
        moq_pq_threaded_t *refused = (moq_pq_threaded_t *)(uintptr_t)1;
        MOQ_TEST_CHECK_EQ_INT((int)moq_pq_threaded_create(&sc, &refused),
                              (int)MOQ_ERR_UNSUPPORTED);
        MOQ_TEST_CHECK(refused == NULL);
        char url[64];
        moq_endpoint_cfg_t ec = ep_cfg(url, sizeof(url), 18899);
        const moq_version_t offer = ver;
        ec.versions.struct_size = sizeof(moq_version_offer_t);
        ec.versions.policy = MOQ_VERSION_POLICY_EXACT;
        ec.versions.versions = &offer;
        ec.versions.version_count = 1;
        moq_bytes_t parts[2];
        moq_media_sender_cfg_t cfg;
        fill_cfg(&cfg, parts);
        cfg.endpoint = &ec;
        cfg.companion_profile = MOQ_MEDIA_COMPANION_D22_MSF01_LOC04_PUBLIC;
        moq_media_sender_t *s = (moq_media_sender_t *)(uintptr_t)1;
        MOQ_TEST_CHECK_EQ_INT((int)moq_media_sender_create(&cfg, &s),
                              (int)MOQ_ERR_UNSUPPORTED);
        MOQ_TEST_CHECK(s == NULL);
        return;
    }
    g_srv.offer_d18 = true;
#else
    g_srv.offer_d22 = true;
#endif
    moq_pq_threaded_t *srv = start_server(cert, key, &g_srv, &port);
    MOQ_TEST_CHECK(srv != NULL);
    if (!srv) return;
    char url[64];
    moq_endpoint_cfg_t ec = ep_cfg(url, sizeof(url), port);
    const moq_version_t offer = ver;
    ec.versions.struct_size = sizeof(moq_version_offer_t);
    ec.versions.policy = MOQ_VERSION_POLICY_EXACT;
    ec.versions.versions = &offer;
    ec.versions.version_count = 1;
    moq_bytes_t parts[2];
    moq_media_sender_cfg_t cfg;
    fill_cfg(&cfg, parts);
    cfg.endpoint = &ec;
    if (ver == MOQ_VERSION_DRAFT_22)
        cfg.companion_profile = MOQ_MEDIA_COMPANION_D22_MSF01_LOC04_PUBLIC;
    moq_media_sender_t *s = NULL;
    MOQ_TEST_CHECK_EQ_INT((int)moq_media_sender_create(&cfg, &s), (int)MOQ_OK);
    if (!s) {
        moq_pq_threaded_stop(srv);
        moq_pq_threaded_destroy(srv);
        return;
    }
    moq_media_track_t *v = NULL;
    add_video_track(s, &v);

    MOQ_TEST_CHECK(wait_ready(s, 300));
    MOQ_TEST_CHECK_EQ_U64(atomic_load(&g_srv.session_version), (uint64_t)ver);

    if (ver == MOQ_VERSION_DRAFT_22) {
        /* An ordinary timestamp first, then the full range. */
        MOQ_TEST_CHECK_EQ_INT((int)write_ts_d22(s, v, 0x41, 5000u), (int)MOQ_OK);
        check_delivered_ts(0x41, 5000u);
        MOQ_TEST_CHECK_EQ_INT((int)write_ts_d22(s, v, 0x47, UINT64_MAX),
                              (int)MOQ_OK);
        check_delivered_ts(0x47, UINT64_MAX);
        MOQ_TEST_CHECK_EQ_INT(
            (int)write_ts_d22(s, v, 0x49, MOQ_QUIC_VARINT_MAX + 1), (int)MOQ_OK);
        check_delivered_ts(0x49, MOQ_QUIC_VARINT_MAX + 1);
        MOQ_TEST_CHECK(!moq_media_sender_is_fatal(s));
        moq_media_sender_destroy(s);
        moq_pq_threaded_stop(srv);
        moq_pq_threaded_destroy(srv);
        return;
    }

    /* An ordinary timestamp first: once it arrives, the subscription is in
     * place and every later probe is a fresh group on a live track. */
    MOQ_TEST_CHECK_EQ_INT((int)write_ts(s, v, 0x41, true, 5000u), (int)MOQ_OK);
    check_delivered_ts(0x41, 5000u);

    if (ver == MOQ_VERSION_DRAFT_16) {
        MOQ_TEST_CHECK_EQ_INT(
            (int)write_ts(s, v, 0x42, true, MOQ_QUIC_VARINT_MAX + 1),
            (int)MOQ_ERR_INVAL);
        MOQ_TEST_CHECK(!moq_media_sender_is_fatal(s));
        MOQ_TEST_CHECK_EQ_INT(
            (int)write_ts(s, v, 0x43, false, MOQ_QUIC_VARINT_MAX + 1),
            (int)MOQ_ERR_INVAL);
        MOQ_TEST_CHECK(!moq_media_sender_is_fatal(s));
        MOQ_TEST_CHECK_EQ_INT(
            (int)write_ts(s, v, 0x44, true, UINT64_MAX), (int)MOQ_ERR_INVAL);
        MOQ_TEST_CHECK_EQ_INT(
            (int)write_ts(s, v, 0x45, true, MOQ_QUIC_VARINT_MAX), (int)MOQ_OK);
        check_delivered_ts(0x45, MOQ_QUIC_VARINT_MAX);
        MOQ_TEST_CHECK_EQ_INT(
            (int)write_ts(s, v, 0x46, false, MOQ_QUIC_VARINT_MAX), (int)MOQ_OK);
        check_delivered_ts(0x46, MOQ_QUIC_VARINT_MAX);
        /* No refused probe reached the wire: each was refused before
         * enqueue, so by the time the later accepted probes have arrived
         * none of them can still be in flight. */
        pthread_mutex_lock(&g_srv.mu);
        for (int j = 0; j < g_srv.n; j++)
            MOQ_TEST_CHECK(g_srv.objs[j].first_byte < 0x42 ||
                           g_srv.objs[j].first_byte > 0x44);
        pthread_mutex_unlock(&g_srv.mu);
    } else {
        MOQ_TEST_CHECK_EQ_INT(
            (int)write_ts(s, v, 0x47, true, UINT64_MAX), (int)MOQ_OK);
        check_delivered_ts(0x47, UINT64_MAX);
        MOQ_TEST_CHECK_EQ_INT(
            (int)write_ts(s, v, 0x48, false, UINT64_MAX), (int)MOQ_OK);
        check_delivered_ts(0x48, UINT64_MAX);
        MOQ_TEST_CHECK_EQ_INT(
            (int)write_ts(s, v, 0x49, true, MOQ_QUIC_VARINT_MAX + 1),
            (int)MOQ_OK);
        check_delivered_ts(0x49, MOQ_QUIC_VARINT_MAX + 1);
    }
    MOQ_TEST_CHECK(!moq_media_sender_is_fatal(s));

    moq_media_sender_destroy(s);
    moq_pq_threaded_stop(srv);
    moq_pq_threaded_destroy(srv);
}

int main(int argc, char **argv)
{
    const char *cert = NULL, *key = NULL;
    for (int i = 1; i < argc; i++) {
        if (!strcmp(argv[i], "--cert") && i + 1 < argc) cert = argv[++i];
        else if (!strcmp(argv[i], "--key") && i + 1 < argc) key = argv[++i];
    }
    if (!cert || !key) {
        fprintf(stderr, "usage: --cert <pem> --key <pem>\n");
        return 1;
    }

    /* == RAW LOC timestamp range validation (no network) ===============
     * Before the session's draft is known the narrowest draft codec bounds
     * the LOC timestamp: a capture/presentation timestamp beyond the QUIC
     * varint range is not encodable on every draft, so
     * moq_media_sender_write() must reject it SYNCHRONOUSLY with
     * MOQ_ERR_INVAL -- before enqueue / payload-ownership transfer -- rather
     * than queue it and fatal the sender at drain time. */
    {
        char url[64];
        moq_endpoint_cfg_t ec = ep_cfg(url, sizeof(url), 9);
        moq_bytes_t parts[2];
        moq_media_sender_cfg_t cfg;
        fill_cfg(&cfg, parts);
        cfg.endpoint = &ec;
        moq_media_sender_t *s = NULL;
        MOQ_TEST_CHECK_EQ_INT((int)moq_media_sender_create(&cfg, &s),
                              (int)MOQ_OK);
        moq_media_track_t *v = NULL;
        add_video_track(s, &v);   /* RAW packaging -> LOC timestamp is encoded */

        /* (1) Explicit capture_time_us out of range -> INVAL, no fatal, and the
         *     payload is NOT taken: the caller still owns it and decrefs below
         *     (a wrongful ownership transfer would surface as a double-free
         *     under a sanitizer build). */
        moq_rcbuf_t *b1 = mkbuf(8, 1);
        moq_media_send_object_t o1 = mkobj(b1, true, true, false);
        o1.has_capture_time = true;
        o1.capture_time_us = MOQ_QUIC_VARINT_MAX + 1;
        MOQ_TEST_CHECK_EQ_INT((int)moq_media_sender_write(s, v, &o1),
                              (int)MOQ_ERR_INVAL);
        MOQ_TEST_CHECK(!moq_media_sender_is_fatal(s));
        moq_rcbuf_decref(b1);     /* ownership not transferred -> caller frees */

        /* (2) Fallback presentation_time_us out of range (has_capture_time
         *     false) is the same LOC sink -> also INVAL, no fatal. */
        moq_rcbuf_t *b2 = mkbuf(8, 2);
        moq_media_send_object_t o2 = mkobj(b2, true, true, false);
        o2.presentation_time_us = MOQ_QUIC_VARINT_MAX + 1;
        MOQ_TEST_CHECK_EQ_INT((int)moq_media_sender_write(s, v, &o2),
                              (int)MOQ_ERR_INVAL);
        MOQ_TEST_CHECK(!moq_media_sender_is_fatal(s));
        moq_rcbuf_decref(b2);

        /* (3) Positive boundary: exactly MOQ_QUIC_VARINT_MAX is encodable and
         *     must be accepted (queued -> MOQ_OK with ownership taken, or
         *     WOULD_BLOCK if the pre-ready buffer is full -- never INVAL). */
        moq_rcbuf_t *b3 = mkbuf(8, 3);
        moq_media_send_object_t o3 = mkobj(b3, true, true, false);
        o3.has_capture_time = true;
        o3.capture_time_us = MOQ_QUIC_VARINT_MAX;
        moq_result_t rc3 = moq_media_sender_write(s, v, &o3);
        MOQ_TEST_CHECK(rc3 == MOQ_OK || rc3 == MOQ_ERR_WOULD_BLOCK);
        if (rc3 != MOQ_OK) moq_rcbuf_decref(b3);   /* own it back unless taken */
        MOQ_TEST_CHECK(!moq_media_sender_is_fatal(s));

        moq_media_sender_destroy(s);
    }

    /* == The LOC value bound the sender reads is the encoder's own ======== *
     * moq_loc_value_max_for_version reports, per draft, the largest value
     * that draft's LOC encoder accepts as a timestamp (moq_loc_encode for
     * LOC-01 on drafts 16 and 18, moq_loc_encode_metadata for LOC-04 on
     * draft 22): that value encodes, one above it (where one exists) is
     * refused, and an unregistered version reports 0. */
    {
        static const moq_version_t drafts[] = {
            MOQ_VERSION_DRAFT_16, MOQ_VERSION_DRAFT_18, MOQ_VERSION_DRAFT_22,
        };
        static const uint64_t want[] = {
            MOQ_QUIC_VARINT_MAX, UINT64_MAX, UINT64_MAX,
        };
        for (size_t i = 0; i < sizeof(drafts) / sizeof(drafts[0]); i++) {
            const uint64_t max = moq_loc_value_max_for_version(drafts[i]);
            MOQ_TEST_CHECK_EQ_U64(max, want[i]);
            if (drafts[i] == MOQ_VERSION_DRAFT_22) {
                moq_loc_metadata_t md;
                moq_loc_metadata_init_sized(&md, sizeof(md));
                md.present = MOQ_LOC_METADATA_HAS_TIMESTAMP;
                md.timestamp = max;
                moq_rcbuf_t *props = NULL;
                MOQ_TEST_CHECK_EQ_INT(
                    (int)moq_loc_encode_metadata(moq_alloc_default(), drafts[i],
                        moq_loc_profile_for_version(drafts[i]), &md, &props),
                    (int)MOQ_OK);
                if (props) moq_rcbuf_decref(props);
                continue;
            }
            moq_loc_headers_t h;
            moq_loc_headers_init(&h);
            h.has_timestamp = true;
            h.timestamp = max;
            moq_rcbuf_t *props = NULL;
            MOQ_TEST_CHECK_EQ_INT(
                (int)moq_loc_encode(moq_alloc_default(), drafts[i],
                                    moq_loc_profile_for_version(drafts[i]),
                                    &h, &props),
                (int)MOQ_OK);
            if (props) moq_rcbuf_decref(props);
            if (max != UINT64_MAX) {
                h.timestamp = max + 1;
                props = NULL;
                MOQ_TEST_CHECK_EQ_INT(
                    (int)moq_loc_encode(moq_alloc_default(), drafts[i],
                                        moq_loc_profile_for_version(drafts[i]),
                                        &h, &props),
                    (int)MOQ_ERR_INVAL);
                MOQ_TEST_CHECK(props == NULL);
            }
        }
        MOQ_TEST_CHECK_EQ_U64(moq_loc_value_max_for_version((moq_version_t)0),
                              0);
    }

    loc_ts_bound_case(cert, key, MOQ_VERSION_DRAFT_16);
    loc_ts_bound_case(cert, key, MOQ_VERSION_DRAFT_18);
    loc_ts_bound_case(cert, key, MOQ_VERSION_DRAFT_22);

    /* == cfg validation (no network) =================================== */
    {
        moq_media_sender_t *s = (moq_media_sender_t *)(uintptr_t)0x1;
        moq_bytes_t parts[2];
        moq_media_sender_cfg_t cfg;

        MOQ_TEST_CHECK_EQ_INT((int)moq_media_sender_create(NULL, &s),
                              (int)MOQ_ERR_INVAL);
        fill_cfg(&cfg, parts);
        cfg.struct_size = 4;
        MOQ_TEST_CHECK_EQ_INT((int)moq_media_sender_create(&cfg, &s),
                              (int)MOQ_ERR_INVAL);

        /* Missing namespace. */
        fill_cfg(&cfg, parts);
        cfg.namespace_.count = 0;
        MOQ_TEST_CHECK_EQ_INT((int)moq_media_sender_create(&cfg, &s),
                              (int)MOQ_ERR_INVAL);

        /* Incoherent span. */
        fill_cfg(&cfg, parts);
        parts[1] = (moq_bytes_t){ NULL, 4 };
        MOQ_TEST_CHECK_EQ_INT((int)moq_media_sender_create(&cfg, &s),
                              (int)MOQ_ERR_INVAL);

        /* Backpressure is a forced choice: plain init leaves it UNSET. */
        moq_media_sender_cfg_init(&cfg);
        MOQ_TEST_CHECK_EQ_INT((int)cfg.backpressure,
                              (int)MOQ_MEDIA_SEND_BP_UNSET);
        parts[0] = MOQ_BYTES_LITERAL("svc");
        parts[1] = MOQ_BYTES_LITERAL("demo");
        cfg.namespace_ = (moq_namespace_t){ parts, 2 };
        cfg.endpoint = (const moq_endpoint_cfg_t *)(uintptr_t)0x1;
        MOQ_TEST_CHECK_EQ_INT((int)moq_media_sender_create(&cfg, &s),
                              (int)MOQ_ERR_INVAL);

        /* Presets set policies. */
        moq_media_sender_cfg_init_live(&cfg);
        MOQ_TEST_CHECK_EQ_INT((int)cfg.backpressure,
                              (int)MOQ_MEDIA_SEND_BP_DROP_TO_KEYFRAME);
        moq_media_sender_cfg_init_lossless(&cfg);
        MOQ_TEST_CHECK_EQ_INT((int)cfg.backpressure,
                              (int)MOQ_MEDIA_SEND_BP_BLOCK_TIMEOUT);
        MOQ_TEST_CHECK(cfg.block_timeout_us > 0);

        /* create requires an endpoint cfg; attach forbids one. */
        fill_cfg(&cfg, parts);
        cfg.endpoint = NULL;
        MOQ_TEST_CHECK_EQ_INT((int)moq_media_sender_create(&cfg, &s),
                              (int)MOQ_ERR_INVAL);
        MOQ_TEST_CHECK(s == NULL);
    }

    /* == END_OF_TRACK marker is non-evictable under drop backpressure ==== *
     * Pre-ready, DROP_TO_KEYFRAME, cap 1: end_track(v) queues the only entry
     * (the terminal marker). A sync write on another track must NOT evict it:
     * the write is refused (WOULD_BLOCK), nothing is dropped, and the ended
     * track stays ended. (Server-free deterministic test -- runs even when the
     * later network phases cannot bind UDP locally.) */
    {
        char url[64];
        moq_endpoint_cfg_t ec = ep_cfg(url, sizeof(url), 9);
        moq_bytes_t parts[2];
        moq_media_sender_cfg_t cfg;
        fill_cfg(&cfg, parts);                 /* DROP_TO_KEYFRAME */
        cfg.endpoint = &ec;
        cfg.pre_ready_max_objects = 1;
        moq_media_sender_t *s = NULL;
        MOQ_TEST_CHECK_EQ_INT((int)moq_media_sender_create(&cfg, &s),
                              (int)MOQ_OK);
        moq_media_track_t *v = NULL, *a = NULL;
        add_video_track(s, &v);
        add_audio_track(s, &a);

        /* Queue the terminal marker for v (the only queue entry). */
        MOQ_TEST_CHECK_EQ_INT((int)moq_media_sender_end_track(s, v),
                              (int)MOQ_OK);

        /* A sync object on a must not make room by evicting v's terminal. */
        moq_rcbuf_t *b = mkbuf(8, 1);
        moq_media_send_object_t o = mkobj(b, true, true, false); /* keyframe */
        MOQ_TEST_CHECK_EQ_INT((int)moq_media_sender_write(s, a, &o),
                              (int)MOQ_ERR_WOULD_BLOCK);
        moq_rcbuf_decref(b);                    /* retained on WOULD_BLOCK */

        moq_media_sender_stats_t st;
        (void)moq_media_sender_get_stats(s, &st, sizeof(st));
        MOQ_TEST_CHECK_EQ_U64(st.objects_dropped, 0); /* terminal NOT dropped */
        MOQ_TEST_CHECK_EQ_U64(st.groups_dropped, 0);

        /* The ended track stays ended: idempotent end, writes refused. */
        MOQ_TEST_CHECK_EQ_INT((int)moq_media_sender_end_track(s, v),
                              (int)MOQ_OK);
        moq_rcbuf_t *b2 = mkbuf(8, 2);
        moq_media_send_object_t o2 = mkobj(b2, true, true, false);
        MOQ_TEST_CHECK_EQ_INT((int)moq_media_sender_write(s, v, &o2),
                              (int)MOQ_ERR_WRONG_STATE);
        moq_rcbuf_decref(b2);

        moq_media_sender_destroy(s);
    }

    /* == drops still evict real media around a queued terminal (cap 2) ==== *
     * Anti-over-broad guard: a terminal marker plus an evictable media group
     * are queued; a later anchored write evicts the MEDIA group (a real drop)
     * and succeeds, while the terminal marker is preserved. This proves terminal
     * preservation does not "disable all drops whenever a terminal exists". */
    {
        char url[64];
        moq_endpoint_cfg_t ec = ep_cfg(url, sizeof(url), 9);
        moq_bytes_t parts[2];
        moq_media_sender_cfg_t cfg;
        fill_cfg(&cfg, parts);                 /* DROP_TO_KEYFRAME */
        cfg.endpoint = &ec;
        cfg.pre_ready_max_objects = 2;
        moq_media_sender_t *s = NULL;
        MOQ_TEST_CHECK_EQ_INT((int)moq_media_sender_create(&cfg, &s),
                              (int)MOQ_OK);
        moq_media_track_t *v = NULL, *a = NULL;
        add_video_track(s, &v);
        add_audio_track(s, &a);

        /* Terminal on v, then a sync group on a -> queue full (2/2). */
        MOQ_TEST_CHECK_EQ_INT((int)moq_media_sender_end_track(s, v),
                              (int)MOQ_OK);
        moq_rcbuf_t *b = mkbuf(8, 1);
        moq_media_send_object_t o = mkobj(b, true, true, true);  /* group 0 */
        moq_result_t rc = moq_media_sender_write(s, a, &o);
        if (rc != MOQ_OK) moq_rcbuf_decref(b);
        MOQ_TEST_CHECK_EQ_INT((int)rc, (int)MOQ_OK);

        /* A second anchored object on a (new group) re-anchors a: it evicts a's
         * older group (a real media drop), succeeds, and preserves the terminal. */
        moq_rcbuf_t *b2 = mkbuf(8, 2);
        moq_media_send_object_t o2 = mkobj(b2, true, true, true); /* group 1 */
        rc = moq_media_sender_write(s, a, &o2);
        if (rc != MOQ_OK) moq_rcbuf_decref(b2);
        MOQ_TEST_CHECK_EQ_INT((int)rc, (int)MOQ_OK);  /* media was evictable */

        moq_media_sender_stats_t st;
        (void)moq_media_sender_get_stats(s, &st, sizeof(st));
        MOQ_TEST_CHECK(st.objects_dropped >= 1);      /* a's old group dropped */

        /* v stays ended (terminal preserved): idempotent end. */
        MOQ_TEST_CHECK_EQ_INT((int)moq_media_sender_end_track(s, v),
                              (int)MOQ_OK);
        moq_media_sender_destroy(s);
    }

    /* == attach/create ownership + stop gating ========================= */
    {
        int port = 0;
        memset(&g_srv, 0, sizeof(g_srv));
        moq_pq_threaded_t *srv = start_server(cert, key, &g_srv, &port);
        MOQ_TEST_CHECK(srv != NULL);
        if (!srv) return 1;

        char url[64];
        moq_endpoint_cfg_t ec = ep_cfg(url, sizeof(url), port);
        moq_endpoint_t *ep = NULL;
        MOQ_TEST_CHECK_EQ_INT((int)moq_endpoint_connect(&ec, &ep),
                              (int)MOQ_OK);

        /* attach forbids an endpoint cfg (structural "ignored"). */
        moq_bytes_t parts[2];
        moq_media_sender_cfg_t cfg;
        fill_cfg(&cfg, parts);
        cfg.endpoint = &ec;
        moq_media_sender_t *s = NULL;
        MOQ_TEST_CHECK_EQ_INT((int)moq_media_sender_attach(ep, &cfg, &s),
                              (int)MOQ_ERR_INVAL);

        fill_cfg(&cfg, parts);
        MOQ_TEST_CHECK_EQ_INT((int)moq_media_sender_attach(ep, &cfg, &s),
                              (int)MOQ_OK);
        MOQ_TEST_CHECK(s != NULL);

        /* One sender per endpoint. */
        moq_media_sender_t *s2 = NULL;
        MOQ_TEST_CHECK_EQ_INT((int)moq_media_sender_attach(ep, &cfg, &s2),
                              (int)MOQ_ERR_WRONG_STATE);
        MOQ_TEST_CHECK(s2 == NULL);

        /* Endpoint stop is blocked while a sender is attached. */
        MOQ_TEST_CHECK_EQ_INT((int)moq_endpoint_stop(ep),
                              (int)MOQ_ERR_WRONG_STATE);

        moq_media_sender_destroy(s);

        /* After destroy the attachment is gone; stop succeeds. */
        MOQ_TEST_CHECK_EQ_INT((int)moq_endpoint_stop(ep), (int)MOQ_OK);
        moq_endpoint_destroy(ep);
        moq_pq_threaded_stop(srv);
        moq_pq_threaded_destroy(srv);
    }

    /* == pre-ready queue: keyframe + deltas, no silent drop ============ */
    {
        int port = 0;
        memset(&g_srv, 0, sizeof(g_srv));
        moq_pq_threaded_t *srv = start_server(cert, key, &g_srv, &port);
        MOQ_TEST_CHECK(srv != NULL);
        if (!srv) return 1;
        char url[64];
        moq_endpoint_cfg_t ec = ep_cfg(url, sizeof(url), port);
        moq_bytes_t parts[2];
        moq_media_sender_cfg_t cfg;
        fill_cfg(&cfg, parts);
        cfg.endpoint = &ec;
        moq_media_sender_t *s = NULL;
        MOQ_TEST_CHECK_EQ_INT((int)moq_media_sender_create(&cfg, &s),
                              (int)MOQ_OK);
        moq_media_track_t *v = NULL;
        add_video_track(s, &v);

        /* A keyframe then two deltas, before ready: all accepted. */
        moq_rcbuf_t *b;
        moq_media_send_object_t o;
        b = mkbuf(16, 0); o = mkobj(b, true, true, false);
        moq_result_t rc = moq_media_sender_write(s, v, &o);
        if (rc != MOQ_OK) moq_rcbuf_decref(b);
        MOQ_TEST_CHECK_EQ_INT((int)rc, (int)MOQ_OK);
        b = mkbuf(16, 1); o = mkobj(b, false, false, false);
        rc = moq_media_sender_write(s, v, &o);
        if (rc != MOQ_OK) moq_rcbuf_decref(b);
        MOQ_TEST_CHECK_EQ_INT((int)rc, (int)MOQ_OK);
        b = mkbuf(16, 2); o = mkobj(b, false, false, true);
        rc = moq_media_sender_write(s, v, &o);
        if (rc != MOQ_OK) moq_rcbuf_decref(b);
        MOQ_TEST_CHECK_EQ_INT((int)rc, (int)MOQ_OK);

        moq_media_sender_destroy(s);   /* queued refs released cleanly */
        moq_pq_threaded_stop(srv);
        moq_pq_threaded_destroy(srv);
    }

    /* == pre-ready overflow: a single GOP over the bound -> WOULD_BLOCK = *
     * No network needed: connect to a silent UDP port so the sender never
     * reaches ready, keep writing one big GOP (keyframe + deltas) into a
     * tiny pre-ready bound. The keyframe must stay (sync anchor), so once
     * the bound is hit a non-anchor delta cannot evict it -> WOULD_BLOCK
     * with the caller still owning the buffer. */
    {
        char url[64];
        moq_endpoint_cfg_t ec = ep_cfg(url, sizeof(url), 9);  /* discard */
        moq_bytes_t parts[2];
        moq_media_sender_cfg_t cfg;
        fill_cfg(&cfg, parts);          /* DROP_TO_KEYFRAME */
        cfg.endpoint = &ec;
        cfg.pre_ready_max_objects = 3;  /* keyframe + 2 deltas fit; 4th not */
        moq_media_sender_t *s = NULL;
        MOQ_TEST_CHECK_EQ_INT((int)moq_media_sender_create(&cfg, &s),
                              (int)MOQ_OK);
        moq_media_track_t *v = NULL;
        add_video_track(s, &v);

        moq_rcbuf_t *b; moq_media_send_object_t o; moq_result_t rc;
        b = mkbuf(8, 0); o = mkobj(b, true, true, false);   /* keyframe */
        rc = moq_media_sender_write(s, v, &o);
        if (rc != MOQ_OK) moq_rcbuf_decref(b);
        MOQ_TEST_CHECK_EQ_INT((int)rc, (int)MOQ_OK);
        for (int i = 1; i <= 2; i++) {                       /* 2 deltas */
            b = mkbuf(8, (uint8_t)i); o = mkobj(b, false, false, false);
            rc = moq_media_sender_write(s, v, &o);
            if (rc != MOQ_OK) moq_rcbuf_decref(b);
            MOQ_TEST_CHECK_EQ_INT((int)rc, (int)MOQ_OK);
        }
        /* The 4th object (a delta of the same GOP) cannot fit without
         * evicting the keyframe -> WOULD_BLOCK, ownership retained. */
        b = mkbuf(8, 3); o = mkobj(b, false, false, false);
        rc = moq_media_sender_write(s, v, &o);
        MOQ_TEST_CHECK_EQ_INT((int)rc, (int)MOQ_ERR_WOULD_BLOCK);
        moq_rcbuf_decref(b);            /* caller still owns it */

        moq_media_sender_destroy(s);
    }

    /* == pre-ready drop: a new keyframe re-anchors, old GOP evicted ===== */
    {
        char url[64];
        moq_endpoint_cfg_t ec = ep_cfg(url, sizeof(url), 9);
        moq_bytes_t parts[2];
        moq_media_sender_cfg_t cfg;
        fill_cfg(&cfg, parts);          /* DROP_TO_KEYFRAME */
        cfg.endpoint = &ec;
        cfg.pre_ready_max_objects = 2;
        moq_media_sender_t *s = NULL;
        MOQ_TEST_CHECK_EQ_INT((int)moq_media_sender_create(&cfg, &s),
                              (int)MOQ_OK);
        moq_media_track_t *v = NULL;
        add_video_track(s, &v);

        moq_rcbuf_t *b; moq_media_send_object_t o; moq_result_t rc;
        b = mkbuf(8, 0); o = mkobj(b, true, true, true);     /* GOP 0 key */
        rc = moq_media_sender_write(s, v, &o);
        if (rc != MOQ_OK) moq_rcbuf_decref(b);
        MOQ_TEST_CHECK_EQ_INT((int)rc, (int)MOQ_OK);
        b = mkbuf(8, 1); o = mkobj(b, true, true, true);     /* GOP 1 key */
        rc = moq_media_sender_write(s, v, &o);
        if (rc != MOQ_OK) moq_rcbuf_decref(b);
        MOQ_TEST_CHECK_EQ_INT((int)rc, (int)MOQ_OK);
        /* A third keyframe re-anchors; the oldest GOP is evicted, fits. */
        b = mkbuf(8, 2); o = mkobj(b, true, true, true);     /* GOP 2 key */
        rc = moq_media_sender_write(s, v, &o);
        if (rc != MOQ_OK) moq_rcbuf_decref(b);
        MOQ_TEST_CHECK_EQ_INT((int)rc, (int)MOQ_OK);

        moq_media_sender_destroy(s);
    }

    /* == bad inputs: malformed span, leading non-sync, foreign track ==== */
    {
        char url[64];
        moq_endpoint_cfg_t ec = ep_cfg(url, sizeof(url), 9);
        moq_bytes_t parts[2];
        moq_media_sender_cfg_t cfg;
        fill_cfg(&cfg, parts);
        cfg.endpoint = &ec;
        moq_media_sender_t *s = NULL;
        MOQ_TEST_CHECK_EQ_INT((int)moq_media_sender_create(&cfg, &s),
                              (int)MOQ_OK);

        /* add_track with an incoherent optional span -> INVAL, no crash. */
        moq_media_track_cfg_t tc;
        moq_media_track_cfg_init(&tc);
        tc.name = MOQ_BYTES_LITERAL("v");
        tc.media_type = MOQ_MEDIA_TYPE_VIDEO;
        tc.packaging = MOQ_MEDIA_PACKAGING_RAW;
        tc.codec = (moq_bytes_t){ NULL, 4 };   /* len>0, data==NULL */
        moq_media_track_t *bad = NULL;
        MOQ_TEST_CHECK_EQ_INT((int)moq_media_sender_add_track(s, &tc, &bad),
                              (int)MOQ_ERR_INVAL);
        MOQ_TEST_CHECK(bad == NULL);

        moq_media_track_t *v = NULL;
        add_video_track(s, &v);

        /* A leading delta (no sync point yet) cannot anchor the stream:
         * WOULD_BLOCK, ownership retained. */
        moq_rcbuf_t *b = mkbuf(8, 0);
        moq_media_send_object_t o = mkobj(b, false, false, false);
        MOQ_TEST_CHECK_EQ_INT((int)moq_media_sender_write(s, v, &o),
                              (int)MOQ_ERR_WOULD_BLOCK);
        moq_rcbuf_decref(b);

        /* Queue a real keyframe on v: now the sender has an anchor. */
        b = mkbuf(8, 1); o = mkobj(b, true, true, false);
        moq_result_t rc = moq_media_sender_write(s, v, &o);
        if (rc != MOQ_OK) moq_rcbuf_decref(b);
        MOQ_TEST_CHECK_EQ_INT((int)rc, (int)MOQ_OK);

        /* Per-track anchor: a SECOND track's first object being a delta is
         * refused even though v has a keyframe queued -- the anchor is per
         * track, not sender-global. */
        moq_media_track_t *a = NULL;
        add_audio_track(s, &a);
        b = mkbuf(8, 2); o = mkobj(b, false, false, false);
        MOQ_TEST_CHECK_EQ_INT((int)moq_media_sender_write(s, a, &o),
                              (int)MOQ_ERR_WOULD_BLOCK);
        moq_rcbuf_decref(b);
        /* a's own keyframe anchors it -> accepted. */
        b = mkbuf(8, 3); o = mkobj(b, true, true, false);
        rc = moq_media_sender_write(s, a, &o);
        if (rc != MOQ_OK) moq_rcbuf_decref(b);
        MOQ_TEST_CHECK_EQ_INT((int)rc, (int)MOQ_OK);

        /* §7.4: app properties on a RAW track -> INVAL (the service owns
         * the RAW/LOC block in v0), ownership retained. */
        moq_rcbuf_t *xp = mkbuf(4, 0xAA);
        moq_rcbuf_t *pl = mkbuf(8, 4);
        o = mkobj(pl, true, true, false);
        o.properties = xp;
        MOQ_TEST_CHECK_EQ_INT((int)moq_media_sender_write(s, v, &o),
                              (int)MOQ_ERR_INVAL);
        moq_rcbuf_decref(pl);          /* both refs retained on INVAL */
        moq_rcbuf_decref(xp);

        /* A track owned by a different sender -> INVAL (no deref of a
         * foreign/opaque handle). */
        char url2[64];
        moq_endpoint_cfg_t ec2 = ep_cfg(url2, sizeof(url2), 9);
        moq_bytes_t parts2[2];
        moq_media_sender_cfg_t cfg2;
        fill_cfg(&cfg2, parts2);
        cfg2.endpoint = &ec2;
        moq_media_sender_t *s2 = NULL;
        MOQ_TEST_CHECK_EQ_INT((int)moq_media_sender_create(&cfg2, &s2),
                              (int)MOQ_OK);
        moq_media_track_t *v2 = NULL;
        add_video_track(s2, &v2);
        b = mkbuf(8, 0); o = mkobj(b, true, true, true);
        MOQ_TEST_CHECK_EQ_INT((int)moq_media_sender_write(s, v2, &o),
                              (int)MOQ_ERR_INVAL);   /* v2 belongs to s2 */
        moq_rcbuf_decref(b);

        moq_media_sender_destroy(s2);
        moq_media_sender_destroy(s);
    }

    /* == CMSF §4.2: protected CMAF track requires protected init ========= *
     * A CMAF track that declares contentProtectionRefIDs is CENC-encrypted, so
     * add_track requires a non-empty init carrying the CENC boxes
     * (sinf/schm/schi/tenc). Clear or missing init is rejected -- always-on
     * catalog coherence. The reject paths must free the partial track. */
    {
        char url[64];
        moq_endpoint_cfg_t ec = ep_cfg(url, sizeof(url), 9);
        moq_bytes_t parts[2];
        moq_media_sender_cfg_t cfg;
        fill_cfg(&cfg, parts);
        cfg.endpoint = &ec;
        moq_bytes_t kids[] = { MOQ_BYTES_LITERAL("01234567-89ab-cdef-0123-456789abcdef") };
        moq_cmsf_content_protection_t cp;
        memset(&cp, 0, sizeof(cp));
        cp.ref_id = MOQ_BYTES_LITERAL("cp1");
        cp.default_kids = kids;
        cp.default_kid_count = 1;
        cp.scheme = MOQ_BYTES_LITERAL("cbcs");
        cp.drm_system.system_id = MOQ_BYTES_LITERAL("9a04f079-9840-4286-ab92-e65be0885f95");
        cfg.content_protections = &cp;
        cfg.content_protection_count = 1;

        moq_media_sender_t *s = NULL;
        MOQ_TEST_CHECK_EQ_INT((int)moq_media_sender_create(&cfg, &s),
                              (int)MOQ_OK);

        moq_bytes_t refs[] = { MOQ_BYTES_LITERAL("cp1") };

        /* Protected CMAF track + protected (CENC) init -> OK. */
        {
            const uint8_t avcc[] = { 0x01 };
            const uint8_t kid[16] = { 0 };
            uint8_t initbuf[1024];
            size_t initlen = moq_test_build_cmaf_init_cenc(
                initbuf, 1, 90000, 320, 240, avcc, sizeof(avcc),
                "cbcs", 1, 8, kid, 0, MOQ_TEST_CENC_OK);
            moq_media_track_cfg_t tc;
            moq_media_track_cfg_init(&tc);
            tc.name = MOQ_BYTES_LITERAL("enc");
            tc.media_type = MOQ_MEDIA_TYPE_VIDEO;
            tc.packaging = MOQ_MEDIA_PACKAGING_CMAF;
            tc.codec = MOQ_BYTES_LITERAL("avc1.640028");
            tc.bitrate = 1500000;             /* MSF-01 5.2.22 */
            tc.init_data = (moq_bytes_t){ initbuf, initlen };
            tc.content_protection_ref_ids = refs;
            tc.content_protection_ref_id_count = 1;
            moq_media_track_t *t = NULL;
            MOQ_TEST_CHECK_EQ_INT((int)moq_media_sender_add_track(s, &tc, &t),
                                  (int)MOQ_OK);
            MOQ_TEST_CHECK(t != NULL);
        }

        /* Protected CMAF track + clear (unencrypted) init -> INVAL. */
        {
            uint8_t initbuf[256];
            size_t initlen = build_cmaf_init(initbuf, 1);
            moq_media_track_cfg_t tc;
            moq_media_track_cfg_init(&tc);
            tc.name = MOQ_BYTES_LITERAL("enc-clear");
            tc.media_type = MOQ_MEDIA_TYPE_VIDEO;
            tc.packaging = MOQ_MEDIA_PACKAGING_CMAF;
            tc.codec = MOQ_BYTES_LITERAL("avc1.640028");
            tc.bitrate = 1500000;             /* MSF-01 5.2.22 */
            tc.init_data = (moq_bytes_t){ initbuf, initlen };
            tc.content_protection_ref_ids = refs;
            tc.content_protection_ref_id_count = 1;
            moq_media_track_t *t = NULL;
            MOQ_TEST_CHECK_EQ_INT((int)moq_media_sender_add_track(s, &tc, &t),
                                  (int)MOQ_ERR_INVAL);
            MOQ_TEST_CHECK(t == NULL);
        }

        /* Protected CMAF track + no init -> INVAL. */
        {
            moq_media_track_cfg_t tc;
            moq_media_track_cfg_init(&tc);
            tc.name = MOQ_BYTES_LITERAL("enc-noinit");
            tc.media_type = MOQ_MEDIA_TYPE_VIDEO;
            tc.packaging = MOQ_MEDIA_PACKAGING_CMAF;
            tc.codec = MOQ_BYTES_LITERAL("avc1.640028");
            tc.bitrate = 1500000;             /* MSF-01 5.2.22 */
            tc.content_protection_ref_ids = refs;
            tc.content_protection_ref_id_count = 1;
            moq_media_track_t *t = NULL;
            MOQ_TEST_CHECK_EQ_INT((int)moq_media_sender_add_track(s, &tc, &t),
                                  (int)MOQ_ERR_INVAL);
            MOQ_TEST_CHECK(t == NULL);
        }

        /* Regression: unprotected clear CMAF track (no refs) -> OK. */
        {
            uint8_t initbuf[256];
            size_t initlen = build_cmaf_init(initbuf, 2);
            moq_media_track_cfg_t tc;
            moq_media_track_cfg_init(&tc);
            tc.name = MOQ_BYTES_LITERAL("clear");
            tc.media_type = MOQ_MEDIA_TYPE_VIDEO;
            tc.packaging = MOQ_MEDIA_PACKAGING_CMAF;
            tc.codec = MOQ_BYTES_LITERAL("avc1.640028");
            tc.bitrate = 1500000;             /* MSF-01 5.2.22 */
            tc.init_data = (moq_bytes_t){ initbuf, initlen };
            moq_media_track_t *t = NULL;
            MOQ_TEST_CHECK_EQ_INT((int)moq_media_sender_add_track(s, &tc, &t),
                                  (int)MOQ_OK);
            MOQ_TEST_CHECK(t != NULL);
        }

        moq_media_sender_destroy(s);
    }

    /* == end_track: refuses later writes, idempotent, per-track ========= *
     * Pre-ready (no drain needed): the contract is local state. */
    {
        char url[64];
        moq_endpoint_cfg_t ec = ep_cfg(url, sizeof(url), 20);
        moq_bytes_t parts[2];
        moq_media_sender_cfg_t cfg;
        fill_cfg(&cfg, parts);
        cfg.endpoint = &ec;
        moq_media_sender_t *s = NULL;
        MOQ_TEST_CHECK_EQ_INT((int)moq_media_sender_create(&cfg, &s),
                              (int)MOQ_OK);
        moq_media_track_t *v = NULL, *a = NULL;
        add_video_track(s, &v);
        add_audio_track(s, &a);

        MOQ_TEST_CHECK_EQ_INT((int)moq_media_sender_end_track(s, v),
                              (int)MOQ_OK);
        /* Write after end -> WRONG_STATE (no ownership taken). */
        moq_rcbuf_t *b = mkbuf(8, 0);
        moq_media_send_object_t o = mkobj(b, true, true, false);
        MOQ_TEST_CHECK_EQ_INT((int)moq_media_sender_write(s, v, &o),
                              (int)MOQ_ERR_WRONG_STATE);
        moq_rcbuf_decref(b);
        /* Repeated end_track is idempotent. */
        MOQ_TEST_CHECK_EQ_INT((int)moq_media_sender_end_track(s, v),
                              (int)MOQ_OK);
        /* Other track unaffected: still writable, then independently endable. */
        b = mkbuf(8, 1); o = mkobj(b, true, true, false);
        moq_result_t rc = moq_media_sender_write(s, a, &o);
        if (rc != MOQ_OK) moq_rcbuf_decref(b);
        MOQ_TEST_CHECK_EQ_INT((int)rc, (int)MOQ_OK);
        MOQ_TEST_CHECK_EQ_INT((int)moq_media_sender_end_track(s, a),
                              (int)MOQ_OK);

        moq_media_sender_destroy(s);
    }

    /* == backpressure policies (deterministic, pre-ready: no drain) ===== *
     * Before ready nothing drains, so the bounded queue fills exactly and
     * the policy decision is deterministic. */
    {
        char url[64];
        moq_endpoint_cfg_t ec = ep_cfg(url, sizeof(url), 9);
        moq_bytes_t parts[2];

        /* RETURN_WOULD_BLOCK: a full queue refuses immediately, no drop. */
        moq_media_sender_cfg_t cfg;
        fill_cfg(&cfg, parts);
        cfg.backpressure = MOQ_MEDIA_SEND_BP_RETURN_WOULD_BLOCK;
        cfg.endpoint = &ec;
        cfg.pre_ready_max_objects = 2;
        moq_media_sender_t *s = NULL;
        MOQ_TEST_CHECK_EQ_INT((int)moq_media_sender_create(&cfg, &s),
                              (int)MOQ_OK);
        moq_media_track_t *v = NULL;
        add_video_track(s, &v);
        moq_rcbuf_t *b; moq_media_send_object_t o; moq_result_t rc;
        b = mkbuf(8, 0); o = mkobj(b, true, true, false);   /* keyframe */
        rc = moq_media_sender_write(s, v, &o);
        if (rc != MOQ_OK) moq_rcbuf_decref(b);
        MOQ_TEST_CHECK_EQ_INT((int)rc, (int)MOQ_OK);
        b = mkbuf(8, 1); o = mkobj(b, false, false, false); /* fills to 2 */
        rc = moq_media_sender_write(s, v, &o);
        if (rc != MOQ_OK) moq_rcbuf_decref(b);
        MOQ_TEST_CHECK_EQ_INT((int)rc, (int)MOQ_OK);
        b = mkbuf(8, 2); o = mkobj(b, false, false, false); /* full */
        MOQ_TEST_CHECK_EQ_INT((int)moq_media_sender_write(s, v, &o),
                              (int)MOQ_ERR_WOULD_BLOCK);
        moq_rcbuf_decref(b);
        moq_media_sender_stats_t st;
        (void)moq_media_sender_get_stats(s, &st, sizeof(st));
        MOQ_TEST_CHECK_EQ_U64(st.objects_dropped, 0);   /* refused, not dropped */
        MOQ_TEST_CHECK_EQ_INT((int)st.last_error, (int)MOQ_ERR_WOULD_BLOCK);

        /* get_stats output-size ABI contract (same as the receiver outputs). */
        moq_media_sender_stats_t st2;
        /* too-small -> INVAL, no write. */
        MOQ_TEST_CHECK_EQ_INT(
            (int)moq_media_sender_get_stats(s, &st2, 8), (int)MOQ_ERR_INVAL);
        /* at/above the v0 floor but below sizeof (trailing padding after
         * last_error): served + clamped, proving the floor is the frozen v0
         * base, not sizeof(current). */
        memset(&st2, 0, sizeof(st2));
        MOQ_TEST_CHECK_EQ_INT(
            (int)moq_media_sender_get_stats(s, &st2, sizeof(st2) - 1),
            (int)MOQ_OK);
        MOQ_TEST_CHECK_EQ_INT((int)st2.struct_size, (int)(sizeof(st2) - 1));
        /* larger buffer: clamp to the library struct, leave the canary tail. */
        struct { moq_media_sender_stats_t s; unsigned char tail[16]; } big;
        memset(&big, 0xAB, sizeof(big));
        MOQ_TEST_CHECK_EQ_INT(
            (int)moq_media_sender_get_stats(s, &big.s, sizeof(big)),
            (int)MOQ_OK);
        MOQ_TEST_CHECK_EQ_INT((int)big.s.struct_size,
                              (int)sizeof(moq_media_sender_stats_t));
        bool tail_ok = true;
        for (int k = 0; k < 16; k++) if (big.tail[k] != 0xAB) tail_ok = false;
        MOQ_TEST_CHECK(tail_ok);

        moq_media_sender_destroy(s);

        /* BLOCK_TIMEOUT: with no drain, a full queue blocks ~timeout then
         * WOULD_BLOCK (never a silent drop). Short timeout for the test. */
        fill_cfg(&cfg, parts);
        cfg.backpressure = MOQ_MEDIA_SEND_BP_BLOCK_TIMEOUT;
        cfg.block_timeout_us = 150000;   /* 150 ms */
        cfg.endpoint = &ec;
        cfg.pre_ready_max_objects = 1;
        s = NULL;
        MOQ_TEST_CHECK_EQ_INT((int)moq_media_sender_create(&cfg, &s),
                              (int)MOQ_OK);
        v = NULL; add_video_track(s, &v);
        b = mkbuf(8, 0); o = mkobj(b, true, true, false);
        rc = moq_media_sender_write(s, v, &o);
        if (rc != MOQ_OK) moq_rcbuf_decref(b);
        MOQ_TEST_CHECK_EQ_INT((int)rc, (int)MOQ_OK);
        b = mkbuf(8, 1); o = mkobj(b, false, false, false);
        rc = moq_media_sender_write(s, v, &o);   /* blocks then times out */
        MOQ_TEST_CHECK_EQ_INT((int)rc, (int)MOQ_ERR_WOULD_BLOCK);
        moq_rcbuf_decref(b);
        (void)moq_media_sender_get_stats(s, &st, sizeof(st));
        MOQ_TEST_CHECK(st.backpressure_stalls >= 1);
        MOQ_TEST_CHECK_EQ_U64(st.objects_dropped, 0);
        moq_media_sender_destroy(s);

        /* DROP_GROUP: a full queue evicts the oldest whole group, counted. */
        fill_cfg(&cfg, parts);
        cfg.backpressure = MOQ_MEDIA_SEND_BP_DROP_GROUP;
        cfg.endpoint = &ec;
        cfg.pre_ready_max_objects = 2;
        s = NULL;
        MOQ_TEST_CHECK_EQ_INT((int)moq_media_sender_create(&cfg, &s),
                              (int)MOQ_OK);
        v = NULL; add_video_track(s, &v);
        for (int i = 0; i < 3; i++) {   /* 3 single-object GOPs, bound 2 */
            b = mkbuf(8, (uint8_t)i); o = mkobj(b, true, true, true);
            rc = moq_media_sender_write(s, v, &o);
            if (rc != MOQ_OK) moq_rcbuf_decref(b);
            MOQ_TEST_CHECK_EQ_INT((int)rc, (int)MOQ_OK);
        }
        (void)moq_media_sender_get_stats(s, &st, sizeof(st));
        MOQ_TEST_CHECK(st.objects_dropped >= 1);
        MOQ_TEST_CHECK(st.groups_dropped >= 1);
        MOQ_TEST_CHECK(st.keyframes_dropped >= 1);
        moq_media_sender_destroy(s);
    }

    /* == live loopback: write path delivers objects + LOC round-trip === *
     * Pre-ready writes (one GOP, three objects) drain to the subscribing
     * server once ready; verify group/object IDs, end-of-group, keyframe
     * marking, and the LOC timestamp the sender generated. */
    {
        int port = 0;
        memset(&g_srv, 0, sizeof(g_srv));
        moq_pq_threaded_t *srv = start_server(cert, key, &g_srv, &port);
        MOQ_TEST_CHECK(srv != NULL);
        if (!srv) return 1;
        char url[64];
        moq_endpoint_cfg_t ec = ep_cfg(url, sizeof(url), port);
        moq_bytes_t parts[2];
        moq_media_sender_cfg_t cfg;
        fill_cfg(&cfg, parts);
        cfg.endpoint = &ec;
        moq_media_sender_t *s = NULL;
        MOQ_TEST_CHECK_EQ_INT((int)moq_media_sender_create(&cfg, &s),
                              (int)MOQ_OK);
        moq_media_track_t *v = NULL;
        add_video_track(s, &v);

        /* One GOP written before ready: keyframe + two deltas, with
         * ascending presentation timestamps. */
        for (int i = 0; i < 3; i++) {
            moq_rcbuf_t *b = mkbuf(16, (uint8_t)i);
            moq_media_send_object_t o = mkobj(b, i == 0, i == 0, i == 2);
            o.presentation_time_us = (uint64_t)(i + 1) * 1000u;
            moq_result_t rc = moq_media_sender_write(s, v, &o);
            if (rc != MOQ_OK) moq_rcbuf_decref(b);
            MOQ_TEST_CHECK_EQ_INT((int)rc, (int)MOQ_OK);
        }

        MOQ_TEST_CHECK(wait_ready(s, 300));
        MOQ_TEST_CHECK(!moq_media_sender_is_fatal(s));
        MOQ_TEST_CHECK(atomic_load(&g_srv.ns_accepted));

        /* add_track after ready is now legal : it registers the track and
         * triggers a catalog republish. (Dedicated catalog-generation tests
         * below assert the republish placement/content.) */
        moq_media_track_cfg_t tc;
        moq_media_track_cfg_init(&tc);
        tc.name = MOQ_BYTES_LITERAL("late");
        tc.media_type = MOQ_MEDIA_TYPE_AUDIO;
        tc.packaging = MOQ_MEDIA_PACKAGING_RAW;
        tc.codec = MOQ_BYTES_LITERAL("opus");
        tc.bitrate = 32000;               /* MSF-01 5.2.22 */
        tc.samplerate = 48000;
        tc.channel_config = MOQ_BYTES_LITERAL("2");
        moq_media_track_t *late = NULL;
        MOQ_TEST_CHECK_EQ_INT((int)moq_media_sender_add_track(s, &tc, &late),
                              (int)MOQ_OK);
        MOQ_TEST_CHECK(late != NULL);

        /* A post-ready object also flows. */
        {
            moq_rcbuf_t *b = mkbuf(16, 9);
            moq_media_send_object_t o = mkobj(b, true, true, true);
            o.presentation_time_us = 9000u;
            moq_result_t rc = moq_media_sender_write(s, v, &o);
            if (rc != MOQ_OK) moq_rcbuf_decref(b);
            MOQ_TEST_CHECK_EQ_INT((int)rc, (int)MOQ_OK);
        }

        /* The server should receive all four objects. */
        for (int i = 0; i < 200 && srv_count(&g_srv) < 4; i++) usleep(50000);
        MOQ_TEST_CHECK(srv_count(&g_srv) >= 4);

        pthread_mutex_lock(&g_srv.mu);
        /* GOP 0: objects 0,1,2 in order; obj0 keyframe, end_of_group on 2. */
        MOQ_TEST_CHECK_EQ_U64(g_srv.objs[0].group, 0);
        MOQ_TEST_CHECK_EQ_U64(g_srv.objs[0].object, 0);
        MOQ_TEST_CHECK(g_srv.objs[0].keyframe);
        MOQ_TEST_CHECK(g_srv.objs[0].has_ts);
        MOQ_TEST_CHECK_EQ_U64(g_srv.objs[0].ts, 1000);
        MOQ_TEST_CHECK_EQ_U64(g_srv.objs[0].first_byte, 0);
        MOQ_TEST_CHECK_EQ_U64(g_srv.objs[1].object, 1);
        MOQ_TEST_CHECK(!g_srv.objs[1].keyframe);
        MOQ_TEST_CHECK_EQ_U64(g_srv.objs[1].ts, 2000);
        MOQ_TEST_CHECK_EQ_U64(g_srv.objs[2].object, 2);
        MOQ_TEST_CHECK(g_srv.objs[2].end_of_group);
        /* Second GOP starts a new group at object 0. */
        MOQ_TEST_CHECK_EQ_U64(g_srv.objs[3].group, 1);
        MOQ_TEST_CHECK_EQ_U64(g_srv.objs[3].object, 0);
        MOQ_TEST_CHECK(g_srv.objs[3].keyframe);
        pthread_mutex_unlock(&g_srv.mu);

        /* Stats reflect the four written + sent objects. */
        moq_media_sender_stats_t st;
        MOQ_TEST_CHECK_EQ_INT((int)moq_media_sender_get_stats(s, &st, sizeof(st)),
                              (int)MOQ_OK);
        MOQ_TEST_CHECK_EQ_U64(st.objects_written, 4);
        MOQ_TEST_CHECK(st.objects_sent >= 4);
        MOQ_TEST_CHECK_EQ_U64(st.objects_dropped, 0);

        /* A delta whose keyframe has already DRAINED off the ring is still
         * accepted (per-track anchored state, not just queued anchor):
         * write a fresh keyframe, wait for it to drain, then a same-group
         * delta -- it must enqueue, not WOULD_BLOCK. */
        {
            moq_rcbuf_t *kb = mkbuf(16, 20);
            moq_media_send_object_t ko = mkobj(kb, true, true, false);
            ko.presentation_time_us = 20000u;
            moq_result_t krc = moq_media_sender_write(s, v, &ko);
            if (krc != MOQ_OK) moq_rcbuf_decref(kb);
            MOQ_TEST_CHECK_EQ_INT((int)krc, (int)MOQ_OK);
            /* Wait until the keyframe has drained off the queue. */
            for (int i = 0; i < 200; i++) {
                (void)moq_media_sender_get_stats(s, &st, sizeof(st));
                if (st.objects_queued == 0) break;
                usleep(50000);
            }
            MOQ_TEST_CHECK_EQ_U64(st.objects_queued, 0);
            moq_rcbuf_t *db = mkbuf(16, 21);
            moq_media_send_object_t dobj = mkobj(db, false, false, true);
            dobj.presentation_time_us = 21000u;
            moq_result_t drc = moq_media_sender_write(s, v, &dobj);
            if (drc != MOQ_OK) moq_rcbuf_decref(db);
            MOQ_TEST_CHECK_EQ_INT((int)drc, (int)MOQ_OK);  /* not WOULD_BLOCK */
        }

        /* LOC-01 2.3.1.1: an explicit Capture Timestamp is wall-clock us since
         * the Unix epoch. When the app supplies has_capture_time, the sender
         * emits capture_time_us VERBATIM as the LOC timestamp -- not
         * presentation_time_us, and with no truncation of a large epoch value.
         * (The legacy fallback -- ts == pts when has_capture_time is false -- is
         * already proven by objs[0..2] above: ts 1000/2000 == their pts.) */
        {
            const uint64_t kCaptureEpochUs = 1746104600000000ULL;  /* large, valid */
            moq_rcbuf_t *cb = mkbuf(16, 22);
            moq_media_send_object_t co = mkobj(cb, true, true, true);
            co.presentation_time_us = 30000u;        /* differs from capture time */
            co.has_capture_time = true;
            co.capture_time_us = kCaptureEpochUs;
            moq_result_t crc = moq_media_sender_write(s, v, &co);
            if (crc != MOQ_OK) moq_rcbuf_decref(cb);
            MOQ_TEST_CHECK_EQ_INT((int)crc, (int)MOQ_OK);

            /* Find the delivered object by its payload marker (robust against the
             * exact arrival index of the preceding writes). */
            int idx = -1;
            for (int i = 0; i < 200 && idx < 0; i++) {
                int cnt = srv_count(&g_srv);
                pthread_mutex_lock(&g_srv.mu);
                for (int j = 0; j < cnt; j++)
                    if (g_srv.objs[j].first_byte == 22) { idx = j; break; }
                pthread_mutex_unlock(&g_srv.mu);
                if (idx < 0) usleep(50000);
            }
            MOQ_TEST_CHECK(idx >= 0);
            if (idx >= 0) {
                pthread_mutex_lock(&g_srv.mu);
                MOQ_TEST_CHECK(g_srv.objs[idx].has_ts);
                MOQ_TEST_CHECK_EQ_U64(g_srv.objs[idx].ts, kCaptureEpochUs);
                pthread_mutex_unlock(&g_srv.mu);
            }
        }

        moq_media_sender_destroy(s);
        moq_pq_threaded_stop(srv);
        moq_pq_threaded_destroy(srv);
    }

    /* == live loopback: per-track publisher priority ===================== *
     * "a" is added with an explicit priority and "v" without one: the peer
     * sees each track's objects at its own priority. */
    {
        int port = 0;
        memset(&g_srv, 0, sizeof(g_srv));
        g_srv.want_a = true;
        moq_pq_threaded_t *srv = start_server(cert, key, &g_srv, &port);
        MOQ_TEST_CHECK(srv != NULL);
        if (!srv) return 1;
        char url[64];
        moq_endpoint_cfg_t ec = ep_cfg(url, sizeof(url), port);
        moq_bytes_t parts[2];
        moq_media_sender_cfg_t cfg;
        fill_cfg(&cfg, parts);
        cfg.endpoint = &ec;
        moq_media_sender_t *s = NULL;
        MOQ_TEST_CHECK_EQ_INT((int)moq_media_sender_create(&cfg, &s),
                              (int)MOQ_OK);
        moq_media_track_t *v = NULL, *a = NULL;
        add_video_track(s, &v);
        moq_media_track_cfg_t tc;
        moq_media_track_cfg_init(&tc);
        tc.name = MOQ_BYTES_LITERAL("a");
        tc.media_type = MOQ_MEDIA_TYPE_AUDIO;
        tc.packaging = MOQ_MEDIA_PACKAGING_RAW;
        tc.codec = MOQ_BYTES_LITERAL("opus");
        tc.samplerate = 48000;
        tc.channel_config = MOQ_BYTES_LITERAL("2");
        tc.bitrate = 32000;
        tc.has_publisher_priority = true;
        tc.publisher_priority = 64;
        MOQ_TEST_CHECK_EQ_INT((int)moq_media_sender_add_track(s, &tc, &a),
                              (int)MOQ_OK);

        { moq_rcbuf_t *b = mkbuf(16, 1);
          moq_media_send_object_t o = mkobj(b, true, true, true);
          o.presentation_time_us = 1000u;
          if (moq_media_sender_write(s, v, &o) != MOQ_OK) moq_rcbuf_decref(b); }
        { moq_rcbuf_t *b = mkbuf(16, 2);
          moq_media_send_object_t o = mkobj(b, true, true, true);
          o.presentation_time_us = 1000u;
          if (moq_media_sender_write(s, a, &o) != MOQ_OK) moq_rcbuf_decref(b); }

        MOQ_TEST_CHECK(wait_ready(s, 300));
        for (int i = 0; i < 200 &&
             (srv_count(&g_srv) < 1 || srv_a_count(&g_srv) < 1); i++)
            usleep(50000);
        MOQ_TEST_CHECK(srv_count(&g_srv) >= 1);
        MOQ_TEST_CHECK(srv_a_count(&g_srv) >= 1);
        pthread_mutex_lock(&g_srv.mu);
        MOQ_TEST_CHECK_EQ_INT((int)g_srv.a_priority, 64);
        MOQ_TEST_CHECK_EQ_INT((int)g_srv.objs[0].priority, 128);
        pthread_mutex_unlock(&g_srv.mu);

        moq_media_sender_destroy(s);
        moq_pq_threaded_stop(srv);
        moq_pq_threaded_destroy(srv);
        MOQ_TEST_PASS("media_sender.track_publisher_priority");
    }

    /* == live loopback: per-track group order ============================ *
     * "a" is added with a Descending preference and "v" without one: the peer
     * sees the preference on "a"'s SUBSCRIBE_OK only. An out-of-range value is
     * refused at add_track. */
    {
        int port = 0;
        memset(&g_srv, 0, sizeof(g_srv));
        g_srv.want_a = true;
        moq_pq_threaded_t *srv = start_server(cert, key, &g_srv, &port);
        MOQ_TEST_CHECK(srv != NULL);
        if (!srv) return 1;
        char url[64];
        moq_endpoint_cfg_t ec = ep_cfg(url, sizeof(url), port);
        moq_bytes_t parts[2];
        moq_media_sender_cfg_t cfg;
        fill_cfg(&cfg, parts);
        cfg.endpoint = &ec;
        moq_media_sender_t *s = NULL;
        MOQ_TEST_CHECK_EQ_INT((int)moq_media_sender_create(&cfg, &s),
                              (int)MOQ_OK);
        moq_media_track_t *v = NULL, *a = NULL;
        add_video_track(s, &v);
        moq_media_track_cfg_t tc;
        moq_media_track_cfg_init(&tc);
        tc.name = MOQ_BYTES_LITERAL("a");
        tc.media_type = MOQ_MEDIA_TYPE_AUDIO;
        tc.packaging = MOQ_MEDIA_PACKAGING_RAW;
        tc.codec = MOQ_BYTES_LITERAL("opus");
        tc.samplerate = 48000;
        tc.channel_config = MOQ_BYTES_LITERAL("2");
        tc.bitrate = 32000;
        tc.group_order = 3u;
        MOQ_TEST_CHECK_EQ_INT((int)moq_media_sender_add_track(s, &tc, &a),
                              (int)MOQ_ERR_INVAL);
        /* Track Properties stating the other order contradict it. */
        static const uint8_t asc_props[] = { 0x22, 0x01 };
        tc.track_properties = (moq_bytes_t){ asc_props, sizeof(asc_props) };
        tc.group_order = MOQ_GROUP_ORDER_DESCENDING;
        MOQ_TEST_CHECK_EQ_INT((int)moq_media_sender_add_track(s, &tc, &a),
                              (int)MOQ_ERR_INVAL);
        tc.track_properties = (moq_bytes_t){ NULL, 0 };
        MOQ_TEST_CHECK_EQ_INT((int)moq_media_sender_add_track(s, &tc, &a),
                              (int)MOQ_OK);

        { moq_rcbuf_t *b = mkbuf(16, 1);
          moq_media_send_object_t o = mkobj(b, true, true, true);
          o.presentation_time_us = 1000u;
          if (moq_media_sender_write(s, v, &o) != MOQ_OK) moq_rcbuf_decref(b); }
        { moq_rcbuf_t *b = mkbuf(16, 2);
          moq_media_send_object_t o = mkobj(b, true, true, true);
          o.presentation_time_us = 1000u;
          if (moq_media_sender_write(s, a, &o) != MOQ_OK) moq_rcbuf_decref(b); }

        MOQ_TEST_CHECK(wait_ready(s, 300));
        for (int i = 0; i < 200; i++) {
            pthread_mutex_lock(&g_srv.mu);
            bool both = g_srv.v_ok && g_srv.a_ok;
            pthread_mutex_unlock(&g_srv.mu);
            if (both) break;
            usleep(50000);
        }
        pthread_mutex_lock(&g_srv.mu);
        MOQ_TEST_CHECK(g_srv.v_ok && g_srv.a_ok);
        MOQ_TEST_CHECK_EQ_INT((int)g_srv.a_pub_order,
                              (int)MOQ_GROUP_ORDER_DESCENDING);
        MOQ_TEST_CHECK_EQ_INT((int)g_srv.v_pub_order,
                              (int)MOQ_GROUP_ORDER_DEFAULT);
        pthread_mutex_unlock(&g_srv.mu);

        moq_media_sender_destroy(s);
        moq_pq_threaded_stop(srv);
        moq_pq_threaded_destroy(srv);
        MOQ_TEST_PASS("media_sender.track_group_order");
    }

    /* == live loopback: public end_track() drains to a real peer ========= *
     * Drive the PUBLIC service API moq_media_sender_end_track() (not the
     * lower publisher facade) and prove it drains through media_sender.c to a
     * real subscribing peer as a reliable END_OF_TRACK on "v", while "a"
     * keeps flowing and the session stays alive. The END_OF_TRACK object ->
     * receiver-facade MOQ_MEDIA_TRACK_ENDED mapping is covered by
     * test_media_receiver_subscribe.c; together they close the loop through
     * both public facades. */
    {
        int port = 0;
        memset(&g_srv, 0, sizeof(g_srv));
        g_srv.want_a = true;
        moq_pq_threaded_t *srv = start_server(cert, key, &g_srv, &port);
        MOQ_TEST_CHECK(srv != NULL);
        if (!srv) return 1;
        char url[64];
        moq_endpoint_cfg_t ec = ep_cfg(url, sizeof(url), port);
        moq_bytes_t parts[2];
        moq_media_sender_cfg_t cfg;
        fill_cfg(&cfg, parts);
        cfg.endpoint = &ec;
        moq_media_sender_t *s = NULL;
        MOQ_TEST_CHECK_EQ_INT((int)moq_media_sender_create(&cfg, &s),
                              (int)MOQ_OK);
        moq_media_track_t *v = NULL, *a = NULL;
        add_video_track(s, &v);
        add_audio_track(s, &a);

        /* One keyframe object per track before ready (sync-anchored group). */
        { moq_rcbuf_t *b = mkbuf(16, 1);
          moq_media_send_object_t o = mkobj(b, true, true, true);
          o.presentation_time_us = 1000u;
          if (moq_media_sender_write(s, v, &o) != MOQ_OK) moq_rcbuf_decref(b); }
        { moq_rcbuf_t *b = mkbuf(16, 2);
          moq_media_send_object_t o = mkobj(b, true, true, true);
          o.presentation_time_us = 1000u;
          if (moq_media_sender_write(s, a, &o) != MOQ_OK) moq_rcbuf_decref(b); }

        MOQ_TEST_CHECK(wait_ready(s, 300));
        MOQ_TEST_CHECK(!moq_media_sender_is_fatal(s));

        /* Wait until the peer has pulled at least one object from each track. */
        for (int i = 0; i < 200 &&
             (srv_count(&g_srv) < 1 || srv_a_count(&g_srv) < 1); i++)
            usleep(50000);
        MOQ_TEST_CHECK(srv_count(&g_srv) >= 1);
        MOQ_TEST_CHECK(srv_a_count(&g_srv) >= 1);

        /* End ONLY "v" via the public service API. */
        MOQ_TEST_CHECK_EQ_INT((int)moq_media_sender_end_track(s, v), (int)MOQ_OK);

        /* Writes to the ended track are now refused (no ownership taken). */
        { moq_rcbuf_t *b = mkbuf(16, 3);
          moq_media_send_object_t o = mkobj(b, true, true, true);
          o.presentation_time_us = 2000u;
          MOQ_TEST_CHECK_EQ_INT((int)moq_media_sender_write(s, v, &o),
                                (int)MOQ_ERR_WRONG_STATE);
          moq_rcbuf_decref(b); }

        /* Wait until the peer receives the reliable END_OF_TRACK on "v". */
        for (int i = 0; i < 200 && srv_v_eot(&g_srv) < 1; i++) usleep(50000);
        MOQ_TEST_CHECK(srv_v_eot(&g_srv) >= 1);

        /* "a" continues after "v" ended: keep writing audio and prove the peer
         * keeps receiving it. */
        int a_before = srv_a_count(&g_srv);
        for (int g = 0; g < 4; g++) {
            moq_rcbuf_t *b = mkbuf(16, (uint8_t)(0x40 + g));
            moq_media_send_object_t o = mkobj(b, true, true, true);
            o.presentation_time_us = (uint64_t)(3 + g) * 1000u;
            if (moq_media_sender_write(s, a, &o) != MOQ_OK) moq_rcbuf_decref(b);
        }
        for (int i = 0; i < 200 && srv_a_count(&g_srv) <= a_before; i++)
            usleep(50000);
        MOQ_TEST_CHECK(srv_a_count(&g_srv) > a_before);

        /* Ending one track did not end the other or close the session: "a"
         * still flows (asserted above) and the sender is not fatal. */
        MOQ_TEST_CHECK(!moq_media_sender_is_fatal(s));
        MOQ_TEST_CHECK_EQ_INT((int)moq_media_sender_end_track(s, a), (int)MOQ_OK);

        moq_media_sender_destroy(s);
        moq_pq_threaded_stop(srv);
        moq_pq_threaded_destroy(srv);
    }

    /* == live loopback: finite window auto-completes on a monotonic track = *
     * The sender declares monotonic groups on every track . A peer
     * subscribing "v" with a FINITE end (groups {0,0}..1) must be completed
     * automatically -- SUBSCRIBE_DONE(SUBSCRIPTION_ENDED 0x3) with the EXACT
     * stream count (groups 0 and 1 only) -- as soon as production begins
     * group 2, while the open-ended "a" subscription keeps flowing. Also
     * proves catalog republishing stays legal under monotonic mode: each
     * generation is a NEW group (sender_prepare_republish advances
     * pending_group), so the mid-phase add_track must produce a NEW,
     * CAUSALLY-verified catalog object naming "a2". (Multiple objects
     * within ONE generation group -- base + delta at objects 0/1 -- are
     * covered by test_media_sender_push_cursor under the same monotonic
     * flags.) */
    {
        int port = 0;
        memset(&g_srv, 0, sizeof(g_srv));
        g_srv.want_a = true;
        g_srv.v_finite_end = 1;   /* "v": ABSOLUTE_RANGE {0,0}..1 */
        moq_pq_threaded_t *srv = start_server(cert, key, &g_srv, &port);
        MOQ_TEST_CHECK(srv != NULL);
        if (!srv) return 1;
        char url[64];
        moq_endpoint_cfg_t ec = ep_cfg(url, sizeof(url), port);
        moq_bytes_t parts[2];
        moq_media_sender_cfg_t cfg;
        fill_cfg(&cfg, parts);
        cfg.endpoint = &ec;
        moq_media_sender_t *s = NULL;
        MOQ_TEST_CHECK_EQ_INT((int)moq_media_sender_create(&cfg, &s),
                              (int)MOQ_OK);
        moq_media_track_t *v = NULL, *a = NULL;
        add_video_track(s, &v);
        add_audio_track(s, &a);

        /* Group 0 keyframes on both tracks; wait for delivery so the finite
         * subscription is installed and receiving BEFORE production
         * advances. */
        { moq_rcbuf_t *b = mkbuf(16, 1);
          moq_media_send_object_t o = mkobj(b, true, true, true);
          o.presentation_time_us = 1000u;
          if (moq_media_sender_write(s, v, &o) != MOQ_OK) moq_rcbuf_decref(b); }
        { moq_rcbuf_t *b = mkbuf(16, 2);
          moq_media_send_object_t o = mkobj(b, true, true, true);
          o.presentation_time_us = 1000u;
          if (moq_media_sender_write(s, a, &o) != MOQ_OK) moq_rcbuf_decref(b); }
        MOQ_TEST_CHECK(wait_ready(s, 300));
        for (int i = 0; i < 200 &&
             (srv_count(&g_srv) < 1 || srv_a_count(&g_srv) < 1); i++)
            usleep(50000);
        MOQ_TEST_CHECK(srv_count(&g_srv) >= 1);
        MOQ_TEST_CHECK(srv_a_count(&g_srv) >= 1);

        /* Mid-stream catalog republish: record the PRE-add catalog object
         * count so the post-add assertion is causal, then add "a2". */
        int cat_before;
        pthread_mutex_lock(&g_srv.mu);
        cat_before = g_srv.cat_n;
        pthread_mutex_unlock(&g_srv.mu);
        {
            moq_media_track_cfg_t tc;
            moq_media_track_cfg_init(&tc);
            tc.name = MOQ_BYTES_LITERAL("a2");
            tc.media_type = MOQ_MEDIA_TYPE_AUDIO;
            tc.packaging = MOQ_MEDIA_PACKAGING_RAW;
            tc.codec = MOQ_BYTES_LITERAL("opus");
            tc.samplerate = 48000;
            tc.channel_config = MOQ_BYTES_LITERAL("2");
            tc.bitrate = 32000;
            moq_media_track_t *x = NULL;
            MOQ_TEST_CHECK_EQ_INT(
                (int)moq_media_sender_add_track(s, &tc, &x), (int)MOQ_OK);
        }

        /* Advance production: keyframes start groups 1, 2, 3 on "v". The
         * finite window ends at group 1, so beginning group 2 seals it. */
        for (int g = 1; g <= 3; g++) {
            moq_rcbuf_t *b = mkbuf(16, (uint8_t)(0x10 + g));
            moq_media_send_object_t o = mkobj(b, true, true, true);
            o.presentation_time_us = (uint64_t)(1 + g) * 1000u;
            if (moq_media_sender_write(s, v, &o) != MOQ_OK) moq_rcbuf_decref(b);
        }

        /* The finite "v" subscription auto-completes: exactly one
         * SUBSCRIBE_DONE with SUBSCRIPTION_ENDED (0x3) and the EXACT stream
         * count -- one subgroup per group, groups 0 and 1 only. */
        { int vd = 0; uint64_t vs = ~0ull;
          for (int i = 0; i < 200; i++) {
              srv_dones(&g_srv, &vd, &vs, NULL, NULL);
              if (vd >= 1) break;
              usleep(50000);
          }
          MOQ_TEST_CHECK_EQ_INT(vd, 1);
          MOQ_TEST_CHECK_EQ_U64(vs, 0x3);
          pthread_mutex_lock(&g_srv.mu);
          MOQ_TEST_CHECK_EQ_U64(g_srv.v_done_streams, 2);
          pthread_mutex_unlock(&g_srv.mu); }

        /* The open-ended "a" subscription SURVIVES: more audio still
         * arrives and no "a" done was sent. */
        int a_before = srv_a_count(&g_srv);
        for (int g = 0; g < 3; g++) {
            moq_rcbuf_t *b = mkbuf(16, (uint8_t)(0x60 + g));
            moq_media_send_object_t o = mkobj(b, true, true, true);
            o.presentation_time_us = (uint64_t)(8 + g) * 1000u;
            if (moq_media_sender_write(s, a, &o) != MOQ_OK) moq_rcbuf_decref(b);
        }
        for (int i = 0; i < 200 && srv_a_count(&g_srv) <= a_before; i++)
            usleep(50000);
        MOQ_TEST_CHECK(srv_a_count(&g_srv) > a_before);
        { int ad = 0;
          srv_dones(&g_srv, NULL, NULL, &ad, NULL);
          MOQ_TEST_CHECK_EQ_INT(ad, 0); }
        /* CAUSAL catalog assertion: a NEW catalog object arrived after the
         * "a2" add, and its payload actually names "a2" -- the monotonic
         * catalog track still republishes. */
        { int catn = cat_before; bool has_a2 = false;
          for (int i = 0; i < 200; i++) {
              pthread_mutex_lock(&g_srv.mu);
              catn = g_srv.cat_n;
              has_a2 = false;
              for (int j = cat_before; j < g_srv.cat_n; j++) {
                  const srv_cat_obj_t *c = &g_srv.cats[j];
                  for (size_t k = 0; k + 4 <= c->len && !has_a2; k++)
                      if (memcmp(c->buf + k, "\"a2\"", 4) == 0)
                          has_a2 = true;
              }
              pthread_mutex_unlock(&g_srv.mu);
              if (catn > cat_before && has_a2) break;
              usleep(50000);
          }
          MOQ_TEST_CHECK(catn > cat_before);
          MOQ_TEST_CHECK(has_a2); }
        MOQ_TEST_CHECK(!moq_media_sender_is_fatal(s));

        moq_media_sender_destroy(s);
        moq_pq_threaded_stop(srv);
        moq_pq_threaded_destroy(srv);
    }

    /* == end_track on a subscriber-less track must not wedge the queue ==== *
     * Regression: the terminal marker was checked AFTER the no-subscriber hold,
     * so ending a track with no subscriber parked the marker at the head
     * forever and blocked every entry behind it -- including other tracks.
     * Here "v" is never subscribed by the peer (no_subscribe gates it) but "a"
     * is: end "v" (no subscriber) with its terminal at the head, then prove "a"
     * still flows and the queue drains. */
    {
        int port = 0;
        memset(&g_srv, 0, sizeof(g_srv));
        atomic_store(&g_srv.no_subscribe, true);    /* peer never subscribes "v" */
        g_srv.want_a = true;          /* but does subscribe "a" */
        moq_pq_threaded_t *srv = start_server(cert, key, &g_srv, &port);
        MOQ_TEST_CHECK(srv != NULL);
        if (!srv) return 1;
        char url[64];
        moq_endpoint_cfg_t ec = ep_cfg(url, sizeof(url), port);
        moq_bytes_t parts[2];
        moq_media_sender_cfg_t cfg;
        fill_cfg(&cfg, parts);
        cfg.endpoint = &ec;
        moq_media_sender_t *s = NULL;
        MOQ_TEST_CHECK_EQ_INT((int)moq_media_sender_create(&cfg, &s),
                              (int)MOQ_OK);
        moq_media_track_t *v = NULL, *a = NULL;
        add_video_track(s, &v);
        add_audio_track(s, &a);

        /* End "v" first -> terminal marker sits at the queue head, and "v" has
         * no subscriber. Then queue an "a" keyframe behind it. */
        MOQ_TEST_CHECK_EQ_INT((int)moq_media_sender_end_track(s, v), (int)MOQ_OK);
        { moq_rcbuf_t *b = mkbuf(16, 7);
          moq_media_send_object_t o = mkobj(b, true, true, true);
          o.presentation_time_us = 1000u;
          if (moq_media_sender_write(s, a, &o) != MOQ_OK) moq_rcbuf_decref(b); }

        MOQ_TEST_CHECK(wait_ready(s, 300));
        MOQ_TEST_CHECK(!moq_media_sender_is_fatal(s));

        /* The "v" terminal drains locally (no subscriber == terminal success),
         * unblocking "a": the peer receives audio and the queue clears. */
        moq_media_sender_stats_t st;
        for (int i = 0; i < 200; i++) {
            (void)moq_media_sender_get_stats(s, &st, sizeof(st));
            if (srv_a_count(&g_srv) >= 1 && st.objects_queued == 0) break;
            usleep(50000);
        }
        MOQ_TEST_CHECK(srv_a_count(&g_srv) >= 1);          /* "a" not blocked */
        MOQ_TEST_CHECK_EQ_U64(st.objects_queued, 0);       /* nothing wedged */
        MOQ_TEST_CHECK(!moq_media_sender_is_fatal(s));

        moq_media_sender_destroy(s);
        moq_pq_threaded_stop(srv);
        moq_pq_threaded_destroy(srv);
    }

    /* == no subscriber: ready does not mean a consumer -- hold, don't drop *
     * The server accepts the namespace (sender becomes ready) but never
     * subscribes. Written objects must be HELD (queued), not silently
     * discarded by emitting into a subscriber-less publisher. */
    {
        int port = 0;
        memset(&g_srv, 0, sizeof(g_srv));
        atomic_store(&g_srv.no_subscribe, true);
        moq_pq_threaded_t *srv = start_server(cert, key, &g_srv, &port);
        MOQ_TEST_CHECK(srv != NULL);
        if (!srv) return 1;
        char url[64];
        moq_endpoint_cfg_t ec = ep_cfg(url, sizeof(url), port);
        moq_bytes_t parts[2];
        moq_media_sender_cfg_t cfg;
        fill_cfg(&cfg, parts);           /* DROP_TO_KEYFRAME, big default bound */
        cfg.endpoint = &ec;
        moq_media_sender_t *s = NULL;
        MOQ_TEST_CHECK_EQ_INT((int)moq_media_sender_create(&cfg, &s),
                              (int)MOQ_OK);
        moq_media_track_t *v = NULL;
        add_video_track(s, &v);
        MOQ_TEST_CHECK(wait_ready(s, 300));
        MOQ_TEST_CHECK(atomic_load(&g_srv.ns_accepted));

        for (int i = 0; i < 3; i++) {
            moq_rcbuf_t *b = mkbuf(16, (uint8_t)i);
            moq_media_send_object_t o = mkobj(b, i == 0, i == 0, i == 2);
            moq_result_t rc = moq_media_sender_write(s, v, &o);
            if (rc != MOQ_OK) moq_rcbuf_decref(b);
            MOQ_TEST_CHECK_EQ_INT((int)rc, (int)MOQ_OK);
        }

        /* Grace for any (incorrect) drain to run, then assert the objects
         * are HELD: none sent or dropped, all three queued. */
        usleep(300000);
        moq_media_sender_stats_t st;
        (void)moq_media_sender_get_stats(s, &st, sizeof(st));
        MOQ_TEST_CHECK_EQ_U64(st.objects_sent, 0);
        MOQ_TEST_CHECK_EQ_U64(st.objects_dropped, 0);
        MOQ_TEST_CHECK_EQ_U64(st.objects_queued, 3);

        /* Now let the server subscribe: the HELD objects (not discarded)
         * are delivered. A broken hold would have emitted them into the
         * subscriber-less publisher and the server would receive none. */
        atomic_store(&g_srv.no_subscribe, false);
        for (int i = 0; i < 200 && srv_count(&g_srv) < 3; i++) usleep(50000);
        MOQ_TEST_CHECK(srv_count(&g_srv) >= 3);
        (void)moq_media_sender_get_stats(s, &st, sizeof(st));
        MOQ_TEST_CHECK(st.objects_sent >= 3);
        MOQ_TEST_CHECK_EQ_U64(st.objects_dropped, 0);

        moq_media_sender_destroy(s);
        moq_pq_threaded_stop(srv);
        moq_pq_threaded_destroy(srv);
    }

    /* == PUSH mode: catalog generations flow with NO subscriber ======= *
     * The peer accepts every PUBLISH but never subscribes anything; the
     * catalog's initial generation AND every later one (add, remove,
     * complete) must arrive live via publication-forward demand. */
    {
        int port = 0;
        memset(&g_srv, 0, sizeof(g_srv));
        g_srv.push_mode = true;
        moq_pq_threaded_t *srv = start_server(cert, key, &g_srv, &port);
        MOQ_TEST_CHECK(srv != NULL);
        if (!srv) return 1;
        char url[64];
        moq_endpoint_cfg_t ec = ep_cfg(url, sizeof(url), port);
        moq_bytes_t parts[2];
        moq_media_sender_cfg_t cfg;
        fill_cfg(&cfg, parts);
        cfg.endpoint = &ec;
        cfg.publish_tracks = true;
        moq_media_sender_t *s = NULL;
        MOQ_TEST_CHECK_EQ_INT((int)moq_media_sender_create(&cfg, &s),
                              (int)MOQ_OK);
        moq_media_track_t *v = NULL;
        add_video_track(s, &v);
        MOQ_TEST_CHECK(wait_ready(s, 300));

        /* Generation 0: the initial catalog arrives via the publication.
         * All waits count DISTINCT GROUPS under the mutex (a generation can
         * span several delta objects, so object counts cannot phase-gate). */
        MOQ_TEST_CHECK(wait_cat_gens(1, 400) >= 1);

        /* ADD generation: a post-ready track must republish live. */
        moq_media_track_cfg_t tc;
        moq_media_track_cfg_init(&tc);
        tc.name = (moq_bytes_t){ (const uint8_t *)"a2", 2 };
        tc.media_type = MOQ_MEDIA_TYPE_AUDIO;
        tc.packaging = MOQ_MEDIA_PACKAGING_RAW;
        tc.codec = (moq_bytes_t){ (const uint8_t *)"opus", 4 };
        tc.bitrate = 128000;
        tc.samplerate = 48000;                       /* MSF-01 5.2.28 */
        tc.channel_config =
            (moq_bytes_t){ (const uint8_t *)"2", 1 };  /* MSF-01 5.2.29 */
        tc.is_live = true;
        moq_media_track_t *a2 = NULL;
        MOQ_TEST_CHECK_EQ_INT(
            (int)moq_media_sender_add_track(s, &tc, &a2), (int)MOQ_OK);
        MOQ_TEST_CHECK(wait_cat_gens(2, 400) >= 2);   /* ADD generation */

        /* REMOVE generation. */
        MOQ_TEST_CHECK_EQ_INT((int)moq_media_sender_remove_track(s, a2),
                              (int)MOQ_OK);
        MOQ_TEST_CHECK(wait_cat_gens(3, 400) >= 3);   /* REMOVE generation */

        /* COMPLETE generation (live -> VOD conversion metadata). */
        MOQ_TEST_CHECK_EQ_INT((int)moq_media_sender_complete(s), (int)MOQ_OK);
        MOQ_TEST_CHECK(wait_cat_gens(4, 400) >= 4);   /* COMPLETE generation */

        /* ONE final locked snapshot: exact group progression (groups
         * advance one at a time from the first observed group; object ids
         * within a group increase without gaps or repeats) and exactly four
         * observed consecutive generations. The deterministic no-extra /
         * stability-after-commit proof lives in the internals cursor test
         * (media_sender_push_cursor), which forces a further generation as
         * a real barrier -- elapsed time is not a negative oracle here. */
        pthread_mutex_lock(&g_srv.mu);
        bool ordered = true;
        uint64_t g0 = g_srv.cat_n ? g_srv.cats[0].group : 0;
        uint64_t expect_group = g0, expect_obj = 0;
        for (int i = 0; i < g_srv.cat_n; i++) {
            const srv_cat_obj_t *co = &g_srv.cats[i];
            if (co->group == expect_group + 1) {      /* next generation */
                expect_group = co->group;
                expect_obj = 0;
            }
            if (co->group != expect_group || co->object != expect_obj) {
                ordered = false;
                break;
            }
            expect_obj++;
        }
        bool four_consecutive = (expect_group == g0 + 3);
        pthread_mutex_unlock(&g_srv.mu);
        MOQ_TEST_CHECK(ordered);
        MOQ_TEST_CHECK(four_consecutive);

        moq_media_sender_destroy(s);
        moq_pq_threaded_stop(srv);
        moq_pq_threaded_destroy(srv);
        MOQ_TEST_PASS("push_catalog_updates_no_subscriber");
    }

    /* == PUSH mode: a finite publication ends with TRACK_ENDED ========= *
     * Over real raw QUIC, the sender publishes "v" (the peer accepts every
     * PUBLISH and subscribes nothing), writes three groups of four objects,
     * ends the track and drains while still attached. The drain succeeds and
     * the peer has every object and exactly one completion for the
     * publication: a completion message (cause 0) with TRACK_ENDED (0x2) and
     * the exact count of the three streams opened -- the PUBLISH path ends
     * by that message, not by an in-band END_OF_TRACK object. */
    for (int d18 = 0; d18 < 2; d18++) {
        int port = 0;
        memset(&g_srv, 0, sizeof(g_srv));
        g_srv.push_mode = true;
        g_srv.offer_d18 = d18 != 0;
        moq_pq_threaded_t *srv = start_server(cert, key, &g_srv, &port);
        MOQ_TEST_CHECK(srv != NULL);
        if (!srv) return 1;
        char url[64];
        moq_endpoint_cfg_t ec = ep_cfg(url, sizeof(url), port);
        const moq_version_t offer = d18 ? MOQ_VERSION_DRAFT_18 : MOQ_VERSION_DRAFT_16;
        ec.versions.struct_size = sizeof(moq_version_offer_t);
        ec.versions.policy = MOQ_VERSION_POLICY_EXACT;
        ec.versions.versions = &offer;
        ec.versions.version_count = 1;
        moq_endpoint_t *ep = NULL;
        MOQ_TEST_CHECK_EQ_INT((int)moq_endpoint_connect(&ec, &ep), (int)MOQ_OK);
        moq_bytes_t parts[2];
        moq_media_sender_cfg_t cfg;
        fill_cfg(&cfg, parts);
        cfg.publish_tracks = true;
        moq_media_sender_t *s = NULL;
        MOQ_TEST_CHECK_EQ_INT((int)moq_media_sender_attach(ep, &cfg, &s), (int)MOQ_OK);
        moq_media_track_t *v = NULL;
        if (s) add_video_track(s, &v);
        bool up = s && v && wait_ready(s, 300);
        MOQ_TEST_CHECK(up);
        for (int g = 0; up && g < 3; g++)
            for (int i = 0; i < 4; i++) {
                moq_rcbuf_t *b = mkbuf(64, (uint8_t)(g * 4 + i));
                moq_media_send_object_t o = mkobj(b, i == 0, i == 0, i == 3);
                moq_result_t rc = moq_media_sender_write(s, v, &o);
                if (rc != MOQ_OK) moq_rcbuf_decref(b);
                MOQ_TEST_CHECK_EQ_INT((int)rc, (int)MOQ_OK);
            }
        if (up) {
            MOQ_TEST_CHECK_EQ_INT((int)moq_media_sender_end_track(s, v), (int)MOQ_OK);
            MOQ_TEST_CHECK_EQ_INT((int)moq_endpoint_drain(ep, 10000000), (int)MOQ_OK);
            moq_media_sender_stats_t st;
            MOQ_TEST_CHECK_EQ_INT((int)moq_media_sender_get_stats(s, &st, sizeof(st)),
                                  (int)MOQ_OK);
            MOQ_TEST_CHECK_EQ_U64(st.objects_sent, 12);
            MOQ_TEST_CHECK_EQ_U64(st.objects_queued, 0);
            /* Transport acknowledgement is not the peer having processed it:
             * wait (bounded) for its completion event. */
            int finished = 0;
            for (int i = 0; i < 200 && !finished; i++) {
                pthread_mutex_lock(&g_srv.mu);
                finished = g_srv.pv_finished;
                pthread_mutex_unlock(&g_srv.mu);
                if (!finished) usleep(10000);
            }
            pthread_mutex_lock(&g_srv.mu);
            /* A publication ends on its data plane first: its END_OF_TRACK
             * on a stream of its own, then PUBLISH_DONE, whose Stream Count
             * includes that stream (three media streams and the end's). */
            MOQ_TEST_CHECK_EQ_INT(g_srv.pv_objs, 12);
            MOQ_TEST_CHECK_EQ_INT(g_srv.pv_eot, 1);
            MOQ_TEST_CHECK_EQ_INT(g_srv.pv_finished, 1);
            MOQ_TEST_CHECK_EQ_INT(g_srv.pv_fin_cause, 0);
            MOQ_TEST_CHECK_EQ_U64(g_srv.pv_fin_status, 0x2);
            MOQ_TEST_CHECK_EQ_U64(g_srv.pv_fin_streams, 4);
            pthread_mutex_unlock(&g_srv.mu);
            MOQ_TEST_CHECK_EQ_INT((int)atomic_load(&g_srv.session_version),
                                  d18 ? (int)MOQ_VERSION_DRAFT_18 : (int)MOQ_VERSION_DRAFT_16);
        }
        if (s) moq_media_sender_destroy(s);
        if (ep) {
            moq_endpoint_stop(ep);
            moq_endpoint_destroy(ep);
        }
        moq_pq_threaded_stop(srv);
        moq_pq_threaded_destroy(srv);
        MOQ_TEST_PASS(d18 ? "push_finite_publication_d18" : "push_finite_publication_d16");
    }

    /* == PUSH mode: unpublish() stops without ending the broadcast ===== *
     * Same publication as above, but the sender stops with unpublish()
     * instead of end_track(). The peer has every object, NO END_OF_TRACK, and
     * exactly one completion for "v": TRACK_ENDED (0x2) counting only the
     * three media streams. The catalog publication ends the same way, and no
     * catalog generation follows the initial one (nothing says complete).
     * Once unpublish() is called every input is refused, it is idempotent,
     * and complete() can no longer follow it. */
    for (int d18 = 0; d18 < 2; d18++) {
        int port = 0;
        memset(&g_srv, 0, sizeof(g_srv));
        g_srv.push_mode = true;
        g_srv.offer_d18 = d18 != 0;
        moq_pq_threaded_t *srv = start_server(cert, key, &g_srv, &port);
        MOQ_TEST_CHECK(srv != NULL);
        if (!srv) return 1;
        char url[64];
        moq_endpoint_cfg_t ec = ep_cfg(url, sizeof(url), port);
        const moq_version_t offer = d18 ? MOQ_VERSION_DRAFT_18 : MOQ_VERSION_DRAFT_16;
        ec.versions.struct_size = sizeof(moq_version_offer_t);
        ec.versions.policy = MOQ_VERSION_POLICY_EXACT;
        ec.versions.versions = &offer;
        ec.versions.version_count = 1;
        moq_endpoint_t *ep = NULL;
        MOQ_TEST_CHECK_EQ_INT((int)moq_endpoint_connect(&ec, &ep), (int)MOQ_OK);
        moq_bytes_t parts[2];
        moq_media_sender_cfg_t cfg;
        fill_cfg(&cfg, parts);
        cfg.publish_tracks = true;
        moq_media_sender_t *s = NULL;
        MOQ_TEST_CHECK_EQ_INT((int)moq_media_sender_attach(ep, &cfg, &s), (int)MOQ_OK);
        moq_media_track_t *v = NULL;
        if (s) add_video_track(s, &v);
        bool up = s && v && wait_ready(s, 300);
        MOQ_TEST_CHECK(up);
        MOQ_TEST_CHECK(up && wait_cat_gens(1, 400) >= 1);
        for (int g = 0; up && g < 3; g++)
            for (int i = 0; i < 4; i++) {
                moq_rcbuf_t *b = mkbuf(64, (uint8_t)(g * 4 + i));
                moq_media_send_object_t o = mkobj(b, i == 0, i == 0, i == 3);
                moq_result_t rc = moq_media_sender_write(s, v, &o);
                if (rc != MOQ_OK) moq_rcbuf_decref(b);
                MOQ_TEST_CHECK_EQ_INT((int)rc, (int)MOQ_OK);
            }
        if (up) {
            MOQ_TEST_CHECK_EQ_INT((int)moq_media_sender_unpublish(s), (int)MOQ_OK);
            MOQ_TEST_CHECK_EQ_INT((int)moq_media_sender_unpublish(s), (int)MOQ_OK);
            MOQ_TEST_CHECK_EQ_INT((int)moq_media_sender_complete(s),
                                  (int)MOQ_ERR_WRONG_STATE);
            MOQ_TEST_CHECK_EQ_INT((int)moq_media_sender_end_track(s, v),
                                  (int)MOQ_ERR_WRONG_STATE);
            MOQ_TEST_CHECK_EQ_INT((int)moq_media_sender_remove_track(s, v),
                                  (int)MOQ_ERR_WRONG_STATE);
            {
                moq_rcbuf_t *b = mkbuf(64, 0xEE);
                moq_media_send_object_t o = mkobj(b, true, true, true);
                moq_result_t rc = moq_media_sender_write(s, v, &o);
                if (rc != MOQ_OK) moq_rcbuf_decref(b);
                MOQ_TEST_CHECK_EQ_INT((int)rc, (int)MOQ_ERR_WRONG_STATE);
            }
            {
                moq_media_track_cfg_t tc;
                moq_media_track_cfg_init(&tc);
                tc.name = (moq_bytes_t){ (const uint8_t *)"late", 4 };
                tc.media_type = MOQ_MEDIA_TYPE_AUDIO;
                tc.packaging = MOQ_MEDIA_PACKAGING_RAW;
                tc.codec = (moq_bytes_t){ (const uint8_t *)"opus", 4 };
                tc.bitrate = 64000;
                tc.samplerate = 48000;
                tc.channel_config = (moq_bytes_t){ (const uint8_t *)"2", 1 };
                tc.is_live = true;
                moq_media_track_t *late = NULL;
                MOQ_TEST_CHECK_EQ_INT((int)moq_media_sender_add_track(s, &tc, &late),
                                      (int)MOQ_ERR_WRONG_STATE);
            }
            MOQ_TEST_CHECK_EQ_INT((int)moq_endpoint_drain(ep, 10000000), (int)MOQ_OK);
            moq_media_sender_stats_t st;
            MOQ_TEST_CHECK_EQ_INT((int)moq_media_sender_get_stats(s, &st, sizeof(st)),
                                  (int)MOQ_OK);
            MOQ_TEST_CHECK_EQ_U64(st.objects_sent, 12);
            MOQ_TEST_CHECK_EQ_U64(st.objects_queued, 0);
            MOQ_TEST_CHECK_EQ_U64(st.objects_dropped, 0);
            MOQ_TEST_CHECK(!moq_media_sender_is_fatal(s));
            int finished = 0;
            for (int i = 0; i < 200 && finished < 2; i++) {
                pthread_mutex_lock(&g_srv.mu);
                finished = g_srv.pv_finished + g_srv.pc_finished;
                pthread_mutex_unlock(&g_srv.mu);
                if (finished < 2) usleep(10000);
            }
            pthread_mutex_lock(&g_srv.mu);
            MOQ_TEST_CHECK_EQ_INT(g_srv.pv_objs, 12);
            MOQ_TEST_CHECK_EQ_INT(g_srv.pv_eot, 0);
            MOQ_TEST_CHECK_EQ_INT(g_srv.pv_finished, 1);
            MOQ_TEST_CHECK_EQ_INT(g_srv.pv_fin_cause, 0);
            MOQ_TEST_CHECK_EQ_U64(g_srv.pv_fin_status, 0x2);
            MOQ_TEST_CHECK_EQ_U64(g_srv.pv_fin_streams, 3);
            MOQ_TEST_CHECK_EQ_INT(g_srv.pc_finished, 1);
            MOQ_TEST_CHECK_EQ_U64(g_srv.pc_fin_status, 0x2);
            int cat_groups = 0;
            for (int i = 0; i < g_srv.cat_n; i++)
                if (i == 0 || g_srv.cats[i].group != g_srv.cats[i - 1].group)
                    cat_groups++;
            MOQ_TEST_CHECK_EQ_INT(cat_groups, 1);
            pthread_mutex_unlock(&g_srv.mu);
        }
        if (s) moq_media_sender_destroy(s);
        if (ep) {
            moq_endpoint_stop(ep);
            moq_endpoint_destroy(ep);
        }
        moq_pq_threaded_stop(srv);
        moq_pq_threaded_destroy(srv);
        MOQ_TEST_PASS(d18 ? "push_unpublish_d18" : "push_unpublish_d16");
    }

    /* == unpublish() is not held by media nobody receives ============== *
     * The peer accepts the namespace but never subscribes "v", so the
     * default policy retains its media for a joiner (complete() would wait
     * for one). unpublish() discards that media, counts it as dropped, and
     * the drain succeeds without a subscriber. */
    {
        int port = 0;
        memset(&g_srv, 0, sizeof(g_srv));
        atomic_store(&g_srv.no_subscribe, true);
        moq_pq_threaded_t *srv = start_server(cert, key, &g_srv, &port);
        MOQ_TEST_CHECK(srv != NULL);
        if (!srv) return 1;
        char url[64];
        moq_endpoint_cfg_t ec = ep_cfg(url, sizeof(url), port);
        moq_endpoint_t *ep = NULL;
        MOQ_TEST_CHECK_EQ_INT((int)moq_endpoint_connect(&ec, &ep), (int)MOQ_OK);
        moq_bytes_t parts[2];
        moq_media_sender_cfg_t cfg;
        fill_cfg(&cfg, parts);
        moq_media_sender_t *s = NULL;
        MOQ_TEST_CHECK_EQ_INT((int)moq_media_sender_attach(ep, &cfg, &s), (int)MOQ_OK);
        moq_media_track_t *v = NULL;
        if (s) add_video_track(s, &v);
        bool up = s && v && wait_ready(s, 300);
        MOQ_TEST_CHECK(up);
        for (int i = 0; up && i < 3; i++) {
            moq_rcbuf_t *b = mkbuf(16, (uint8_t)i);
            moq_media_send_object_t o = mkobj(b, i == 0, i == 0, i == 2);
            moq_result_t rc = moq_media_sender_write(s, v, &o);
            if (rc != MOQ_OK) moq_rcbuf_decref(b);
            MOQ_TEST_CHECK_EQ_INT((int)rc, (int)MOQ_OK);
        }
        if (up) {
            moq_media_sender_stats_t st;
            usleep(100000);
            (void)moq_media_sender_get_stats(s, &st, sizeof(st));
            MOQ_TEST_CHECK_EQ_U64(st.objects_queued, 3);   /* retained */
            MOQ_TEST_CHECK_EQ_INT((int)moq_media_sender_unpublish(s), (int)MOQ_OK);
            MOQ_TEST_CHECK_EQ_INT((int)moq_endpoint_drain(ep, 5000000), (int)MOQ_OK);
            (void)moq_media_sender_get_stats(s, &st, sizeof(st));
            MOQ_TEST_CHECK_EQ_U64(st.objects_sent, 0);
            MOQ_TEST_CHECK_EQ_U64(st.objects_dropped, 3);
            MOQ_TEST_CHECK_EQ_U64(st.objects_queued, 0);
            MOQ_TEST_CHECK(!moq_media_sender_is_fatal(s));
        }
        if (s) moq_media_sender_destroy(s);
        if (ep) {
            moq_endpoint_stop(ep);
            moq_endpoint_destroy(ep);
        }
        moq_pq_threaded_stop(srv);
        moq_pq_threaded_destroy(srv);
        MOQ_TEST_PASS("unpublish_drops_undemanded_media");
    }

    /* == PUSH transport/facade coverage: advertisement -> STANDALONE FETCH == *
     * draft-18 10.2.11: a publisher that has published Objects MUST include
     * LARGEST_OBJECT, and 5.1.2 defines it as the largest Location the sending
     * endpoint observed. The catalog's retained group IS such an Object, so the
     * catalog PUBLISH must advertise it.
     *
     * The consumer here reads that advertised Largest and pulls the retained
     * group with a STANDALONE FETCH over exactly that range. This block covers
     * the advertisement and the retained-cache serving path; it does NOT
     * satisfy MSF-01 5, which requires a Joining FETCH with offset 0. The
     * MSF-01 sequence is the block that follows.
     *
     * A prior revision of this comment claimed the Joining variant was not
     * expressible in push mode. That is no longer true: draft-18 5.1 makes
     * PUBLISH a subscription initiator and a Joining Location source, and
     * moq_fetch_cfg_t::joining_pub now names a publication directly. */
    {
        int port = 0;
        memset(&g_srv, 0, sizeof(g_srv));
        g_srv.push_mode = true;
        g_srv.push_fetch = true;
        moq_pq_threaded_t *srv = start_server(cert, key, &g_srv, &port);
        MOQ_TEST_CHECK(srv != NULL);
        if (!srv) return 1;
        char url[64];
        moq_endpoint_cfg_t ec = ep_cfg(url, sizeof(url), port);
        moq_bytes_t parts[2];
        moq_media_sender_cfg_t cfg;
        fill_cfg(&cfg, parts);
        cfg.endpoint = &ec;
        cfg.publish_tracks = true;
        moq_media_sender_t *s = NULL;
        MOQ_TEST_CHECK_EQ_INT((int)moq_media_sender_create(&cfg, &s),
                              (int)MOQ_OK);
        moq_media_track_t *v = NULL;
        add_video_track(s, &v);
        MOQ_TEST_CHECK(wait_ready(s, 300));

        /* Wait for the fetch to complete (bounded). */
        for (int i = 0; i < 400; i++) {
            pthread_mutex_lock(&g_srv.mu);
            int done = g_srv.sfetch_done;
            pthread_mutex_unlock(&g_srv.mu);
            if (done) break;
            usleep(5000);
        }

        pthread_mutex_lock(&g_srv.mu);
        const bool     has_lg   = g_srv.cat_pub_has_lg;
        const uint64_t lg_group = g_srv.cat_pub_lg_group;
        const uint64_t lg_obj   = g_srv.cat_pub_lg_object;
        const int      cat_reqs = g_srv.cat_pub_reqs;
        const int      f_ok     = g_srv.sfetch_ok;
        const int      f_obj    = g_srv.sfetch_obj;
        const int      f_done   = g_srv.sfetch_done;
        const uint64_t e_group  = g_srv.sfetch_end_group;
        const uint64_t e_object = g_srv.sfetch_end_object;
        const uint64_t o_group  = g_srv.sfetch_obj_group;
        const uint64_t o_object = g_srv.sfetch_obj_object;
        const size_t   f_len    = g_srv.sfetch_len;
        static uint8_t fetched[4096];
        memcpy(fetched, g_srv.sfetch_buf, f_len);
        pthread_mutex_unlock(&g_srv.mu);

        /* 1. The catalog PUBLISH advertised a Largest at all. */
        MOQ_TEST_CHECK_EQ_INT(cat_reqs, 1);
        MOQ_TEST_CHECK(has_lg);
        /* 2. It is the retained group's identity: generation 0, object 0.
         *    Derived from the sender's own initial generation, not a constant
         *    of convenience -- sender_hook installs the initial catalog as
         *    retained group 0 object 0. */
        MOQ_TEST_CHECK_EQ_U64(lg_group, 0);
        MOQ_TEST_CHECK_EQ_U64(lg_obj, 0);
        /* 3. The FETCH derived from it was accepted, with the End Location the
         *    range implies: {Largest.Group, Largest.Object + 1}. */
        MOQ_TEST_CHECK_EQ_INT(f_ok, 1);
        MOQ_TEST_CHECK_EQ_U64(e_group, lg_group);
        MOQ_TEST_CHECK_EQ_U64(e_object, lg_obj + 1);
        /* 4. Exactly one object came back, at exactly the advertised Location. */
        MOQ_TEST_CHECK_EQ_INT(f_obj, 1);
        MOQ_TEST_CHECK_EQ_U64(o_group, lg_group);
        MOQ_TEST_CHECK_EQ_U64(o_object, lg_obj);
        /* 5. The fetch completed. */
        MOQ_TEST_CHECK_EQ_INT(f_done, 1);
        /* 6. The payload is the real catalog: it parses, and it declares the
         *    track this sender registered. Byte presence alone would pass on an
         *    empty or truncated object. */
        MOQ_TEST_CHECK(f_len > 0);
        if (f_len > 0) {
            const moq_alloc_t *al = moq_alloc_default();
            moq_msf_catalog_t cat;
            moq_result_t prc =
                moq_msf_catalog_parse(al, (moq_bytes_t){ fetched, f_len }, &cat);
            MOQ_TEST_CHECK_EQ_INT((int)prc, (int)MOQ_OK);
            if (prc == MOQ_OK) {
                MOQ_TEST_CHECK(find_track(&cat, "v") != NULL);
                moq_msf_catalog_cleanup(al, &cat);
            }
        }

        moq_media_sender_destroy(s);
        moq_pq_threaded_stop(srv);
        moq_pq_threaded_destroy(srv);
        MOQ_TEST_PASS("push_bootstrap_publish_largest_then_fetch");
    }

    /* == PUBLISH-keyed Joining FETCH(offset = 0) over the service tier ==== *
     * A TRANSPORT capability, not an MSF-01 5 sequence. MSF-01 5 requires
     * catalog subscribers to use SUBSCRIBE with a Joining FETCH (offset = 0),
     * and a PUBLISH-initiated subscription does not fulfil that literal
     * requirement -- it is a different initiator, and this block does not
     * claim otherwise. What draft-18 does establish is that the capability
     * must exist: 5.1 makes PUBLISH a subscription initiator and a Joining
     * Location source, and 10.12.2 permits a Joining Fetch against any
     * Established subscription whatever initiated it.
     *
     * The value here is that the consumer supplies NO range at all: it names
     * the catalog PUBLICATION and an offset of 0, and the session derives the
     * range from the latched Joining Location. That is the discriminator
     * against the standalone block above -- a consumer that computed the range
     * itself could compute a wrong one; this one cannot express a range. It
     * also drives the retained-group facade path through the publication
     * owner rather than through a namespace/track lookup.
     *
     * Ordering is deterministic, not raced: a benign REQUEST_UPDATE goes out
     * on the SAME PUBLISH request bidi behind PUBLISH_OK, and its ACK is what
     * releases the FETCH. */
    {
        int port = 0;
        memset(&g_srv, 0, sizeof(g_srv));
        g_srv.push_mode = true;
        g_srv.push_fetch = true;
        g_srv.push_join = true;
        g_srv.offer_d18 = true;
        moq_pq_threaded_t *srv = start_server(cert, key, &g_srv, &port);
        MOQ_TEST_CHECK(srv != NULL);
        if (!srv) return 1;
        char url[64];
        moq_endpoint_cfg_t ec = ep_cfg(url, sizeof(url), port);
        /* Pinned to draft-18: 5.1's Forward 0 -> 1 rule is what supplies the
         * Joining Location from a PUBLISH. Draft-16 instead requires the
         * publication to have negotiated SUBSCRIPTION_FILTER=LARGEST_OBJECT
         * (9.16.2), which this sender does not set -- that profile's join is
         * covered by the focused unit rows, not here. */
        static const moq_version_t v18_join = MOQ_VERSION_DRAFT_18;
        ec.versions.struct_size = sizeof(moq_version_offer_t);
        ec.versions.policy = MOQ_VERSION_POLICY_EXACT;
        ec.versions.versions = &v18_join;
        ec.versions.version_count = 1;
        moq_bytes_t parts[2];
        moq_media_sender_cfg_t cfg;
        fill_cfg(&cfg, parts);
        cfg.endpoint = &ec;
        cfg.publish_tracks = true;
        moq_media_sender_t *s = NULL;
        MOQ_TEST_CHECK_EQ_INT((int)moq_media_sender_create(&cfg, &s),
                              (int)MOQ_OK);
        moq_media_track_t *v = NULL;
        add_video_track(s, &v);
        MOQ_TEST_CHECK(wait_ready(s, 300));

        for (int i = 0; i < 400; i++) {
            pthread_mutex_lock(&g_srv.mu);
            int done = g_srv.sfetch_done;
            pthread_mutex_unlock(&g_srv.mu);
            if (done) break;
            usleep(5000);
        }

        pthread_mutex_lock(&g_srv.mu);
        const bool     has_lg   = g_srv.cat_pub_has_lg;
        const uint64_t lg_group = g_srv.cat_pub_lg_group;
        const uint64_t lg_obj   = g_srv.cat_pub_lg_object;
        const int      cat_reqs = g_srv.cat_pub_reqs;
        const int      upd_ok   = g_srv.cat_upd_ok;
        const int      f_errs   = g_srv.jfetch_errs;
        const int      f_ok     = g_srv.sfetch_ok;
        const int      f_obj    = g_srv.sfetch_obj;
        const int      f_done   = g_srv.sfetch_done;
        const uint64_t e_group  = g_srv.sfetch_end_group;
        const uint64_t e_object = g_srv.sfetch_end_object;
        const uint64_t o_group  = g_srv.sfetch_obj_group;
        const uint64_t o_object = g_srv.sfetch_obj_object;
        const size_t   f_len    = g_srv.sfetch_len;
        const int      upd_sent = g_srv.cat_upd_sent;
        const int      upd_hard = g_srv.cat_upd_hard;
        const int      upd_rc   = g_srv.cat_upd_last_rc;
        static uint8_t jfetched[4096];
        memcpy(jfetched, g_srv.sfetch_buf, f_len);
        pthread_mutex_unlock(&g_srv.mu);

        /* The PUBLISH that established the subscription carried Largest. */
        MOQ_TEST_CHECK_EQ_INT(cat_reqs, 1);
        MOQ_TEST_CHECK(has_lg);
        /* Exactly one barrier update, no hard update error, and exactly one
         * ACK -- the ACK is the ordering proof, so a missing one would make
         * the rest meaningless. */
        MOQ_TEST_CHECK_EQ_INT(upd_sent, 1);
        MOQ_TEST_CHECK_EQ_INT(upd_hard, 0);
        MOQ_TEST_CHECK_EQ_INT(upd_rc, 0);
        MOQ_TEST_CHECK_EQ_INT(upd_ok, 1);
        /* No protocol rejection anywhere: ordering is the barrier's job, and
         * a retry is not a substitute for it. */
        MOQ_TEST_CHECK_EQ_INT(f_errs, 0);
        MOQ_TEST_CHECK_EQ_U64(lg_group, 0);
        MOQ_TEST_CHECK_EQ_U64(lg_obj, 0);
        /* 10.12.2.1: End = {Joining Location.Group, Joining Location.Object+1},
         * derived by the session -- the consumer supplied no range. */
        MOQ_TEST_CHECK_EQ_INT(f_ok, 1);
        MOQ_TEST_CHECK_EQ_U64(e_group, lg_group);
        MOQ_TEST_CHECK_EQ_U64(e_object, lg_obj + 1);
        /* Exactly one object, at exactly the Joining Location. No duplicates. */
        MOQ_TEST_CHECK_EQ_INT(f_obj, 1);
        MOQ_TEST_CHECK_EQ_U64(o_group, lg_group);
        MOQ_TEST_CHECK_EQ_U64(o_object, lg_obj);
        MOQ_TEST_CHECK_EQ_INT(f_done, 1);
        /* The payload is the real catalog, parsed, declaring the registered
         * track -- byte presence alone would pass on a truncated object. */
        MOQ_TEST_CHECK(f_len > 0);
        if (f_len > 0) {
            const moq_alloc_t *al = moq_alloc_default();
            moq_msf_catalog_t cat;
            moq_result_t prc =
                moq_msf_catalog_parse(al, (moq_bytes_t){ jfetched, f_len }, &cat);
            MOQ_TEST_CHECK_EQ_INT((int)prc, (int)MOQ_OK);
            if (prc == MOQ_OK) {
                MOQ_TEST_CHECK(find_track(&cat, "v") != NULL);
                moq_msf_catalog_cleanup(al, &cat);
            }
        }

        moq_media_sender_destroy(s);
        moq_pq_threaded_stop(srv);
        moq_pq_threaded_destroy(srv);
        MOQ_TEST_PASS("push_publication_keyed_joining_fetch_offset0");
    }


    /* == no subscriber, drop_without_demand: stay at the live edge ==== *
     * Media written without demand is dropped (counted); a later
     * subscriber receives only media written after it joined. */
    {
        int port = 0;
        memset(&g_srv, 0, sizeof(g_srv));
        atomic_store(&g_srv.no_subscribe, true);
        moq_pq_threaded_t *srv = start_server(cert, key, &g_srv, &port);
        MOQ_TEST_CHECK(srv != NULL);
        if (!srv) return 1;
        char url[64];
        moq_endpoint_cfg_t ec = ep_cfg(url, sizeof(url), port);
        moq_bytes_t parts[2];
        moq_media_sender_cfg_t cfg;
        fill_cfg(&cfg, parts);           /* DROP_TO_KEYFRAME, big default bound */
        cfg.endpoint = &ec;
        cfg.drop_without_demand = true;
        moq_media_sender_t *s = NULL;
        MOQ_TEST_CHECK_EQ_INT((int)moq_media_sender_create(&cfg, &s),
                              (int)MOQ_OK);
        moq_media_track_t *v = NULL;
        add_video_track(s, &v);
        MOQ_TEST_CHECK(wait_ready(s, 300));
        MOQ_TEST_CHECK(atomic_load(&g_srv.ns_accepted));

        /* A full GOP written with no demand: dropped, not held. */
        for (int i = 0; i < 3; i++) {
            moq_rcbuf_t *b = mkbuf(16, (uint8_t)i);
            moq_media_send_object_t o = mkobj(b, i == 0, i == 0, i == 2);
            moq_result_t rc = moq_media_sender_write(s, v, &o);
            if (rc != MOQ_OK) moq_rcbuf_decref(b);
            MOQ_TEST_CHECK_EQ_INT((int)rc, (int)MOQ_OK);
        }
        moq_media_sender_stats_t st;
        for (int i = 0; i < 200; i++) {
            (void)moq_media_sender_get_stats(s, &st, sizeof(st));
            if (st.objects_dropped >= 3 && st.objects_queued == 0) break;
            usleep(50000);
        }
        MOQ_TEST_CHECK_EQ_U64(st.objects_dropped, 3);
        MOQ_TEST_CHECK_EQ_U64(st.objects_queued, 0);
        MOQ_TEST_CHECK_EQ_U64(st.objects_sent, 0);

        /* Demand appears: only the fresh GOP written afterwards reaches the
         * subscriber; the pre-demand GOP is gone. */
        atomic_store(&g_srv.no_subscribe, false);
        for (int i = 0; i < 200 && !moq_media_sender_track_has_subscriber(s, v);
             i++)
            usleep(50000);
        MOQ_TEST_CHECK(moq_media_sender_track_has_subscriber(s, v));
        for (int i = 0; i < 3; i++) {
            moq_rcbuf_t *b = mkbuf(16, (uint8_t)(0x10 + i));
            moq_media_send_object_t o = mkobj(b, i == 0, i == 0, i == 2);
            moq_result_t rc = moq_media_sender_write(s, v, &o);
            if (rc != MOQ_OK) moq_rcbuf_decref(b);
            MOQ_TEST_CHECK_EQ_INT((int)rc, (int)MOQ_OK);
        }
        for (int i = 0; i < 200 && srv_count(&g_srv) < 3; i++) usleep(50000);
        MOQ_TEST_CHECK_EQ_INT(srv_count(&g_srv), 3);   /* fresh GOP only */
        (void)moq_media_sender_get_stats(s, &st, sizeof(st));
        MOQ_TEST_CHECK(st.objects_sent >= 3);
        MOQ_TEST_CHECK_EQ_U64(st.objects_dropped, 3);  /* no further drops */

        moq_media_sender_destroy(s);
        moq_pq_threaded_stop(srv);
        moq_pq_threaded_destroy(srv);
    }

    /* == drop_without_demand: demand arriving mid-group waits for the next
     * group start. The head of a group is dropped with no demand; the
     * subscriber must not get its tail renumbered as object 0, which a
     * player would take for a sync sample. */
    {
        int port = 0;
        memset(&g_srv, 0, sizeof(g_srv));
        atomic_store(&g_srv.no_subscribe, true);
        moq_pq_threaded_t *srv = start_server(cert, key, &g_srv, &port);
        MOQ_TEST_CHECK(srv != NULL);
        if (!srv) return 1;
        char url[64];
        moq_endpoint_cfg_t ec = ep_cfg(url, sizeof(url), port);
        moq_bytes_t parts[2];
        moq_media_sender_cfg_t cfg;
        fill_cfg(&cfg, parts);
        cfg.endpoint = &ec;
        cfg.drop_without_demand = true;
        moq_media_sender_t *s = NULL;
        MOQ_TEST_CHECK_EQ_INT((int)moq_media_sender_create(&cfg, &s),
                              (int)MOQ_OK);
        moq_media_track_t *v = NULL;
        add_video_track(s, &v);
        MOQ_TEST_CHECK(wait_ready(s, 300));

        /* The first two objects of a GOP, with no demand. */
        for (int i = 0; i < 2; i++) {
            moq_rcbuf_t *b = mkbuf(16, (uint8_t)i);
            moq_media_send_object_t o = mkobj(b, i == 0, i == 0, false);
            moq_result_t rc = moq_media_sender_write(s, v, &o);
            if (rc != MOQ_OK) moq_rcbuf_decref(b);
            MOQ_TEST_CHECK_EQ_INT((int)rc, (int)MOQ_OK);
        }
        moq_media_sender_stats_t st;
        for (int i = 0; i < 200; i++) {
            (void)moq_media_sender_get_stats(s, &st, sizeof(st));
            if (st.objects_dropped >= 2 && st.objects_queued == 0) break;
            usleep(50000);
        }
        MOQ_TEST_CHECK_EQ_U64(st.objects_dropped, 2);

        atomic_store(&g_srv.no_subscribe, false);
        for (int i = 0; i < 200 && !moq_media_sender_track_has_subscriber(s, v);
             i++)
            usleep(50000);
        MOQ_TEST_CHECK(moq_media_sender_track_has_subscriber(s, v));

        /* The GOP's tail, then a fresh GOP. */
        moq_rcbuf_t *tail = mkbuf(16, 2);
        moq_media_send_object_t to = mkobj(tail, false, false, true);
        moq_result_t trc = moq_media_sender_write(s, v, &to);
        if (trc != MOQ_OK) moq_rcbuf_decref(tail);
        MOQ_TEST_CHECK_EQ_INT((int)trc, (int)MOQ_OK);
        for (int i = 0; i < 3; i++) {
            moq_rcbuf_t *b = mkbuf(16, (uint8_t)(0x10 + i));
            moq_media_send_object_t o = mkobj(b, i == 0, i == 0, i == 2);
            moq_result_t rc = moq_media_sender_write(s, v, &o);
            if (rc != MOQ_OK) moq_rcbuf_decref(b);
            MOQ_TEST_CHECK_EQ_INT((int)rc, (int)MOQ_OK);
        }
        for (int i = 0; i < 200 && srv_count(&g_srv) < 3; i++) usleep(50000);
        usleep(200000);   /* a wrongly sent tail would have arrived by now */
        MOQ_TEST_CHECK_EQ_INT(srv_count(&g_srv), 3);
        pthread_mutex_lock(&g_srv.mu);
        MOQ_TEST_CHECK_EQ_U64(g_srv.objs[0].object, 0);
        MOQ_TEST_CHECK(g_srv.objs[0].keyframe);
        MOQ_TEST_CHECK_EQ_INT((int)g_srv.objs[0].first_byte, 0x10);
        pthread_mutex_unlock(&g_srv.mu);
        (void)moq_media_sender_get_stats(s, &st, sizeof(st));
        MOQ_TEST_CHECK_EQ_U64(st.objects_dropped, 3);   /* the tail too */

        moq_media_sender_destroy(s);
        moq_pq_threaded_stop(srv);
        moq_pq_threaded_destroy(srv);
        MOQ_TEST_PASS("media_sender.no_demand_resumes_at_group_start");
    }

    /* == terminal: a fatal handshake makes write return CLOSED ========= *
     * EXACT draft-18 against a draft-16-only server fails fatally. Two
     * race-equivalent terminal outcomes, both correct: create() may refuse
     * at attach if the endpoint is already terminal (the create/connect-
     * failure variant), or create() succeeds and the sender turns terminal
     * shortly after -- then write() returns CLOSED with the caller still
     * owning its buffer. */
    {
        int port = 0;
        memset(&g_srv, 0, sizeof(g_srv));
        moq_pq_threaded_t *srv = start_server(cert, key, &g_srv, &port);
        MOQ_TEST_CHECK(srv != NULL);
        if (!srv) return 1;
        char url[64];
        moq_endpoint_cfg_t ec = ep_cfg(url, sizeof(url), port);
        static const moq_version_t v18 = MOQ_VERSION_DRAFT_18;
        ec.versions.struct_size = sizeof(moq_version_offer_t);
        ec.versions.policy = MOQ_VERSION_POLICY_EXACT;
        ec.versions.versions = &v18;
        ec.versions.version_count = 1;
        moq_bytes_t parts[2];
        moq_media_sender_cfg_t cfg;
        fill_cfg(&cfg, parts);
        cfg.endpoint = &ec;
        moq_media_sender_t *s = NULL;
        moq_result_t crc = moq_media_sender_create(&cfg, &s);
        if (crc == MOQ_ERR_CLOSED) {
            MOQ_TEST_CHECK(s == NULL);   /* terminal before attach */
        } else {
            MOQ_TEST_CHECK_EQ_INT((int)crc, (int)MOQ_OK);
            moq_media_track_t *v = NULL;
            add_video_track(s, &v);
            bool terminal = false;
            for (int i = 0; i < 300 && !terminal; i++) {
                usleep(50000);
                terminal = moq_media_sender_is_fatal(s) ||
                           moq_media_sender_is_closed(s);
            }
            MOQ_TEST_CHECK(terminal);
            moq_rcbuf_t *b = mkbuf(16, 0);
            moq_media_send_object_t o = mkobj(b, true, true, true);
            MOQ_TEST_CHECK_EQ_INT((int)moq_media_sender_write(s, v, &o),
                                  (int)MOQ_ERR_CLOSED);
            moq_rcbuf_decref(b);   /* ownership stayed with the caller */
            moq_media_sender_destroy(s);
        }
        moq_pq_threaded_stop(srv);
        moq_pq_threaded_destroy(srv);
    }

    /* == init_data survives add_track -> published catalog ============== *
     * A RAW/LOC track's init_data must be encoded into the catalog the sender
     * publishes (any packaging). The server captures the catalog payload; we
     * parse it and confirm the "video" track's initRef resolves to the bytes
     * passed to add_track. */
    {
        int port = 0;
        memset(&g_srv, 0, sizeof(g_srv));
        moq_pq_threaded_t *srv = start_server(cert, key, &g_srv, &port);
        MOQ_TEST_CHECK(srv != NULL);
        if (!srv) return 1;
        char url[64];
        moq_endpoint_cfg_t ec = ep_cfg(url, sizeof(url), port);
        moq_bytes_t parts[2];
        moq_media_sender_cfg_t cfg;
        fill_cfg(&cfg, parts);
        cfg.endpoint = &ec;
        moq_media_sender_t *s = NULL;
        MOQ_TEST_CHECK_EQ_INT((int)moq_media_sender_create(&cfg, &s), (int)MOQ_OK);

        static const uint8_t extradata[] = {
            0x01, 0x64, 0x00, 0x1f, 0xff, 0xe1, 0x00, 0x09, 0x12, 0x34 };
        moq_media_track_cfg_t tc;
        moq_media_track_cfg_init(&tc);
        tc.name = MOQ_BYTES_LITERAL("v");
        tc.media_type = MOQ_MEDIA_TYPE_VIDEO;
        tc.packaging = MOQ_MEDIA_PACKAGING_RAW;
        tc.codec = MOQ_BYTES_LITERAL("av01");
        tc.bitrate = 1500000;             /* MSF-01 5.2.22 */
        tc.timescale = 1000000;
        tc.init_data = (moq_bytes_t){ extradata, sizeof(extradata) };
        moq_media_track_t *v = NULL;
        MOQ_TEST_CHECK_EQ_INT((int)moq_media_sender_add_track(s, &tc, &v),
                              (int)MOQ_OK);

        MOQ_TEST_CHECK(wait_ready(s, 300));

        /* Wait for the server to capture the published catalog. */
        size_t clen = 0;
        for (int i = 0; i < 200 && clen == 0; i++) {
            pthread_mutex_lock(&g_srv.mu); clen = g_srv.cat_len;
            pthread_mutex_unlock(&g_srv.mu);
            if (clen == 0) usleep(50000);
        }
        MOQ_TEST_CHECK(clen > 0);

        if (clen > 0) {
            uint8_t json[4096];
            pthread_mutex_lock(&g_srv.mu);
            clen = g_srv.cat_len; memcpy(json, g_srv.cat_buf, clen);
            pthread_mutex_unlock(&g_srv.mu);

            const moq_alloc_t *al = moq_alloc_default();
            moq_msf_catalog_t catalog;
            MOQ_TEST_CHECK_EQ_INT((int)moq_msf_catalog_parse(
                al, (moq_bytes_t){ json, clen }, &catalog), (int)MOQ_OK);
            const moq_msf_track_t *vt =
                moq_msf_catalog_find_role(&catalog, "video");
            MOQ_TEST_CHECK(vt != NULL);
            if (vt) {
                MOQ_TEST_CHECK(catalog.version_form == MOQ_MSF_VERSION_FORM_DRAFT_NAME);
                MOQ_TEST_CHECK(vt->has_init_ref && !vt->has_init_data);
                const moq_msf_init_data_entry_t *entry =
                    moq_msf_catalog_find_init_data(&catalog, vt->init_ref);
                MOQ_TEST_CHECK(entry != NULL);
                moq_rcbuf_t *decoded = NULL;
                if (entry) MOQ_TEST_CHECK_EQ_INT((int)moq_msf_decode_init_data(
                    al, entry->data, &decoded), (int)MOQ_OK);
                if (decoded) {
                    MOQ_TEST_CHECK_EQ_U64(moq_rcbuf_len(decoded),
                                          sizeof(extradata));
                    MOQ_TEST_CHECK(memcmp(moq_rcbuf_data(decoded), extradata,
                                          sizeof(extradata)) == 0);
                    moq_rcbuf_decref(decoded);
                }
                /* Default config authors NO CMSF metadata: a track/catalog with
                 * none configured emits none. */
                MOQ_TEST_CHECK_EQ_U64(catalog.content_protection_count, 0);
                MOQ_TEST_CHECK(!vt->has_max_grp_sap && !vt->has_max_obj_sap);
                MOQ_TEST_CHECK_EQ_U64(vt->cp_ref_id_count, 0);
            }
            moq_msf_catalog_cleanup(al, &catalog);
        }

        moq_media_sender_destroy(s);
        moq_pq_threaded_stop(srv);
        moq_pq_threaded_destroy(srv);
    }

    /* == CMAF init_data -> catalog initDataList[] + track initRef ======= *
     * A CMAF track's init segment must be published via the MSF-01/CMSF
     * initDataList + initRef indirection (not inline initData). The captured
     * catalog's CMAF track carries initRef (no inline initData), and that ref
     * resolves through initDataList to the decoded init bytes. */
    {
        int port = 0;
        memset(&g_srv, 0, sizeof(g_srv));
        moq_pq_threaded_t *srv = start_server(cert, key, &g_srv, &port);
        MOQ_TEST_CHECK(srv != NULL);
        if (!srv) return 1;
        char url[64];
        moq_endpoint_cfg_t ec = ep_cfg(url, sizeof(url), port);
        moq_bytes_t parts[2];
        moq_media_sender_cfg_t cfg;
        fill_cfg(&cfg, parts);
        cfg.endpoint = &ec;
        moq_media_sender_t *s = NULL;
        MOQ_TEST_CHECK_EQ_INT((int)moq_media_sender_create(&cfg, &s), (int)MOQ_OK);

        static const uint8_t cmaf_init[] = {
            0x00, 0x00, 0x00, 0x18, 'f','t','y','p', 'c','m','f','2' };
        moq_media_track_cfg_t tc;
        moq_media_track_cfg_init(&tc);
        tc.name = MOQ_BYTES_LITERAL("v");
        tc.media_type = MOQ_MEDIA_TYPE_VIDEO;
        tc.packaging = MOQ_MEDIA_PACKAGING_CMAF;
        tc.codec = MOQ_BYTES_LITERAL("avc1.640028");
        tc.bitrate = 1500000;             /* MSF-01 5.2.22 */
        tc.timescale = 90000;
        tc.init_data = (moq_bytes_t){ cmaf_init, sizeof(cmaf_init) };
        moq_media_track_t *v = NULL;
        MOQ_TEST_CHECK_EQ_INT((int)moq_media_sender_add_track(s, &tc, &v),
                              (int)MOQ_OK);

        MOQ_TEST_CHECK(wait_ready(s, 300));

        size_t clen = 0;
        for (int i = 0; i < 200 && clen == 0; i++) {
            pthread_mutex_lock(&g_srv.mu); clen = g_srv.cat_len;
            pthread_mutex_unlock(&g_srv.mu);
            if (clen == 0) usleep(50000);
        }
        MOQ_TEST_CHECK(clen > 0);

        if (clen > 0) {
            uint8_t json[4096];
            pthread_mutex_lock(&g_srv.mu);
            clen = g_srv.cat_len; memcpy(json, g_srv.cat_buf, clen);
            pthread_mutex_unlock(&g_srv.mu);

            const moq_alloc_t *al = moq_alloc_default();
            moq_msf_catalog_t catalog;
            MOQ_TEST_CHECK_EQ_INT((int)moq_msf_catalog_parse(
                al, (moq_bytes_t){ json, clen }, &catalog), (int)MOQ_OK);
            const moq_msf_track_t *vt =
                moq_msf_catalog_find_role(&catalog, "video");
            MOQ_TEST_CHECK(vt != NULL);
            if (vt) {
                MOQ_TEST_CHECK(vt->packaging.len == 4 &&
                    memcmp(vt->packaging.data, "cmaf", 4) == 0);
                MOQ_TEST_CHECK(vt->has_init_ref && !vt->has_init_data);
                const moq_msf_init_data_entry_t *e =
                    moq_msf_catalog_find_init_data(&catalog, vt->init_ref);
                MOQ_TEST_CHECK(e != NULL);
                if (e) {
                    moq_rcbuf_t *decoded = NULL;
                    MOQ_TEST_CHECK_EQ_INT((int)moq_msf_decode_init_data(
                        al, e->data, &decoded), (int)MOQ_OK);
                    if (decoded) {
                        MOQ_TEST_CHECK_EQ_U64(moq_rcbuf_len(decoded),
                                              sizeof(cmaf_init));
                        MOQ_TEST_CHECK(memcmp(moq_rcbuf_data(decoded), cmaf_init,
                                              sizeof(cmaf_init)) == 0);
                        moq_rcbuf_decref(decoded);
                    }
                }
            }
            moq_msf_catalog_cleanup(al, &catalog);
        }

        moq_media_sender_destroy(s);
        moq_pq_threaded_stop(srv);
        moq_pq_threaded_destroy(srv);
    }

    /* == CMAF validation (CMSF §3.3/§3.4), explicit on/off, deterministic == *
     * sflags 0x02000000 = sync sample (SAP, allowed at group start);
     * 0x01010000 = non-sync P/B frame (sap NONE). */
    {
        /* validate off: a malformed CMAF object passes through (queued). */
        MOQ_TEST_CHECK_EQ_INT(
            (int)try_cmaf_write(false, false, 0, 0, 0, true, true), (int)MOQ_OK);
        /* validate on: malformed CMAF object rejected, no ownership taken. */
        MOQ_TEST_CHECK_EQ_INT(
            (int)try_cmaf_write(true, false, 0, 0, 0, true, true), (int)MOQ_ERR_PROTO);
        /* validate on, matching default header: a well-formed object is accepted. */
        MOQ_TEST_CHECK_EQ_INT(
            (int)try_cmaf_write(true, false, 0, 1, 0x02000000, true, false), (int)MOQ_OK);
        /* validate on: a group-start object that is known not to be a SAP is
         * rejected (§3.4)... */
        MOQ_TEST_CHECK_EQ_INT(
            (int)try_cmaf_write(true, false, 0, 1, 0x01010000, true, false), (int)MOQ_ERR_PROTO);
        /* ...but the same non-SAP object mid-group (not group start) is fine. */
        MOQ_TEST_CHECK_EQ_INT(
            (int)try_cmaf_write(true, false, 0, 1, 0x01010000, false, false), (int)MOQ_OK);
        /* validate on, with init (tkhd track_ID=7): matching object accepted. */
        MOQ_TEST_CHECK_EQ_INT(
            (int)try_cmaf_write(true, true, 7, 7, 0x02000000, true, false), (int)MOQ_OK);
        /* validate on, with init (track_ID=7): mismatched object track_ID
         * rejected (§3.3 init match). */
        MOQ_TEST_CHECK_EQ_INT(
            (int)try_cmaf_write(true, true, 7, 1, 0x02000000, true, false), (int)MOQ_ERR_PROTO);
        /* §3.4: an open-GOP, non-sync INDEPENDENT first sample (non_sync set,
         * depends_on==2 -> sflags 0x02010000) is a possible SAP type 3, which is
         * NOT allowed to start a group without an explicit type-1/2 declaration.
         * It reports sap_type UNKNOWN but starts_with_sync=false, so it is now
         * rejected at group start... */
        MOQ_TEST_CHECK_EQ_INT(
            (int)try_cmaf_write(true, false, 0, 1, 0x02010000, true, false), (int)MOQ_ERR_PROTO);
        /* ...while the same open-GOP sample mid-group (not a group start) is
         * accepted (SAP type 3 is fine mid-group). */
        MOQ_TEST_CHECK_EQ_INT(
            (int)try_cmaf_write(true, false, 0, 1, 0x02010000, false, false), (int)MOQ_OK);
    }

    /* == CMSF validation is STRICT BY DEFAULT (cfg_init), opt out explicitly == *
     * Regression for the default policy: the cfg_init* initializers enable
     * validate_cmaf, so a malformed CMAF object is rejected without the caller
     * opting in; passthrough still works when explicitly requested. */
    {
        /* Default config (no explicit validate_cmaf): malformed CMAF rejected. */
        MOQ_TEST_CHECK_EQ_INT(
            (int)cmaf_write_default_cfg(false, true), (int)MOQ_ERR_PROTO);
        /* Explicit passthrough (validate_cmaf=false): same malformed accepted. */
        MOQ_TEST_CHECK_EQ_INT(
            (int)cmaf_write_default_cfg(true, true), (int)MOQ_OK);
        /* Default config: a well-formed CMAF object is accepted. */
        MOQ_TEST_CHECK_EQ_INT(
            (int)cmaf_write_default_cfg(false, false), (int)MOQ_OK);
    }

    /* == app-declared SAP type drives §3.4 group-start enforcement ======== *
     * With a declaration the exact type governs (we never infer 1/2/3 from
     * flags); without one, the conservative flag-based rule stands. */
    {
        /* validate on, declared TYPE_1 / TYPE_2 at group start -> accepted. */
        MOQ_TEST_CHECK_EQ_INT(
            (int)try_cmaf_write_sap(true, true, true, MOQ_SAP_TYPE_1), (int)MOQ_OK);
        MOQ_TEST_CHECK_EQ_INT(
            (int)try_cmaf_write_sap(true, true, true, MOQ_SAP_TYPE_2), (int)MOQ_OK);
        /* declared TYPE_3 / NONE at group start -> rejected (§3.4: must be 1/2). */
        MOQ_TEST_CHECK_EQ_INT(
            (int)try_cmaf_write_sap(true, true, true, MOQ_SAP_TYPE_3), (int)MOQ_ERR_PROTO);
        MOQ_TEST_CHECK_EQ_INT(
            (int)try_cmaf_write_sap(true, true, true, MOQ_SAP_NONE), (int)MOQ_ERR_PROTO);
        /* declared TYPE_3 mid-group (not group start) -> accepted. */
        MOQ_TEST_CHECK_EQ_INT(
            (int)try_cmaf_write_sap(true, false, true, MOQ_SAP_TYPE_3), (int)MOQ_OK);
        /* declared UNKNOWN is not a valid declaration -> INVAL (even validate off). */
        MOQ_TEST_CHECK_EQ_INT(
            (int)try_cmaf_write_sap(false, true, true, MOQ_SAP_UNKNOWN), (int)MOQ_ERR_INVAL);
        /* validate OFF: a declaration is not enforced (no default change). */
        MOQ_TEST_CHECK_EQ_INT(
            (int)try_cmaf_write_sap(false, true, true, MOQ_SAP_TYPE_3), (int)MOQ_OK);
    }

    /* == CMSF authoring: root contentProtections + track refs + max SAP === *
     * The sender authors a root contentProtections entry and a track that
     * references it (contentProtectionRefIDs) and carries maxGrp/maxObj SAP.
     * The captured catalog parses with the protection entry, the track ref, and
     * the SAP fields, and the ref resolves via the existing parser accessor. */
    {
        int port = 0;
        memset(&g_srv, 0, sizeof(g_srv));
        moq_pq_threaded_t *srv = start_server(cert, key, &g_srv, &port);
        MOQ_TEST_CHECK(srv != NULL);
        if (!srv) return 1;
        char url[64];
        moq_endpoint_cfg_t ec = ep_cfg(url, sizeof(url), port);
        moq_bytes_t parts[2];
        moq_media_sender_cfg_t cfg;
        fill_cfg(&cfg, parts);
        cfg.endpoint = &ec;

        moq_bytes_t kids[] = {
            MOQ_BYTES_LITERAL("01234567-89ab-cdef-0123-456789abcdef") };
        moq_cmsf_content_protection_t cp;
        memset(&cp, 0, sizeof(cp));
        cp.ref_id = MOQ_BYTES_LITERAL("cp-cenc");
        cp.default_kids = kids;
        cp.default_kid_count = 1;
        cp.scheme = MOQ_BYTES_LITERAL("cenc");
        cp.drm_system.system_id =
            MOQ_BYTES_LITERAL("edef8ba9-79d6-4ace-a3c8-27dcd51d21ed");
        cp.drm_system.la_url.present = true;
        cp.drm_system.la_url.url = MOQ_BYTES_LITERAL("https://drm.example/la");
        cfg.content_protections = &cp;
        cfg.content_protection_count = 1;

        moq_media_sender_t *s = NULL;
        MOQ_TEST_CHECK_EQ_INT((int)moq_media_sender_create(&cfg, &s),
                              (int)MOQ_OK);

        moq_bytes_t refs[] = { MOQ_BYTES_LITERAL("cp-cenc") };
        moq_media_track_cfg_t tc;
        moq_media_track_cfg_init(&tc);
        tc.name = MOQ_BYTES_LITERAL("v");
        tc.media_type = MOQ_MEDIA_TYPE_VIDEO;
        tc.packaging = MOQ_MEDIA_PACKAGING_RAW;
        tc.codec = MOQ_BYTES_LITERAL("av01");
        tc.bitrate = 1500000;             /* MSF-01 5.2.22 */
        tc.timescale = 1000000;
        tc.content_protection_ref_ids = refs;
        tc.content_protection_ref_id_count = 1;
        tc.has_max_grp_sap = true; tc.max_grp_sap = 1;
        tc.has_max_obj_sap = true; tc.max_obj_sap = 2;
        moq_media_track_t *v = NULL;
        MOQ_TEST_CHECK_EQ_INT((int)moq_media_sender_add_track(s, &tc, &v),
                              (int)MOQ_OK);

        MOQ_TEST_CHECK(wait_ready(s, 300));

        size_t clen = 0;
        for (int i = 0; i < 200 && clen == 0; i++) {
            pthread_mutex_lock(&g_srv.mu); clen = g_srv.cat_len;
            pthread_mutex_unlock(&g_srv.mu);
            if (clen == 0) usleep(50000);
        }
        MOQ_TEST_CHECK(clen > 0);
        if (clen > 0) {
            uint8_t json[4096];
            pthread_mutex_lock(&g_srv.mu);
            clen = g_srv.cat_len; memcpy(json, g_srv.cat_buf, clen);
            pthread_mutex_unlock(&g_srv.mu);

            const moq_alloc_t *al = moq_alloc_default();
            moq_msf_catalog_t catalog;
            MOQ_TEST_CHECK_EQ_INT((int)moq_msf_catalog_parse(
                al, (moq_bytes_t){ json, clen }, &catalog), (int)MOQ_OK);

            /* Root contentProtections round-tripped. */
            MOQ_TEST_CHECK_EQ_U64(catalog.content_protection_count, 1);
            if (catalog.content_protection_count >= 1) {
                const moq_cmsf_content_protection_t *gcp =
                    &catalog.content_protections[0];
                MOQ_TEST_CHECK(bytes_eq(gcp->ref_id, "cp-cenc"));
                MOQ_TEST_CHECK(bytes_eq(gcp->scheme, "cenc"));
                MOQ_TEST_CHECK_EQ_U64(gcp->default_kid_count, 1);
                if (gcp->default_kid_count >= 1)
                    MOQ_TEST_CHECK(bytes_eq(gcp->default_kids[0],
                        "01234567-89ab-cdef-0123-456789abcdef"));
                MOQ_TEST_CHECK(bytes_eq(gcp->drm_system.system_id,
                    "edef8ba9-79d6-4ace-a3c8-27dcd51d21ed"));
            }

            /* Track refs + SAP round-tripped. */
            const moq_msf_track_t *vt =
                moq_msf_catalog_find_role(&catalog, "video");
            MOQ_TEST_CHECK(vt != NULL);
            if (vt) {
                MOQ_TEST_CHECK_EQ_U64(vt->cp_ref_id_count, 1);
                if (vt->cp_ref_id_count >= 1)
                    MOQ_TEST_CHECK(bytes_eq(vt->cp_ref_ids[0], "cp-cenc"));
                MOQ_TEST_CHECK(vt->has_max_grp_sap && vt->max_grp_sap == 1);
                MOQ_TEST_CHECK(vt->has_max_obj_sap && vt->max_obj_sap == 2);

                /* The track ref resolves to the root entry via the accessor. */
                if (vt->cp_ref_id_count >= 1) {
                    const moq_cmsf_content_protection_t *r =
                        moq_msf_catalog_find_content_protection(&catalog,
                            vt->cp_ref_ids[0]);
                    MOQ_TEST_CHECK(r != NULL);
                    if (r) MOQ_TEST_CHECK(bytes_eq(r->scheme, "cenc"));
                }
            }
            moq_msf_catalog_cleanup(al, &catalog);
        }

        moq_media_sender_destroy(s);
        moq_pq_threaded_stop(srv);
        moq_pq_threaded_destroy(srv);
    }

    /* == CMSF authoring validation negatives (no network needed) ========= *
     * Malformed root entries fail create() before any endpoint stands up;
     * a dangling track ref fails add_track. */
    {
        moq_bytes_t kids[] = { MOQ_BYTES_LITERAL("01234567-89ab-cdef-0123-456789abcdef") };
        moq_bytes_t parts[2];

        /* (a) empty refID -> INVAL at create, no endpoint, no sender. */
        {
            char url[64];
            moq_endpoint_cfg_t ec = ep_cfg(url, sizeof(url), 1);
            moq_media_sender_cfg_t cfg; fill_cfg(&cfg, parts);
            cfg.endpoint = &ec;
            moq_cmsf_content_protection_t cp; memset(&cp, 0, sizeof(cp));
            cp.scheme = MOQ_BYTES_LITERAL("cenc");
            cp.default_kids = kids; cp.default_kid_count = 1;
            cp.drm_system.system_id = MOQ_BYTES_LITERAL("edef8ba9-79d6-4ace-a3c8-27dcd51d21ed");
            cfg.content_protections = &cp; cfg.content_protection_count = 1;
            moq_media_sender_t *s = NULL;
            MOQ_TEST_CHECK_EQ_INT((int)moq_media_sender_create(&cfg, &s),
                                  (int)MOQ_ERR_INVAL);
            MOQ_TEST_CHECK(s == NULL);
        }
        /* (b) zero defaultKIDs -> INVAL (authoring stricter than the parser). */
        {
            char url[64];
            moq_endpoint_cfg_t ec = ep_cfg(url, sizeof(url), 1);
            moq_media_sender_cfg_t cfg; fill_cfg(&cfg, parts);
            cfg.endpoint = &ec;
            moq_cmsf_content_protection_t cp; memset(&cp, 0, sizeof(cp));
            cp.ref_id = MOQ_BYTES_LITERAL("cp");
            cp.scheme = MOQ_BYTES_LITERAL("cenc");
            cp.drm_system.system_id = MOQ_BYTES_LITERAL("edef8ba9-79d6-4ace-a3c8-27dcd51d21ed");
            cfg.content_protections = &cp; cfg.content_protection_count = 1;
            moq_media_sender_t *s = NULL;
            MOQ_TEST_CHECK_EQ_INT((int)moq_media_sender_create(&cfg, &s),
                                  (int)MOQ_ERR_INVAL);
            MOQ_TEST_CHECK(s == NULL);
        }
        /* (b2) scheme outside the CENC enum (cenc|cbcs) -> INVAL (§4.1.1.3). */
        {
            char url[64];
            moq_endpoint_cfg_t ec = ep_cfg(url, sizeof(url), 1);
            moq_media_sender_cfg_t cfg; fill_cfg(&cfg, parts);
            cfg.endpoint = &ec;
            moq_cmsf_content_protection_t cp; memset(&cp, 0, sizeof(cp));
            cp.ref_id = MOQ_BYTES_LITERAL("cp");
            cp.scheme = MOQ_BYTES_LITERAL("aes-128");   /* not cenc/cbcs */
            cp.default_kids = kids; cp.default_kid_count = 1;
            cp.drm_system.system_id = MOQ_BYTES_LITERAL("edef8ba9-79d6-4ace-a3c8-27dcd51d21ed");
            cfg.content_protections = &cp; cfg.content_protection_count = 1;
            moq_media_sender_t *s = NULL;
            MOQ_TEST_CHECK_EQ_INT((int)moq_media_sender_create(&cfg, &s),
                                  (int)MOQ_ERR_INVAL);
            MOQ_TEST_CHECK(s == NULL);
        }
        /* (b3) duplicate refID across the array -> INVAL (§4.1.1.1 unique). */
        {
            char url[64];
            moq_endpoint_cfg_t ec = ep_cfg(url, sizeof(url), 1);
            moq_media_sender_cfg_t cfg; fill_cfg(&cfg, parts);
            cfg.endpoint = &ec;
            moq_cmsf_content_protection_t cps[2]; memset(cps, 0, sizeof(cps));
            cps[0].ref_id = MOQ_BYTES_LITERAL("dup");
            cps[0].scheme = MOQ_BYTES_LITERAL("cenc");
            cps[0].default_kids = kids; cps[0].default_kid_count = 1;
            cps[0].drm_system.system_id = MOQ_BYTES_LITERAL("edef8ba9-79d6-4ace-a3c8-27dcd51d21ed");
            cps[1] = cps[0];                            /* same refID -> dup */
            cfg.content_protections = cps; cfg.content_protection_count = 2;
            moq_media_sender_t *s = NULL;
            MOQ_TEST_CHECK_EQ_INT((int)moq_media_sender_create(&cfg, &s),
                                  (int)MOQ_ERR_INVAL);
            MOQ_TEST_CHECK(s == NULL);
        }
        /* (b4) cbcs scheme + two DISTINCT refIDs -> accepted (the dup check
         * must not false-positive on different ids). */
        {
            char url[64];
            moq_endpoint_cfg_t ec = ep_cfg(url, sizeof(url), 1);
            moq_media_sender_cfg_t cfg; fill_cfg(&cfg, parts);
            cfg.endpoint = &ec;
            moq_cmsf_content_protection_t cps[2]; memset(cps, 0, sizeof(cps));
            cps[0].ref_id = MOQ_BYTES_LITERAL("cpA");
            cps[0].scheme = MOQ_BYTES_LITERAL("cbcs");
            cps[0].default_kids = kids; cps[0].default_kid_count = 1;
            cps[0].drm_system.system_id = MOQ_BYTES_LITERAL("edef8ba9-79d6-4ace-a3c8-27dcd51d21ed");
            cps[1] = cps[0];
            cps[1].ref_id = MOQ_BYTES_LITERAL("cpB");
            cfg.content_protections = cps; cfg.content_protection_count = 2;
            moq_media_sender_t *s = NULL;
            MOQ_TEST_CHECK_EQ_INT((int)moq_media_sender_create(&cfg, &s),
                                  (int)MOQ_OK);
            if (s) moq_media_sender_destroy(s);
        }
        /* (b5) systemID not a UUID -> INVAL (§4.1.1.4.1). */
        {
            char url[64];
            moq_endpoint_cfg_t ec = ep_cfg(url, sizeof(url), 1);
            moq_media_sender_cfg_t cfg; fill_cfg(&cfg, parts);
            cfg.endpoint = &ec;
            moq_cmsf_content_protection_t cp; memset(&cp, 0, sizeof(cp));
            cp.ref_id = MOQ_BYTES_LITERAL("cp");
            cp.scheme = MOQ_BYTES_LITERAL("cenc");
            cp.default_kids = kids; cp.default_kid_count = 1;   /* valid UUID */
            cp.drm_system.system_id = MOQ_BYTES_LITERAL("not-a-uuid");
            cfg.content_protections = &cp; cfg.content_protection_count = 1;
            moq_media_sender_t *s = NULL;
            MOQ_TEST_CHECK_EQ_INT((int)moq_media_sender_create(&cfg, &s),
                                  (int)MOQ_ERR_INVAL);
            MOQ_TEST_CHECK(s == NULL);
        }
        /* (b6) a defaultKID not a UUID (16 hex, no hyphens) -> INVAL (§4.1.1.2). */
        {
            char url[64];
            moq_endpoint_cfg_t ec = ep_cfg(url, sizeof(url), 1);
            moq_media_sender_cfg_t cfg; fill_cfg(&cfg, parts);
            cfg.endpoint = &ec;
            moq_bytes_t bad_kids[] = { MOQ_BYTES_LITERAL("0123456789abcdef") };
            moq_cmsf_content_protection_t cp; memset(&cp, 0, sizeof(cp));
            cp.ref_id = MOQ_BYTES_LITERAL("cp");
            cp.scheme = MOQ_BYTES_LITERAL("cenc");
            cp.default_kids = bad_kids; cp.default_kid_count = 1;
            cp.drm_system.system_id =
                MOQ_BYTES_LITERAL("edef8ba9-79d6-4ace-a3c8-27dcd51d21ed");
            cfg.content_protections = &cp; cfg.content_protection_count = 1;
            moq_media_sender_t *s = NULL;
            MOQ_TEST_CHECK_EQ_INT((int)moq_media_sender_create(&cfg, &s),
                                  (int)MOQ_ERR_INVAL);
            MOQ_TEST_CHECK(s == NULL);
        }
        /* (b7) UPPERCASE-hex UUIDs accepted (UUID syntax is case-insensitive). */
        {
            char url[64];
            moq_endpoint_cfg_t ec = ep_cfg(url, sizeof(url), 1);
            moq_media_sender_cfg_t cfg; fill_cfg(&cfg, parts);
            cfg.endpoint = &ec;
            moq_bytes_t uc_kids[] = {
                MOQ_BYTES_LITERAL("01234567-89AB-CDEF-0123-456789ABCDEF") };
            moq_cmsf_content_protection_t cp; memset(&cp, 0, sizeof(cp));
            cp.ref_id = MOQ_BYTES_LITERAL("cp");
            cp.scheme = MOQ_BYTES_LITERAL("cenc");
            cp.default_kids = uc_kids; cp.default_kid_count = 1;
            cp.drm_system.system_id =
                MOQ_BYTES_LITERAL("EDEF8BA9-79D6-4ACE-A3C8-27DCD51D21ED");
            cfg.content_protections = &cp; cfg.content_protection_count = 1;
            moq_media_sender_t *s = NULL;
            MOQ_TEST_CHECK_EQ_INT((int)moq_media_sender_create(&cfg, &s),
                                  (int)MOQ_OK);
            if (s) moq_media_sender_destroy(s);
        }
        /* (c) dangling track ref -> add_track INVAL; matching ref accepted. */
        {
            char url[64];
            moq_endpoint_cfg_t ec = ep_cfg(url, sizeof(url), 1);
            moq_media_sender_cfg_t cfg; fill_cfg(&cfg, parts);
            cfg.endpoint = &ec;
            moq_cmsf_content_protection_t cp; memset(&cp, 0, sizeof(cp));
            cp.ref_id = MOQ_BYTES_LITERAL("cp-known");
            cp.scheme = MOQ_BYTES_LITERAL("cenc");
            cp.default_kids = kids; cp.default_kid_count = 1;
            cp.drm_system.system_id = MOQ_BYTES_LITERAL("edef8ba9-79d6-4ace-a3c8-27dcd51d21ed");
            cfg.content_protections = &cp; cfg.content_protection_count = 1;
            moq_media_sender_t *s = NULL;
            MOQ_TEST_CHECK_EQ_INT((int)moq_media_sender_create(&cfg, &s),
                                  (int)MOQ_OK);
            if (s) {
                moq_media_track_cfg_t tc; moq_media_track_cfg_init(&tc);
                tc.name = MOQ_BYTES_LITERAL("v");
                tc.media_type = MOQ_MEDIA_TYPE_VIDEO;
                tc.packaging = MOQ_MEDIA_PACKAGING_RAW;
                tc.codec = MOQ_BYTES_LITERAL("av01");
                tc.bitrate = 1500000;          /* MSF-01 5.2.22 */
                moq_bytes_t bad[] = { MOQ_BYTES_LITERAL("cp-unknown") };
                tc.content_protection_ref_ids = bad;
                tc.content_protection_ref_id_count = 1;
                moq_media_track_t *v = NULL;
                MOQ_TEST_CHECK_EQ_INT((int)moq_media_sender_add_track(s, &tc, &v),
                                      (int)MOQ_ERR_INVAL);
                MOQ_TEST_CHECK(v == NULL);

                moq_bytes_t good[] = { MOQ_BYTES_LITERAL("cp-known") };
                tc.content_protection_ref_ids = good;
                MOQ_TEST_CHECK_EQ_INT((int)moq_media_sender_add_track(s, &tc, &v),
                                      (int)MOQ_OK);
                moq_media_sender_destroy(s);
            }
        }

        /* Optional-field negatives: a present-but-empty optional span must fail
         * create() (never crash the deep-copy, never fail late in encode). Each
         * builds an otherwise-valid entry and corrupts one optional field. */
        #define CP_BASE(cpv) do {                                       \
            memset(&(cpv), 0, sizeof(cpv));                             \
            (cpv).ref_id = MOQ_BYTES_LITERAL("cp");                     \
            (cpv).scheme = MOQ_BYTES_LITERAL("cenc");                   \
            (cpv).default_kids = kids; (cpv).default_kid_count = 1;     \
            (cpv).drm_system.system_id = MOQ_BYTES_LITERAL(             \
                "edef8ba9-79d6-4ace-a3c8-27dcd51d21ed");                \
        } while (0)
        #define CP_EXPECT_INVAL(cpv) do {                              \
            char url2[64];                                              \
            moq_endpoint_cfg_t ec2 = ep_cfg(url2, sizeof(url2), 1);     \
            moq_media_sender_cfg_t cfg2; fill_cfg(&cfg2, parts);        \
            cfg2.endpoint = &ec2;                                       \
            cfg2.content_protections = &(cpv);                         \
            cfg2.content_protection_count = 1;                         \
            moq_media_sender_t *s2 = NULL;                              \
            MOQ_TEST_CHECK_EQ_INT(                                      \
                (int)moq_media_sender_create(&cfg2, &s2),               \
                (int)MOQ_ERR_INVAL);                                    \
            MOQ_TEST_CHECK(s2 == NULL);                                 \
        } while (0)

        /* (d) laURL marked present without a url. */
        {
            moq_cmsf_content_protection_t cp; CP_BASE(cp);
            cp.drm_system.la_url.present = true;   /* url left empty */
            CP_EXPECT_INVAL(cp);
        }
        /* (e) has_pssh with nonzero len but NULL data (would crash cp_put). */
        {
            moq_cmsf_content_protection_t cp; CP_BASE(cp);
            cp.drm_system.has_pssh = true;
            cp.drm_system.pssh = (moq_bytes_t){ NULL, 8 };
            CP_EXPECT_INVAL(cp);
        }
        /* (f) certURL present + has_type but an empty type span. */
        {
            moq_cmsf_content_protection_t cp; CP_BASE(cp);
            cp.drm_system.cert_url.present = true;
            cp.drm_system.cert_url.url = MOQ_BYTES_LITERAL("https://c.example");
            cp.drm_system.cert_url.has_type = true;   /* type left empty */
            CP_EXPECT_INVAL(cp);
        }
        /* (g) has_robustness with NULL data. */
        {
            moq_cmsf_content_protection_t cp; CP_BASE(cp);
            cp.drm_system.has_robustness = true;
            cp.drm_system.robustness = (moq_bytes_t){ NULL, 3 };
            CP_EXPECT_INVAL(cp);
        }
        #undef CP_BASE
        #undef CP_EXPECT_INVAL
    }

    /* == CMAF initDataList dedup: identical init shared by two tracks ===== *
     * Two CMAF tracks with byte-identical init segments share ONE
     * initDataList entry; both tracks' initRef point at the same id. */
    {
        int port = 0;
        memset(&g_srv, 0, sizeof(g_srv));
        moq_pq_threaded_t *srv = start_server(cert, key, &g_srv, &port);
        MOQ_TEST_CHECK(srv != NULL);
        if (!srv) return 1;
        char url[64];
        moq_endpoint_cfg_t ec = ep_cfg(url, sizeof(url), port);
        moq_bytes_t parts[2];
        moq_media_sender_cfg_t cfg;
        fill_cfg(&cfg, parts);
        cfg.endpoint = &ec;
        moq_media_sender_t *s = NULL;
        MOQ_TEST_CHECK_EQ_INT((int)moq_media_sender_create(&cfg, &s), (int)MOQ_OK);

        static const uint8_t cmaf_init[] = {
            0x00, 0x00, 0x00, 0x18, 'f','t','y','p', 'c','m','f','2' };
        moq_media_track_cfg_t tc;
        moq_media_track_cfg_init(&tc);
        tc.media_type = MOQ_MEDIA_TYPE_VIDEO;
        tc.packaging = MOQ_MEDIA_PACKAGING_CMAF;
        tc.codec = MOQ_BYTES_LITERAL("avc1.640028");
        tc.bitrate = 1500000;             /* MSF-01 5.2.22 */
        tc.timescale = 90000;
        tc.init_data = (moq_bytes_t){ cmaf_init, sizeof(cmaf_init) };
        tc.name = MOQ_BYTES_LITERAL("v");
        tc.role = MOQ_BYTES_LITERAL("video");
        moq_media_track_t *v = NULL;
        MOQ_TEST_CHECK_EQ_INT((int)moq_media_sender_add_track(s, &tc, &v),
                              (int)MOQ_OK);
        /* Second CMAF track, identical init bytes (distinct role/name).
         * Its role makes it an audio track, which carries a samplerate and
         * channelConfig (MSF-01 5.2.28, 5.2.29). */
        tc.name = MOQ_BYTES_LITERAL("v2");
        tc.role = MOQ_BYTES_LITERAL("audio");
        tc.samplerate = 48000;
        tc.channel_config = MOQ_BYTES_LITERAL("2");
        moq_media_track_t *v2 = NULL;
        MOQ_TEST_CHECK_EQ_INT((int)moq_media_sender_add_track(s, &tc, &v2),
                              (int)MOQ_OK);

        MOQ_TEST_CHECK(wait_ready(s, 300));

        size_t clen = 0;
        for (int i = 0; i < 200 && clen == 0; i++) {
            pthread_mutex_lock(&g_srv.mu); clen = g_srv.cat_len;
            pthread_mutex_unlock(&g_srv.mu);
            if (clen == 0) usleep(50000);
        }
        MOQ_TEST_CHECK(clen > 0);
        if (clen > 0) {
            uint8_t json[4096];
            pthread_mutex_lock(&g_srv.mu);
            clen = g_srv.cat_len; memcpy(json, g_srv.cat_buf, clen);
            pthread_mutex_unlock(&g_srv.mu);

            const moq_alloc_t *al = moq_alloc_default();
            moq_msf_catalog_t catalog;
            MOQ_TEST_CHECK_EQ_INT((int)moq_msf_catalog_parse(
                al, (moq_bytes_t){ json, clen }, &catalog), (int)MOQ_OK);

            /* One shared entry, not two. */
            MOQ_TEST_CHECK_EQ_U64(catalog.init_data_count, 1);

            const moq_msf_track_t *t0 = NULL, *t1 = NULL;
            for (size_t i = 0; i < catalog.track_count; i++) {
                moq_bytes_t nm = catalog.tracks[i].name;
                if (nm.len == 1 && nm.data[0] == 'v') t0 = &catalog.tracks[i];
                else if (nm.len == 2 && memcmp(nm.data, "v2", 2) == 0)
                    t1 = &catalog.tracks[i];
            }
            MOQ_TEST_CHECK(t0 != NULL && t1 != NULL);
            if (t0 && t1) {
                MOQ_TEST_CHECK(t0->has_init_ref && t1->has_init_ref);
                /* Both initRefs are the same shared id and resolve. */
                MOQ_TEST_CHECK(t0->init_ref.len == t1->init_ref.len &&
                    t0->init_ref.len > 0 &&
                    memcmp(t0->init_ref.data, t1->init_ref.data,
                           t0->init_ref.len) == 0);
                MOQ_TEST_CHECK(moq_msf_catalog_find_init_data(
                    &catalog, t0->init_ref) != NULL);
            }
            moq_msf_catalog_cleanup(al, &catalog);
        }

        moq_media_sender_destroy(s);
        moq_pq_threaded_stop(srv);
        moq_pq_threaded_destroy(srv);
    }

    /* == SAP timeline: group-start declaration rules (pre-ready) ======== *
     * With emit_sap_timeline, a group-start object MUST declare SAP type 1 or 2.
     * No declaration / NONE / TYPE_3 is rejected; TYPE_1 is accepted. Dead port:
     * write() validates before enqueue. */
    {
        char url[64];
        moq_endpoint_cfg_t ec = ep_cfg(url, sizeof(url), 1);
        moq_bytes_t parts[2];
        moq_media_sender_cfg_t cfg;
        fill_cfg(&cfg, parts);
        cfg.endpoint = &ec;
        moq_media_sender_t *s = NULL;
        MOQ_TEST_CHECK_EQ_INT((int)moq_media_sender_create(&cfg, &s), (int)MOQ_OK);
        moq_media_track_t *v = NULL;
        add_video_track_sap(s, 0, &v);

        moq_rcbuf_t *b = mkbuf(16, 0);
        moq_media_send_object_t o = mkobj(b, true, true, false);  /* no sap_type */
        MOQ_TEST_CHECK_EQ_INT((int)sap_write(s, v, &o), (int)MOQ_ERR_INVAL);
        b = mkbuf(16, 0);
        o = mkobj_sap(b, true, true, false, MOQ_SAP_NONE, 0);
        MOQ_TEST_CHECK_EQ_INT((int)sap_write(s, v, &o), (int)MOQ_ERR_INVAL);
        b = mkbuf(16, 0);
        o = mkobj_sap(b, true, true, false, MOQ_SAP_TYPE_3, 0);
        MOQ_TEST_CHECK_EQ_INT((int)sap_write(s, v, &o), (int)MOQ_ERR_INVAL);
        b = mkbuf(16, 0);
        o = mkobj_sap(b, true, true, false, MOQ_SAP_TYPE_1, 0);   /* OK (queued) */
        MOQ_TEST_CHECK_EQ_INT((int)sap_write(s, v, &o), (int)MOQ_OK);
        moq_media_sender_destroy(s);
    }

    /* == SAP timeline: generated-name collision rejects (pre-ready) ===== *
     * A pre-existing track named "v.sap" makes the generated timeline for a
     * later "v"+emit_sap_timeline collide -> add_track returns INVAL. */
    {
        char url[64];
        moq_endpoint_cfg_t ec = ep_cfg(url, sizeof(url), 1);
        moq_bytes_t parts[2];
        moq_media_sender_cfg_t cfg;
        fill_cfg(&cfg, parts);
        cfg.endpoint = &ec;
        moq_media_sender_t *s = NULL;
        MOQ_TEST_CHECK_EQ_INT((int)moq_media_sender_create(&cfg, &s), (int)MOQ_OK);

        moq_media_track_cfg_t pc;
        moq_media_track_cfg_init(&pc);
        pc.name = MOQ_BYTES_LITERAL("v.sap");
        pc.media_type = MOQ_MEDIA_TYPE_VIDEO;
        pc.packaging = MOQ_MEDIA_PACKAGING_RAW;
        pc.codec = MOQ_BYTES_LITERAL("av01");
        pc.bitrate = 1500000;             /* MSF-01 5.2.22 */
        moq_media_track_t *pre = NULL;
        MOQ_TEST_CHECK_EQ_INT((int)moq_media_sender_add_track(s, &pc, &pre),
                              (int)MOQ_OK);

        moq_media_track_cfg_t vc;
        moq_media_track_cfg_init(&vc);
        vc.name = MOQ_BYTES_LITERAL("v");
        vc.media_type = MOQ_MEDIA_TYPE_VIDEO;
        vc.packaging = MOQ_MEDIA_PACKAGING_RAW;
        vc.codec = MOQ_BYTES_LITERAL("av01");
        vc.bitrate = 1500000;             /* MSF-01 5.2.22 */
        vc.emit_sap_timeline = true;
        moq_media_track_t *v = NULL;
        MOQ_TEST_CHECK_EQ_INT((int)moq_media_sender_add_track(s, &vc, &v),
                              (int)MOQ_ERR_INVAL);
        MOQ_TEST_CHECK(v == NULL);
        moq_media_sender_destroy(s);
    }

    /* reverse: add "v"+emit_sap_timeline (registers generated "v.sap"), then an
     * explicit track named "v.sap" -> rejected by the general dup-name guard. */
    {
        char url[64];
        moq_endpoint_cfg_t ec = ep_cfg(url, sizeof(url), 1);
        moq_bytes_t parts[2];
        moq_media_sender_cfg_t cfg;
        fill_cfg(&cfg, parts);
        cfg.endpoint = &ec;
        moq_media_sender_t *s = NULL;
        MOQ_TEST_CHECK_EQ_INT((int)moq_media_sender_create(&cfg, &s), (int)MOQ_OK);
        moq_media_track_t *v = NULL;
        add_video_track_sap(s, 0, &v);   /* registers "v" + generated "v.sap" */

        moq_media_track_cfg_t dc;
        moq_media_track_cfg_init(&dc);
        dc.name = MOQ_BYTES_LITERAL("v.sap");
        dc.media_type = MOQ_MEDIA_TYPE_VIDEO;
        dc.packaging = MOQ_MEDIA_PACKAGING_RAW;
        dc.codec = MOQ_BYTES_LITERAL("av01");
        dc.bitrate = 1500000;             /* MSF-01 5.2.22 */
        moq_media_track_t *dup = NULL;
        MOQ_TEST_CHECK_EQ_INT((int)moq_media_sender_add_track(s, &dc, &dup),
                              (int)MOQ_ERR_INVAL);
        MOQ_TEST_CHECK(dup == NULL);
        moq_media_sender_destroy(s);
    }

    /* == SAP timeline: catalog opt-in adds one eventtimeline track ====== *
     * emit_sap_timeline publishes a generated "v.sap" eventtimeline track with
     * the §8.2 fields (eventType, mimeType, depends=["v"]); without it the
     * catalog carries only the media track. */
    {
        int port = 0;
        memset(&g_srv, 0, sizeof(g_srv));
        moq_pq_threaded_t *srv = start_server(cert, key, &g_srv, &port);
        MOQ_TEST_CHECK(srv != NULL);
        if (!srv) return 1;
        char url[64];
        moq_endpoint_cfg_t ec = ep_cfg(url, sizeof(url), port);
        moq_bytes_t parts[2];
        moq_media_sender_cfg_t cfg;
        fill_cfg(&cfg, parts);
        cfg.endpoint = &ec;
        moq_media_sender_t *s = NULL;
        MOQ_TEST_CHECK_EQ_INT((int)moq_media_sender_create(&cfg, &s), (int)MOQ_OK);
        moq_media_track_t *v = NULL;
        add_video_track_sap(s, 0, &v);
        MOQ_TEST_CHECK(wait_ready(s, 300));

        uint8_t json[4096];
        size_t clen = capture_catalog(json, sizeof(json));
        MOQ_TEST_CHECK(clen > 0);
        if (clen > 0) {
            const moq_alloc_t *al = moq_alloc_default();
            moq_msf_catalog_t cat;
            MOQ_TEST_CHECK_EQ_INT((int)moq_msf_catalog_parse(
                al, (moq_bytes_t){ json, clen }, &cat), (int)MOQ_OK);
            MOQ_TEST_CHECK_EQ_U64(cat.track_count, 2);
            const moq_msf_track_t *tl = find_track(&cat, "v.sap");
            MOQ_TEST_CHECK(tl != NULL);
            if (tl) {
                MOQ_TEST_CHECK(bytes_eq(tl->packaging, "eventtimeline"));
                MOQ_TEST_CHECK(tl->has_event_type &&
                    bytes_eq(tl->event_type, "org.ietf.moq.cmsf.sap"));
                MOQ_TEST_CHECK(tl->has_mime_type &&
                    bytes_eq(tl->mime_type, "application/json"));
                MOQ_TEST_CHECK(tl->depends_count == 1 &&
                    bytes_eq(tl->depends[0], "v"));
            }
            moq_msf_catalog_cleanup(al, &cat);
        }
        moq_media_sender_destroy(s);
        moq_pq_threaded_stop(srv);
        moq_pq_threaded_destroy(srv);
    }

    /* off => no eventtimeline track in the catalog (byte-compatible). */
    {
        int port = 0;
        memset(&g_srv, 0, sizeof(g_srv));
        moq_pq_threaded_t *srv = start_server(cert, key, &g_srv, &port);
        MOQ_TEST_CHECK(srv != NULL);
        if (!srv) return 1;
        char url[64];
        moq_endpoint_cfg_t ec = ep_cfg(url, sizeof(url), port);
        moq_bytes_t parts[2];
        moq_media_sender_cfg_t cfg;
        fill_cfg(&cfg, parts);
        cfg.endpoint = &ec;
        moq_media_sender_t *s = NULL;
        MOQ_TEST_CHECK_EQ_INT((int)moq_media_sender_create(&cfg, &s), (int)MOQ_OK);
        moq_media_track_t *v = NULL;
        add_video_track(s, &v);   /* no emit_sap_timeline */
        MOQ_TEST_CHECK(wait_ready(s, 300));
        uint8_t json[4096];
        size_t clen = capture_catalog(json, sizeof(json));
        MOQ_TEST_CHECK(clen > 0);
        if (clen > 0) {
            const moq_alloc_t *al = moq_alloc_default();
            moq_msf_catalog_t cat;
            MOQ_TEST_CHECK_EQ_INT((int)moq_msf_catalog_parse(
                al, (moq_bytes_t){ json, clen }, &cat), (int)MOQ_OK);
            MOQ_TEST_CHECK_EQ_U64(cat.track_count, 1);
            MOQ_TEST_CHECK(find_track(&cat, "v.sap") == NULL);
            moq_msf_catalog_cleanup(al, &cat);
        }
        moq_media_sender_destroy(s);
        moq_pq_threaded_stop(srv);
        moq_pq_threaded_destroy(srv);
    }

    /* == SAP timeline: an unsubscribed timeline never HOL-blocks media === *
     * emit_sap_timeline is on but the server subscribes the catalog + "v"
     * only (never "v.sap"). Media must still flow -- the generated timeline is
     * not in the media FIFO -- and no timeline object is emitted. */
    {
        int port = 0;
        memset(&g_srv, 0, sizeof(g_srv));
        /* want_sap stays false: "v.sap" is never subscribed. */
        moq_pq_threaded_t *srv = start_server(cert, key, &g_srv, &port);
        MOQ_TEST_CHECK(srv != NULL);
        if (!srv) return 1;
        char url[64];
        moq_endpoint_cfg_t ec = ep_cfg(url, sizeof(url), port);
        moq_bytes_t parts[2];
        moq_media_sender_cfg_t cfg;
        fill_cfg(&cfg, parts);
        cfg.endpoint = &ec;
        moq_media_sender_t *s = NULL;
        MOQ_TEST_CHECK_EQ_INT((int)moq_media_sender_create(&cfg, &s), (int)MOQ_OK);
        moq_media_track_t *v = NULL;
        add_video_track_sap(s, 0, &v);
        MOQ_TEST_CHECK(wait_ready(s, 300));

        moq_rcbuf_t *b = mkbuf(16, 0);
        moq_media_send_object_t o =
            mkobj_sap(b, true, true, false, MOQ_SAP_TYPE_2, 0);
        MOQ_TEST_CHECK_EQ_INT((int)sap_write(s, v, &o), (int)MOQ_OK);
        b = mkbuf(16, 1);
        o = mkobj_sap(b, true, true, false, MOQ_SAP_TYPE_2, 4000000);
        MOQ_TEST_CHECK_EQ_INT((int)sap_write(s, v, &o), (int)MOQ_OK);

        for (int i = 0; i < 200 && srv_count(&g_srv) < 2; i++) usleep(50000);
        MOQ_TEST_CHECK(srv_count(&g_srv) >= 2);     /* media flowed */
        MOQ_TEST_CHECK_EQ_INT(srv_sap_count(&g_srv), 0);  /* nothing emitted */
        moq_media_sender_destroy(s);
        moq_pq_threaded_stop(srv);
        moq_pq_threaded_destroy(srv);
    }

    /* == SAP timeline: per-boundary cadence (§8.3, subscriber present) === *
     * Each media-group boundary MUST emit its OWN independent Object 0 (the
     * timeline shares media group ids); groups are not coalesced even when they
     * drain together. Object 0 of each group accumulates all prior records. */
    {
        int port = 0;
        memset(&g_srv, 0, sizeof(g_srv));
        g_srv.want_sap = true;          /* subscribe "v.sap" immediately */
        moq_pq_threaded_t *srv = start_server(cert, key, &g_srv, &port);
        MOQ_TEST_CHECK(srv != NULL);
        if (!srv) return 1;
        char url[64];
        moq_endpoint_cfg_t ec = ep_cfg(url, sizeof(url), port);
        moq_bytes_t parts[2];
        moq_media_sender_cfg_t cfg;
        fill_cfg(&cfg, parts);
        cfg.endpoint = &ec;
        moq_media_sender_t *s = NULL;
        MOQ_TEST_CHECK_EQ_INT((int)moq_media_sender_create(&cfg, &s), (int)MOQ_OK);
        moq_media_track_t *v = NULL;
        add_video_track_sap(s, 0, &v);
        MOQ_TEST_CHECK(wait_ready(s, 300));

        /* group 0: keyframe TYPE_2 (ept 0) + a mid-group TYPE_3 (ept 2100). */
        moq_rcbuf_t *b = mkbuf(16, 0);
        moq_media_send_object_t o =
            mkobj_sap(b, true, true, false, MOQ_SAP_TYPE_2, 0);
        MOQ_TEST_CHECK_EQ_INT((int)sap_write(s, v, &o), (int)MOQ_OK);
        b = mkbuf(16, 1);
        o = mkobj_sap(b, false, false, false, MOQ_SAP_TYPE_3, 2100000);
        MOQ_TEST_CHECK_EQ_INT((int)sap_write(s, v, &o), (int)MOQ_OK);
        /* group 1: keyframe TYPE_2 (ept 4000). group 2: keyframe TYPE_2 with a
         * WIDE ept (16 digits) so group 2's 4-record cumulative Object 0
         * exercises near-worst-case encode width + inter-record commas. The pts
         * stays under the QUIC varint ceiling (2^62) so the MEDIA LOC encode is
         * valid; the SAP ept (pts/1000) is the wide JSON value. */
        b = mkbuf(16, 2);
        o = mkobj_sap(b, true, true, false, MOQ_SAP_TYPE_2, 4000000);
        MOQ_TEST_CHECK_EQ_INT((int)sap_write(s, v, &o), (int)MOQ_OK);
        b = mkbuf(16, 3);
        o = mkobj_sap(b, true, true, false, MOQ_SAP_TYPE_2, 4000000000000000000ull);
        MOQ_TEST_CHECK_EQ_INT((int)sap_write(s, v, &o), (int)MOQ_OK);

        for (int i = 0; i < 200 && !srv_sap_has_obj0(&g_srv, 2); i++)
            usleep(50000);

        /* Separate Object 0 for EACH media-group boundary (not coalesced). */
        MOQ_TEST_CHECK(srv_sap_has_obj0(&g_srv, 0));
        MOQ_TEST_CHECK(srv_sap_has_obj0(&g_srv, 1));
        MOQ_TEST_CHECK(srv_sap_has_obj0(&g_srv, 2));
        /* §8.3 accumulation: group 1's Object 0 carries group 0 + group 1. */
        MOQ_TEST_CHECK(srv_sap_obj0_has(&g_srv, 1, "\"l\":[0,0]", "\"l\":[1,0]"));
        /* Multi-record encode: group 2's Object 0 has the wide [2,0] record
         * intact AND a correct inter-record comma separator (regression for
         * sap_encode_records sizing). */
        MOQ_TEST_CHECK(srv_sap_obj0_has(&g_srv, 2,
            "\"l\":[2,0],\"data\":[2,4000000000000000]", NULL));
        MOQ_TEST_CHECK(srv_sap_obj0_has(&g_srv, 2, "]},{\"l\":[", NULL));
        MOQ_TEST_CHECK(srv_sap_any_contains(&g_srv,
            "\"l\":[0,1],\"data\":[3,2100]"));
        moq_media_sender_destroy(s);
        moq_pq_threaded_stop(srv);
        moq_pq_threaded_destroy(srv);
    }

    /* == SAP timeline: EPT rounds to NEAREST ms (CMSF-01 3.6.1) ========= *
     * The SAP-type timeline EPT is the earliest presentation timestamp rounded
     * to the nearest millisecond -- not floored (unlike the MSF media-timeline
     * mediaTime). Drive group-start Objects whose pts_us carries a sub-ms
     * remainder and assert the encoded EPT rounds: up at >=500us, down below
     * 500us, including a large value (rounding stays overflow-safe). */
    {
        int port = 0;
        memset(&g_srv, 0, sizeof(g_srv));
        g_srv.want_sap = true;
        moq_pq_threaded_t *srv = start_server(cert, key, &g_srv, &port);
        MOQ_TEST_CHECK(srv != NULL);
        if (!srv) return 1;
        char url[64];
        moq_endpoint_cfg_t ec = ep_cfg(url, sizeof(url), port);
        moq_bytes_t parts[2];
        moq_media_sender_cfg_t cfg;
        fill_cfg(&cfg, parts);
        cfg.endpoint = &ec;
        moq_media_sender_t *s = NULL;
        MOQ_TEST_CHECK_EQ_INT((int)moq_media_sender_create(&cfg, &s), (int)MOQ_OK);
        moq_media_track_t *v = NULL;
        add_video_track_sap(s, 0, &v);
        MOQ_TEST_CHECK(wait_ready(s, 300));

        /* group 0: 1500us -> 2ms (rounds UP; floor would be 1). */
        moq_rcbuf_t *b = mkbuf(16, 0);
        moq_media_send_object_t o =
            mkobj_sap(b, true, true, false, MOQ_SAP_TYPE_2, 1500);
        MOQ_TEST_CHECK_EQ_INT((int)sap_write(s, v, &o), (int)MOQ_OK);
        /* group 1: 3400us -> 3ms (remainder 400 < 500 stays DOWN, not 4). */
        b = mkbuf(16, 1);
        o = mkobj_sap(b, true, true, false, MOQ_SAP_TYPE_2, 3400);
        MOQ_TEST_CHECK_EQ_INT((int)sap_write(s, v, &o), (int)MOQ_OK);
        /* group 2: large pts with a >=500us remainder rounds up without wrap
         * (stays under the 2^62 LOC varint ceiling): 4000000000000000500 ->
         * 4000000000000001. */
        b = mkbuf(16, 2);
        o = mkobj_sap(b, true, true, false, MOQ_SAP_TYPE_2,
                      4000000000000000500ull);
        MOQ_TEST_CHECK_EQ_INT((int)sap_write(s, v, &o), (int)MOQ_OK);

        for (int i = 0; i < 200 && !srv_sap_has_obj0(&g_srv, 2); i++)
            usleep(50000);

        MOQ_TEST_CHECK(srv_sap_has_obj0(&g_srv, 2));
        /* round UP: 1500us -> 2 (floor would be 1). */
        MOQ_TEST_CHECK(srv_sap_any_contains(&g_srv,
            "\"l\":[0,0],\"data\":[2,2]"));
        MOQ_TEST_CHECK(!srv_sap_any_contains(&g_srv,
            "\"l\":[0,0],\"data\":[2,1]"));        /* the floored (incorrect) value */
        /* round DOWN below 500us: 3400us -> 3 (not 4). */
        MOQ_TEST_CHECK(srv_sap_any_contains(&g_srv,
            "\"l\":[1,0],\"data\":[2,3]"));
        MOQ_TEST_CHECK(!srv_sap_any_contains(&g_srv,
            "\"l\":[1,0],\"data\":[2,4]"));
        /* large value rounds up, overflow-safe. */
        MOQ_TEST_CHECK(srv_sap_any_contains(&g_srv,
            "\"l\":[2,0],\"data\":[2,4000000000000001]"));
        MOQ_TEST_CHECK(!moq_media_sender_is_fatal(s));
        moq_media_sender_destroy(s);
        moq_pq_threaded_stop(srv);
        moq_pq_threaded_destroy(srv);
    }

    /* == SAP timeline: late subscriber + bounded-history eviction ======= *
     * History bound = 2 groups; "v.sap" subscribes only after 3 media objects
     * (groups) have arrived. The retained groups (1 and 2) each emit their own
     * independent Object 0; the evicted group 0 never appears anywhere, and
     * group 2's Object 0 carries the retained history. Eviction is counted. */
    {
        int port = 0;
        memset(&g_srv, 0, sizeof(g_srv));
        g_srv.want_sap = true;
        g_srv.sap_subscribe_after = 3;
        moq_pq_threaded_t *srv = start_server(cert, key, &g_srv, &port);
        MOQ_TEST_CHECK(srv != NULL);
        if (!srv) return 1;
        char url[64];
        moq_endpoint_cfg_t ec = ep_cfg(url, sizeof(url), port);
        moq_bytes_t parts[2];
        moq_media_sender_cfg_t cfg;
        fill_cfg(&cfg, parts);
        cfg.endpoint = &ec;
        moq_media_sender_t *s = NULL;
        MOQ_TEST_CHECK_EQ_INT((int)moq_media_sender_create(&cfg, &s), (int)MOQ_OK);
        moq_media_track_t *v = NULL;
        add_video_track_sap(s, 2, &v);   /* history = 2 groups */
        MOQ_TEST_CHECK(wait_ready(s, 300));

        const uint64_t pts[3] = { 0, 4000000, 8000000 };
        for (int gi = 0; gi < 3; gi++) {
            moq_rcbuf_t *b = mkbuf(16, (uint8_t)gi);
            moq_media_send_object_t o =
                mkobj_sap(b, true, true, false, MOQ_SAP_TYPE_2, pts[gi]);
            MOQ_TEST_CHECK_EQ_INT((int)sap_write(s, v, &o), (int)MOQ_OK);
        }

        for (int i = 0; i < 200 && !srv_sap_has_obj0(&g_srv, 2); i++)
            usleep(50000);
        MOQ_TEST_CHECK(srv_sap_has_obj0(&g_srv, 2));

        /* Retained groups each got an Object 0; the evicted group 0 did not. */
        MOQ_TEST_CHECK(srv_sap_has_obj0(&g_srv, 1));
        MOQ_TEST_CHECK(!srv_sap_has_obj0(&g_srv, 0));
        MOQ_TEST_CHECK(srv_sap_obj0_has(&g_srv, 2, "\"l\":[1,0]", "\"l\":[2,0]"));
        MOQ_TEST_CHECK(!srv_sap_any_contains(&g_srv, "\"l\":[0,"));  /* evicted */

        moq_media_sender_stats_t stx;
        MOQ_TEST_CHECK_EQ_INT(
            (int)moq_media_sender_get_stats(s, &stx, sizeof(stx)), (int)MOQ_OK);
        MOQ_TEST_CHECK(stx.sap_records_evicted >= 1);
        moq_media_sender_destroy(s);
        moq_pq_threaded_stop(srv);
        moq_pq_threaded_destroy(srv);
    }

    /* == live loopback: a pre-ready removed track is not in the initial
     *    catalog (nor registered as a publisher track) ===================== */
    {
        int port = 0;
        memset(&g_srv, 0, sizeof(g_srv));
        moq_pq_threaded_t *srv = start_server(cert, key, &g_srv, &port);
        MOQ_TEST_CHECK(srv != NULL);
        if (!srv) return 1;
        char url[64];
        moq_endpoint_cfg_t ec = ep_cfg(url, sizeof(url), port);
        moq_bytes_t parts[2];
        moq_media_sender_cfg_t cfg;
        fill_cfg(&cfg, parts);
        cfg.endpoint = &ec;
        moq_media_sender_t *s = NULL;
        MOQ_TEST_CHECK_EQ_INT((int)moq_media_sender_create(&cfg, &s), (int)MOQ_OK);
        moq_media_track_t *v = NULL;
        add_video_track(s, &v);                      /* "v" */
        moq_media_track_cfg_t kc;
        moq_media_track_cfg_init(&kc);
        kc.name = MOQ_BYTES_LITERAL("keep");
        kc.media_type = MOQ_MEDIA_TYPE_AUDIO;
        kc.packaging = MOQ_MEDIA_PACKAGING_RAW;
        kc.codec = MOQ_BYTES_LITERAL("opus");
        kc.bitrate = 32000;               /* MSF-01 5.2.22 */
        kc.samplerate = 48000;
        kc.channel_config = MOQ_BYTES_LITERAL("2");
        moq_media_track_t *keep = NULL;
        MOQ_TEST_CHECK_EQ_INT((int)moq_media_sender_add_track(s, &kc, &keep),
                              (int)MOQ_OK);
        /* Remove "v" before ready. */
        MOQ_TEST_CHECK_EQ_INT((int)moq_media_sender_remove_track(s, v),
                              (int)MOQ_OK);
        MOQ_TEST_CHECK(wait_ready(s, 300));
        MOQ_TEST_CHECK(wait_cat_gens(1, 200) >= 1);
        /* The initial catalog has "keep" but not "v". */
        uint64_t g = 0, o = 0;
        MOQ_TEST_CHECK(gen_has(0, "keep", &g, &o));
        MOQ_TEST_CHECK_EQ_U64(g, 0);
        MOQ_TEST_CHECK_EQ_U64(o, 0);
        MOQ_TEST_CHECK(!gen_has(0, "v", NULL, NULL));
        moq_media_sender_destroy(s);
        moq_pq_threaded_stop(srv);
        moq_pq_threaded_destroy(srv);
    }

    /* == live loopback: post-ready name reuse (remove "v", add "v") ======== *
     * The old publisher track must be ended + removed so the new same-name
     * track registers without the sender going fatal. */
    {
        int port = 0;
        memset(&g_srv, 0, sizeof(g_srv));
        moq_pq_threaded_t *srv = start_server(cert, key, &g_srv, &port);
        MOQ_TEST_CHECK(srv != NULL);
        if (!srv) return 1;
        char url[64];
        moq_endpoint_cfg_t ec = ep_cfg(url, sizeof(url), port);
        moq_bytes_t parts[2];
        moq_media_sender_cfg_t cfg;
        fill_cfg(&cfg, parts);
        cfg.endpoint = &ec;
        moq_media_sender_t *s = NULL;
        MOQ_TEST_CHECK_EQ_INT((int)moq_media_sender_create(&cfg, &s), (int)MOQ_OK);
        moq_media_track_t *v = NULL;
        add_video_track(s, &v);
        moq_media_track_cfg_t kc;
        moq_media_track_cfg_init(&kc);
        kc.name = MOQ_BYTES_LITERAL("keep");
        kc.media_type = MOQ_MEDIA_TYPE_AUDIO;
        kc.packaging = MOQ_MEDIA_PACKAGING_RAW;
        kc.codec = MOQ_BYTES_LITERAL("opus");
        kc.bitrate = 32000;               /* MSF-01 5.2.22 */
        kc.samplerate = 48000;
        kc.channel_config = MOQ_BYTES_LITERAL("2");
        moq_media_track_t *keep = NULL;
        MOQ_TEST_CHECK_EQ_INT((int)moq_media_sender_add_track(s, &kc, &keep),
                              (int)MOQ_OK);
        MOQ_TEST_CHECK(wait_ready(s, 300));
        MOQ_TEST_CHECK(wait_cat_gens(1, 200) >= 1);   /* gen0 {v,keep} */
        MOQ_TEST_CHECK(gen_has(0, "v", NULL, NULL));

        /* Remove "v": a generation without it. */
        MOQ_TEST_CHECK_EQ_INT((int)moq_media_sender_remove_track(s, v), (int)MOQ_OK);
        MOQ_TEST_CHECK(wait_cat_gens(2, 200) >= 2);
        MOQ_TEST_CHECK(!gen_has(1, "v", NULL, NULL));
        MOQ_TEST_CHECK(gen_has(1, "keep", NULL, NULL));
        MOQ_TEST_CHECK(!moq_media_sender_is_fatal(s));

        /* Re-add "v" (with different attributes): the old pub track is torn
         * down, the new one registers, the sender does NOT go fatal, and "v"
         * reappears in a LATER gen than the removal one (gen 1 above had no "v",
         * so the receiver sees remove-then-add, not a changed tuple). The add is
         * retryable (MOQ_ERR_WOULD_BLOCK) until the old teardown completes. */
        moq_media_track_cfg_t vc;
        moq_media_track_cfg_init(&vc);
        vc.name = MOQ_BYTES_LITERAL("v");
        vc.media_type = MOQ_MEDIA_TYPE_VIDEO;
        vc.packaging = MOQ_MEDIA_PACKAGING_RAW;
        vc.is_live = true;
        vc.codec = MOQ_BYTES_LITERAL("avc1.42e01e");   /* differs from old "v" */
        vc.bitrate = 1500000;             /* MSF-01 5.2.22 */
        moq_media_track_t *v2 = NULL;
        moq_result_t addrc = MOQ_ERR_WOULD_BLOCK;
        for (int i = 0; i < 200 && addrc == MOQ_ERR_WOULD_BLOCK; i++) {
            addrc = moq_media_sender_add_track(s, &vc, &v2);
            if (addrc == MOQ_ERR_WOULD_BLOCK) usleep(20000);
        }
        MOQ_TEST_CHECK_EQ_INT((int)addrc, (int)MOQ_OK);
        MOQ_TEST_CHECK(v2 != NULL && v2 != v);
        MOQ_TEST_CHECK(wait_cat_gens(3, 200) >= 3);
        MOQ_TEST_CHECK(gen_has(2, "v", NULL, NULL));
        MOQ_TEST_CHECK(!moq_media_sender_is_fatal(s));

        /* Writes on the old handle are refused; the new handle accepts. */
        moq_rcbuf_t *b1 = mkbuf(8, 1);
        moq_media_send_object_t o1 = mkobj(b1, true, true, true);
        MOQ_TEST_CHECK_EQ_INT((int)moq_media_sender_write(s, v, &o1),
                              (int)MOQ_ERR_WRONG_STATE);
        moq_rcbuf_decref(b1);
        moq_rcbuf_t *b2 = mkbuf(8, 2);
        moq_media_send_object_t o2 = mkobj(b2, true, true, true);
        moq_result_t wr = moq_media_sender_write(s, v2, &o2);
        if (wr != MOQ_OK) moq_rcbuf_decref(b2);
        MOQ_TEST_CHECK_EQ_INT((int)wr, (int)MOQ_OK);

        moq_media_sender_destroy(s);
        moq_pq_threaded_stop(srv);
        moq_pq_threaded_destroy(srv);
    }

    /* == live loopback: same-name reuse WITHOUT waiting for the removal gen === *
     * Retry add("v") immediately after remove("v") (the app does not wait for
     * the removal generation). The replacement must still not be lost: the
     * generations are {v,keep} -> {keep} -> {keep,v'}, even though the re-add can
     * land between the hook's teardown and its republish. Registration of the
     * replacement must (re)dirty the catalog so its generation is published. */
    {
        int port = 0;
        memset(&g_srv, 0, sizeof(g_srv));
        moq_pq_threaded_t *srv = start_server(cert, key, &g_srv, &port);
        MOQ_TEST_CHECK(srv != NULL);
        if (!srv) return 1;
        char url[64];
        moq_endpoint_cfg_t ec = ep_cfg(url, sizeof(url), port);
        moq_bytes_t parts[2];
        moq_media_sender_cfg_t cfg;
        fill_cfg(&cfg, parts);
        cfg.endpoint = &ec;
        moq_media_sender_t *s = NULL;
        MOQ_TEST_CHECK_EQ_INT((int)moq_media_sender_create(&cfg, &s), (int)MOQ_OK);
        moq_media_track_t *v = NULL;
        add_video_track(s, &v);
        moq_media_track_cfg_t kc;
        moq_media_track_cfg_init(&kc);
        kc.name = MOQ_BYTES_LITERAL("keep");
        kc.media_type = MOQ_MEDIA_TYPE_AUDIO;
        kc.packaging = MOQ_MEDIA_PACKAGING_RAW;
        kc.codec = MOQ_BYTES_LITERAL("opus");
        kc.bitrate = 32000;               /* MSF-01 5.2.22 */
        kc.samplerate = 48000;
        kc.channel_config = MOQ_BYTES_LITERAL("2");
        moq_media_track_t *keep = NULL;
        MOQ_TEST_CHECK_EQ_INT((int)moq_media_sender_add_track(s, &kc, &keep),
                              (int)MOQ_OK);
        MOQ_TEST_CHECK(wait_ready(s, 300));
        MOQ_TEST_CHECK(wait_cat_gens(1, 200) >= 1);   /* gen0 {v,keep} */
        MOQ_TEST_CHECK(gen_has(0, "v", NULL, NULL));

        /* Remove, then immediately retry add (no wait for the removal gen). */
        MOQ_TEST_CHECK_EQ_INT((int)moq_media_sender_remove_track(s, v), (int)MOQ_OK);
        moq_media_track_cfg_t vc;
        moq_media_track_cfg_init(&vc);
        vc.name = MOQ_BYTES_LITERAL("v");
        vc.media_type = MOQ_MEDIA_TYPE_VIDEO;
        vc.packaging = MOQ_MEDIA_PACKAGING_RAW;
        vc.is_live = true;
        vc.codec = MOQ_BYTES_LITERAL("avc1.42e01e");
        vc.bitrate = 1500000;             /* MSF-01 5.2.22 */
        moq_media_track_t *v2 = NULL;
        moq_result_t addrc = MOQ_ERR_WOULD_BLOCK;
        for (int i = 0; i < 300 && addrc == MOQ_ERR_WOULD_BLOCK; i++) {
            addrc = moq_media_sender_add_track(s, &vc, &v2);
            if (addrc == MOQ_ERR_WOULD_BLOCK) usleep(10000);
        }
        MOQ_TEST_CHECK_EQ_INT((int)addrc, (int)MOQ_OK);
        MOQ_TEST_CHECK(v2 != NULL && v2 != v);

        /* The replacement must appear (not lost) in a generation after a
         * removal generation that lacked "v". */
        MOQ_TEST_CHECK(wait_cat_gens(3, 300) >= 3);
        MOQ_TEST_CHECK(gen_has(0, "v", NULL, NULL));
        MOQ_TEST_CHECK(!gen_has(1, "v", NULL, NULL));
        MOQ_TEST_CHECK(gen_has(1, "keep", NULL, NULL));
        MOQ_TEST_CHECK(gen_has(2, "v", NULL, NULL));
        MOQ_TEST_CHECK(gen_has(2, "keep", NULL, NULL));
        MOQ_TEST_CHECK(!moq_media_sender_is_fatal(s));

        /* Old handle stays inert. */
        moq_rcbuf_t *b = mkbuf(8, 1);
        moq_media_send_object_t o = mkobj(b, true, true, true);
        MOQ_TEST_CHECK_EQ_INT((int)moq_media_sender_write(s, v, &o),
                              (int)MOQ_ERR_WRONG_STATE);
        moq_rcbuf_decref(b);

        moq_media_sender_destroy(s);
        moq_pq_threaded_stop(srv);
        moq_pq_threaded_destroy(srv);
    }

    /* == live loopback: post-ready add/remove republish catalog generations = *
     * Initial catalog is group 0. A post-ready add cuts a new group whose
     * object 0 is the prior independent base and object 1 is a deltaUpdate add;
     * a post-ready remove cuts the next group with a deltaUpdate remove. Each
     * generation is verified by RECONSTRUCTING the group (object 0 + deltas) the
     * way the receiver does; group ids increase by one. */
    {
        int port = 0;
        memset(&g_srv, 0, sizeof(g_srv));
        moq_pq_threaded_t *srv = start_server(cert, key, &g_srv, &port);
        MOQ_TEST_CHECK(srv != NULL);
        if (!srv) return 1;
        char url[64];
        moq_endpoint_cfg_t ec = ep_cfg(url, sizeof(url), port);
        moq_bytes_t parts[2];
        moq_media_sender_cfg_t cfg;
        fill_cfg(&cfg, parts);
        cfg.endpoint = &ec;
        moq_media_sender_t *s = NULL;
        MOQ_TEST_CHECK_EQ_INT((int)moq_media_sender_create(&cfg, &s), (int)MOQ_OK);
        moq_media_track_t *v = NULL;
        add_video_track(s, &v);
        MOQ_TEST_CHECK(wait_ready(s, 300));

        /* gen 0: [0,0] with "v". */
        MOQ_TEST_CHECK(wait_cat_gens(1, 200) >= 1);
        uint64_t g = 0, o = 0;
        MOQ_TEST_CHECK(gen_has(0, "v", &g, &o));
        MOQ_TEST_CHECK_EQ_U64(g, 0);
        MOQ_TEST_CHECK_EQ_U64(o, 0);

        /* post-ready add "late": gen 1 at [1,0] with "v" + "late". */
        moq_media_track_cfg_t tc;
        moq_media_track_cfg_init(&tc);
        tc.name = MOQ_BYTES_LITERAL("late");
        tc.media_type = MOQ_MEDIA_TYPE_AUDIO;
        tc.packaging = MOQ_MEDIA_PACKAGING_RAW;
        tc.codec = MOQ_BYTES_LITERAL("opus");
        tc.bitrate = 32000;               /* MSF-01 5.2.22 */
        tc.samplerate = 48000;
        tc.channel_config = MOQ_BYTES_LITERAL("2");
        moq_media_track_t *late = NULL;
        MOQ_TEST_CHECK_EQ_INT((int)moq_media_sender_add_track(s, &tc, &late),
                              (int)MOQ_OK);
        MOQ_TEST_CHECK(wait_cat_gens(2, 200) >= 2);
        MOQ_TEST_CHECK(gen_has(1, "late", &g, &o));
        MOQ_TEST_CHECK_EQ_U64(g, 1);
        MOQ_TEST_CHECK_EQ_U64(o, 0);
        MOQ_TEST_CHECK(gen_has(1, "v", NULL, NULL));

        /* post-ready remove "late": gen 2 at [2,0] without "late". */
        MOQ_TEST_CHECK_EQ_INT((int)moq_media_sender_remove_track(s, late),
                              (int)MOQ_OK);
        MOQ_TEST_CHECK(wait_cat_gens(3, 200) >= 3);
        MOQ_TEST_CHECK(gen_has(2, "v", &g, &o));
        MOQ_TEST_CHECK_EQ_U64(g, 2);
        MOQ_TEST_CHECK_EQ_U64(o, 0);
        MOQ_TEST_CHECK(!gen_has(2, "late", NULL, NULL));

        /* A write to the removed track is refused. */
        moq_rcbuf_t *b = mkbuf(8, 1);
        moq_media_send_object_t wo = mkobj(b, true, true, true);
        MOQ_TEST_CHECK_EQ_INT((int)moq_media_sender_write(s, late, &wo),
                              (int)MOQ_ERR_WRONG_STATE);
        moq_rcbuf_decref(b);

        moq_media_sender_destroy(s);
        moq_pq_threaded_stop(srv);
        moq_pq_threaded_destroy(srv);
    }

    /* Note: a late joiner retrieving the latest retained catalog uses a Joining
     * FETCH(offset=0) (MSF-01 §5), which is the receiver's path and is covered
     * by the receiver tests against a retained-group-publishing server. The
     * sender's republish updates that retained group to the latest generation on every
     * mutation (sender_republish_catalog); the live-write placement above proves
     * the per-generation [group,0] mapping. */

    /* == complete(): terminal catalog generation + post-complete WRONG_STATE = *
     * gen0 [0,0] has "v" + its generated "v.sap"; complete() cuts a terminal
     * generation at [1,0] with isComplete:true + empty tracks (both the media
     * track and the SAP-timeline sibling gone), and every post-complete op is
     * WRONG_STATE while a repeat complete() is an idempotent OK that cuts no new
     * generation. The receiver-side catalog_complete latch + TRACK_ENDED mapping
     * are covered by the V2 receiver tests. */
    {
        int port = 0;
        memset(&g_srv, 0, sizeof(g_srv));
        moq_pq_threaded_t *srv = start_server(cert, key, &g_srv, &port);
        MOQ_TEST_CHECK(srv != NULL);
        if (!srv) return 1;
        char url[64];
        moq_endpoint_cfg_t ec = ep_cfg(url, sizeof(url), port);
        moq_bytes_t parts[2];
        moq_media_sender_cfg_t cfg;
        fill_cfg(&cfg, parts);
        cfg.endpoint = &ec;
        moq_media_sender_t *s = NULL;
        MOQ_TEST_CHECK_EQ_INT((int)moq_media_sender_create(&cfg, &s), (int)MOQ_OK);
        moq_media_track_t *v = NULL;
        add_video_track_sap(s, 0, &v);   /* media "v" + generated "v.sap" */
        MOQ_TEST_CHECK(wait_ready(s, 300));

        MOQ_TEST_CHECK(wait_cat_gens(1, 200) >= 1);
        MOQ_TEST_CHECK(gen_has(0, "v", NULL, NULL));
        MOQ_TEST_CHECK(gen_has(0, "v.sap", NULL, NULL));

        MOQ_TEST_CHECK_EQ_INT((int)moq_media_sender_complete(s), (int)MOQ_OK);
        MOQ_TEST_CHECK(wait_cat_gens(2, 200) >= 2);
        uint64_t g = 0, o = 0;
        MOQ_TEST_CHECK(gen_is_terminal(1, &g, &o));   /* isComplete + 0 tracks */
        MOQ_TEST_CHECK_EQ_U64(g, 1);
        MOQ_TEST_CHECK_EQ_U64(o, 0);
        MOQ_TEST_CHECK(!gen_has(1, "v", NULL, NULL));
        MOQ_TEST_CHECK(!gen_has(1, "v.sap", NULL, NULL));

        /* post-complete: write/end/remove/add all WRONG_STATE. */
        moq_rcbuf_t *b = mkbuf(8, 1);
        moq_media_send_object_t wo = mkobj(b, true, true, true);
        MOQ_TEST_CHECK_EQ_INT((int)moq_media_sender_write(s, v, &wo),
                              (int)MOQ_ERR_WRONG_STATE);
        moq_rcbuf_decref(b);
        MOQ_TEST_CHECK_EQ_INT((int)moq_media_sender_end_track(s, v),
                              (int)MOQ_ERR_WRONG_STATE);
        MOQ_TEST_CHECK_EQ_INT((int)moq_media_sender_remove_track(s, v),
                              (int)MOQ_ERR_WRONG_STATE);
        moq_media_track_cfg_t tc;
        moq_media_track_cfg_init(&tc);
        tc.name = MOQ_BYTES_LITERAL("late");
        tc.media_type = MOQ_MEDIA_TYPE_AUDIO;
        tc.packaging = MOQ_MEDIA_PACKAGING_RAW;
        tc.codec = MOQ_BYTES_LITERAL("opus");
        tc.bitrate = 32000;               /* MSF-01 5.2.22 */
        tc.samplerate = 48000;
        tc.channel_config = MOQ_BYTES_LITERAL("2");
        moq_media_track_t *late = NULL;
        MOQ_TEST_CHECK_EQ_INT((int)moq_media_sender_add_track(s, &tc, &late),
                              (int)MOQ_ERR_WRONG_STATE);
        /* repeat complete() is idempotent OK and cuts no new generation. */
        MOQ_TEST_CHECK_EQ_INT((int)moq_media_sender_complete(s), (int)MOQ_OK);
        usleep(150000);
        MOQ_TEST_CHECK_EQ_INT(wait_cat_gens(2, 1), 2);

        moq_media_sender_destroy(s);
        moq_pq_threaded_stop(srv);
        moq_pq_threaded_destroy(srv);
    }

    /* == VOD-from-start: a non-live track's trackDuration reaches the wire
     * catalog (the receiver surfaces it on desc -- covered by the V2 receiver
     * tests). ============================================================== */
    {
        int port = 0;
        memset(&g_srv, 0, sizeof(g_srv));
        moq_pq_threaded_t *srv = start_server(cert, key, &g_srv, &port);
        MOQ_TEST_CHECK(srv != NULL);
        if (!srv) return 1;
        char url[64];
        moq_endpoint_cfg_t ec = ep_cfg(url, sizeof(url), port);
        moq_bytes_t parts[2];
        moq_media_sender_cfg_t cfg;
        fill_cfg(&cfg, parts);
        cfg.endpoint = &ec;
        moq_media_sender_t *s = NULL;
        MOQ_TEST_CHECK_EQ_INT((int)moq_media_sender_create(&cfg, &s), (int)MOQ_OK);
        moq_media_track_cfg_t tc;
        moq_media_track_cfg_init(&tc);
        tc.name = MOQ_BYTES_LITERAL("vod");
        tc.media_type = MOQ_MEDIA_TYPE_VIDEO;
        tc.packaging = MOQ_MEDIA_PACKAGING_RAW;
        tc.codec = MOQ_BYTES_LITERAL("av01");
        tc.bitrate = 1500000;             /* MSF-01 5.2.22 */
        tc.is_live = false;
        tc.has_track_duration = true;
        tc.track_duration_ms = 8072340;
        moq_media_track_t *v = NULL;
        MOQ_TEST_CHECK_EQ_INT((int)moq_media_sender_add_track(s, &tc, &v),
                              (int)MOQ_OK);
        MOQ_TEST_CHECK(wait_ready(s, 300));
        MOQ_TEST_CHECK(wait_cat_gens(1, 200) >= 1);
        MOQ_TEST_CHECK(gen_track_duration_is(0, "vod", 8072340));

        moq_media_sender_destroy(s);
        moq_pq_threaded_stop(srv);
        moq_pq_threaded_destroy(srv);
    }

    /* == a post-ready generation is object 0 (independent base) + delta
     * objects (removes then adds); reconstruct == current. ================= */
    {
        int port = 0;
        memset(&g_srv, 0, sizeof(g_srv));
        moq_pq_threaded_t *srv = start_server(cert, key, &g_srv, &port);
        MOQ_TEST_CHECK(srv != NULL);
        if (!srv) return 1;
        char url[64];
        moq_endpoint_cfg_t ec = ep_cfg(url, sizeof(url), port);
        moq_bytes_t parts[2];
        moq_media_sender_cfg_t cfg;
        fill_cfg(&cfg, parts);
        cfg.endpoint = &ec;
        moq_media_sender_t *s = NULL;
        MOQ_TEST_CHECK_EQ_INT((int)moq_media_sender_create(&cfg, &s), (int)MOQ_OK);
        moq_media_track_t *v = NULL;
        add_video_track(s, &v);
        MOQ_TEST_CHECK(wait_ready(s, 300));
        MOQ_TEST_CHECK(wait_cat_gens(1, 200) >= 1);

        const moq_alloc_t *al = moq_alloc_default();
        uint8_t buf[4096];

        /* post-ready add "late" -> group 1 = [obj0 independent(v), obj1 ADD]. */
        moq_media_track_cfg_t tc;
        moq_media_track_cfg_init(&tc);
        tc.name = MOQ_BYTES_LITERAL("late");
        tc.media_type = MOQ_MEDIA_TYPE_AUDIO;
        tc.packaging = MOQ_MEDIA_PACKAGING_RAW;
        tc.codec = MOQ_BYTES_LITERAL("opus");
        tc.bitrate = 32000;               /* MSF-01 5.2.22 */
        tc.samplerate = 48000;
        tc.channel_config = MOQ_BYTES_LITERAL("2");
        moq_media_track_t *late = NULL;
        MOQ_TEST_CHECK_EQ_INT((int)moq_media_sender_add_track(s, &tc, &late),
                              (int)MOQ_OK);
        MOQ_TEST_CHECK(wait_cat_gens(2, 200) >= 2);
        MOQ_TEST_CHECK_EQ_INT(group_obj_count(1), 2);   /* dense 0..1 */
        /* object 0: independent base, has prior "v", not yet "late". */
        size_t l = cap_obj(1, 0, buf, sizeof(buf));
        MOQ_TEST_CHECK(l > 0);
        moq_msf_catalog_t c0;
        MOQ_TEST_CHECK_EQ_INT((int)moq_msf_catalog_parse(al,
            (moq_bytes_t){ buf, l }, &c0), (int)MOQ_OK);
        MOQ_TEST_CHECK(c0.delta_update == NULL);          /* independent */
        MOQ_TEST_CHECK(find_track(&c0, "v") != NULL);
        MOQ_TEST_CHECK(find_track(&c0, "late") == NULL);
        moq_msf_catalog_cleanup(al, &c0);
        /* object 1: deltaUpdate ADD carrying "late". */
        l = cap_obj(1, 1, buf, sizeof(buf));
        MOQ_TEST_CHECK(l > 0);
        moq_msf_catalog_t c1;
        MOQ_TEST_CHECK_EQ_INT((int)moq_msf_catalog_parse(al,
            (moq_bytes_t){ buf, l }, &c1), (int)MOQ_OK);
        MOQ_TEST_CHECK(c1.delta_update != NULL && c1.delta_update_count == 1 &&
                       c1.delta_update[0].op == MOQ_MSF_DELTA_OP_ADD);
        bool add_has_late = false;
        if (c1.delta_update)
            for (size_t i = 0; i < c1.delta_update[0].track_count; i++)
                if (bytes_eq(c1.delta_update[0].tracks[i].name, "late"))
                    add_has_late = true;
        MOQ_TEST_CHECK(add_has_late);
        moq_msf_catalog_cleanup(al, &c1);
        /* reconstruct group 1 == current (v + late). */
        MOQ_TEST_CHECK(gen_has(1, "v", NULL, NULL));
        MOQ_TEST_CHECK(gen_has(1, "late", NULL, NULL));

        /* post-ready remove "late" -> group 2 = [obj0 base, obj1 REMOVE]. */
        MOQ_TEST_CHECK_EQ_INT((int)moq_media_sender_remove_track(s, late),
                              (int)MOQ_OK);
        MOQ_TEST_CHECK(wait_cat_gens(3, 200) >= 3);
        MOQ_TEST_CHECK_EQ_INT(group_obj_count(2), 2);
        l = cap_obj(2, 1, buf, sizeof(buf));
        MOQ_TEST_CHECK(l > 0);
        moq_msf_catalog_t c2;
        MOQ_TEST_CHECK_EQ_INT((int)moq_msf_catalog_parse(al,
            (moq_bytes_t){ buf, l }, &c2), (int)MOQ_OK);
        MOQ_TEST_CHECK(c2.delta_update != NULL && c2.delta_update_count == 1 &&
                       c2.delta_update[0].op == MOQ_MSF_DELTA_OP_REMOVE);
        moq_msf_catalog_cleanup(al, &c2);
        MOQ_TEST_CHECK(gen_has(2, "v", NULL, NULL));
        MOQ_TEST_CHECK(!gen_has(2, "late", NULL, NULL));

        moq_media_sender_destroy(s);
        moq_pq_threaded_stop(srv);
        moq_pq_threaded_destroy(srv);
    }

    /* == a post-ready CMAF init-bearing add falls back to a FULL
     * independent generation (CMSF initDataList/initRef shape), NOT a delta with
     * inline initData -- otherwise the surviving track's init shape would differ
     * from the next independent catalog and the receiver would drop it as an
     * immutable-tuple change. ============================================== */
    {
        int port = 0;
        memset(&g_srv, 0, sizeof(g_srv));
        moq_pq_threaded_t *srv = start_server(cert, key, &g_srv, &port);
        MOQ_TEST_CHECK(srv != NULL);
        if (!srv) return 1;
        char url[64];
        moq_endpoint_cfg_t ec = ep_cfg(url, sizeof(url), port);
        moq_bytes_t parts[2];
        moq_media_sender_cfg_t cfg;
        fill_cfg(&cfg, parts);
        cfg.endpoint = &ec;
        moq_media_sender_t *s = NULL;
        MOQ_TEST_CHECK_EQ_INT((int)moq_media_sender_create(&cfg, &s), (int)MOQ_OK);
        moq_media_track_t *v = NULL;
        add_video_track(s, &v);                    /* LOC "v" */
        MOQ_TEST_CHECK(wait_ready(s, 300));
        MOQ_TEST_CHECK(wait_cat_gens(1, 200) >= 1);

        const moq_alloc_t *al = moq_alloc_default();
        uint8_t buf[4096];

        /* post-ready add CMAF "c" WITH a CMAF init segment. */
        uint8_t initb[256];
        size_t initn = build_cmaf_init(initb, 7);
        moq_media_track_cfg_t cc;
        moq_media_track_cfg_init(&cc);
        cc.name = MOQ_BYTES_LITERAL("c");
        cc.media_type = MOQ_MEDIA_TYPE_VIDEO;
        cc.packaging = MOQ_MEDIA_PACKAGING_CMAF;
        cc.codec = MOQ_BYTES_LITERAL("avc1.42e01e");
        cc.bitrate = 1500000;             /* MSF-01 5.2.22 */
        cc.init_data = (moq_bytes_t){ initb, initn };
        moq_media_track_t *c = NULL;
        MOQ_TEST_CHECK_EQ_INT((int)moq_media_sender_add_track(s, &cc, &c),
                              (int)MOQ_OK);
        MOQ_TEST_CHECK(wait_cat_gens(2, 200) >= 2);
        /* The generation is a SINGLE independent object (fallback), not a delta. */
        MOQ_TEST_CHECK_EQ_INT(group_obj_count(1), 1);
        size_t l = cap_obj(1, 0, buf, sizeof(buf));
        MOQ_TEST_CHECK(l > 0);
        moq_msf_catalog_t c0;
        MOQ_TEST_CHECK_EQ_INT((int)moq_msf_catalog_parse(al,
            (moq_bytes_t){ buf, l }, &c0), (int)MOQ_OK);
        MOQ_TEST_CHECK(c0.delta_update == NULL);             /* independent */
        const moq_msf_track_t *ct = find_track(&c0, "c");
        /* "c" carries the canonical CMSF init shape: initRef into a root
         * initDataList (NOT inline initData). */
        MOQ_TEST_CHECK(ct && ct->has_init_ref && !ct->has_init_data);
        MOQ_TEST_CHECK(c0.init_data_count > 0);
        MOQ_TEST_CHECK(find_track(&c0, "v") != NULL);        /* survivor */
        moq_msf_catalog_cleanup(al, &c0);

        /* A subsequent LOC add still uses the delta path; "c" survives with its
         * initRef shape unchanged (so a receiver would not drop it). */
        moq_media_track_cfg_t ac;
        moq_media_track_cfg_init(&ac);
        ac.name = MOQ_BYTES_LITERAL("a");
        ac.media_type = MOQ_MEDIA_TYPE_AUDIO;
        ac.packaging = MOQ_MEDIA_PACKAGING_RAW;
        ac.codec = MOQ_BYTES_LITERAL("opus");
        ac.bitrate = 32000;               /* MSF-01 5.2.22 */
        ac.samplerate = 48000;
        ac.channel_config = MOQ_BYTES_LITERAL("2");
        moq_media_track_t *a = NULL;
        MOQ_TEST_CHECK_EQ_INT((int)moq_media_sender_add_track(s, &ac, &a),
                              (int)MOQ_OK);
        MOQ_TEST_CHECK(wait_cat_gens(3, 200) >= 3);
        MOQ_TEST_CHECK_EQ_INT(group_obj_count(2), 2);        /* base + delta add */
        /* group 2's base (object 0) carries "c" with the SAME initRef shape, so
         * a receiver adopting it after group 1 sees no immutable-tuple change. */
        l = cap_obj(2, 0, buf, sizeof(buf));
        MOQ_TEST_CHECK(l > 0);
        moq_msf_catalog_t b2;
        MOQ_TEST_CHECK_EQ_INT((int)moq_msf_catalog_parse(al,
            (moq_bytes_t){ buf, l }, &b2), (int)MOQ_OK);
        const moq_msf_track_t *ct2 = find_track(&b2, "c");
        MOQ_TEST_CHECK(ct2 && ct2->has_init_ref && !ct2->has_init_data);
        moq_msf_catalog_cleanup(al, &b2);
        MOQ_TEST_CHECK(gen_has(2, "v", NULL, NULL));
        MOQ_TEST_CHECK(gen_has(2, "c", NULL, NULL));
        MOQ_TEST_CHECK(gen_has(2, "a", NULL, NULL));

        moq_media_sender_destroy(s);
        moq_pq_threaded_stop(srv);
        moq_pq_threaded_destroy(srv);
    }

    /* == V4: live->VOD conversion publishes an independent generation with the
     * same tuple (isLive:false + trackDuration); post-convert writes refused;
     * repeat/foreign conversion rejected; complete() still works. ========== */
    {
        int port = 0;
        memset(&g_srv, 0, sizeof(g_srv));
        moq_pq_threaded_t *srv = start_server(cert, key, &g_srv, &port);
        MOQ_TEST_CHECK(srv != NULL);
        if (!srv) return 1;
        char url[64];
        moq_endpoint_cfg_t ec = ep_cfg(url, sizeof(url), port);
        moq_bytes_t parts[2];
        moq_media_sender_cfg_t cfg;
        fill_cfg(&cfg, parts);
        cfg.endpoint = &ec;
        moq_media_sender_t *s = NULL;
        MOQ_TEST_CHECK_EQ_INT((int)moq_media_sender_create(&cfg, &s), (int)MOQ_OK);
        moq_media_track_t *v = NULL, *a = NULL;
        add_video_track(s, &v);
        add_audio_track(s, &a);
        MOQ_TEST_CHECK(wait_ready(s, 300));
        MOQ_TEST_CHECK(wait_cat_gens(1, 200) >= 1);
        MOQ_TEST_CHECK(gen_has(0, "v", NULL, NULL));

        /* convert_to_vod a batch {v, a} -> one independent generation [1]. */
        moq_media_vod_track_t items[2] = { { v, 8072340 }, { a, 8072340 } };
        MOQ_TEST_CHECK_EQ_INT((int)moq_media_sender_convert_to_vod(s, items, 2),
                              (int)MOQ_OK);
        MOQ_TEST_CHECK(wait_cat_gens(2, 200) >= 2);
        MOQ_TEST_CHECK_EQ_INT(group_obj_count(1), 1);   /* independent generation */
        /* both tracks now VOD (isLive:false + trackDuration), same tuples. */
        MOQ_TEST_CHECK(gen_track_duration_is(1, "v", 8072340));
        MOQ_TEST_CHECK(gen_track_duration_is(1, "a", 8072340));
        MOQ_TEST_CHECK(!moq_media_sender_is_fatal(s));

        /* a write to a converted track is refused (no new content). */
        moq_rcbuf_t *b = mkbuf(8, 1);
        moq_media_send_object_t wo = mkobj(b, true, true, true);
        MOQ_TEST_CHECK_EQ_INT((int)moq_media_sender_write(s, v, &wo),
                              (int)MOQ_ERR_WRONG_STATE);
        moq_rcbuf_decref(b);

        /* repeat/duration-mutation conversion rejected (already converted). */
        moq_media_vod_track_t again = { v, 9999 };
        MOQ_TEST_CHECK_EQ_INT((int)moq_media_sender_convert_to_vod(s, &again, 1),
                              (int)MOQ_ERR_INVAL);
        /* empty batch and foreign handle rejected. */
        MOQ_TEST_CHECK_EQ_INT((int)moq_media_sender_convert_to_vod(s, items, 0),
                              (int)MOQ_ERR_INVAL);
        moq_media_vod_track_t foreign = { (moq_media_track_t *)(uintptr_t)0x1, 1 };
        MOQ_TEST_CHECK_EQ_INT((int)moq_media_sender_convert_to_vod(s, &foreign, 1),
                              (int)MOQ_ERR_INVAL);

        /* complete() still works after conversion (permanent terminate). */
        MOQ_TEST_CHECK_EQ_INT((int)moq_media_sender_complete(s), (int)MOQ_OK);
        MOQ_TEST_CHECK(wait_cat_gens(3, 200) >= 3);
        MOQ_TEST_CHECK(gen_is_terminal(2, NULL, NULL));   /* isComplete + empty */
        MOQ_TEST_CHECK(!moq_media_sender_is_fatal(s));

        moq_media_sender_destroy(s);
        moq_pq_threaded_stop(srv);
        moq_pq_threaded_destroy(srv);
    }

    /* == full §11.3 live->VOD: convert_to_vod sends Track Ended (status 0x2) to
     * active media subscribers, THEN publishes the independent VOD catalog; the
     * tracks stay registered (not END_OF_TRACK), so they remain joinable. ==== */
    {
        int port = 0;
        memset(&g_srv, 0, sizeof(g_srv));
        g_srv.want_a = true;          /* subscribe both "v" and "a" */
        moq_pq_threaded_t *srv = start_server(cert, key, &g_srv, &port);
        MOQ_TEST_CHECK(srv != NULL);
        if (!srv) return 1;
        char url[64];
        moq_endpoint_cfg_t ec = ep_cfg(url, sizeof(url), port);
        moq_bytes_t parts[2];
        moq_media_sender_cfg_t cfg;
        fill_cfg(&cfg, parts);
        cfg.endpoint = &ec;
        moq_media_sender_t *s = NULL;
        MOQ_TEST_CHECK_EQ_INT((int)moq_media_sender_create(&cfg, &s), (int)MOQ_OK);
        moq_media_track_t *v = NULL, *a = NULL;
        add_video_track(s, &v);
        add_audio_track(s, &a);
        MOQ_TEST_CHECK(wait_ready(s, 300));
        MOQ_TEST_CHECK(wait_cat_gens(1, 200) >= 1);

        /* Keep writing live objects to both tracks until the server (a
         * LARGEST_OBJECT subscriber) has actually received some -- that confirms
         * each subscription is ACTIVE on the publisher before we convert, so the
         * finish step has a real subscriber to send Track Ended to. */
        for (int i = 0; i < 200 &&
             (srv_count(&g_srv) < 1 || srv_a_count(&g_srv) < 1); i++) {
            /* write() takes ownership of the payload on success; only the
             * caller's ref is dropped on failure (matches the live-loopback
             * write pattern above). */
            moq_rcbuf_t *bv = mkbuf(8, (uint8_t)(i + 1));
            moq_media_send_object_t ov = mkobj(bv, true, true, true);
            if (moq_media_sender_write(s, v, &ov) != MOQ_OK) moq_rcbuf_decref(bv);
            moq_rcbuf_t *ba = mkbuf(8, (uint8_t)(i + 1));
            moq_media_send_object_t oa = mkobj(ba, true, true, true);
            if (moq_media_sender_write(s, a, &oa) != MOQ_OK) moq_rcbuf_decref(ba);
            usleep(50000);
        }
        MOQ_TEST_CHECK(srv_count(&g_srv) >= 1);
        MOQ_TEST_CHECK(srv_a_count(&g_srv) >= 1);

        /* Convert both -> step 1 Track Ended to active subs, then step 2 the
         * independent VOD catalog generation [1] (same tuples). */
        moq_media_vod_track_t items[2] = { { v, 5000 }, { a, 7000 } };
        MOQ_TEST_CHECK_EQ_INT((int)moq_media_sender_convert_to_vod(s, items, 2),
                              (int)MOQ_OK);
        MOQ_TEST_CHECK(wait_cat_gens(2, 300) >= 2);
        MOQ_TEST_CHECK_EQ_INT(group_obj_count(1), 1);    /* independent */
        MOQ_TEST_CHECK(gen_track_duration_is(1, "v", 5000));
        MOQ_TEST_CHECK(gen_track_duration_is(1, "a", 7000));

        /* Both media subscribers received exactly one Track Ended (status 0x2). */
        int vd = 0, ad = 0; uint64_t vs = 0, as = 0;
        for (int i = 0; i < 200; i++) {
            srv_dones(&g_srv, &vd, &vs, &ad, &as);
            if (vd >= 1 && ad >= 1) break;
            usleep(50000);
        }
        MOQ_TEST_CHECK_EQ_INT(vd, 1);
        MOQ_TEST_CHECK_EQ_U64(vs, 0x2u);                 /* Track Ended */
        MOQ_TEST_CHECK_EQ_INT(ad, 1);
        MOQ_TEST_CHECK_EQ_U64(as, 0x2u);

        /* MSF 11.3 orders the publisher's steps, not arrival across separate
         * QUIC streams. SUBSCRIBE_DONE may also wait for its media streams
         * before surfacing as an event. Require all observations, not their
         * relative arrival order; deterministic tests check the finish gate. */
        uint64_t v_seq = 0, a_seq = 0;
        srv_done_seqs(&g_srv, &v_seq, &a_seq);
        uint64_t conv_seq = cat_gen_seq(1);
        MOQ_TEST_CHECK(v_seq != 0 && a_seq != 0 && conv_seq != 0);

        /* Not terminal: no END_OF_TRACK was emitted, and the VOD catalog still
         * advertises both tracks -- they stay joinable (retained replay is the
         * publisher's job, exercised in the publisher tests, not re-tested here). */
        MOQ_TEST_CHECK_EQ_INT(srv_v_eot(&g_srv), 0);
        MOQ_TEST_CHECK(gen_has(1, "v", NULL, NULL));
        MOQ_TEST_CHECK(gen_has(1, "a", NULL, NULL));
        MOQ_TEST_CHECK(!moq_media_sender_is_fatal(s));

        moq_media_sender_destroy(s);
        moq_pq_threaded_stop(srv);
        moq_pq_threaded_destroy(srv);
    }

    /* == media timeline (MSF §7.1.1/§7.3): one record per group-start, each
     *    group boundary emits its own independent Object 0 with all retained
     *    records, decoded back via the §7.1.1 codec. ====================== */
    {
        int port = 0;
        memset(&g_srv, 0, sizeof(g_srv));
        g_srv.want_timeline = true;     /* subscribe "v.timeline" immediately */
        moq_pq_threaded_t *srv = start_server(cert, key, &g_srv, &port);
        MOQ_TEST_CHECK(srv != NULL);
        if (!srv) return 1;
        char url[64];
        moq_endpoint_cfg_t ec = ep_cfg(url, sizeof(url), port);
        moq_bytes_t parts[2];
        moq_media_sender_cfg_t cfg;
        fill_cfg(&cfg, parts);
        cfg.endpoint = &ec;
        moq_media_sender_t *s = NULL;
        MOQ_TEST_CHECK_EQ_INT((int)moq_media_sender_create(&cfg, &s), (int)MOQ_OK);
        moq_media_track_t *v = NULL;
        add_video_track_timeline(s, 0, true, 0, &v);   /* live */
        MOQ_TEST_CHECK(wait_ready(s, 300));

        /* Three single-object groups with distinct presentation times. The
         * middle pts carries a 700us remainder: the MSF media-timeline mediaTime
         * is floor-integral ms (7), so it MUST floor to 2002 -- never round to
         * 2003 the way the CMSF SAP EPT does. */
        const uint64_t pts[3] = { 0, 2002700, 4004000 };
        for (int gi = 0; gi < 3; gi++) {
            moq_rcbuf_t *b = mkbuf(16, (uint8_t)gi);
            moq_media_send_object_t o = mkobj(b, true, true, true);
            o.presentation_time_us = pts[gi];
            MOQ_TEST_CHECK_EQ_INT((int)sap_write(s, v, &o), (int)MOQ_OK);
        }

        for (int i = 0; i < 200 && !srv_tl_has_obj0(&g_srv, 2); i++)
            usleep(50000);

        /* Each media-group boundary emitted its own independent Object 0. */
        MOQ_TEST_CHECK(srv_tl_has_obj0(&g_srv, 0));
        MOQ_TEST_CHECK(srv_tl_has_obj0(&g_srv, 1));
        MOQ_TEST_CHECK(srv_tl_has_obj0(&g_srv, 2));

        /* group 0's Object 0 carries exactly its one record. */
        moq_msf_media_timeline_record_t recs[8];
        int n = srv_tl_decode_obj0(&g_srv, 0, recs, 8);
        MOQ_TEST_CHECK_EQ_INT(n, 1);
        if (n == 1) {
            MOQ_TEST_CHECK_EQ_U64(recs[0].media_time_ms, 0);
            MOQ_TEST_CHECK_EQ_U64(recs[0].group, 0);
            MOQ_TEST_CHECK_EQ_U64(recs[0].object, 0);
            MOQ_TEST_CHECK(recs[0].wallclock_ms != 0);   /* live => wall clock */
        }

        /* group 2's Object 0 accumulates all three records, in order. */
        n = srv_tl_decode_obj0(&g_srv, 2, recs, 8);
        MOQ_TEST_CHECK_EQ_INT(n, 3);
        if (n == 3) {
            MOQ_TEST_CHECK_EQ_U64(recs[0].media_time_ms, 0);
            MOQ_TEST_CHECK_EQ_U64(recs[0].group, 0);
            MOQ_TEST_CHECK_EQ_U64(recs[1].media_time_ms, 2002);
            MOQ_TEST_CHECK_EQ_U64(recs[1].group, 1);
            MOQ_TEST_CHECK_EQ_U64(recs[1].object, 0);
            MOQ_TEST_CHECK_EQ_U64(recs[2].media_time_ms, 4004);
            MOQ_TEST_CHECK_EQ_U64(recs[2].group, 2);
            MOQ_TEST_CHECK_EQ_U64(recs[2].object, 0);
            MOQ_TEST_CHECK(recs[2].wallclock_ms != 0);
        }
        MOQ_TEST_CHECK(!moq_media_sender_is_fatal(s));
        moq_media_sender_destroy(s);
        moq_pq_threaded_stop(srv);
        moq_pq_threaded_destroy(srv);
    }

    /* == media timeline: late subscriber + bounded-history eviction ====== *
     * History bound = 2 groups; "v.timeline" subscribes only after 3 media
     * objects (groups). Retained groups 1 and 2 each emit Object 0; evicted
     * group 0 never appears, and group 2's Object 0 carries [1,0] and [2,0]. */
    {
        int port = 0;
        memset(&g_srv, 0, sizeof(g_srv));
        g_srv.want_timeline = true;
        g_srv.timeline_subscribe_after = 3;
        moq_pq_threaded_t *srv = start_server(cert, key, &g_srv, &port);
        MOQ_TEST_CHECK(srv != NULL);
        if (!srv) return 1;
        char url[64];
        moq_endpoint_cfg_t ec = ep_cfg(url, sizeof(url), port);
        moq_bytes_t parts[2];
        moq_media_sender_cfg_t cfg;
        fill_cfg(&cfg, parts);
        cfg.endpoint = &ec;
        moq_media_sender_t *s = NULL;
        MOQ_TEST_CHECK_EQ_INT((int)moq_media_sender_create(&cfg, &s), (int)MOQ_OK);
        moq_media_track_t *v = NULL;
        add_video_track_timeline(s, 2, true, 0, &v);   /* history = 2 groups */
        MOQ_TEST_CHECK(wait_ready(s, 300));

        const uint64_t pts[3] = { 0, 2002000, 4004000 };
        for (int gi = 0; gi < 3; gi++) {
            moq_rcbuf_t *b = mkbuf(16, (uint8_t)gi);
            moq_media_send_object_t o = mkobj(b, true, true, true);
            o.presentation_time_us = pts[gi];
            MOQ_TEST_CHECK_EQ_INT((int)sap_write(s, v, &o), (int)MOQ_OK);
        }

        for (int i = 0; i < 200 && !srv_tl_has_obj0(&g_srv, 2); i++)
            usleep(50000);
        MOQ_TEST_CHECK(srv_tl_has_obj0(&g_srv, 2));
        MOQ_TEST_CHECK(srv_tl_has_obj0(&g_srv, 1));
        MOQ_TEST_CHECK(!srv_tl_has_obj0(&g_srv, 0));   /* evicted */

        /* group 2's Object 0 = the two retained groups (1,2), not group 0. */
        moq_msf_media_timeline_record_t recs[8];
        int n = srv_tl_decode_obj0(&g_srv, 2, recs, 8);
        MOQ_TEST_CHECK_EQ_INT(n, 2);
        if (n == 2) {
            MOQ_TEST_CHECK_EQ_U64(recs[0].group, 1);
            MOQ_TEST_CHECK_EQ_U64(recs[1].group, 2);
        }
        MOQ_TEST_CHECK(!moq_media_sender_is_fatal(s));
        moq_media_sender_destroy(s);
        moq_pq_threaded_stop(srv);
        moq_pq_threaded_destroy(srv);
    }

    /* == media timeline on a non-live (VOD) track: wallclock is 0 ======== */
    {
        int port = 0;
        memset(&g_srv, 0, sizeof(g_srv));
        g_srv.want_timeline = true;
        moq_pq_threaded_t *srv = start_server(cert, key, &g_srv, &port);
        MOQ_TEST_CHECK(srv != NULL);
        if (!srv) return 1;
        char url[64];
        moq_endpoint_cfg_t ec = ep_cfg(url, sizeof(url), port);
        moq_bytes_t parts[2];
        moq_media_sender_cfg_t cfg;
        fill_cfg(&cfg, parts);
        cfg.endpoint = &ec;
        moq_media_sender_t *s = NULL;
        MOQ_TEST_CHECK_EQ_INT((int)moq_media_sender_create(&cfg, &s), (int)MOQ_OK);
        moq_media_track_t *v = NULL;
        add_video_track_timeline(s, 0, false, 8072340, &v);   /* VOD */
        MOQ_TEST_CHECK(wait_ready(s, 300));

        for (int gi = 0; gi < 2; gi++) {
            moq_rcbuf_t *b = mkbuf(16, (uint8_t)gi);
            moq_media_send_object_t o = mkobj(b, true, true, true);
            o.presentation_time_us = (uint64_t)gi * 2002000ull;
            MOQ_TEST_CHECK_EQ_INT((int)sap_write(s, v, &o), (int)MOQ_OK);
        }

        for (int i = 0; i < 200 && !srv_tl_has_obj0(&g_srv, 1); i++)
            usleep(50000);
        MOQ_TEST_CHECK(srv_tl_has_obj0(&g_srv, 1));

        moq_msf_media_timeline_record_t recs[8];
        int n = srv_tl_decode_obj0(&g_srv, 1, recs, 8);
        MOQ_TEST_CHECK_EQ_INT(n, 2);
        if (n == 2) {
            MOQ_TEST_CHECK_EQ_U64(recs[0].wallclock_ms, 0);   /* VOD => 0 */
            MOQ_TEST_CHECK_EQ_U64(recs[1].wallclock_ms, 0);
            MOQ_TEST_CHECK_EQ_U64(recs[1].media_time_ms, 2002);
        }
        MOQ_TEST_CHECK(!moq_media_sender_is_fatal(s));
        moq_media_sender_destroy(s);
        moq_pq_threaded_stop(srv);
        moq_pq_threaded_destroy(srv);
    }

    /* == demand visibility (§7.2): join/left callbacks + queries ========= *
     * 1. ready + catalog-only subscriber => has_media_subscriber is false (4).
     * 2. media "v" subscribe => join callback (v, count 1), queries flip true.
     * 3. queued-before-demand media drains once "v" joins (5).
     * 4. "v" unsubscribe => left callback (v, count 0), queries return false. */
    {
        int port = 0;
        memset(&g_srv, 0, sizeof(g_srv));
        memset(&g_demand, 0, sizeof(g_demand));
        atomic_store(&g_srv.no_subscribe, true);        /* catalog-only to start; gate "v" */
        moq_pq_threaded_t *srv = start_server(cert, key, &g_srv, &port);
        MOQ_TEST_CHECK(srv != NULL);
        if (!srv) return 1;
        char url[64];
        moq_endpoint_cfg_t ec = ep_cfg(url, sizeof(url), port);
        moq_bytes_t parts[2];
        moq_media_sender_cfg_t cfg;
        fill_cfg(&cfg, parts);
        cfg.endpoint = &ec;
        moq_media_sender_callbacks_init_sized(&cfg.callbacks,
                                              sizeof(cfg.callbacks));
        cfg.callbacks.ctx = &g_demand;
        cfg.callbacks.on_subscriber_joined = demand_on_join;
        cfg.callbacks.on_subscriber_left = demand_on_left;
        moq_media_sender_t *s = NULL;
        MOQ_TEST_CHECK_EQ_INT((int)moq_media_sender_create(&cfg, &s),
                              (int)MOQ_OK);
        moq_media_track_t *v = NULL;
        add_video_track(s, &v);

        MOQ_TEST_CHECK(wait_ready(s, 300));
        MOQ_TEST_CHECK(moq_media_sender_is_ready(s));
        /* Let the peer subscribe + fetch the catalog (no media sub yet). */
        for (int i = 0; i < 60 && !g_srv.cat_subscribed; i++) usleep(50000);
        /* (1)+(4): ready, catalog subscribed, but no media demand. */
        MOQ_TEST_CHECK(!moq_media_sender_has_media_subscriber(s));
        MOQ_TEST_CHECK(!moq_media_sender_track_has_subscriber(s, v));
        MOQ_TEST_CHECK_EQ_U64(moq_media_sender_track_subscriptions(s, v), 0);
        MOQ_TEST_CHECK(atomic_load(&g_demand.joins) == 0);

        /* (3) queue a GOP BEFORE any media subscriber exists. */
        for (int i = 0; i < 3; i++) {
            moq_rcbuf_t *b = mkbuf(16, (uint8_t)i);
            moq_media_send_object_t o = mkobj(b, i == 0, i == 0, i == 2);
            o.presentation_time_us = (uint64_t)(i + 1) * 1000u;
            moq_result_t rc = moq_media_sender_write(s, v, &o);
            if (rc != MOQ_OK) moq_rcbuf_decref(b);
            MOQ_TEST_CHECK_EQ_INT((int)rc, (int)MOQ_OK);
        }

        /* (2) allow the peer to subscribe "v": demand appears. */
        atomic_store(&g_srv.no_subscribe, false);
        for (int i = 0; i < 200 && atomic_load(&g_demand.joins) == 0; i++)
            usleep(50000);
        MOQ_TEST_CHECK(atomic_load(&g_demand.joins) == 1);
        MOQ_TEST_CHECK(g_demand.last_join_track == v);   /* exact media handle */
        MOQ_TEST_CHECK_EQ_INT(atomic_load(&g_demand.last_join_count), 1);
        MOQ_TEST_CHECK(moq_media_sender_has_media_subscriber(s));
        MOQ_TEST_CHECK(moq_media_sender_track_has_subscriber(s, v));
        MOQ_TEST_CHECK_EQ_U64(moq_media_sender_track_subscriptions(s, v), 1);

        /* (3) the pre-demand GOP now drains to the subscriber. */
        for (int i = 0; i < 200 && srv_count(&g_srv) < 3; i++) usleep(50000);
        MOQ_TEST_CHECK(srv_count(&g_srv) >= 3);

        /* (4) the peer unsubscribes "v": demand goes away. */
        atomic_store(&g_srv.unsub_v_request, true);
        for (int i = 0; i < 200 && atomic_load(&g_demand.leaves) == 0; i++)
            usleep(50000);
        MOQ_TEST_CHECK(atomic_load(&g_demand.leaves) == 1);
        MOQ_TEST_CHECK(g_demand.last_left_track == v);
        MOQ_TEST_CHECK_EQ_INT(atomic_load(&g_demand.last_left_count), 0);
        MOQ_TEST_CHECK(!moq_media_sender_has_media_subscriber(s));
        MOQ_TEST_CHECK_EQ_U64(moq_media_sender_track_subscriptions(s, v), 0);
        MOQ_TEST_CHECK(!moq_media_sender_is_fatal(s));

        moq_media_sender_destroy(s);
        moq_pq_threaded_stop(srv);
        moq_pq_threaded_destroy(srv);
    }

    /* == demand: subscription cleared WITHOUT an UNSUBSCRIBE (local finish) = *
     * convert_to_vod finishes active subscribers (Track Ended via
     * moq_pub_finish_subscribers) -- the publisher clears the slot WITHOUT a
     * left callback (the gap the old increment/decrement mirror missed). Demand
     * is reconciled by polling the authoritative count, so has_media_subscriber
     * must still drop and the service left callback still fire. */
    {
        int port = 0;
        memset(&g_srv, 0, sizeof(g_srv));
        memset(&g_demand, 0, sizeof(g_demand));
        moq_pq_threaded_t *srv = start_server(cert, key, &g_srv, &port);
        MOQ_TEST_CHECK(srv != NULL);
        if (!srv) return 1;
        char url[64];
        moq_endpoint_cfg_t ec = ep_cfg(url, sizeof(url), port);
        moq_bytes_t parts[2];
        moq_media_sender_cfg_t cfg;
        fill_cfg(&cfg, parts);
        cfg.endpoint = &ec;
        moq_media_sender_callbacks_init_sized(&cfg.callbacks,
                                              sizeof(cfg.callbacks));
        cfg.callbacks.ctx = &g_demand;
        cfg.callbacks.on_subscriber_joined = demand_on_join;
        cfg.callbacks.on_subscriber_left = demand_on_left;
        moq_media_sender_t *s = NULL;
        MOQ_TEST_CHECK_EQ_INT((int)moq_media_sender_create(&cfg, &s),
                              (int)MOQ_OK);
        moq_media_track_t *v = NULL;
        add_video_track(s, &v);
        MOQ_TEST_CHECK(wait_ready(s, 300));

        /* The peer subscribes "v" (default). */
        for (int i = 0; i < 200 && atomic_load(&g_demand.joins) == 0; i++)
            usleep(50000);
        MOQ_TEST_CHECK(atomic_load(&g_demand.joins) == 1);
        MOQ_TEST_CHECK(moq_media_sender_has_media_subscriber(s));

        /* Finish the subscriber with no UNSUBSCRIBE: resync must see the drop. */
        moq_media_vod_track_t item = { .track = v, .duration_ms = 5000 };
        MOQ_TEST_CHECK_EQ_INT(
            (int)moq_media_sender_convert_to_vod(s, &item, 1), (int)MOQ_OK);
        for (int i = 0; i < 200 && atomic_load(&g_demand.leaves) == 0; i++)
            usleep(50000);
        MOQ_TEST_CHECK(atomic_load(&g_demand.leaves) == 1);
        MOQ_TEST_CHECK(g_demand.last_left_track == v);
        MOQ_TEST_CHECK_EQ_INT(atomic_load(&g_demand.last_left_count), 0);
        MOQ_TEST_CHECK(!moq_media_sender_has_media_subscriber(s));
        MOQ_TEST_CHECK_EQ_U64(moq_media_sender_track_subscriptions(s, v), 0);

        moq_media_sender_destroy(s);
        moq_pq_threaded_stop(srv);
        moq_pq_threaded_destroy(srv);
    }

    /* == demand visibility: ABI -- old/zero callbacks still work ========== *
     * (a) a caller built before `callbacks` sets struct_size to the
     *     pre-callbacks prefix; create accepts it (callbacks absent).
     * (b) a caller with the full outer cfg but callbacks.struct_size == 0 is
     *     treated as no callbacks (prefix-safe nested copy).
     * Each variant uses its own server (fresh server state). */
    {
        int port = 0;
        memset(&g_srv, 0, sizeof(g_srv));
        atomic_store(&g_srv.no_subscribe, true);
        moq_pq_threaded_t *srv = start_server(cert, key, &g_srv, &port);
        MOQ_TEST_CHECK(srv != NULL);
        if (!srv) return 1;
        char url[64];
        moq_endpoint_cfg_t ec = ep_cfg(url, sizeof(url), port);
        moq_bytes_t parts[2];
        moq_media_sender_cfg_t cfg;
        fill_cfg(&cfg, parts);
        cfg.endpoint = &ec;
        /* (a) Simulate an older caller whose struct predates `callbacks`. */
        cfg.struct_size = (uint32_t)offsetof(moq_media_sender_cfg_t, callbacks);
        moq_media_sender_t *s = NULL;
        MOQ_TEST_CHECK_EQ_INT((int)moq_media_sender_create(&cfg, &s),
                              (int)MOQ_OK);
        if (s) {
            moq_media_track_t *v = NULL;
            add_video_track(s, &v);
            MOQ_TEST_CHECK(wait_ready(s, 300));
            MOQ_TEST_CHECK(!moq_media_sender_has_media_subscriber(s));
            MOQ_TEST_CHECK_EQ_U64(
                moq_media_sender_track_subscriptions(s, v), 0);
            moq_media_sender_destroy(s);
        }
        moq_pq_threaded_stop(srv);
        moq_pq_threaded_destroy(srv);
    }
    {
        int port = 0;
        memset(&g_srv, 0, sizeof(g_srv));
        atomic_store(&g_srv.no_subscribe, true);
        moq_pq_threaded_t *srv = start_server(cert, key, &g_srv, &port);
        MOQ_TEST_CHECK(srv != NULL);
        if (!srv) return 1;
        char url[64];
        moq_endpoint_cfg_t ec = ep_cfg(url, sizeof(url), port);
        moq_bytes_t parts[2];
        moq_media_sender_cfg_t cfg;
        fill_cfg(&cfg, parts);
        cfg.endpoint = &ec;
        /* (b) full outer cfg, callbacks.struct_size == 0 -> no callbacks. */
        memset(&cfg.callbacks, 0, sizeof(cfg.callbacks));
        moq_media_sender_t *s = NULL;
        MOQ_TEST_CHECK_EQ_INT((int)moq_media_sender_create(&cfg, &s),
                              (int)MOQ_OK);
        if (s) {
            MOQ_TEST_CHECK(wait_ready(s, 300));
            MOQ_TEST_CHECK(!moq_media_sender_has_media_subscriber(s));
            moq_media_sender_destroy(s);
        }
        moq_pq_threaded_stop(srv);
        moq_pq_threaded_destroy(srv);
    }

    /* == demand: graceful subscriber CONNECTION_CLOSE (no UNSUBSCRIBE) ==== *
     * The subscriber sends GOAWAY and, after a short bounded drain
     * (goaway_timeout_us), force-closes the transport -- the publisher observes
     * SESSION_CLOSED PROMPTLY (no QUIC idle-timeout wait). Demand resync must
     * drop to 0 and fire on_subscriber_left once. Deterministic: a few pump
     * cycles + ~50ms drain, no idle-timeout sleep. */
    {
        int port = 0;
        memset(&g_srv, 0, sizeof(g_srv));
        memset(&g_demand, 0, sizeof(g_demand));
        g_srv.goaway_timeout_us = 50000;   /* 50ms bounded GOAWAY drain */
        moq_pq_threaded_t *srv = start_server(cert, key, &g_srv, &port);
        MOQ_TEST_CHECK(srv != NULL);
        if (!srv) return 1;
        char url[64];
        moq_endpoint_cfg_t ec = ep_cfg(url, sizeof(url), port);
        moq_bytes_t parts[2];
        moq_media_sender_cfg_t cfg;
        fill_cfg(&cfg, parts);
        cfg.endpoint = &ec;
        moq_media_sender_callbacks_init_sized(&cfg.callbacks,
                                              sizeof(cfg.callbacks));
        cfg.callbacks.ctx = &g_demand;
        cfg.callbacks.on_subscriber_joined = demand_on_join;
        cfg.callbacks.on_subscriber_left = demand_on_left;
        moq_media_sender_t *s = NULL;
        MOQ_TEST_CHECK_EQ_INT((int)moq_media_sender_create(&cfg, &s),
                              (int)MOQ_OK);
        moq_media_track_t *v = NULL;
        add_video_track(s, &v);
        MOQ_TEST_CHECK(wait_ready(s, 300));

        /* Peer subscribes "v". */
        for (int i = 0; i < 200 && atomic_load(&g_demand.joins) == 0; i++)
            usleep(50000);
        MOQ_TEST_CHECK(atomic_load(&g_demand.joins) == 1);
        MOQ_TEST_CHECK(moq_media_sender_has_media_subscriber(s));

        /* Peer gracefully closes (GOAWAY + 50ms bounded drain). The poll exits
         * the instant `left` fires (~tens of ms after the drain); its 6s ceiling
         * (120 * 50ms) is only a backstop -- if this needed the QUIC idle
         * timeout instead, it would take ~29s. */
        atomic_store(&g_srv.goaway_request, true);
        for (int i = 0; i < 120 && atomic_load(&g_demand.leaves) == 0; i++) {
            moq_pq_threaded_wake(srv);   /* nudge the idle server pump to GOAWAY */
            usleep(50000);
        }
        MOQ_TEST_CHECK(atomic_load(&g_srv.goaway_sent));  /* GOAWAY path exercised */
        MOQ_TEST_CHECK(atomic_load(&g_demand.leaves) == 1);
        MOQ_TEST_CHECK(g_demand.last_left_track == v);
        MOQ_TEST_CHECK_EQ_INT(atomic_load(&g_demand.last_left_count), 0);
        MOQ_TEST_CHECK(!moq_media_sender_has_media_subscriber(s));
        MOQ_TEST_CHECK_EQ_U64(moq_media_sender_track_subscriptions(s, v), 0);

        moq_media_sender_destroy(s);
        moq_pq_threaded_stop(srv);
        moq_pq_threaded_destroy(srv);
    }

    /* == on_closed fires for an endpoint-level connect failure ========= *
     * TLS certificate verification failure: insecure_skip_verify=false
     * against the loopback server's self-signed cert. The handshake fails
     * fatally with NO session ever established, so the publisher was never
     * created and its callbacks cannot surface the death -- only the sender
     * hook's endpoint-terminal check can. Before that check existed, a
     * callbacks-only app never learned the sender was dead (only the
     * polling queries saw endpoint state) and waited on on_ready forever.
     * Cert-verify (not ALPN mismatch) is the failure vector on purpose: it
     * needs the full first round trip, so create()+attach (microseconds)
     * reliably completes BEFORE the failure lands and the hook path -- not
     * the synchronous attach-gate path -- is what gets exercised. */
    {
        int port = 0;
        memset(&g_srv, 0, sizeof(g_srv));
        moq_pq_threaded_t *srv = start_server(cert, key, &g_srv, &port);
        MOQ_TEST_CHECK(srv != NULL);
        if (!srv) return 1;

        char url[64];
        moq_endpoint_cfg_t ec = ep_cfg(url, sizeof(url), port);
        ec.insecure_skip_verify = false;   /* real verification: must fail */

        moq_bytes_t parts[2];
        moq_media_sender_cfg_t cfg;
        fill_cfg(&cfg, parts);
        cfg.endpoint = &ec;
        memset(&g_life, 0, sizeof(g_life));
        moq_media_sender_callbacks_init_sized(&cfg.callbacks,
                                              sizeof(cfg.callbacks));
        cfg.callbacks.ctx = &g_life;
        cfg.callbacks.on_ready = life_on_ready;
        cfg.callbacks.on_closed = life_on_closed;

        /* If the failure ever beats create() (attach gate -> MOQ_ERR_CLOSED,
         * a polling-visible outcome, also correct), don't fail the test --
         * but the expected path is create() OK + on_closed from the hook. */
        moq_media_sender_t *s = NULL;
        moq_result_t crc = moq_media_sender_create(&cfg, &s);
        if (crc == MOQ_OK) {
            /* The handshake failure is quick; the 10s ceiling is a backstop. */
            for (int i = 0; i < 200 && atomic_load(&g_life.closed_calls) == 0;
                 i++)
                usleep(50000);
            MOQ_TEST_CHECK_EQ_INT(atomic_load(&g_life.closed_calls), 1);
            MOQ_TEST_CHECK(g_life.closed_is_fatal);
            MOQ_TEST_CHECK_EQ_INT(atomic_load(&g_life.ready_calls), 0);
            /* The callback agrees with the polling queries. */
            MOQ_TEST_CHECK(moq_media_sender_is_fatal(s));
            MOQ_TEST_CHECK(moq_media_sender_is_closed(s));
            moq_media_sender_destroy(s);
        } else {
            MOQ_TEST_CHECK_EQ_INT((int)crc, (int)MOQ_ERR_CLOSED);
            MOQ_TEST_CHECK(s == NULL);
            printf("note: connect failure preempted create(); "
                   "hook path not exercised this run\n");
        }
        moq_pq_threaded_stop(srv);
        moq_pq_threaded_destroy(srv);
        MOQ_TEST_PASS("media_sender.on_closed_connect_failure");
    }

    /* == App event timeline: one record per Group, verbatim (MSF 8) ===== *
     * Each record of an add_event_track timeline is Object 0 of a Group of
     * its own, the Group ended with it; the Groups are consecutive from the
     * media track's open Group, and the payload is the app's bytes. */
    {
        static const char *recs[3] = {
            "[{\"M\":1000,\"data\":{\"n\":1}}]",
            "[{\"M\":2000,\"data\":{\"n\":2}}]",
            "[{\"M\":3000,\"data\":{\"n\":3}}]",
        };
        int port = 0;
        memset(&g_srv, 0, sizeof(g_srv));
        g_srv.want_ev = true;
        moq_pq_threaded_t *srv = start_server(cert, key, &g_srv, &port);
        MOQ_TEST_CHECK(srv != NULL);
        if (!srv) return 1;
        char url[64];
        moq_endpoint_cfg_t ec = ep_cfg(url, sizeof(url), port);
        moq_bytes_t parts[2];
        moq_media_sender_cfg_t cfg;
        fill_cfg(&cfg, parts);
        cfg.endpoint = &ec;
        cfg.catalog_revision = MOQ_MSF_REVISION_02;
        moq_media_sender_t *s = NULL;
        MOQ_TEST_CHECK_EQ_INT((int)moq_media_sender_create(&cfg, &s), (int)MOQ_OK);
        moq_media_track_t *v = NULL, *ev = NULL;
        add_video_track_msf02(s, &v);
        add_event_track(s, v, 0, &ev);
        MOQ_TEST_CHECK(wait_ready(s, 300));

        /* Media first, so the event Groups start at the open media Group. */
        moq_rcbuf_t *b = mkbuf(16, 0);
        moq_media_send_object_t o = mkobj(b, true, true, false);
        MOQ_TEST_CHECK_EQ_INT((int)sap_write(s, v, &o), (int)MOQ_OK);
        for (int i = 0; i < 200 && srv_count(&g_srv) < 1; i++) usleep(50000);
        for (int i = 0; i < 3; i++)
            MOQ_TEST_CHECK_EQ_INT((int)ev_write(s, ev, recs[i]), (int)MOQ_OK);

        for (int i = 0; i < 200 && srv_ev_count(&g_srv) < 3; i++)
            usleep(50000);
        MOQ_TEST_CHECK_EQ_INT(srv_ev_count(&g_srv), 3);
        pthread_mutex_lock(&g_srv.mu);
        uint64_t g0 = g_srv.evs[0].group;
        int eog = g_srv.ev_eog;
        pthread_mutex_unlock(&g_srv.mu);
        MOQ_TEST_CHECK_EQ_U64(g0, 0);   /* the media track's open Group */
        for (int i = 0; i < 3; i++)
            MOQ_TEST_CHECK(srv_ev_is(&g_srv, i, g0 + (uint64_t)i, recs[i]));
        MOQ_TEST_CHECK_EQ_INT(eog, 3);
        moq_media_sender_destroy(s);
        moq_pq_threaded_stop(srv);
        moq_pq_threaded_destroy(srv);
        MOQ_TEST_PASS("media_sender.event_track_records");
    }

    /* == App event timeline: history for a late subscriber ============= *
     * Records written with no demand are kept, the oldest dropped past
     * `history`, and go out when the track is subscribed. */
    {
        static const char *recs[3] = {
            "[{\"M\":1000,\"data\":{\"n\":1}}]",
            "[{\"M\":2000,\"data\":{\"n\":2}}]",
            "[{\"M\":3000,\"data\":{\"n\":3}}]",
        };
        int port = 0;
        memset(&g_srv, 0, sizeof(g_srv));
        g_srv.want_ev = true;
        g_srv.ev_subscribe_after = 2;   /* after two "v" Objects */
        moq_pq_threaded_t *srv = start_server(cert, key, &g_srv, &port);
        MOQ_TEST_CHECK(srv != NULL);
        if (!srv) return 1;
        char url[64];
        moq_endpoint_cfg_t ec = ep_cfg(url, sizeof(url), port);
        moq_bytes_t parts[2];
        moq_media_sender_cfg_t cfg;
        fill_cfg(&cfg, parts);
        cfg.endpoint = &ec;
        cfg.catalog_revision = MOQ_MSF_REVISION_02;
        moq_media_sender_t *s = NULL;
        MOQ_TEST_CHECK_EQ_INT((int)moq_media_sender_create(&cfg, &s), (int)MOQ_OK);
        moq_media_track_t *v = NULL, *ev = NULL;
        add_video_track_msf02(s, &v);
        add_event_track(s, v, 2, &ev);   /* keep two */
        MOQ_TEST_CHECK(wait_ready(s, 300));

        for (int i = 0; i < 3; i++)
            MOQ_TEST_CHECK_EQ_INT((int)ev_write(s, ev, recs[i]), (int)MOQ_OK);
        moq_rcbuf_t *b = mkbuf(16, 0);
        moq_media_send_object_t o = mkobj(b, true, true, false);
        MOQ_TEST_CHECK_EQ_INT((int)sap_write(s, v, &o), (int)MOQ_OK);
        b = mkbuf(16, 1);
        o = mkobj(b, false, false, false);
        MOQ_TEST_CHECK_EQ_INT((int)sap_write(s, v, &o), (int)MOQ_OK);

        for (int i = 0; i < 200 && srv_ev_count(&g_srv) < 2; i++)
            usleep(50000);
        for (int i = 0; i < 4; i++) usleep(50000);   /* nothing else comes */
        MOQ_TEST_CHECK_EQ_INT(srv_ev_count(&g_srv), 2);
        pthread_mutex_lock(&g_srv.mu);
        uint64_t g0 = g_srv.evs[0].group;
        pthread_mutex_unlock(&g_srv.mu);
        MOQ_TEST_CHECK(srv_ev_is(&g_srv, 0, g0, recs[1]));
        MOQ_TEST_CHECK(srv_ev_is(&g_srv, 1, g0 + 1, recs[2]));
        moq_media_sender_destroy(s);
        moq_pq_threaded_stop(srv);
        moq_pq_threaded_destroy(srv);
        MOQ_TEST_PASS("media_sender.event_track_history");
    }

    MOQ_TEST_PASS("media_sender");
    return failures != 0;
}
