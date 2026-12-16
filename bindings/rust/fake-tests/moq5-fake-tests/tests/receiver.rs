//! Receiver rows: configuration mapping through the sized presets, track
//! events with every stamped field, replacements naming both handles,
//! description snapshots with their generation, init source, extension
//! records and encryption fields, owned objects and their release (whole or within a
//! charge), draft-22 metadata, the stream-terminal lane, timeline records,
//! subscriptions with locations and fills, fill cancellation, state, content
//! protection, the receiver's information and the stamped statistics.

use std::ffi::c_void;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use moq5::cmaf::CmafSample;
use moq5::{
    CompanionProfile, DeliveryOrigin, Endpoint, EndpointConfig, Error, FillError, FillOptions,
    FillReason, GroupOrder, InitSource, Location, LocationFilter, LocmafVersion, MediaType,
    Mpeg2tsKeys, Mpeg2tsMode, Mpeg2tsTimestampMode, MsfRevision, Namespace, ObjectStatus,
    OverflowPolicy, Packaging, ParseDropClass, PollWithin, Receiver, ReceiverConfig, SapType,
    StartMode, StreamTerminalKind, SubscribeOptions, TimeDomain, TimeMode, Track, TrackEventKind,
    TrackExtension, TrackState, Version, WaitResult,
};
use moq5_fake_tests as fake;
use moq5_fake_tests::{sys, Suite};

fn connect(s: &Suite) -> Endpoint {
    let endpoint = Endpoint::connect(&EndpointConfig::new("moqt://relay:4433"))
        .expect("the provider accepts the connect");
    s.take_log();
    endpoint
}

fn namespace() -> Namespace {
    Namespace::parse("live/demo").expect("a two-part namespace parses")
}

fn attach(s: &Suite, endpoint: &Endpoint) -> Receiver {
    let receiver = Receiver::attach(
        endpoint,
        &ReceiverConfig::live(namespace()).auto_subscribe(false),
    )
    .expect("the provider accepts the receiver attach");
    s.take_log();
    receiver
}

fn raw_track(receiver: &Receiver, index: usize) -> *mut sys::moq_media_track_t {
    // SAFETY: a live receiver of the provider.
    unsafe { fake::moq5_fake_receiver_track(receiver.as_ptr(), index) }
}

fn push_event(event: sys::moq_media_track_event_t) {
    // SAFETY: the provider copies the record.
    unsafe { fake::moq5_fake_push_track_event(&event) }
}

fn raw_event(receiver: &Receiver, kind: u32, index: usize) -> sys::moq_media_track_event_t {
    sys::moq_media_track_event_t {
        kind,
        track: raw_track(receiver, index),
        ..Default::default()
    }
}

/// The handle the receiver reports for the provider's track `index`.
fn track(receiver: &Receiver, index: usize) -> Track {
    push_event(raw_event(receiver, sys::MOQ_MEDIA_TRACK_ADDED, index));
    receiver
        .poll_track()
        .expect("poll_track on a live receiver")
        .expect("the pushed event is pollable")
        .track()
        .expect("the Added event names its track")
}

static NAME: &[u8] = b"video";
static CODEC: &[u8] = b"avc1.42e01e";
static CMAF: &[u8] = b"cmaf";
static LABEL: &[u8] = b"Main";
static INIT: &[u8] = &[0, 0, 0, 8, b'f', b't', b'y', b'p'];
static CONFIG: &[u8] = &[1, 2, 3];
static REF_ID: &[u8] = b"cp0";
static DEP: &[u8] = b"video";
/// Spans over statics, for records the provider retains by pointer.
struct Spans<const N: usize>([sys::moq_bytes_t; N]);

// SAFETY: the spans point at immutable statics.
unsafe impl<const N: usize> Sync for Spans<N> {}

static REFS: Spans<1> = Spans([sys::moq_bytes_t {
    data: REF_ID.as_ptr(),
    len: 3,
}]);
static DEPS: Spans<1> = Spans([sys::moq_bytes_t {
    data: DEP.as_ptr(),
    len: 5,
}]);
/// A parsed CMAF record the provider retains by pointer, stamped as given.
struct Record(sys::moq_cmaf_init_info_t);
// SAFETY: the record and its span point at immutable statics.
unsafe impl Sync for Record {}

const fn cmaf_record(stamp: usize) -> Record {
    // SAFETY: the record is plain data; all-zero is its initialized state.
    let mut record: sys::moq_cmaf_init_info_t = unsafe { std::mem::zeroed() };
    record.struct_size = stamp as u32;
    record.codec_kind = sys::MOQ_CMAF_CODEC_AVC;
    record.timescale = 90000;
    record.codec_config = sys::moq_bytes_t {
        data: CONFIG.as_ptr(),
        len: CONFIG.len(),
    };
    record.sample_entry = u32::from_be_bytes(*b"avc3");
    Record(record)
}
static CMAF_RECORD: Record = cmaf_record(std::mem::size_of::<sys::moq_cmaf_init_info_t>());

/// A parsed record in an allocation of exactly its stamped size, so a read
/// past the stamp leaves the allocation: the provider's sanitizer run checks
/// the binding's copy against it. A stamp larger than this crate's record
/// (a newer library's) is backed by 0xEE past the record's bytes.
struct StampedRecord {
    bytes: *mut u8,
    layout: std::alloc::Layout,
}

impl StampedRecord {
    fn new(mut record: sys::moq_cmaf_init_info_t, stamp: usize) -> StampedRecord {
        let layout = std::alloc::Layout::from_size_align(
            stamp,
            std::mem::align_of::<sys::moq_cmaf_init_info_t>(),
        )
        .expect("a record layout");
        record.struct_size = u32::try_from(stamp).expect("a record size fits u32");
        // SAFETY: every stamp used here is nonzero.
        let bytes = unsafe { std::alloc::alloc(layout) };
        assert!(!bytes.is_null(), "the record allocation succeeds");
        let n = stamp.min(std::mem::size_of_val(&record));
        // SAFETY: `bytes` holds `stamp` bytes and `record` at least `n`; the
        // two are disjoint and n <= stamp.
        unsafe {
            std::ptr::copy_nonoverlapping(std::ptr::addr_of!(record).cast::<u8>(), bytes, n);
            bytes.add(n).write_bytes(0xEE, stamp - n);
        }
        StampedRecord { bytes, layout }
    }

    fn as_ptr(&self) -> *const sys::moq_cmaf_init_info_t {
        self.bytes.cast()
    }
}

impl Drop for StampedRecord {
    fn drop(&mut self) {
        // SAFETY: allocated in `new` with this layout.
        unsafe { std::alloc::dealloc(self.bytes, self.layout) }
    }
}

fn raw_description(is_live: bool) -> sys::moq_media_track_desc_t {
    let mut description = sys::moq_media_track_desc_t {
        struct_size: std::mem::size_of::<sys::moq_media_track_desc_t>() as u32,
        name: fake::span(NAME),
        codec: fake::span(CODEC),
        label: fake::span(LABEL),
        info: sys::moq_media_track_info_t {
            struct_size: std::mem::size_of::<sys::moq_media_track_info_t>() as u32,
            media_type: sys::MOQ_MEDIA_TYPE_VIDEO,
            packaging: sys::MOQ_MEDIA_PACKAGING_CMAF,
            timescale: 90000,
            transport_version: 22,
        },
        codec_config: fake::span(CONFIG),
        init_data: fake::span(INIT),
        cmaf: &CMAF_RECORD.0,
        has_width: true,
        width: 1920,
        has_height: true,
        height: 1080,
        has_framerate: true,
        framerate_millis: 30000,
        has_bitrate: true,
        bitrate: 2_000_000,
        has_max_grp_sap: true,
        max_grp_sap: 1,
        content_protection_ref_ids: REFS.0.as_ptr(),
        content_protection_ref_id_count: 1,
        packaging: fake::span(CMAF),
        depends: DEPS.0.as_ptr(),
        depends_count: 1,
        has_template: true,
        is_live,
        has_alt_group: true,
        alt_group: -2,
        has_render_group: true,
        render_group: 0,
        has_label: true,
        init_property_type: 0x0d,
        init_source: sys::MOQ_MEDIA_INIT_SOURCE_TRACK_PROPERTY,
        config_generation: 2,
        ..Default::default()
    };
    description.template_.start_media_ms = 10;
    description.template_.delta_group = 1;
    if !is_live {
        description.has_track_duration = true;
        description.track_duration_ms = 777;
    }
    description
}

fn set_description(receiver: &Receiver, index: usize, description: &sys::moq_media_track_desc_t) {
    // SAFETY: the provider copies the record; the spans point at statics.
    unsafe { fake::moq5_fake_set_track_desc(receiver.as_ptr(), index, description) }
}

#[test]
fn attach_maps_the_presets_and_every_field() {
    let s = fake::suite();
    let endpoint = connect(&s);
    let receiver = Receiver::attach(&endpoint, &ReceiverConfig::live(namespace()))
        .expect("the provider accepts the receiver attach");
    let line_text = fake::line(&s.take_log(), "receiver_attach ");
    assert_eq!(fake::field(&line_text, "ns"), "live/demo");
    assert_eq!(fake::field(&line_text, "catalog"), "");
    assert_eq!(
        fake::field(&line_text, "policy"),
        sys::MOQ_MEDIA_OVERFLOW_DROP_TO_KEYFRAME.to_string()
    );
    assert_eq!(fake::field(&line_text, "time_mode"), "0");
    assert_eq!(fake::field(&line_text, "max_objects"), "0");
    assert_eq!(fake::field(&line_text, "max_bytes"), "0");
    assert_eq!(fake::field(&line_text, "max_events"), "0");
    assert_eq!(
        fake::field(&line_text, "mpeg2ts"),
        "0/0/0/0",
        "left at the initializer's defaults"
    );
    assert_eq!(
        fake::field(&line_text, "companion"),
        sys::MOQ_MEDIA_COMPANION_AUTO.to_string()
    );
    assert_eq!(fake::field(&line_text, "terminals"), "off");
    assert_eq!(
        fake::field(&line_text, "struct_size"),
        std::mem::size_of::<sys::moq_media_receiver_cfg_t>().to_string()
    );
    drop(receiver);
    s.take_log();
    let receiver = Receiver::attach(
        &endpoint,
        &ReceiverConfig::flow_control(namespace())
            .catalog_track("cat")
            .auto_subscribe(true)
            .time_mode(TimeMode::SharedEpoch)
            .queue_limits(64, 1 << 20)
            .max_track_events(16)
            .companion_profile(CompanionProfile::LegacyMsf01Loc01)
            .stream_terminals(8),
    )
    .expect("the provider accepts the receiver attach");
    let line_text = fake::line(&s.take_log(), "receiver_attach ");
    assert_eq!(fake::field(&line_text, "catalog"), "cat");
    assert_eq!(fake::field(&line_text, "auto"), "1");
    assert_eq!(
        fake::field(&line_text, "time_mode"),
        sys::MOQ_MEDIA_TIME_SHARED_EPOCH.to_string()
    );
    assert_eq!(
        fake::field(&line_text, "policy"),
        sys::MOQ_MEDIA_OVERFLOW_FLOW_CONTROL.to_string()
    );
    assert_eq!(fake::field(&line_text, "max_objects"), "64");
    assert_eq!(
        fake::field(&line_text, "max_bytes"),
        (1u64 << 20).to_string()
    );
    assert_eq!(fake::field(&line_text, "max_events"), "16");
    assert_eq!(
        fake::field(&line_text, "companion"),
        sys::MOQ_MEDIA_COMPANION_LEGACY_MSF01_LOC01.to_string()
    );
    assert_eq!(
        fake::field(&line_text, "terminals"),
        "on:8",
        "the lane's two settings travel together"
    );
    drop(receiver);
    s.set(
        "receiver_attach_result",
        i64::from(sys::MOQ_ERR_WRONG_STATE),
    );
    assert_eq!(
        Receiver::attach(&endpoint, &ReceiverConfig::live(namespace())).err(),
        Some(Error::WRONG_STATE)
    );
}

#[test]
fn events_carry_every_stamped_field() {
    let s = fake::suite();
    let endpoint = connect(&s);
    let receiver = attach(&s, &endpoint);
    assert_eq!(
        receiver
            .poll_track()
            .expect("poll_track on a live receiver")
            .map(|e| e.kind()),
        None
    );

    push_event(sys::moq_media_track_event_t {
        kind: sys::MOQ_MEDIA_CATALOG_READY,
        ..Default::default()
    });
    let event = receiver
        .poll_track()
        .expect("poll_track on a live receiver")
        .expect("the pushed event is pollable");
    assert_eq!(event.kind(), TrackEventKind::CatalogReady);
    assert_eq!(event.track(), None);
    assert!(event
        .description()
        .expect("the event's description copies")
        .is_none());
    assert_eq!(event.largest(), None);
    assert_eq!(event.done_status(), None);
    assert_eq!(event.config_generation(), 0);

    let mut update = raw_event(&receiver, sys::MOQ_MEDIA_TRACK_UPDATE_OK, 0);
    update.has_largest = true;
    update.largest_group = 5;
    update.largest_object = 6;
    update.has_expires = true;
    update.expires_ms = 7;
    push_event(update);
    let event = receiver
        .poll_track()
        .expect("poll_track on a live receiver")
        .expect("the pushed event is pollable");
    assert_eq!(event.kind(), TrackEventKind::UpdateOk);
    assert_eq!(
        event.largest(),
        Some(Location {
            group_id: 5,
            object_id: 6
        })
    );
    assert_eq!(event.expires_ms(), Some(7));
    assert_eq!(
        event.track().expect("the event names its track").as_ptr(),
        raw_track(&receiver, 0)
    );

    let mut parse_drop = raw_event(&receiver, sys::MOQ_MEDIA_TRACK_PARSE_DROP, 1);
    parse_drop.parse_drop_class = sys::MOQ_MEDIA_PARSE_DROP_SAP;
    parse_drop.parse_drops_total = 9;
    parse_drop.parse_drops_delta = 2;
    push_event(parse_drop);
    let event = receiver
        .poll_track()
        .expect("poll_track on a live receiver")
        .expect("the pushed event is pollable");
    assert_eq!(event.kind(), TrackEventKind::ParseDrop);
    let drop = event
        .parse_drop()
        .expect("a ParseDrop event reports its drop");
    assert_eq!(drop.class, ParseDropClass::Sap);
    assert_eq!((drop.total, drop.delta), (9, 2));

    let mut local_failure = raw_event(&receiver, sys::MOQ_MEDIA_TRACK_LOCAL_FAILURE, 0);
    local_failure.local_result = sys::MOQ_ERR_NOMEM;
    push_event(local_failure);
    let event = receiver
        .poll_track()
        .expect("poll_track on a live receiver")
        .expect("the pushed event is pollable");
    assert_eq!(event.kind(), TrackEventKind::LocalFailure);
    assert_eq!(event.local_result(), Some(Error::NOMEM));

    let mut fill_terminal = raw_event(&receiver, sys::MOQ_MEDIA_TRACK_FILL_TERMINAL, 0);
    fill_terminal.initiating_request_id = 0;
    fill_terminal.fill_reason = 3;
    fill_terminal.fill_error_domain = 1;
    fill_terminal.fill_error_code = 0;
    fill_terminal.fill_unreported_loss_causes = sys::MOQ_MEDIA_FILL_LOSS_UNKNOWN;
    fill_terminal.fill_unreported_loss_group = 4;
    fill_terminal.fill_unreported_loss_object = 1;
    push_event(fill_terminal);
    let event = receiver
        .poll_track()
        .expect("poll_track on a live receiver")
        .expect("the pushed event is pollable");
    assert_eq!(event.kind(), TrackEventKind::FillTerminal);
    let terminal = event
        .fill_terminal()
        .expect("a FillTerminal event reports its terminal");
    assert_eq!(terminal.initiating_request_id, 0, "zero is a valid ID");
    assert_eq!(terminal.reason, FillReason::LocalCancelled);
    assert_eq!(
        terminal.error,
        FillError::Stream(0),
        "a stream code of zero is still a failure"
    );
    let loss = event
        .fill_unreported_loss()
        .expect("the fill's unreported loss is stamped");
    assert_eq!(loss.causes, sys::MOQ_MEDIA_FILL_LOSS_UNKNOWN);
    assert_eq!(
        loss.start,
        Location {
            group_id: 4,
            object_id: 1
        }
    );
    assert_eq!(event.local_result(), None, "zero is none");

    let mut delivery_failure = raw_event(&receiver, sys::MOQ_MEDIA_TRACK_DELIVERY_LOCAL_FAILURE, 0);
    delivery_failure.delivery_origin = sys::MOQ_MEDIA_DELIVERY_FILL;
    delivery_failure.delivery_initiating_request_id = 42;
    delivery_failure.local_result = sys::MOQ_ERR_BUFFER;
    push_event(delivery_failure);
    let event = receiver
        .poll_track()
        .expect("poll_track on a live receiver")
        .expect("the pushed event is pollable");
    assert_eq!(event.kind(), TrackEventKind::DeliveryLocalFailure);
    assert_eq!(event.delivery_origin(), Some(DeliveryOrigin::Fill));
    assert_eq!(event.delivery_initiating_request_id(), Some(42));
    assert_eq!(event.local_result(), Some(Error::BUFFER));

    let mut ended = raw_event(&receiver, sys::MOQ_MEDIA_TRACK_ENDED, 0);
    ended.has_done_status = true;
    ended.done_status = 2;
    push_event(ended);
    let event = receiver
        .poll_track()
        .expect("poll_track on a live receiver")
        .expect("the pushed event is pollable");
    assert_eq!(event.kind(), TrackEventKind::Ended);
    assert_eq!(event.done_status(), Some(2));
    push_event(raw_event(&receiver, sys::MOQ_MEDIA_TRACK_ENDED, 0));
    assert_eq!(
        receiver
            .poll_track()
            .expect("poll_track on a live receiver")
            .expect("the pushed event is pollable")
            .done_status(),
        None
    );

    push_event(raw_event(
        &receiver,
        sys::MOQ_MEDIA_TRACK_UPDATE_LOCAL_FAILURE,
        0,
    ));
    assert_eq!(
        receiver
            .poll_track()
            .expect("poll_track on a live receiver")
            .expect("the pushed event is pollable")
            .kind(),
        TrackEventKind::UpdateLocalFailure
    );
    push_event(raw_event(&receiver, 77, 0));
    let event = receiver
        .poll_track()
        .expect("poll_track on a live receiver")
        .expect("the pushed event is pollable");
    assert_eq!(event.kind(), TrackEventKind::Other(77));
    assert_eq!(event.kind().code(), 77);
    assert!(format!("{event:?}").starts_with("TrackEvent"));

    s.set("poll_track_result", i64::from(sys::MOQ_ERR_CLOSED));
    assert_eq!(receiver.poll_track().err(), Some(Error::CLOSED));
}

#[test]
fn event_fields_outside_the_stamp_are_absent() {
    let s = fake::suite();
    let endpoint = connect(&s);
    let receiver = attach(&s, &endpoint);
    let mut update = raw_event(&receiver, sys::MOQ_MEDIA_TRACK_UPDATE_OK, 0);
    update.has_largest = true;
    update.largest_group = 5;
    update.has_done_status = true;
    update.done_status = 2;
    update.config_generation = 1;
    let v0 = std::mem::offset_of!(sys::moq_media_track_event_t, config_generation) + 4;
    s.set("poll_track_stamp", v0 as i64);
    push_event(update);
    let event = receiver
        .poll_track()
        .expect("poll_track on a live receiver")
        .expect("the pushed event is pollable");
    assert_eq!(event.kind(), TrackEventKind::UpdateOk);
    assert_eq!(
        event.track().expect("the event names its track").as_ptr(),
        raw_track(&receiver, 0)
    );
    assert_eq!(event.largest(), None);
    assert_eq!(event.expires_ms(), None);
    assert_eq!(event.parse_drop(), None);
    assert_eq!(event.local_result(), None);
    assert_eq!(event.fill_terminal(), None);
    assert_eq!(event.delivery_origin(), None);
    assert_eq!(event.delivery_initiating_request_id(), None);
    assert_eq!(event.fill_unreported_loss(), None);
    assert_eq!(event.done_status(), None);
    assert_eq!(event.config_generation(), 1, "in the v0 prefix");
    // A replacement whose library record ends at done_status reports no
    // handles: its REMOVED and ADDED read as a plain removal and discovery.
    let through_done = std::mem::offset_of!(sys::moq_media_track_event_t, done_status) + 8;
    s.set("poll_track_stamp", through_done as i64);
    let mut removed = raw_event(&receiver, sys::MOQ_MEDIA_TRACK_REMOVED, 0);
    removed.replaced_by = raw_track(&receiver, 1);
    push_event(removed);
    let mut added = raw_event(&receiver, sys::MOQ_MEDIA_TRACK_ADDED, 1);
    added.replaces = raw_track(&receiver, 0);
    push_event(added);
    for _ in 0..2 {
        let event = receiver
            .poll_track()
            .expect("poll_track on a live receiver")
            .expect("the pushed event is pollable");
        assert_eq!(event.replaced_by(), None);
        assert_eq!(event.replaces(), None);
    }
    s.set("poll_track_stamp", (v0 - 1) as i64);
    push_event(update);
    assert_eq!(receiver.poll_track().err(), Some(Error::ABI_MISMATCH));
    s.set("poll_track_stamp", 9999);
    push_event(update);
    assert_eq!(receiver.poll_track().err(), Some(Error::ABI_MISMATCH));
}

#[test]
fn descriptions_are_current_snapshots() {
    let s = fake::suite();
    let endpoint = connect(&s);
    let receiver = attach(&s, &endpoint);
    set_description(&receiver, 0, &raw_description(true));
    let track = track(&receiver, 0);
    s.take_log();
    let description = receiver
        .track_description(track)
        .expect("the description of a discovered track copies");
    assert_eq!(
        fake::field(&fake::line(&s.take_log(), "desc_copy "), "out_size"),
        std::mem::size_of::<sys::moq_media_track_desc_t>().to_string()
    );
    assert_eq!(description.name(), b"video");
    assert_eq!(description.codec(), b"avc1.42e01e");
    assert_eq!(description.role(), b"");
    assert_eq!(description.label(), Some(&b"Main"[..]));
    assert_eq!(description.media_type(), Some(MediaType::Video));
    assert_eq!(description.packaging(), Some(Packaging::Cmaf));
    assert_eq!(description.packaging_name(), b"cmaf");
    assert_eq!(description.timescale(), 90000);
    assert_eq!(description.transport_version(), Some(Version::DRAFT_22));
    assert_eq!(description.codec_config(), CONFIG);
    let info = description
        .init_info()
        .expect("a CMAF track carries its parsed record");
    assert_eq!(info.codec_kind(), moq5::cmaf::CodecKind::Avc);
    assert_eq!(info.codec_config(), CONFIG);
    assert_eq!(
        info.codec_config().as_ptr(),
        description.codec_config().as_ptr(),
        "the record and the description share one extradata span"
    );
    assert_eq!(info.sample_entry(), Some(*b"avc3"));
    assert_eq!(description.init_data(), INIT);
    assert_eq!(description.width(), Some(1920));
    assert_eq!(description.height(), Some(1080));
    assert_eq!(description.samplerate(), None);
    assert_eq!(description.channel_config(), b"");
    assert_eq!(description.framerate_millis(), Some(30000));
    assert_eq!(description.bitrate(), Some(2_000_000));
    assert_eq!(description.max_group_sap(), Some(1));
    assert_eq!(description.max_object_sap(), None);
    assert_eq!(
        description.content_protection_ref_ids().collect::<Vec<_>>(),
        [b"cp0"]
    );
    assert_eq!(description.depends().collect::<Vec<_>>(), [b"video"]);
    assert_eq!(description.event_type(), b"");
    let template = description
        .template()
        .expect("the description carries a media template");
    assert_eq!((template.start_media_ms, template.delta_group), (10, 1));
    assert_eq!(description.track_duration_ms(), None);
    assert!(description.is_live());
    assert_eq!(description.alt_group(), Some(-2));
    assert_eq!(
        description.render_group(),
        Some(0),
        "zero is a value when present"
    );
    assert_eq!(description.config_generation(), Some(2));
    assert_eq!(description.init_source(), Some(InitSource::TrackProperty));
    assert_eq!(description.init_property_type(), Some(0x0d));
    assert_eq!(
        description.encryption_scheme(),
        None,
        "no supplement record"
    );
    assert!(format!("{description:?}").contains("video"));

    // The service rewrites the handle's description in place on a
    // live-to-VOD conversion: a new query shows it, the old copy does not.
    set_description(&receiver, 0, &raw_description(false));
    let later = receiver
        .track_description(track)
        .expect("the description of a discovered track copies");
    assert!(!later.is_live());
    assert_eq!(later.track_duration_ms(), Some(777));
    assert!(description.is_live(), "the earlier snapshot is unchanged");
    push_event(raw_event(&receiver, sys::MOQ_MEDIA_TRACK_UPDATED, 0));
    let event = receiver
        .poll_track()
        .expect("poll_track on a live receiver")
        .expect("the pushed event is pollable");
    assert_eq!(event.kind(), TrackEventKind::Updated);
    assert!(!event
        .description()
        .expect("the event's description copies")
        .expect("an Updated event carries a description")
        .is_live());

    // A LOC track: extradata without a parsed CMAF record.
    let mut loc = raw_description(true);
    loc.info.packaging = sys::MOQ_MEDIA_PACKAGING_RAW;
    loc.cmaf = std::ptr::null();
    set_description(&receiver, 0, &loc);
    let description = receiver
        .track_description(track)
        .expect("the description of a discovered track copies");
    assert!(description.init_info().is_none());
    assert_eq!(description.codec_config(), CONFIG);

    let mut bare = raw_description(true);
    bare.has_label = false;
    bare.has_alt_group = false;
    bare.has_render_group = false;
    bare.has_template = false;
    bare.info.media_type = 0;
    bare.info.packaging = 0;
    bare.info.transport_version = 0;
    set_description(&receiver, 0, &bare);
    let description = receiver
        .track_description(track)
        .expect("the description of a discovered track copies");
    assert_eq!(description.label(), None);
    assert_eq!(description.alt_group(), None);
    assert_eq!(description.render_group(), None);
    assert_eq!(description.template(), None);
    assert_eq!(description.media_type(), None);
    assert_eq!(description.packaging(), None);
    assert_eq!(description.transport_version(), None);

    s.set("desc_stamp", (sys::MOQ_MEDIA_TRACK_DESC_V0_SIZE) as i64);
    let description = receiver
        .track_description(track)
        .expect("the description of a discovered track copies");
    assert_eq!(description.name(), b"video");
    assert_eq!(description.alt_group(), None, "appended, not reported");
    assert_eq!(description.config_generation(), None);
    assert_eq!(description.init_source(), None);
    assert_eq!(description.init_property_type(), None);
    // A stamp through has_label, short of the generation block.
    set_description(&receiver, 0, &raw_description(true));
    let through_label = std::mem::offset_of!(sys::moq_media_track_desc_t, has_label) + 1;
    s.set("desc_stamp", through_label as i64);
    let description = receiver
        .track_description(track)
        .expect("the description of a discovered track copies");
    assert_eq!(description.label(), Some(&b"Main"[..]));
    assert_eq!(description.config_generation(), None);
    assert_eq!(description.init_source(), None);
    s.set("desc_stamp", (sys::MOQ_MEDIA_TRACK_DESC_V0_SIZE - 1) as i64);
    assert_eq!(
        receiver.track_description(track).err(),
        Some(Error::ABI_MISMATCH)
    );
    s.set("desc_stamp", 9999);
    assert_eq!(
        receiver.track_description(track).err(),
        Some(Error::ABI_MISMATCH)
    );
    s.set("desc_stamp", 0);
    s.set("desc_result", i64::from(sys::MOQ_ERR_INVAL));
    assert_eq!(receiver.track_description(track).err(), Some(Error::INVAL));
}

/// The receiver's record is the library's, at the library's size: it is read
/// no further than its stamp (each record below is allocated at exactly that
/// size), a larger record is clamped to this crate's, and the sample entry is
/// reported only when its whole field is covered -- zero and unknown entries
/// included. Below its floor the record is an ABI mismatch.
#[test]
fn cmaf_records_are_read_within_their_stamp() {
    let s = fake::suite();
    let endpoint = connect(&s);
    let receiver = attach(&s, &endpoint);
    set_description(&receiver, 0, &raw_description(true));
    let track = track(&receiver, 0);
    let floor = sys::MOQ_CMAF_INIT_INFO_V0_SIZE;
    let entry_end =
        std::mem::offset_of!(sys::moq_cmaf_init_info_t, sample_entry) + std::mem::size_of::<u32>();
    let full = std::mem::size_of::<sys::moq_cmaf_init_info_t>();
    let with_entry = |entry: [u8; 4]| {
        let mut record = CMAF_RECORD.0;
        record.sample_entry = u32::from_be_bytes(entry);
        record
    };
    let rows = [
        (with_entry(*b"avc3"), floor, None),
        (with_entry(*b"avc3"), entry_end - 2, None),
        (with_entry(*b"avc3"), entry_end, Some(*b"avc3")),
        (with_entry([0; 4]), full, Some([0; 4])),
        (with_entry(*b"zzzz"), full, Some(*b"zzzz")),
        (with_entry([0xff; 4]), full, Some([0xff; 4])),
        (with_entry(*b"avc3"), full + 16, Some(*b"avc3")),
    ];
    for (record, stamp, reported) in rows {
        let stamped = StampedRecord::new(record, stamp);
        let mut description = raw_description(true);
        description.cmaf = stamped.as_ptr();
        set_description(&receiver, 0, &description);
        let copied = receiver
            .track_description(track)
            .expect("a record at or above its floor copies");
        let info = copied.init_info().expect("the record is reported");
        assert_eq!(info.sample_entry(), reported, "stamp {stamp}");
        assert_eq!(info.codec_kind(), moq5::cmaf::CodecKind::Avc);
        assert_eq!(
            info.codec_config().as_ptr(),
            copied.codec_config().as_ptr(),
            "stamp {stamp}"
        );
        set_description(&receiver, 0, &raw_description(true));
    }

    let stamped = StampedRecord::new(CMAF_RECORD.0, floor - 1);
    let mut description = raw_description(true);
    description.cmaf = stamped.as_ptr();
    set_description(&receiver, 0, &description);
    assert_eq!(
        receiver.track_description(track).err(),
        Some(Error::ABI_MISMATCH)
    );
    set_description(&receiver, 0, &raw_description(true));
}

/// The binding copies the library's record by whole capability extent, as
/// the library stamps it: a stamp just short of the header-facts block
/// copies the extent before it (the facts stay unreported), the extent
/// through the constant IV copies the block whole.
#[test]
fn cmaf_records_copy_whole_extents() {
    let s = fake::suite();
    let endpoint = connect(&s);
    let receiver = attach(&s, &endpoint);
    set_description(&receiver, 0, &raw_description(true));
    let track = track(&receiver, 0);
    let reserved_end = std::mem::offset_of!(sys::moq_cmaf_init_info_t, _reserved_sample_entry)
        + std::mem::size_of::<u32>();
    let facts_end = std::mem::offset_of!(sys::moq_cmaf_init_info_t, default_constant_iv)
        + std::mem::size_of::<sys::moq_bytes_t>();
    let full = std::mem::size_of::<sys::moq_cmaf_init_info_t>();
    let mut record = CMAF_RECORD.0;
    record.trak_count = 1;
    record.has_trex = true;
    record.trex_default_sample_duration = 3000;
    record.trex_default_sample_flags = 0x0101_0000;
    let rows = [
        (reserved_end, reserved_end),
        (reserved_end + 4, reserved_end),
        (facts_end - 1, reserved_end),
        (facts_end, facts_end),
        (full, full),
        (full + 16, full),
    ];
    for (stamp, copied_stamp) in rows {
        let stamped = StampedRecord::new(record, stamp);
        let mut description = raw_description(true);
        description.cmaf = stamped.as_ptr();
        set_description(&receiver, 0, &description);
        let copied = receiver
            .track_description(track)
            .expect("a record at or above its floor copies");
        let raw = *copied.init_info().expect("the record is reported").raw();
        assert_eq!(raw.struct_size as usize, copied_stamp, "stamp {stamp}");
        let has_facts = copied_stamp >= facts_end;
        assert_eq!(raw.has_trex, has_facts, "stamp {stamp}");
        assert_eq!(raw.trak_count, u32::from(has_facts), "stamp {stamp}");
        assert_eq!(
            raw.trex_default_sample_duration,
            if has_facts { 3000 } else { 0 },
            "stamp {stamp}"
        );
        set_description(&receiver, 0, &raw_description(true));
    }
}

#[test]
fn foreign_tracks_never_reach_the_service() {
    let s = fake::suite();
    let endpoint = connect(&s);
    let first = attach(&s, &endpoint);
    let track = track(&first, 0);
    drop(first);
    let second = attach(&s, &endpoint);
    let before = s.get("desc_copy");
    assert_eq!(second.track_description(track).err(), Some(Error::INVAL));
    assert_eq!(second.subscribe_track(track, None), Err(Error::INVAL));
    assert_eq!(second.unsubscribe_track(track), Err(Error::INVAL));
    assert_eq!(second.track_state(track), Err(Error::INVAL));
    assert_eq!(s.get("desc_copy"), before);
    assert!(s.take_log().is_empty());
}

/// An MSF-02 replacement as the library reports it: the old handle's
/// REMOVED names its successor, and the successor's ADDED, right after it,
/// names its predecessor. Both are handles of this receiver, usable as
/// such.
#[test]
fn replacements_name_both_handles() {
    let s = fake::suite();
    let endpoint = connect(&s);
    let receiver = attach(&s, &endpoint);
    let old = track(&receiver, 0);
    let mut removed = raw_event(&receiver, sys::MOQ_MEDIA_TRACK_REMOVED, 0);
    removed.replaced_by = raw_track(&receiver, 1);
    push_event(removed);
    let mut added = raw_event(&receiver, sys::MOQ_MEDIA_TRACK_ADDED, 1);
    added.replaces = raw_track(&receiver, 0);
    push_event(added);
    let next = || {
        receiver
            .poll_track()
            .expect("poll_track on a live receiver")
            .expect("the pushed event is pollable")
    };
    let event = next();
    assert_eq!(event.kind(), TrackEventKind::Removed);
    assert_eq!(event.track(), Some(old));
    let successor = event
        .replaced_by()
        .expect("a replacement's REMOVED names its successor");
    assert_eq!(successor.as_ptr(), raw_track(&receiver, 1));
    assert_eq!(event.replaces(), None);
    let event = next();
    assert_eq!(event.kind(), TrackEventKind::Added);
    assert_eq!(event.track(), Some(successor));
    assert_eq!(event.replaces(), Some(old));
    assert_eq!(event.replaced_by(), None);
    // SAFETY: a live receiver of the provider.
    unsafe {
        fake::moq5_fake_set_track_state(receiver.as_ptr(), 1, sys::MOQ_MEDIA_TRACK_STATE_ACTIVE)
    };
    assert_eq!(receiver.track_state(successor), Ok(TrackState::Active));

    // A plain removal names no successor; an advisory update reports the
    // generation it published.
    push_event(raw_event(&receiver, sys::MOQ_MEDIA_TRACK_REMOVED, 2));
    assert_eq!(next().replaced_by(), None);
    let mut updated = raw_event(&receiver, sys::MOQ_MEDIA_TRACK_UPDATED, 1);
    updated.config_generation = 3;
    push_event(updated);
    let event = next();
    assert_eq!(event.kind(), TrackEventKind::Updated);
    assert_eq!(event.config_generation(), 3);
    assert_eq!(event.replaces(), None);
}

static ENCRYPTION_SCHEME: &[u8] = b"moq-secure-objects";
static SUITE: &[u8] = b"aes-128-gcm-sha256";
static KEY_ID: &[u8] = b"key-2024-q1-premium";
static BASE_KEY: &[u8] = b"MTIzNDU2Nzg5MDEyMzQ1Ng==";

/// The encryption fields of an encrypted LOC track come from the
/// description's supplement record, each under its own presence flag, and
/// the key material never reaches the description's Debug output.
#[test]
fn descriptions_carry_the_supplement_encryption_fields() {
    let s = fake::suite();
    let record = sys::moq_msf_track_supplement_t {
        struct_size: std::mem::size_of::<sys::moq_msf_track_supplement_t>() as u32,
        has_encryption_scheme: true,
        encryption_scheme: fake::span(ENCRYPTION_SCHEME),
        has_cipher_suite: true,
        cipher_suite: fake::span(SUITE),
        has_key_id: true,
        key_id: fake::span(KEY_ID),
        has_track_base_key: true,
        track_base_key: fake::span(BASE_KEY),
        ..Default::default()
    };
    let without_key = sys::moq_msf_track_supplement_t {
        has_track_base_key: false,
        ..record
    };
    let short = sys::moq_msf_track_supplement_t {
        struct_size: (sys::MOQ_MSF_TRACK_SUPPLEMENT_V0_SIZE - 1) as u32,
        ..record
    };
    let entry = |record: &sys::moq_msf_track_supplement_t| sys::moq_msf_track_ext_t {
        kind: sys::MOQ_MSF_EXT_SUPPLEMENT,
        u: sys::moq_msf_track_ext__bindgen_ty_1 { supplement: record },
    };
    let entries = [entry(&record)];
    let without_key_entries = [entry(&without_key)];
    let short_entries = [entry(&short)];
    let endpoint = connect(&s);
    let receiver = attach(&s, &endpoint);
    let mut description = raw_description(true);
    description.packaging = fake::span(b"loc");
    description.extensions = entries.as_ptr();
    description.extension_count = entries.len();
    // The provider copies the description; its pointers reach locals that
    // outlive the receiver.
    set_description(&receiver, 0, &description);
    let track = track(&receiver, 0);
    let copy = receiver
        .track_description(track)
        .expect("the description of a discovered track copies");
    assert_eq!(copy.encryption_scheme(), Some(ENCRYPTION_SCHEME));
    assert_eq!(copy.cipher_suite(), Some(SUITE));
    assert_eq!(copy.key_id(), Some(KEY_ID));
    assert_eq!(copy.track_base_key(), Some(BASE_KEY));
    assert!(
        copy.mpeg2ts().is_none(),
        "the supplement is no MPEG-TS record"
    );
    let printed = format!("{copy:?}");
    assert!(!printed.contains("MTIz"), "{printed}");
    assert!(!printed.contains(&format!("{BASE_KEY:?}")), "{printed}");

    description.extensions = without_key_entries.as_ptr();
    set_description(&receiver, 0, &description);
    let copy = receiver
        .track_description(track)
        .expect("the description of a discovered track copies");
    assert_eq!(copy.key_id(), Some(KEY_ID));
    assert_eq!(copy.track_base_key(), None);

    // A record below its first published size is not read as one, and a
    // description stamp short of the extension list reports none.
    description.extensions = short_entries.as_ptr();
    set_description(&receiver, 0, &description);
    let copy = receiver
        .track_description(track)
        .expect("the description of a discovered track copies");
    assert_eq!(copy.encryption_scheme(), None);
    description.extensions = entries.as_ptr();
    set_description(&receiver, 0, &description);
    s.set("desc_stamp", sys::MOQ_MEDIA_TRACK_DESC_V0_SIZE as i64);
    let copy = receiver
        .track_description(track)
        .expect("the description of a discovered track copies");
    assert_eq!(copy.encryption_scheme(), None);
    assert_eq!(copy.track_base_key(), None);
    drop(receiver);
}

static RELEASES: AtomicUsize = AtomicUsize::new(0);

unsafe extern "C" fn count_release(_ctx: *mut c_void, _data: *const u8, _len: usize) {
    RELEASES.fetch_add(1, Ordering::SeqCst);
}

static PAYLOAD: [u8; 4] = [1, 2, 3, 4];
static SAMPLES: [sys::moq_cmaf_sample_t; 2] = [
    sys::moq_cmaf_sample_t {
        duration: 3000,
        size: 10,
        flags: 0x0200_0000,
        composition_offset: 0,
    },
    sys::moq_cmaf_sample_t {
        duration: 3000,
        size: 12,
        flags: 0x0101_0000,
        composition_offset: -5,
    },
];

fn push_object(receiver: &Receiver) {
    let mut payload = std::ptr::null_mut();
    // SAFETY: static bytes; the release only counts.
    let rc = unsafe {
        sys::moq_rcbuf_wrap(
            sys::moq_alloc_default(),
            PAYLOAD.as_ptr(),
            PAYLOAD.len(),
            Some(count_release),
            std::ptr::null_mut(),
            &mut payload,
        )
    };
    assert_eq!(rc, sys::MOQ_OK);
    let object = sys::moq_media_object_t {
        track: raw_track(receiver, 0),
        packaging: sys::MOQ_MEDIA_PACKAGING_CMAF,
        status: sys::MOQ_OBJECT_END_OF_GROUP,
        end_of_group: true,
        keyframe: true,
        has_capture_time: true,
        capture_time_us: 11,
        decode_time_us: 12,
        composition_offset_us: -1,
        presentation_time_us: 13,
        fragment: fake::span(&PAYLOAD),
        mdat_offset: 1,
        mdat_len: 2,
        sample_count: 2,
        samples: SAMPLES.as_ptr(),
        payload_ref: payload,
        group_id: 5,
        subgroup_id: 7,
        object_id: 6,
        publisher_priority: 9,
        has_subgroup: true,
        has_loss_report: true,
        gap: true,
        gap_group: 4,
        gap_object: 3,
        gap_duration_known: true,
        gap_duration_27mhz: 27_000_000,
        discontinuous: true,
        delivery_origin: sys::MOQ_MEDIA_DELIVERY_FILL,
        initiating_request_id: 42,
        ..Default::default()
    };
    // SAFETY: the provider copies the record and takes the reference.
    unsafe { fake::moq5_fake_push_object(&object) };
}

#[test]
fn objects_own_their_buffers_until_dropped() {
    let s = fake::suite();
    let endpoint = connect(&s);
    let receiver = attach(&s, &endpoint);
    RELEASES.store(0, Ordering::SeqCst);
    assert!(receiver
        .poll_object()
        .expect("poll_object on a live receiver")
        .is_none());
    push_object(&receiver);
    let object = receiver
        .poll_object()
        .expect("poll_object on a live receiver")
        .expect("the pushed object is pollable");
    assert_eq!(
        object.track().expect("the object names its track").as_ptr(),
        raw_track(&receiver, 0)
    );
    assert_eq!(object.packaging(), Some(Packaging::Cmaf));
    assert_eq!(object.status(), ObjectStatus::EndOfGroup);
    assert!(object.end_of_group());
    assert!(object.is_keyframe());
    assert!(!object.is_datagram());
    assert_eq!(object.capture_time_us(), Some(11));
    assert_eq!(object.decode_time_us(), 12);
    assert_eq!(object.composition_offset_us(), -1);
    assert_eq!(object.presentation_time_us(), 13);
    assert_eq!(object.payload(), b"");
    assert_eq!(object.fragment(), [1, 2, 3, 4]);
    assert_eq!(object.mdat(), [2, 3]);
    assert_eq!(
        object.samples(),
        [
            CmafSample {
                duration: 3000,
                size: 10,
                flags: 0x0200_0000,
                composition_offset: 0
            },
            CmafSample {
                duration: 3000,
                size: 12,
                flags: 0x0101_0000,
                composition_offset: -5
            }
        ]
    );
    assert!(object.samples()[0].is_sync());
    let id = object
        .identity()
        .expect("the object is stamped with its identity");
    assert_eq!(
        id.location,
        Location {
            group_id: 5,
            object_id: 6
        }
    );
    assert_eq!(id.subgroup_id, 7);
    assert!(id.has_subgroup);
    assert_eq!(id.publisher_priority, 9);
    let loss = object
        .loss_report()
        .expect("the object is stamped with its loss report");
    assert!(loss.gap && loss.discontinuous && !loss.gap_tail_unknown);
    assert_eq!(
        loss.gap_start,
        Location {
            group_id: 4,
            object_id: 3
        }
    );
    assert_eq!(loss.gap_duration_27mhz, Some(27_000_000));
    assert_eq!(object.delivery_origin(), Some(DeliveryOrigin::Fill));
    assert_eq!(object.initiating_request_id(), Some(42));
    assert!(format!("{object:?}").contains("EndOfGroup"));
    assert_eq!(s.get("object_cleanup"), 0);
    assert_eq!(RELEASES.load(Ordering::SeqCst), 0);
    drop(object);
    assert_eq!(s.get("object_cleanup"), 1);
    assert_eq!(
        RELEASES.load(Ordering::SeqCst),
        1,
        "released once, on this thread"
    );
}

#[test]
fn a_refused_object_stamp_releases_the_record_once() {
    let s = fake::suite();
    let endpoint = connect(&s);
    let receiver = attach(&s, &endpoint);
    let v0 = std::mem::offset_of!(sys::moq_media_object_t, samples_owned) + 8;

    RELEASES.store(0, Ordering::SeqCst);
    s.set("poll_object_stamp", (v0 - 1) as i64);
    push_object(&receiver);
    assert_eq!(receiver.poll_object().err(), Some(Error::ABI_MISMATCH));
    assert_eq!(s.get("object_cleanup"), 1);
    assert_eq!(
        RELEASES.load(Ordering::SeqCst),
        1,
        "short stamp: released once"
    );

    s.set("poll_object_stamp", 9999);
    push_object(&receiver);
    assert_eq!(receiver.poll_object().err(), Some(Error::ABI_MISMATCH));
    assert_eq!(s.get("object_cleanup"), 2);
    assert_eq!(
        RELEASES.load(Ordering::SeqCst),
        2,
        "oversized stamp: released once"
    );

    s.set("poll_object_stamp", v0 as i64);
    push_object(&receiver);
    let object = receiver
        .poll_object()
        .expect("poll_object on a live receiver")
        .expect("the pushed object is pollable");
    assert_eq!(object.fragment(), [1, 2, 3, 4]);
    assert_eq!(object.identity(), None, "not reported, never absent");
    assert_eq!(object.loss_report(), None);
    assert_eq!(object.delivery_origin(), None);
    assert_eq!(object.initiating_request_id(), None);
    drop(object);
    assert_eq!(s.get("object_cleanup"), 3);
    assert_eq!(RELEASES.load(Ordering::SeqCst), 3);

    s.set("poll_object_stamp", 0);
    endpoint.set_interrupted(true);
    assert_eq!(receiver.poll_object().err(), Some(Error::INTERRUPTED));
    assert_eq!(
        receiver.wait(Duration::from_millis(1)),
        Err(Error::INTERRUPTED)
    );
    endpoint.set_interrupted(false);
    s.set("poll_object_result", i64::from(sys::MOQ_ERR_CLOSED));
    assert_eq!(receiver.poll_object().err(), Some(Error::CLOSED));
}

#[test]
fn the_stream_terminal_lane_is_typed() {
    let s = fake::suite();
    let endpoint = connect(&s);
    let receiver = attach(&s, &endpoint);
    assert!(receiver
        .poll_stream_terminal()
        .expect("poll_stream_terminal on a live receiver")
        .is_none());
    let base = sys::moq_media_stream_terminal_t {
        struct_size: std::mem::size_of::<sys::moq_media_stream_terminal_t>() as u32,
        track: raw_track(&receiver, 1),
        ..Default::default()
    };
    // SAFETY: the provider copies each record.
    unsafe {
        fake::moq5_fake_push_stream_terminal(&sys::moq_media_stream_terminal_t {
            kind: sys::MOQ_MEDIA_STREAM_END_OF_TRACK,
            group_id: 3,
            object_id: 4,
            delivery_origin: sys::MOQ_MEDIA_DELIVERY_LIVE,
            ..base
        });
        fake::moq5_fake_push_stream_terminal(&sys::moq_media_stream_terminal_t {
            kind: sys::MOQ_MEDIA_STREAM_RESET,
            group_id: 3,
            subgroup_id: 0,
            error_code: 0x10,
            has_last_object: true,
            last_object_id: 2,
            has_cut_object: true,
            cut_object_id: 3,
            delivery_origin: sys::MOQ_MEDIA_DELIVERY_LIVE,
            ..base
        });
        fake::moq5_fake_push_stream_terminal(&sys::moq_media_stream_terminal_t {
            kind: sys::MOQ_MEDIA_STREAM_RECEIVER_DROP,
            group_id: 1,
            last_group_id: 2,
            delivery_origin: sys::MOQ_MEDIA_DELIVERY_FILL,
            initiating_request_id: 0,
            ..base
        });
        fake::moq5_fake_push_stream_terminal(&sys::moq_media_stream_terminal_t { kind: 9, ..base });
    }
    let record = receiver
        .poll_stream_terminal()
        .expect("poll_stream_terminal on a live receiver")
        .expect("the pushed record is pollable");
    assert_eq!(record.kind, StreamTerminalKind::EndOfTrack);
    assert_eq!(record.track.as_ptr(), raw_track(&receiver, 1));
    assert_eq!((record.group_id, record.object_id), (3, 4));
    assert_eq!(record.last_object_id, None);
    assert_eq!(record.cut_object_id, None);
    assert_eq!(record.delivery_origin, DeliveryOrigin::Live);
    let record = receiver
        .poll_stream_terminal()
        .expect("poll_stream_terminal on a live receiver")
        .expect("the pushed record is pollable");
    assert_eq!(record.kind, StreamTerminalKind::Reset);
    assert_eq!(record.error_code, 0x10);
    assert_eq!(record.last_object_id, Some(2));
    assert_eq!(record.cut_object_id, Some(3));
    let record = receiver
        .poll_stream_terminal()
        .expect("poll_stream_terminal on a live receiver")
        .expect("the pushed record is pollable");
    assert_eq!(record.kind, StreamTerminalKind::ReceiverDrop);
    assert_eq!((record.group_id, record.last_group_id), (1, 2));
    assert_eq!(record.delivery_origin, DeliveryOrigin::Fill);
    assert_eq!(record.initiating_request_id, 0);
    let record = receiver
        .poll_stream_terminal()
        .expect("poll_stream_terminal on a live receiver")
        .expect("the pushed record is pollable");
    assert_eq!(record.kind, StreamTerminalKind::Other(9));
    assert_eq!(record.kind.code(), 9);
    assert!(receiver
        .poll_stream_terminal()
        .expect("poll_stream_terminal on a live receiver")
        .is_none());
    s.set(
        "poll_terminal_stamp",
        (sys::MOQ_MEDIA_STREAM_TERMINAL_V0_SIZE - 1) as i64,
    );
    // SAFETY: as above.
    unsafe { fake::moq5_fake_push_stream_terminal(&base) };
    assert_eq!(
        receiver.poll_stream_terminal().err(),
        Some(Error::ABI_MISMATCH)
    );
}

#[test]
fn timeline_records() {
    let s = fake::suite();
    let endpoint = connect(&s);
    let receiver = attach(&s, &endpoint);
    assert!(receiver
        .poll_sap()
        .expect("poll_sap on a live receiver")
        .is_none());
    assert!(receiver
        .poll_media_timeline()
        .expect("poll_media_timeline on a live receiver")
        .is_none());
    // SAFETY: the provider copies each record.
    unsafe {
        fake::moq5_fake_push_sap(&sys::moq_media_sap_record_t {
            struct_size: std::mem::size_of::<sys::moq_media_sap_record_t>() as u32,
            track: raw_track(&receiver, 2),
            group: 8,
            object: 0,
            sap_type: sys::MOQ_SAP_TYPE_1,
            ept_ms: 4000,
        });
        fake::moq5_fake_push_timeline(&sys::moq_media_timeline_record_t {
            struct_size: std::mem::size_of::<sys::moq_media_timeline_record_t>() as u32,
            track: raw_track(&receiver, 3),
            media_time_ms: 1000,
            group: 8,
            object: 0,
            wallclock_ms: 0,
        });
    }
    assert_eq!(
        receiver.wait(Duration::ZERO),
        Ok(WaitResult::Ready),
        "something is pollable"
    );
    let sap = receiver
        .poll_sap()
        .expect("poll_sap on a live receiver")
        .expect("the pushed SAP record is pollable");
    assert_eq!(sap.track.as_ptr(), raw_track(&receiver, 2));
    assert_eq!(
        sap.location,
        Location {
            group_id: 8,
            object_id: 0
        }
    );
    assert_eq!((sap.sap_type, sap.ept_ms), (SapType::Type1, 4000));
    let timeline = receiver
        .poll_media_timeline()
        .expect("poll_media_timeline on a live receiver")
        .expect("the pushed timeline record is pollable");
    assert_eq!(timeline.track.as_ptr(), raw_track(&receiver, 3));
    assert_eq!(
        timeline.location,
        Location {
            group_id: 8,
            object_id: 0
        }
    );
    assert_eq!((timeline.media_time_ms, timeline.wallclock_ms), (1000, 0));
    assert_eq!(
        receiver.wait(Duration::from_millis(5)),
        Ok(WaitResult::TimedOut)
    );
    assert_eq!(receiver.wait(Duration::from_nanos(1)), Err(Error::INVAL));
    s.set("poll_sap_result", i64::from(sys::MOQ_ERR_CLOSED));
    assert_eq!(receiver.poll_sap().err(), Some(Error::CLOSED));
}

#[test]
fn subscriptions_and_state() {
    let s = fake::suite();
    let endpoint = connect(&s);
    let receiver = attach(&s, &endpoint);
    let track = track(&receiver, 0);
    s.take_log();
    assert_eq!(receiver.subscribe_track(track, None), Ok(()));
    assert_eq!(
        receiver.subscribe_track(
            track,
            Some(SubscribeOptions {
                start: StartMode::NextGroup,
                priority: Some(5),
                forward: Some(false),
                ..SubscribeOptions::default()
            })
        ),
        Ok(())
    );
    assert_eq!(
        receiver.subscribe_track(track, Some(SubscribeOptions::default())),
        Ok(())
    );
    assert_eq!(receiver.unsubscribe_track(track), Ok(()));
    let log = s.take_log();
    assert_eq!(log[0], "subscribe track=0 config=none");
    let line_text = &log[1];
    assert_eq!(
        fake::field(line_text, "start"),
        sys::MOQ_MEDIA_START_NEXT_GROUP.to_string()
    );
    assert_eq!(fake::field(line_text, "priority"), "5");
    assert_eq!(fake::field(line_text, "location"), "0");
    assert_eq!(fake::field(line_text, "fill"), "0");
    assert_eq!(fake::field(line_text, "forward"), "0");
    assert_eq!(
        fake::field(line_text, "struct_size"),
        std::mem::size_of::<sys::moq_media_receiver_track_subscribe_cfg_t>().to_string()
    );
    assert_eq!(fake::field(&log[2], "start"), "0");
    assert_eq!(fake::field(&log[2], "priority"), "none");
    assert_eq!(fake::field(&log[2], "forward"), "none");
    assert_eq!(log[3], "unsubscribe track=0");
    s.set("subscribe_result", i64::from(sys::MOQ_ERR_UNSUPPORTED));
    assert_eq!(
        receiver.subscribe_track(track, None),
        Err(Error::UNSUPPORTED)
    );
    s.set("unsubscribe_result", i64::from(sys::MOQ_ERR_WRONG_STATE));
    assert_eq!(receiver.unsubscribe_track(track), Err(Error::WRONG_STATE));

    assert_eq!(receiver.track_state(track), Ok(TrackState::Discovered));
    for (raw, state) in [
        (sys::MOQ_MEDIA_TRACK_STATE_PENDING, TrackState::Pending),
        (sys::MOQ_MEDIA_TRACK_STATE_ACTIVE, TrackState::Active),
        (sys::MOQ_MEDIA_TRACK_STATE_PAUSED_APP, TrackState::PausedApp),
        (
            sys::MOQ_MEDIA_TRACK_STATE_PAUSED_FLOW,
            TrackState::PausedFlow,
        ),
        (sys::MOQ_MEDIA_TRACK_STATE_ENDED, TrackState::Ended),
        (sys::MOQ_MEDIA_TRACK_STATE_FAILED, TrackState::Failed),
        (99, TrackState::Other(99)),
    ] {
        // SAFETY: a live receiver of the provider.
        unsafe { fake::moq5_fake_set_track_state(receiver.as_ptr(), 0, raw) };
        assert_eq!(receiver.track_state(track), Ok(state));
    }
}

static KID: &[u8] = b"00000000-0000-0000-0000-000000000001";
static KIDS: Spans<1> = Spans([sys::moq_bytes_t {
    data: KID.as_ptr(),
    len: 36,
}]);
static SCHEME: &[u8] = b"cbcs";
static SYSTEM: &[u8] = b"edef8ba9-79d6-4ace-a3c8-27dcd51d21ed";
static LA: &[u8] = b"https://license";

#[test]
fn content_protection_resolves_against_the_catalog() {
    let s = fake::suite();
    let endpoint = connect(&s);
    let receiver = attach(&s, &endpoint);
    assert!(receiver.find_content_protection(b"cp0").is_none());
    let protection = sys::moq_cmsf_content_protection_t {
        ref_id: fake::span(REF_ID),
        default_kids: KIDS.0.as_ptr() as *mut _,
        default_kid_count: 1,
        scheme: fake::span(SCHEME),
        drm_system: sys::moq_cmsf_drm_system_t {
            system_id: fake::span(SYSTEM),
            la_url: sys::moq_cmsf_url_t {
                present: true,
                url: fake::span(LA),
                ..Default::default()
            },
            ..Default::default()
        },
    };
    // SAFETY: the provider retains the pointer; protection outlives the receiver.
    unsafe { fake::moq5_fake_set_content_protection(&protection) };
    let found = receiver
        .find_content_protection(b"cp0")
        .expect("the provider retains cp0");
    assert_eq!(found.ref_id(), b"cp0");
    assert_eq!(found.default_kids().collect::<Vec<_>>(), [KID]);
    assert_eq!(found.scheme(), b"cbcs");
    assert_eq!(found.system_id(), SYSTEM);
    assert_eq!(found.la_url(), Some(LA));
    assert_eq!(found.cert_url(), None);
    assert_eq!(found.auth_url(), None);
    assert_eq!(found.pssh(), None);
    assert_eq!(found.robustness(), None);
    assert!(receiver.find_content_protection(b"nope").is_none());
    drop(receiver);
    // SAFETY: as above.
    unsafe { fake::moq5_fake_set_content_protection(std::ptr::null()) };
}

#[test]
fn stats_are_read_under_the_stamp() {
    let s = fake::suite();
    let endpoint = connect(&s);
    let receiver = attach(&s, &endpoint);
    s.set("rstats_catalog_drops", 3);
    s.set("rstats_catalog_complete", 1);
    s.set("rstats_tracks_malformed", 2);
    s.set(
        "rstats_catalog_revision",
        i64::from(sys::MOQ_MSF_REVISION_02),
    );
    let stats = receiver.stats().expect("stats on a live receiver");
    assert_eq!(stats.objects_received, 11);
    assert!(!stats.paused);
    assert_eq!(stats.catalog_drops, Some(3));
    assert_eq!(stats.catalog_complete, Some(true));
    assert_eq!(stats.gaps_reported, Some(5));
    assert_eq!(stats.gap_tails_unknown, Some(1));
    assert_eq!(stats.reorder_refused, Some(2));
    assert_eq!(stats.tracks_malformed, Some(2));
    assert_eq!(stats.catalog_revision, Some(MsfRevision::Msf02));
    assert_eq!(
        (
            stats.objects_decompressed,
            stats.decompress_failures,
            stats.decompress_limited
        ),
        (Some(21), Some(22), Some(23))
    );
    assert_eq!(
        (
            stats.compression_refused,
            stats.compression_conflicts,
            stats.compression_ignored
        ),
        (Some(24), Some(25), Some(26))
    );
    assert_eq!(stats.event_timeline_headers_ignored, Some(27));
    assert_eq!(
        (stats.loc_order_gaps, stats.loc_order_forced),
        (Some(28), Some(29))
    );
    s.set("rstats_catalog_revision", 0);
    let stats = receiver.stats().expect("stats on a live receiver");
    assert_eq!(
        stats.catalog_revision,
        Some(MsfRevision::Msf01),
        "zero is MSF-01"
    );
    // A library whose record ends at tracks_malformed reports no block.
    let through_malformed =
        std::mem::offset_of!(sys::moq_media_receiver_stats_t, tracks_malformed) + 8;
    s.set("receiver_stats_stamp", through_malformed as i64);
    let stats = receiver.stats().expect("stats on a live receiver");
    assert_eq!(stats.tracks_malformed, Some(2));
    assert_eq!(stats.catalog_revision, None);
    assert_eq!(stats.objects_decompressed, None);
    assert_eq!(stats.loc_order_forced, None);
    let v0 = std::mem::offset_of!(sys::moq_media_receiver_stats_t, paused) + 1;
    s.set("receiver_stats_stamp", v0 as i64);
    let stats = receiver.stats().expect("stats on a live receiver");
    assert_eq!(stats.pause_transitions, 4);
    assert_eq!(stats.catalog_drops, None);
    assert_eq!(stats.catalog_complete, None);
    assert_eq!(stats.tracks_malformed, None);
    assert_eq!(stats.catalog_revision, None);
    assert_eq!(stats.loc_order_gaps, None);
    s.set("receiver_stats_stamp", (v0 - 1) as i64);
    assert_eq!(receiver.stats(), Err(Error::ABI_MISMATCH));
    s.set("receiver_stats_stamp", 9999);
    assert_eq!(receiver.stats(), Err(Error::ABI_MISMATCH));
    s.set("receiver_stats_stamp", 0);
    s.set("receiver_is_fatal", 1);
    s.set("receiver_fatal_code", 2);
    assert!(!receiver.is_closed());
    assert!(receiver.is_fatal());
    assert_eq!(receiver.fatal_code(), 2);
    assert_eq!(receiver.endpoint().as_ptr(), endpoint.as_ptr());
}

#[test]
fn receiver_holds_its_endpoint() {
    let s = fake::suite();
    let endpoint = connect(&s);
    let receiver = attach(&s, &endpoint);
    let clone = endpoint.clone();
    drop(endpoint);
    drop(clone);
    assert!(s.take_log().is_empty());
    drop(receiver);
    assert_eq!(s.take_log(), ["receiver_destroy", "stop", "destroy"]);
}

#[test]
fn attach_maps_the_mpeg2ts_settings() {
    let s = fake::suite();
    let endpoint = connect(&s);
    let receiver = Receiver::attach(
        &endpoint,
        &ReceiverConfig::live(namespace())
            .mpeg2ts_reorder(32, Duration::from_millis(250))
            .mpeg2ts_strip_prefix(true)
            .mpeg2ts_join_psi(true),
    )
    .expect("the provider accepts the receiver attach");
    let line_text = fake::line(&s.take_log(), "receiver_attach ");
    assert_eq!(fake::field(&line_text, "mpeg2ts"), "32/250000/1/1");
    drop(receiver);
    let attaches = s.get("receiver_attach");
    assert_eq!(
        Receiver::attach(
            &endpoint,
            &ReceiverConfig::live(namespace()).mpeg2ts_reorder(0, Duration::from_nanos(1500)),
        )
        .err(),
        Some(Error::INVAL),
        "an inexact window is refused"
    );
    assert_eq!(s.get("receiver_attach"), attaches, "before the service");
}

fn at(group_id: u64, object_id: u64) -> Location {
    Location {
        group_id,
        object_id,
    }
}

#[test]
fn subscriptions_carry_locations_and_fills() {
    let s = fake::suite();
    let endpoint = connect(&s);
    let receiver = attach(&s, &endpoint);
    let track = track(&receiver, 0);
    s.take_log();
    let filter_size = std::mem::size_of::<sys::moq_location_filter_cfg_t>();
    let forms = [
        (
            LocationFilter::Unconstrained,
            sys::MOQ_LOCATION_FILTER_NONE,
            "0:0.0:0.0".to_owned(),
        ),
        (
            LocationFilter::NextObject,
            sys::MOQ_LOCATION_FILTER_NEXT_OBJECT,
            "0:0.0:0.0".to_owned(),
        ),
        (
            LocationFilter::RelativeGroup { offset: 2 },
            sys::MOQ_LOCATION_FILTER_RELATIVE_GROUP,
            "2:0.0:0.0".to_owned(),
        ),
        (
            LocationFilter::AbsoluteStart(at(5, 1)),
            sys::MOQ_LOCATION_FILTER_ABSOLUTE_START,
            "0:5.1:0.0".to_owned(),
        ),
        (
            LocationFilter::GroupEnd {
                start: at(5, 1),
                end_group: 9,
            },
            sys::MOQ_LOCATION_FILTER_GROUP_END,
            "0:5.1:9.0".to_owned(),
        ),
        (
            LocationFilter::ObjectEnd {
                start: at(5, 1),
                end: at(9, u64::MAX),
            },
            sys::MOQ_LOCATION_FILTER_OBJECT_END,
            format!("0:5.1:9.{}", u64::MAX),
        ),
    ];
    for (filter, kind, fields) in forms {
        assert_eq!(filter.code(), kind);
        receiver
            .subscribe_track(
                track,
                Some(SubscribeOptions {
                    location: Some(filter),
                    ..SubscribeOptions::default()
                }),
            )
            .expect("the provider accepts the subscription");
        let line_text = fake::line(&s.take_log(), "subscribe ");
        assert_eq!(fake::field(&line_text, "location"), "1", "{filter:?}");
        assert_eq!(
            fake::field(&line_text, "loc"),
            format!("{kind}:{fields}:struct={filter_size}"),
            "{filter:?}"
        );
        assert_eq!(fake::field(&line_text, "fill"), "0");
        assert_eq!(fake::field(&line_text, "fill_cfg"), "none");
        assert_eq!(fake::field(&line_text, "program"), "0");
    }

    // A fill with every override and a location of its own, and the
    // MPEG-TS program.
    let fill_size = std::mem::size_of::<sys::moq_fill_cfg_t>();
    receiver
        .subscribe_track(
            track,
            Some(SubscribeOptions {
                mpeg2ts_program: std::num::NonZeroU32::new(7),
                fill: Some(FillOptions {
                    subscriber_priority: Some(3),
                    group_order: Some(GroupOrder::Descending),
                    timeout: Some(Duration::from_millis(1500)),
                    location: Some(LocationFilter::AbsoluteStart(at(4, 0))),
                }),
                ..SubscribeOptions::default()
            }),
        )
        .expect("the provider accepts the subscription");
    let line_text = fake::line(&s.take_log(), "subscribe ");
    assert_eq!(fake::field(&line_text, "program"), "7");
    assert_eq!(fake::field(&line_text, "location"), "0");
    assert_eq!(fake::field(&line_text, "fill"), "1");
    assert_eq!(
        fake::field(&line_text, "fill_cfg"),
        format!(
            "3/{}/1500/{}:0:4.0:0.0:struct={filter_size}/struct={fill_size}",
            sys::MOQ_GROUP_ORDER_DESCENDING,
            sys::MOQ_LOCATION_FILTER_ABSOLUTE_START
        )
    );
    // A bare fill inherits everything; a zero timeout is a value.
    receiver
        .subscribe_track(
            track,
            Some(SubscribeOptions {
                fill: Some(FillOptions::default()),
                ..SubscribeOptions::default()
            }),
        )
        .expect("the provider accepts the subscription");
    assert_eq!(
        fake::field(&fake::line(&s.take_log(), "subscribe "), "fill_cfg"),
        format!("-/-/-/none/struct={fill_size}")
    );
    receiver
        .subscribe_track(
            track,
            Some(SubscribeOptions {
                fill: Some(FillOptions {
                    timeout: Some(Duration::ZERO),
                    ..FillOptions::default()
                }),
                ..SubscribeOptions::default()
            }),
        )
        .expect("the provider accepts the subscription");
    assert_eq!(
        fake::field(&fake::line(&s.take_log(), "subscribe "), "fill_cfg"),
        format!("-/-/0/none/struct={fill_size}")
    );
    // A timeout finer than a millisecond is refused before the service.
    assert_eq!(
        receiver.subscribe_track(
            track,
            Some(SubscribeOptions {
                fill: Some(FillOptions {
                    timeout: Some(Duration::from_micros(1500)),
                    ..FillOptions::default()
                }),
                ..SubscribeOptions::default()
            }),
        ),
        Err(Error::INVAL)
    );
    assert!(s.take_log().is_empty());
}

#[test]
fn running_fill_reaches_the_service() {
    let s = fake::suite();
    let endpoint = connect(&s);
    let receiver = attach(&s, &endpoint);
    let track = track(&receiver, 0);
    s.take_log();
    let filter_size = std::mem::size_of::<sys::moq_location_filter_cfg_t>();
    let fill_size = std::mem::size_of::<sys::moq_fill_cfg_t>();
    let fill = FillOptions {
        subscriber_priority: Some(77),
        group_order: Some(GroupOrder::Descending),
        timeout: Some(Duration::from_millis(1234)),
        location: Some(LocationFilter::ObjectEnd {
            start: at(9, 1),
            end: at(9, 4),
        }),
    };
    assert_eq!(receiver.fill_track(track, fill), Ok(()));
    let line_text = fake::line(&s.take_log(), "fill_track ");
    assert_eq!(fake::field(&line_text, "track"), "0");
    assert_eq!(
        fake::field(&line_text, "fill_cfg"),
        format!(
            "77/{}/1234/{}:0:9.1:9.4:struct={filter_size}/struct={fill_size}",
            sys::MOQ_GROUP_ORDER_DESCENDING,
            sys::MOQ_LOCATION_FILTER_OBJECT_END
        )
    );
    // A bare fill inherits everything.
    assert_eq!(receiver.fill_track(track, FillOptions::default()), Ok(()));
    assert_eq!(
        fake::field(&fake::line(&s.take_log(), "fill_track "), "fill_cfg"),
        format!("-/-/-/none/struct={fill_size}")
    );
    // The service's refusals come back as they are; an unobserved earlier
    // command is the transient WOULD_BLOCK.
    for code in [
        sys::MOQ_ERR_WOULD_BLOCK,
        sys::MOQ_ERR_WRONG_STATE,
        sys::MOQ_ERR_UNSUPPORTED,
        sys::MOQ_ERR_LIMIT,
        sys::MOQ_ERR_CLOSED,
    ] {
        s.set("fill_track_result", i64::from(code));
        assert_eq!(
            receiver.fill_track(track, FillOptions::default()),
            Err(Error::from_code(code))
        );
    }
    s.set("fill_track_result", i64::from(sys::MOQ_OK));
    s.take_log();
    // A timeout finer than a millisecond never reaches the service.
    assert_eq!(
        receiver.fill_track(
            track,
            FillOptions {
                timeout: Some(Duration::from_micros(1500)),
                ..FillOptions::default()
            }
        ),
        Err(Error::INVAL)
    );
    assert!(s.take_log().is_empty());
    // A track of another receiver never reaches the service.
    drop(receiver);
    let second = attach(&s, &endpoint);
    s.take_log();
    assert_eq!(
        second.fill_track(track, FillOptions::default()),
        Err(Error::INVAL)
    );
    assert!(s.take_log().is_empty());
}

#[test]
fn fill_created_reports_its_id_only_when_stamped() {
    let s = fake::suite();
    let endpoint = connect(&s);
    let receiver = attach(&s, &endpoint);
    let mut created = raw_event(&receiver, sys::MOQ_MEDIA_TRACK_FILL_CREATED, 0);
    created.initiating_request_id = 0;
    push_event(created);
    let event = receiver
        .poll_track()
        .expect("poll_track on a live receiver")
        .expect("the pushed event is pollable");
    assert_eq!(event.kind(), TrackEventKind::FillCreated);
    assert_eq!(event.kind().code(), sys::MOQ_MEDIA_TRACK_FILL_CREATED);
    assert_eq!(event.fill_created_id(), Some(0), "zero is a valid ID");
    assert_eq!(
        event.fill_terminal(),
        None,
        "admission does not end the fill"
    );
    created.initiating_request_id = u64::MAX;
    push_event(created);
    let event = receiver
        .poll_track()
        .expect("poll_track on a live receiver")
        .expect("the pushed event is pollable");
    assert_eq!(event.fill_created_id(), Some(u64::MAX));
    assert_eq!(
        event.fill_terminal(),
        None,
        "admission does not end the fill"
    );
    // An unknown kind with the whole fill tail populated is neither.
    let mut unknown = raw_event(&receiver, 0x7fff_fffe, 0);
    unknown.initiating_request_id = 9;
    unknown.fill_reason = sys::MOQ_FILL_COMPLETE;
    unknown.fill_error_domain = 1;
    unknown.fill_error_code = 2;
    push_event(unknown);
    let event = receiver
        .poll_track()
        .expect("poll_track on a live receiver")
        .expect("the pushed event is pollable");
    assert_eq!(event.fill_created_id(), None);
    assert_eq!(event.fill_terminal(), None);
    // Another kind carrying the same field is not a receipt.
    let mut terminal = raw_event(&receiver, sys::MOQ_MEDIA_TRACK_FILL_TERMINAL, 0);
    terminal.initiating_request_id = 5;
    push_event(terminal);
    let event = receiver
        .poll_track()
        .expect("poll_track on a live receiver")
        .expect("the pushed event is pollable");
    assert_eq!(event.fill_created_id(), None);
    // A stamp short of the ID leaves it unobserved.
    let short = std::mem::offset_of!(sys::moq_media_track_event_t, initiating_request_id) + 4;
    s.set("poll_track_stamp", short as i64);
    created.initiating_request_id = 3;
    push_event(created);
    let event = receiver
        .poll_track()
        .expect("poll_track on a live receiver")
        .expect("the pushed event is pollable");
    assert_eq!(event.kind(), TrackEventKind::FillCreated);
    assert_eq!(event.fill_created_id(), None);
}

#[test]
fn fill_cancellation_reaches_the_service() {
    let s = fake::suite();
    let endpoint = connect(&s);
    let receiver = attach(&s, &endpoint);
    let track = track(&receiver, 0);
    s.take_log();
    assert_eq!(receiver.cancel_fill(track, 0), Ok(()), "zero is a valid ID");
    assert_eq!(s.take_log(), ["cancel_fill track=0 id=0"]);
    for code in [
        sys::MOQ_ERR_STALE_HANDLE,
        sys::MOQ_ERR_UNSUPPORTED,
        sys::MOQ_ERR_CLOSED,
    ] {
        s.set("cancel_fill_result", i64::from(code));
        assert_eq!(
            receiver.cancel_fill(track, u64::MAX),
            Err(Error::from_code(code))
        );
    }
    assert_eq!(s.get("cancel_fill"), 4);
    // A track of another receiver never reaches the service.
    drop(receiver);
    let second = attach(&s, &endpoint);
    assert_eq!(second.cancel_fill(track, 1), Err(Error::INVAL));
    assert_eq!(s.get("cancel_fill"), 4);
}

static TRACK_PROPERTIES: [u8; 3] = [7, 7, 7];

/// An object whose charge is its 4-byte payload and its 3 bytes of track
/// properties; the payload's release is counted.
fn push_charged_object(receiver: &Receiver) {
    let mut payload = std::ptr::null_mut();
    let mut properties = std::ptr::null_mut();
    // SAFETY: static bytes; the release only counts. The properties are a
    // copy the object owns.
    unsafe {
        assert_eq!(
            sys::moq_rcbuf_wrap(
                sys::moq_alloc_default(),
                PAYLOAD.as_ptr(),
                PAYLOAD.len(),
                Some(count_release),
                std::ptr::null_mut(),
                &mut payload,
            ),
            sys::MOQ_OK
        );
        assert_eq!(
            sys::moq_rcbuf_create(
                sys::moq_alloc_default(),
                TRACK_PROPERTIES.as_ptr(),
                TRACK_PROPERTIES.len(),
                &mut properties,
            ),
            sys::MOQ_OK
        );
    }
    let object = sys::moq_media_object_t {
        track: raw_track(receiver, 0),
        packaging: sys::MOQ_MEDIA_PACKAGING_RAW,
        payload: fake::span(&PAYLOAD),
        payload_ref: payload,
        track_properties_ref: properties,
        ..Default::default()
    };
    // SAFETY: the provider copies the record and takes the references.
    unsafe { fake::moq5_fake_push_object(&object) };
}

#[test]
fn bounded_polls_take_only_what_fits() {
    let s = fake::suite();
    let endpoint = connect(&s);
    let receiver = attach(&s, &endpoint);
    RELEASES.store(0, Ordering::SeqCst);
    assert!(matches!(
        receiver.poll_object_within(u64::MAX),
        Ok(PollWithin::Empty)
    ));
    push_charged_object(&receiver);
    match receiver.poll_object_within(6) {
        Ok(PollWithin::TooLarge { charge }) => assert_eq!(charge, 7),
        other => panic!("a 7-byte object within 6: {other:?}"),
    }
    assert_eq!(s.get("object_cleanup"), 0, "nothing was dequeued");
    let (object, charge) = match receiver.poll_object_within(7) {
        Ok(PollWithin::Taken { object, charge }) => (object, charge),
        other => panic!("a 7-byte object within 7: {other:?}"),
    };
    assert_eq!(charge, 7);
    assert_eq!(object.charge(), 7, "the object's own measure agrees");
    assert_eq!(object.payload(), PAYLOAD);
    assert_eq!(object.track_properties(), Some(&TRACK_PROPERTIES[..]));
    assert!(matches!(
        receiver.poll_object_within(u64::MAX),
        Ok(PollWithin::Empty)
    ));
    drop(object);
    assert_eq!(s.get("object_cleanup"), 1);
    assert_eq!(RELEASES.load(Ordering::SeqCst), 1, "released once");

    // A record stamped outside the contract is released, not handed out.
    let v0 = std::mem::offset_of!(sys::moq_media_object_t, samples_owned) + 8;
    s.set("poll_object_stamp", (v0 - 1) as i64);
    push_charged_object(&receiver);
    assert_eq!(
        receiver.poll_object_within(u64::MAX).err(),
        Some(Error::ABI_MISMATCH)
    );
    assert_eq!(RELEASES.load(Ordering::SeqCst), 2);
    s.set("poll_object_stamp", v0 as i64);
    push_charged_object(&receiver);
    let object = match receiver.poll_object_within(u64::MAX) {
        Ok(PollWithin::Taken { object, .. }) => object,
        other => panic!("a v0 record: {other:?}"),
    };
    assert_eq!(
        object.track_properties(),
        None,
        "not reported under a v0 stamp"
    );
    assert!(object.metadata().is_none());
    drop(object);
    s.set("poll_object_stamp", 0);
    endpoint.set_interrupted(true);
    assert_eq!(
        receiver.poll_object_within(0).err(),
        Some(Error::INTERRUPTED)
    );
    endpoint.set_interrupted(false);
    s.set("poll_object_result", i64::from(sys::MOQ_ERR_CLOSED));
    assert_eq!(receiver.poll_object_within(0).err(), Some(Error::CLOSED));
}

#[test]
fn objects_report_their_draft22_metadata() {
    let s = fake::suite();
    let endpoint = connect(&s);
    let receiver = attach(&s, &endpoint);
    let mut loc = sys::moq_loc_metadata_t::default();
    // SAFETY: a writable struct of exactly the size passed.
    unsafe { sys::moq_loc_metadata_init_sized(&mut loc, std::mem::size_of_val(&loc)) };
    loc.present = sys::MOQ_LOC_METADATA_HAS_TIMESTAMP
        | sys::MOQ_LOC_METADATA_HAS_TIMESCALE
        | sys::MOQ_LOC_METADATA_HAS_MARKING
        | sys::MOQ_LOC_METADATA_HAS_VIDEO_CONFIG;
    loc.timestamp = 90;
    loc.timescale = 90_000;
    loc.marking_len = 1;
    loc.marking[0] = 0x20;
    loc.video_config = fake::span(CONFIG);
    let metadata = sys::moq_media_metadata_t {
        struct_size: std::mem::size_of::<sys::moq_media_metadata_t>() as u32,
        time_domain: sys::MOQ_MEDIA_TIME_DOMAIN_APPLICATION_MEDIA,
        time_us: 1000,
        loc,
        has_time_us: 1,
        independence_known: 1,
        independent: 1,
        ..Default::default()
    };
    // The full record, then one stamped through everything before the
    // metadata block.
    let short_of_metadata = std::mem::offset_of!(sys::moq_media_object_t, metadata) as i64;
    for (stamp, expected) in [(0, true), (short_of_metadata, false)] {
        s.set("poll_object_stamp", stamp);
        // SAFETY: the provider copies the record.
        unsafe {
            fake::moq5_fake_push_object(&sys::moq_media_object_t {
                track: raw_track(&receiver, 0),
                metadata,
                ..Default::default()
            })
        };
        let object = receiver
            .poll_object()
            .expect("poll_object on a live receiver")
            .expect("the pushed object is pollable");
        if !expected {
            assert!(
                object.metadata().is_none(),
                "a stamp short of the block reports none"
            );
            continue;
        }
        let view = object.metadata().expect("a draft-22 object's metadata");
        assert_eq!(view.time_domain(), TimeDomain::ApplicationMedia);
        assert_eq!(view.time_us(), Some(1000));
        assert_eq!(view.independent(), Some(true));
        assert_eq!(view.timestamp(), Some(90));
        assert_eq!(view.timescale(), Some(90_000));
        assert_eq!(view.marking(), Some(&[0x20][..]));
        assert_eq!(view.audio_level(), None);
        assert_eq!(view.video_config(), Some(CONFIG));
        assert_eq!(view.audio_config(), None);
        assert!(format!("{view:?}").contains("ApplicationMedia"));
    }
    s.set("poll_object_stamp", 0);
    // A legacy object's block is zero: no metadata.
    // SAFETY: as above.
    unsafe {
        fake::moq5_fake_push_object(&sys::moq_media_object_t {
            track: raw_track(&receiver, 0),
            ..Default::default()
        })
    };
    let object = receiver
        .poll_object()
        .expect("poll_object on a live receiver")
        .expect("the pushed object is pollable");
    assert!(object.metadata().is_none());
    assert_eq!(object.track_properties(), None, "no block");
}

#[test]
fn objects_report_their_codec_string() {
    let s = fake::suite();
    let endpoint = connect(&s);
    let receiver = attach(&s, &endpoint);
    const CODEC: &[u8] = b"avc1.64001f";
    let short_of_block = std::mem::offset_of!(sys::moq_media_object_t, loc_ext_present) as i64;
    for (stamp, present, expected) in [
        (0, true, Some("avc1.64001f")),
        (0, false, None),
        (short_of_block, true, None),
    ] {
        s.set("poll_object_stamp", stamp);
        // SAFETY: the provider copies the record; the span is static.
        unsafe {
            fake::moq5_fake_push_object(&sys::moq_media_object_t {
                track: raw_track(&receiver, 0),
                loc_ext_present: if present {
                    sys::MOQ_LOC_EXT_HAS_CODEC_STRING
                } else {
                    0
                },
                codec_string: fake::span(CODEC),
                ..Default::default()
            })
        };
        let object = receiver
            .poll_object()
            .expect("poll_object on a live receiver")
            .expect("the pushed object is pollable");
        assert_eq!(
            object.codec_string(),
            expected,
            "stamp {stamp}, present {present}"
        );
    }
    s.set("poll_object_stamp", 0);
}

#[test]
fn information_is_the_effective_configuration() {
    let s = fake::suite();
    let endpoint = connect(&s);
    let receiver = attach(&s, &endpoint);
    s.set(
        "info_time_mode",
        i64::from(sys::MOQ_MEDIA_TIME_SHARED_EPOCH),
    );
    s.set(
        "info_overflow_policy",
        i64::from(sys::MOQ_MEDIA_OVERFLOW_FLOW_CONTROL),
    );
    s.set("info_auto_subscribe", 1);
    s.set("info_terminals", 64);
    s.set(
        "info_companion",
        i64::from(sys::MOQ_MEDIA_COMPANION_D22_MSF01_LOC04_PUBLIC),
    );
    s.set("info_version", 22);
    s.set("poll_track_polled", 5);
    let info = receiver.info().expect("information on a live receiver");
    assert_eq!(info.time_mode, TimeMode::SharedEpoch);
    assert_eq!(info.overflow_policy, OverflowPolicy::FlowControl);
    assert_eq!((info.max_objects, info.max_bytes), (256, 32 << 20));
    assert!(info.auto_subscribe);
    assert_eq!(info.stream_terminals, Some(64));
    assert_eq!(
        info.companion_profile,
        CompanionProfile::D22Msf01Loc04Public
    );
    assert_eq!(info.transport_version, Some(Version::DRAFT_22));
    assert_eq!(info.track_events_polled, 5);
    assert_eq!(
        fake::field(&fake::line(&s.take_log(), "get_info "), "out_size"),
        std::mem::size_of::<sys::moq_media_receiver_info_t>().to_string()
    );
    s.set("info_time_mode", 9);
    s.set("info_overflow_policy", 0);
    s.set("info_terminals", 0);
    s.set(
        "info_companion",
        i64::from(sys::MOQ_MEDIA_COMPANION_D22_MSF01_LOC05_PUBLIC),
    );
    assert_eq!(
        receiver
            .info()
            .expect("information on a live receiver")
            .companion_profile,
        CompanionProfile::D22Msf01Loc05Public
    );
    s.set("info_companion", i64::from(sys::MOQ_MEDIA_COMPANION_AUTO));
    s.set("info_version", 0);
    let info = receiver.info().expect("information on a live receiver");
    assert_eq!(info.time_mode, TimeMode::Other(9));
    assert_eq!(info.overflow_policy, OverflowPolicy::Other(0));
    assert_eq!(info.stream_terminals, None, "the lane is off");
    assert_eq!(info.companion_profile, CompanionProfile::Auto, "unresolved");
    assert_eq!(info.transport_version, None, "no session observed yet");
    s.set(
        "info_stamp",
        (sys::MOQ_MEDIA_RECEIVER_INFO_V0_SIZE - 1) as i64,
    );
    assert_eq!(receiver.info().err(), Some(Error::ABI_MISMATCH));
    s.set("info_stamp", 9999);
    assert_eq!(receiver.info().err(), Some(Error::ABI_MISMATCH));
}

static MODE_NAME: &[u8] = b"per-program";
static TIMESTAMP_MODE_NAME: &[u8] = b"arrival-time";

#[test]
fn descriptions_carry_their_extension_records() {
    let s = fake::suite();
    let mut si_pids = [0x20u32, 0x21];
    let record = sys::moq_msf_mpeg2ts_t {
        struct_size: std::mem::size_of::<sys::moq_msf_mpeg2ts_t>() as u32,
        has_mode: true,
        mode: sys::MOQ_MSF_MPEG2TS_MODE_PER_PROGRAM,
        mode_name: fake::span(MODE_NAME),
        has_packet_size: true,
        packet_size: 192,
        has_program_number: true,
        program_number: 7,
        has_pcr_pid: true,
        pcr_pid: 0x101,
        has_mux_rate: true,
        mux_rate: 0,
        has_si_pids: true,
        si_pids: si_pids.as_mut_ptr(),
        si_pid_count: si_pids.len(),
        has_random_access: true,
        random_access: true,
        has_timestamp_mode: true,
        timestamp_mode: sys::MOQ_MSF_MPEG2TS_TIMESTAMP_ARRIVAL_TIME,
        timestamp_mode_name: fake::span(TIMESTAMP_MODE_NAME),
        malformed: sys::MOQ_MSF_MPEG2TS_F_MUX_RATE,
        ..Default::default()
    };
    let short = sys::moq_msf_mpeg2ts_t {
        struct_size: 8,
        ..record
    };
    let entries = [
        sys::moq_msf_track_ext_t {
            kind: sys::MOQ_MSF_EXT_MPEG2TS,
            u: sys::moq_msf_track_ext__bindgen_ty_1 { mpeg2ts: &record },
        },
        sys::moq_msf_track_ext_t {
            kind: 7,
            u: sys::moq_msf_track_ext__bindgen_ty_1 {
                mpeg2ts: std::ptr::null(),
            },
        },
    ];
    let short_entries = [sys::moq_msf_track_ext_t {
        kind: sys::MOQ_MSF_EXT_MPEG2TS,
        u: sys::moq_msf_track_ext__bindgen_ty_1 { mpeg2ts: &short },
    }];
    let endpoint = connect(&s);
    let receiver = attach(&s, &endpoint);
    let mut description = raw_description(true);
    description.extensions = entries.as_ptr();
    description.extension_count = entries.len();
    // The provider copies the record; its pointers reach locals that
    // outlive the receiver.
    set_description(&receiver, 0, &description);
    let track = track(&receiver, 0);
    let copy = receiver
        .track_description(track)
        .expect("the description of a discovered track copies");
    let kinds: Vec<u32> = copy
        .extensions()
        .map(|extension| match extension {
            TrackExtension::Mpeg2ts(_) => sys::MOQ_MSF_EXT_MPEG2TS,
            TrackExtension::Other(kind) => kind,
            _ => unreachable!("only the two kinds are listed"),
        })
        .collect();
    assert_eq!(kinds, [sys::MOQ_MSF_EXT_MPEG2TS, 7]);
    let ts = copy.mpeg2ts().expect("the track carries its record");
    assert_eq!(ts.mode(), Some(Mpeg2tsMode::PerProgram));
    assert_eq!(ts.mode_name(), Some(MODE_NAME));
    assert_eq!(ts.packet_size(), Some(192));
    assert_eq!(ts.es_pid(), None);
    assert_eq!(ts.program_number(), Some(7));
    assert_eq!(ts.pcr_pid(), Some(0x101));
    assert_eq!(ts.mux_rate(), Some(0), "present and malformed");
    assert_eq!(ts.si_pids(), Some(&[0x20, 0x21][..]));
    assert_eq!(ts.random_access(), Some(true));
    assert_eq!(ts.timestamp_mode(), Some(Mpeg2tsTimestampMode::ArrivalTime));
    assert_eq!(ts.timestamp_mode_name(), Some(TIMESTAMP_MODE_NAME));
    assert_eq!(ts.scte35_pid(), None);
    assert!(ts.malformed().contains(Mpeg2tsKeys::MUX_RATE));
    assert!(!ts.malformed().contains(Mpeg2tsKeys::MODE));
    assert!(format!("{ts:?}").contains("PerProgram"));

    // A record below its first published size is not read as one.
    description.extensions = short_entries.as_ptr();
    description.extension_count = 1;
    set_description(&receiver, 0, &description);
    let copy = receiver
        .track_description(track)
        .expect("the description of a discovered track copies");
    assert!(matches!(
        copy.extensions().next(),
        Some(TrackExtension::Other(kind)) if kind == sys::MOQ_MSF_EXT_MPEG2TS
    ));
    assert!(copy.mpeg2ts().is_none());

    // A stamp short of the list reports none.
    description.extensions = entries.as_ptr();
    description.extension_count = entries.len();
    set_description(&receiver, 0, &description);
    s.set("desc_stamp", sys::MOQ_MEDIA_TRACK_DESC_V0_SIZE as i64);
    let copy = receiver
        .track_description(track)
        .expect("the description of a discovered track copies");
    assert_eq!(copy.extensions().count(), 0);
    assert!(copy.mpeg2ts().is_none());
    drop(receiver);
}

static LOCMAF: &[u8] = b"locmaf";
static LOCMAF_VERSION: &[u8] = b"0.3";

/// A LOCMAF track (draft-einarsson-moq-locmaf-01 and -02) is described as
/// one, with the parsed record of its CMAF Header, its catalog record and
/// the packaging version the catalog signals; its Objects reach the
/// application as the CMAF chunks they stand for, through the ordinary CMAF
/// object path.
#[test]
fn locmaf_tracks_describe_their_header_and_deliver_cmaf() {
    let s = fake::suite();
    let endpoint = connect(&s);
    let receiver = attach(&s, &endpoint);
    let mut record = CMAF_RECORD.0;
    record.trak_count = 1;
    record.has_trex = true;
    record.trex_default_sample_description_index = 1;
    record.trex_default_sample_duration = 1024;
    record.trex_default_sample_flags = 0x0200_0000;
    let locmaf = sys::moq_msf_locmaf_t {
        struct_size: std::mem::size_of::<sys::moq_msf_locmaf_t>() as u32,
        has_version: true,
        version: fake::span(LOCMAF_VERSION),
        ..Default::default()
    };
    let entries = [sys::moq_msf_track_ext_t {
        kind: sys::MOQ_MSF_EXT_LOCMAF,
        u: sys::moq_msf_track_ext__bindgen_ty_1 { locmaf: &locmaf },
    }];
    let mut description = raw_description(true);
    description.info.packaging = sys::MOQ_MEDIA_PACKAGING_LOCMAF;
    description.packaging = fake::span(LOCMAF);
    description.cmaf = &record;
    description.extensions = entries.as_ptr();
    description.extension_count = entries.len();
    // The provider copies the description; its pointers reach locals that
    // outlive the receiver.
    set_description(&receiver, 0, &description);
    let track = track(&receiver, 0);
    let copy = receiver
        .track_description(track)
        .expect("the description of a discovered track copies");
    assert_eq!(copy.packaging(), Some(Packaging::Locmaf));
    assert_eq!(copy.packaging_name(), LOCMAF);
    let header = copy.init_info().expect("the CMAF Header's record");
    assert_eq!(header.timescale(), 90000);
    assert_eq!(header.trak_count(), Some(1));
    let trex = header.trex().expect("the header facts are reported");
    assert_eq!(trex.default_sample_duration, 1024);
    assert_eq!(trex.default_sample_flags, 0x0200_0000);
    let extension = copy
        .extensions()
        .next()
        .expect("the catalog record is listed");
    let TrackExtension::Locmaf(view) = extension else {
        panic!("{extension:?} is the LOCMAF record");
    };
    assert_eq!(view.version(), Some(LOCMAF_VERSION));
    assert!(!view.version_malformed());
    assert_eq!(view.packaging_metadata(), None);
    assert!(format!("{view:?}").contains("version"));
    assert!(copy.mpeg2ts().is_none());
    assert_eq!(copy.locmaf_version(), Some(LOCMAF_VERSION));
    assert_eq!(
        copy.locmaf_version().and_then(LocmafVersion::from_name),
        Some(LocmafVersion::V0_3)
    );

    // An MSF-01 catalog's 0.4 track: the record carries its packagingMetadata,
    // whose "version" key decides over a locmafVersion.
    let v04 = sys::moq_msf_locmaf_t {
        has_packaging_metadata: true,
        packaging_metadata: fake::span(b"version=0.4"),
        ..locmaf
    };
    let entries = [sys::moq_msf_track_ext_t {
        kind: sys::MOQ_MSF_EXT_LOCMAF,
        u: sys::moq_msf_track_ext__bindgen_ty_1 { locmaf: &v04 },
    }];
    description.extensions = entries.as_ptr();
    set_description(&receiver, 0, &description);
    let copy = receiver
        .track_description(track)
        .expect("the description of a discovered track copies");
    let Some(TrackExtension::Locmaf(view)) = copy.extensions().next() else {
        panic!("the LOCMAF record is listed");
    };
    assert_eq!(view.packaging_metadata(), Some(&b"version=0.4"[..]));
    assert_eq!(copy.locmaf_version(), Some(&b"0.4"[..]));
    assert_eq!(
        copy.locmaf_version().and_then(LocmafVersion::from_name),
        Some(LocmafVersion::V0_4)
    );
    let entries = [sys::moq_msf_track_ext_t {
        kind: sys::MOQ_MSF_EXT_LOCMAF,
        u: sys::moq_msf_track_ext__bindgen_ty_1 { locmaf: &locmaf },
    }];
    description.extensions = entries.as_ptr();
    set_description(&receiver, 0, &description);

    // A malformed version is present, empty and flagged; a record below its
    // first published size is not read as one.
    let malformed = sys::moq_msf_locmaf_t {
        version: sys::moq_bytes_t::default(),
        malformed: sys::MOQ_MSF_LOCMAF_F_VERSION,
        ..locmaf
    };
    let short = sys::moq_msf_locmaf_t {
        struct_size: 4,
        ..locmaf
    };
    for (record, readable) in [(&malformed, true), (&short, false)] {
        let entries = [sys::moq_msf_track_ext_t {
            kind: sys::MOQ_MSF_EXT_LOCMAF,
            u: sys::moq_msf_track_ext__bindgen_ty_1 { locmaf: record },
        }];
        description.extensions = entries.as_ptr();
        set_description(&receiver, 0, &description);
        let copy = receiver
            .track_description(track)
            .expect("the description of a discovered track copies");
        match copy.extensions().next() {
            Some(TrackExtension::Locmaf(view)) if readable => {
                assert_eq!(view.version(), Some(&b""[..]));
                assert!(view.version_malformed());
            }
            Some(TrackExtension::Other(kind)) if !readable => {
                assert_eq!(kind, sys::MOQ_MSF_EXT_LOCMAF);
            }
            other => panic!("{other:?} for a record that is readable: {readable}"),
        }
        set_description(&receiver, 0, &raw_description(true));
    }

    // The track's Objects are canonical CMAF: a fragment and its sample
    // table, no payload.
    RELEASES.store(0, Ordering::SeqCst);
    push_object(&receiver);
    let object = receiver
        .poll_object()
        .expect("poll_object on a live receiver")
        .expect("the pushed object is pollable");
    assert_eq!(object.packaging(), Some(Packaging::Cmaf));
    assert_eq!(object.fragment(), PAYLOAD);
    assert_eq!(object.payload(), b"");
    assert_eq!(object.samples().len(), 2);
    drop(object);
    assert_eq!(RELEASES.load(Ordering::SeqCst), 1);
    drop(receiver);
}

/// The six LOCMAF counters are one block: reported whole when the stamp
/// covers the last of them, else none of them.
#[test]
fn locmaf_counters_are_one_block() {
    let s = fake::suite();
    let endpoint = connect(&s);
    let receiver = attach(&s, &endpoint);
    let stats = receiver.stats().expect("stats on a live receiver");
    assert_eq!(
        (
            stats.locmaf_objects_rebuilt,
            stats.locmaf_objects_undecodable,
            stats.locmaf_objects_expired,
            stats.locmaf_objects_late,
            stats.locmaf_groups_evicted,
            stats.locmaf_resets
        ),
        (Some(30), Some(31), Some(32), Some(33), Some(34), Some(35))
    );
    let end = std::mem::offset_of!(sys::moq_media_receiver_stats_t, locmaf_resets) + 8;
    s.set("receiver_stats_stamp", (end - 1) as i64);
    let stats = receiver.stats().expect("stats on a live receiver");
    assert_eq!(stats.loc_order_forced, Some(29), "the block before it");
    assert_eq!(stats.locmaf_objects_rebuilt, None);
    assert_eq!(stats.locmaf_resets, None);
    s.set("receiver_stats_stamp", end as i64);
    let stats = receiver.stats().expect("stats on a live receiver");
    assert_eq!(stats.locmaf_resets, Some(35));
}

#[test]
fn fill_terminals_are_typed() {
    let s = fake::suite();
    let endpoint = connect(&s);
    let receiver = attach(&s, &endpoint);
    let cases = [
        (sys::MOQ_FILL_COMPLETE, FillReason::Complete),
        (sys::MOQ_FILL_NO_STREAM, FillReason::NoStream),
        (sys::MOQ_FILL_LOCAL_CANCELLED, FillReason::LocalCancelled),
        (
            sys::MOQ_FILL_PEER_CANCELLED_OR_RESET,
            FillReason::PeerCancelledOrReset,
        ),
        (sys::MOQ_FILL_LOCAL_ABORTED, FillReason::LocalAborted),
        (sys::MOQ_FILL_PARENT_REJECTED, FillReason::ParentRejected),
        (
            sys::MOQ_FILL_PARENT_TERMINATED,
            FillReason::ParentTerminated,
        ),
        (99, FillReason::Other(99)),
    ];
    let errors = [
        (sys::MOQ_FILL_ERROR_NONE, 0, FillError::None),
        (sys::MOQ_FILL_ERROR_STREAM, 0, FillError::Stream(0)),
        (
            sys::MOQ_FILL_ERROR_PARENT_REQUEST,
            0x10,
            FillError::ParentRequest(0x10),
        ),
        (sys::MOQ_FILL_ERROR_PARENT_DONE, 2, FillError::ParentDone(2)),
        (9, 5, FillError::Other { domain: 9, code: 5 }),
    ];
    for ((reason, typed), (domain, code, error)) in
        cases.into_iter().zip(errors.into_iter().cycle())
    {
        assert_eq!(typed.code(), reason);
        let mut terminal = raw_event(&receiver, sys::MOQ_MEDIA_TRACK_FILL_TERMINAL, 0);
        terminal.initiating_request_id = 11;
        terminal.fill_reason = reason;
        terminal.fill_error_domain = domain;
        terminal.fill_error_code = code;
        push_event(terminal);
        let event = receiver
            .poll_track()
            .expect("poll_track on a live receiver")
            .expect("the pushed event is pollable");
        let fill = event
            .fill_terminal()
            .expect("a FillTerminal event reports its terminal");
        assert_eq!(
            (fill.initiating_request_id, fill.reason, fill.error),
            (11, typed, error)
        );
    }
}
