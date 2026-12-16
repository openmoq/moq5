//! Safe Rust API for libmoq, the MOQ5 Media over QUIC library.
//!
//! This crate wraps libmoq's *service tier*: a managed [`Endpoint`]
//! (connection, MoQ session and network thread), a [`Sender`] that
//! publishes a namespace with an MSF/CMSF catalog, and a [`Receiver`] that
//! discovers and receives one. MPEG-TS tracks are written as transport
//! streams ([`Sender::write_mpeg2ts`]) and described by their records
//! ([`Mpeg2tsRecordRef`]); LOCMAF tracks ([`Packaging::Locmaf`]) are
//! written and received as CMAF chunks, the service encoding and decoding
//! them at the track's packaging version ([`LocmafVersion`]); on draft 22,
//! objects carry their LOC-04 metadata ([`ObjectMetadata`]) and their
//! track's Track Properties, and a subscription can ask for a fill of what
//! a relay retains ([`FillOptions`]). With the `player` feature, the
//! `player` module plays a receiver's tracks for the application's
//! decoders. The raw C API stays available as [`sys`] (the `moq5-sys`
//! crate), whose header comments are the contract; its generated names are
//! used qualified (`sys::moq_endpoint_cfg_t`) rather than imported, as one
//! large group of generated types.
//!
//! What the types enforce that C leaves to documentation:
//!
//! - **Teardown order.** Senders and receivers hold their endpoint, and the
//!   endpoint is stopped and destroyed only when its last handle drops.
//! - **Handle ownership.** Track handles are checked against the sender or
//!   receiver that issued them; a foreign one fails with [`Error::INVAL`]
//!   before reaching libmoq.
//! - **Buffer ownership.** [`Sender::write`] takes a [`Buffer`] and hands it
//!   back on failure; received [`MediaObject`]s release their buffers on
//!   drop, on the polling thread.
//! - **Sized records.** Every configuration is built with the library's
//!   sized initializer, so every field reaches the service; every sized
//!   output is read under the `struct_size` the library stamped, a field it
//!   did not report is `None`, and a stamp outside the contract is
//!   [`Error::ABI_MISMATCH`].
//! - **Snapshots.** A [`TrackDescription`] is the track's current state,
//!   copied under the receiver's lock; nothing reads the mutable native
//!   description concurrently with the service.
//! - **Threading.** [`Endpoint`] is `Send + Sync` (interrupting from another
//!   thread is the point of its latch); senders, receivers and players are
//!   `Send` but not `Sync`; media objects and player outputs stay on the
//!   polling thread (an output borrows its player); buffers move.
//!
//! **No application code runs on the service's threads.** This crate
//! installs no application callbacks and adopts no buffer whose
//! release runs application code: a buffer release only deallocates. So the
//! last [`Endpoint`] drop always happens on an application thread, and
//! `stop()` never joins the thread it runs on. Anything that would run
//! application code on a native thread (a raw endpoint from
//! [`Endpoint::from_raw`], a release given to [`Buffer::wrap_raw`]) is
//! `unsafe` and re-establishes that invariant itself.
//! Initial sender registration uses one internal endpoint task. Its concrete
//! configuration owns no application code or payloads, and its cancellation
//! handshake keeps the last endpoint drop on the application thread.
//!
//! Demand is observed, not signalled: [`Sender::is_ready`] and the
//! subscriber queries are point-in-time snapshots, and [`Sender::wait`] waits
//! for the write level (ready with send-queue headroom), not for a
//! subscriber.
//!
//! The public enums that mirror a native set and the records the library
//! stamps are `#[non_exhaustive]`: they grow with the C API, and an unknown
//! native value is carried as an `Other(raw)` variant.
//!
//! ```no_run
//! use moq5::{
//!     Buffer, Endpoint, EndpointConfig, MediaType, Namespace, Packaging, SendObject,
//!     SendTrackConfig, Sender, SenderConfig,
//! };
//!
//! # fn main() -> Result<(), Box<dyn std::error::Error>> {
//! let endpoint = Endpoint::connect(&EndpointConfig::new("https://relay.example:4443/moq"))?;
//! let sender = Sender::attach(&endpoint, &SenderConfig::live(Namespace::parse("live/demo")?))?;
//! let video = sender.add_track(
//!     &SendTrackConfig::new("video", MediaType::Video, Packaging::Raw, "avc1.42e01e")
//!         .bitrate(2_000_000),
//! )?;
//! let mut object = SendObject::new(Buffer::from_vec(vec![0u8; 100])?);
//! object.is_sync = true;
//! object.starts_group = true;
//! sender.write(video, object)?;
//! # Ok(())
//! # }
//! ```
//!
//! # Features
//!
//! - `player`: the `player` module, over `moq5-sys`'s player bindings. It
//!   needs an SDK built with the player (`MOQ_BUILD_PLAYBACK=ON`) and fails
//!   the build without one.
//!
//! # Linking
//!
//! `moq5-sys` finds the installed SDK through pkg-config (`libmoq5-service`);
//! see its documentation for `MOQ_PREFIX`, the tier features and the
//! supported SDK builds.

#![warn(missing_docs)]
#![deny(unsafe_op_in_unsafe_fn)]

pub use moq5_sys as sys;

pub use moq5_core::{
    libmoq_version, Buffer, Error, GroupOrder, Location, LocationFilter, Namespace, ObjectStatus,
    Result, SliceError, Version,
};
pub use moq5_media::{
    cmaf, CompanionProfile, LocMetadata, LocmafRecordRef, LocmafVersion, Marking, MediaType,
    Mpeg2tsKeys, Mpeg2tsMode, Mpeg2tsRecord, Mpeg2tsRecordRef, Mpeg2tsTimestampMode, MsfRevision,
    ObjectMetadata, Packaging, SapType, TimeDomain, TrackExtension,
};

mod endpoint;
mod ffi;
mod mpeg2ts;
#[cfg(feature = "player")]
pub mod player;
mod receiver;
mod sender;
mod sender_startup;
mod types;

pub use endpoint::{
    AuthToken, Backend, Endpoint, EndpointConfig, EndpointState, Protocol, Terminal,
    TerminalReason, UriMode, VersionOffer, WtProfile, TLS_GROUP_SECP256R1, TLS_GROUP_X25519,
};
pub use mpeg2ts::{Mpeg2tsInput, Mpeg2tsTrackStats, Mpeg2tsWriteError};
pub use receiver::{
    ContentProtectionRef, FillError, FillLoss, FillOptions, FillReason, FillTerminal, InitSource,
    LossReport, MediaObject, MediaTemplate, ObjectIdentity, OverflowPolicy, ParseDrop,
    ParseDropClass, PollWithin, Receiver, ReceiverConfig, ReceiverInfo, ReceiverStats, SapRecord,
    StartMode, StreamTerminal, StreamTerminalKind, SubscribeOptions, TimeMode, TimelineRecord,
    Track, TrackDescription, TrackEvent, TrackEventKind, TrackState,
};
pub use sender::{
    Backpressure, CmsfUrl, ContentProtection, DrmSystem, SendObject, SendTrack, SendTrackConfig,
    Sender, SenderConfig, SenderStats, TrackStats, WriteError,
};
pub use sender_startup::SenderStartup;
pub use types::{DeliveryOrigin, WaitResult};
