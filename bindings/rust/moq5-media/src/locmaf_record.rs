//! LOCMAF in the catalog: the packaging versions
//! (draft-einarsson-moq-locmaf-01 and -02 section 5), and the record a
//! received catalog carries for a track.

use std::fmt;

use crate::{ffi, sys};

/// A LOCMAF packaging version (`moq_locmaf_version_t`, an open set): the
/// version a track's catalog entry names, which its Objects are encoded at.
/// A version this crate does not name keeps its code. Version 0.3 is
/// draft-einarsson-moq-locmaf-01's, carried as the track's locmafVersion;
/// 0.4 is draft-einarsson-moq-locmaf-02's, carried as the "version" key of
/// its packagingMetadata.
#[derive(Clone, Copy, PartialEq, Eq, Hash)]
pub struct LocmafVersion(u32);

impl LocmafVersion {
    /// Version 0.3 (`MOQ_LOCMAF_VERSION_0_3`).
    pub const V0_3: LocmafVersion = LocmafVersion(0x0000_0003);
    /// Version 0.4 (`MOQ_LOCMAF_VERSION_0_4`).
    pub const V0_4: LocmafVersion = LocmafVersion(0x0000_0004);

    /// A version from its `MOQ_LOCMAF_VERSION_*` value, known or not; 0 is
    /// `MOQ_LOCMAF_VERSION_UNSET`, which no track has.
    #[must_use]
    pub const fn from_code(code: u32) -> LocmafVersion {
        LocmafVersion(code)
    }

    /// The `MOQ_LOCMAF_VERSION_*` value.
    #[must_use]
    pub const fn code(self) -> u32 {
        self.0
    }

    /// The catalog spelling of a version this crate names ("0.3", "0.4",
    /// the `MOQ_MSF_LOCMAF_VERSION_*` strings); `None` for any other.
    #[must_use]
    pub fn name(self) -> Option<&'static str> {
        let spelled: &'static [u8] = match self {
            LocmafVersion::V0_3 => sys::MOQ_MSF_LOCMAF_VERSION_0_3,
            LocmafVersion::V0_4 => sys::MOQ_MSF_LOCMAF_VERSION_0_4,
            _ => return None,
        };
        std::str::from_utf8(spelled.strip_suffix(b"\0").unwrap_or(spelled)).ok()
    }

    /// The version a catalog spelling names, by its exact bytes; `None` for
    /// any other spelling.
    #[must_use]
    pub fn from_name(name: &[u8]) -> Option<LocmafVersion> {
        [LocmafVersion::V0_3, LocmafVersion::V0_4]
            .into_iter()
            .find(|version| version.name().map(str::as_bytes) == Some(name))
    }
}

// The spelling, or the code when this crate does not name it.
impl fmt::Debug for LocmafVersion {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self.name() {
            Some(name) => write!(f, "LocmafVersion({name})"),
            None => write!(f, "LocmafVersion({})", self.0),
        }
    }
}

/// A received track's LOCMAF record (`moq_msf_locmaf_t`, carried as the
/// track's `MOQ_MSF_EXT_LOCMAF` extension), borrowed from its owner: the
/// locmafVersion as the catalog carried it, without a verdict, and an
/// MSF-01 catalog's packagingMetadata for the track. The version a track is
/// decoded at is its description's `locmaf_version`, which the
/// packagingMetadata "version" key decides when present; a track whose
/// version the library does not support has no delivery path. A sender's
/// track declares the version itself.
#[derive(Clone, Copy)]
pub struct LocmafRecordRef<'receiver>(&'receiver sys::moq_msf_locmaf_t);

impl<'receiver> LocmafRecordRef<'receiver> {
    /// A view of `raw` when its stamp covers the first published record.
    ///
    /// # Safety
    /// The record's version span must be valid for reads for `'receiver`
    /// when `has_version` is set, and its packagingMetadata span likewise
    /// when the stamp covers it and `has_packaging_metadata` is set.
    #[must_use]
    pub unsafe fn from_raw(raw: &'receiver sys::moq_msf_locmaf_t) -> Option<Self> {
        ffi::covers(raw.struct_size, sys::MOQ_MSF_LOCMAF_V0_SIZE).then_some(LocmafRecordRef(raw))
    }

    /// locmafVersion as the catalog spelled it; `None` when absent, and
    /// empty when the value was not a JSON string
    /// ([`version_malformed`](LocmafRecordRef::version_malformed)).
    #[must_use]
    pub fn version(&self) -> Option<&'receiver [u8]> {
        // SAFETY: valid for 'receiver by from_raw's contract.
        self.0
            .has_version
            .then(|| unsafe { ffi::bytes(self.0.version) })
    }

    /// locmafVersion is present with a value that is not a JSON string.
    #[must_use]
    pub fn version_malformed(&self) -> bool {
        self.0.malformed & sys::MOQ_MSF_LOCMAF_F_VERSION != 0
    }

    /// An MSF-01 catalog's packagingMetadata on the track, verbatim; `None`
    /// when it has none or the record's stamp does not cover it. An MSF-02
    /// catalog's packagingMetadata is not in this record: the version it
    /// names reaches a receiver as the track description's
    /// `locmaf_version`.
    #[must_use]
    pub fn packaging_metadata(&self) -> Option<&'receiver [u8]> {
        let reported = ffi::covers(
            self.0.struct_size,
            ffi::field_end!(sys::moq_msf_locmaf_t, packaging_metadata, sys::moq_bytes_t),
        );
        // SAFETY: valid for 'receiver by from_raw's contract.
        (reported && self.0.has_packaging_metadata)
            .then(|| unsafe { ffi::bytes(self.0.packaging_metadata) })
    }

    /// The raw record; its spans borrow what `from_raw` was given, and its
    /// `malformed` bits are kept whole.
    #[must_use]
    pub fn raw(&self) -> &'receiver sys::moq_msf_locmaf_t {
        self.0
    }
}

// The version as text, not the raw span a derive would print.
impl fmt::Debug for LocmafRecordRef<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("LocmafRecordRef")
            .field("version", &self.version().map(String::from_utf8_lossy))
            .field("version_malformed", &self.version_malformed())
            .field(
                "packaging_metadata",
                &self.packaging_metadata().map(String::from_utf8_lossy),
            )
            .finish()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_record_reads_within_its_stamp() {
        let version = b"0.3";
        let record = sys::moq_msf_locmaf_t {
            struct_size: std::mem::size_of::<sys::moq_msf_locmaf_t>() as u32,
            has_version: true,
            version: ffi::span(version),
            malformed: 0,
            ..Default::default()
        };
        // SAFETY: the record's span borrows `version`, alive here.
        let view = unsafe { LocmafRecordRef::from_raw(&record) }.expect("a whole record");
        assert_eq!(view.version(), Some(&version[..]));
        assert!(!view.version_malformed());
        assert_eq!(
            format!("{view:?}"),
            "LocmafRecordRef { version: Some(\"0.3\"), version_malformed: false, \
             packaging_metadata: None }"
        );
        assert_eq!(view.packaging_metadata(), None);

        let malformed = sys::moq_msf_locmaf_t {
            version: sys::moq_bytes_t::default(),
            malformed: sys::MOQ_MSF_LOCMAF_F_VERSION | 0x80,
            ..record
        };
        // SAFETY: the record holds no span.
        let view = unsafe { LocmafRecordRef::from_raw(&malformed) }.expect("a whole record");
        assert_eq!(view.version(), Some(&b""[..]), "present, empty");
        assert!(view.version_malformed());
        assert_eq!(view.raw().malformed & 0x80, 0x80, "unknown bits are kept");

        let absent = sys::moq_msf_locmaf_t {
            has_version: false,
            ..record
        };
        // SAFETY: as above.
        let view = unsafe { LocmafRecordRef::from_raw(&absent) }.expect("a whole record");
        assert_eq!(view.version(), None);

        let short = sys::moq_msf_locmaf_t {
            struct_size: (sys::MOQ_MSF_LOCMAF_V0_SIZE - 1) as u32,
            ..record
        };
        // SAFETY: as above.
        assert!(unsafe { LocmafRecordRef::from_raw(&short) }.is_none());
    }

    #[test]
    fn packaging_metadata_reads_within_its_stamp() {
        let metadata = b"version=0.4";
        let record = sys::moq_msf_locmaf_t {
            struct_size: std::mem::size_of::<sys::moq_msf_locmaf_t>() as u32,
            has_packaging_metadata: true,
            packaging_metadata: ffi::span(metadata),
            ..Default::default()
        };
        // SAFETY: the record's span borrows `metadata`, alive here.
        let view = unsafe { LocmafRecordRef::from_raw(&record) }.expect("a whole record");
        assert_eq!(view.version(), None);
        assert_eq!(view.packaging_metadata(), Some(&metadata[..]));
        // A record stamped at the first published size: not read.
        let v0 = sys::moq_msf_locmaf_t {
            struct_size: sys::MOQ_MSF_LOCMAF_V0_SIZE as u32,
            ..record
        };
        // SAFETY: as above.
        let view = unsafe { LocmafRecordRef::from_raw(&v0) }.expect("a first-size record");
        assert_eq!(view.packaging_metadata(), None);
    }

    #[test]
    fn versions_have_their_catalog_spellings() {
        assert_eq!(LocmafVersion::V0_3.name(), Some("0.3"));
        assert_eq!(LocmafVersion::V0_4.name(), Some("0.4"));
        assert_eq!(LocmafVersion::from_code(5).name(), None);
        assert_eq!(LocmafVersion::from_code(0).name(), None);
        assert_eq!(LocmafVersion::from_name(b"0.4"), Some(LocmafVersion::V0_4));
        assert_eq!(LocmafVersion::from_name(b"0.3"), Some(LocmafVersion::V0_3));
        for other in [&b"0.40"[..], b" 0.4", b"0.5", b""] {
            assert_eq!(LocmafVersion::from_name(other), None);
        }
        assert_eq!(format!("{:?}", LocmafVersion::V0_4), "LocmafVersion(0.4)");
        assert_eq!(
            format!("{:?}", LocmafVersion::from_code(9)),
            "LocmafVersion(9)"
        );
    }
}
