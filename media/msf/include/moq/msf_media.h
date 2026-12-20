#ifndef MOQ_MSF_MEDIA_H
#define MOQ_MSF_MEDIA_H

/*
 * MSF catalog track → media track info convenience helper.
 *
 * Derives a moq_media_track_info_t from an MSF catalog track
 * entry, handling media-type classification (role or codec),
 * packaging mapping, base64 initData decode, and CMAF init
 * segment parsing for timescale.
 *
 * When initData is decoded -- a CMAF init segment, or a RAW/LOC
 * track's initData when out_init_buf is supplied -- the caller
 * supplies an allocator for the base64-decoded buffer, which is
 * returned via out_init_buf so the caller controls its lifetime
 * (out_init's spans borrow from it).
 *
 * For non-CMAF tracks no allocation is performed unless the
 * catalog carries initData and out_init_buf is non-NULL.
 *
 * Does not depend on moq_playback_t.
 *
 * Link against moq::msf (which depends on moq::media-object,
 * moq::cmaf, moq::core).
 */

#include <moq/msf.h>
#include <moq/media_object.h>
#include <moq/cmaf.h>

#ifdef __cplusplus
extern "C" {
#endif

/*
 * Derive media track info from an MSF catalog track.
 *
 * On success, fills out_info with media type, packaging, timescale and the
 * negotiated transport draft. Both outputs are sized: at most out_info_size
 * and out_init_size bytes are cleared and written, never more, and each
 * record's struct_size records what was actually written.
 *
 * `transport_version` is the draft the LIVE SESSION negotiated. It is the
 * authority for the object-property integer codec; a catalog describes the
 * track and never the session carrying it, so it cannot be derived here.
 * Read it from the session (moq_session_version()), not from endpoint
 * configuration or an offered preference.
 *
 * Media type: the `role` field is OPTIONAL (MSF-01 §5.2.6) and custom roles are
 * allowed, so it cannot solely gate classification:
 *   - "video" / "audio" map directly;
 *   - a reserved NON-media role (mediatimeline, eventtimeline, caption,
 *     subtitle, log, metrics) is rejected (MOQ_ERR_INVAL) even with a codec;
 *   - any other role (a custom role, or a media-like reserved role such as
 *     audiodescription / signlanguage) OR an absent role falls back to the
 *     `codec` prefix (required for audio/video tracks, §5.2.18; e.g.
 *     avc1/hev1/av01/vp09 ⇒ video, mp4a/opus ⇒ audio).
 * If neither a role nor a classifiable codec yields a media type, returns
 * MOQ_ERR_INVAL.
 *
 * CMAF with initData:
 *   Always decodes and parses the CMAF init segment to derive
 *   timescale, regardless of whether out_init is NULL.
 *
 *   If out_init is non-NULL, it receives the parsed header record
 *   (moq_cmaf_parse_init_sized() into out_init_size bytes).
 *   out_init_buf must also be non-NULL in this case (returns
 *   MOQ_ERR_INVAL otherwise), because out_init's spans borrow from
 *   the decoded buffer. The caller must call
 *   moq_rcbuf_decref(*out_init_buf) when done.
 *
 *   If out_init is NULL, the decoded buffer is released
 *   internally after extracting timescale. No allocation
 *   outlives the call.
 *
 * CMAF without initData:
 *   If out_init is non-NULL, returns MOQ_ERR_INVAL — the
 *   caller asked for CMAF init details but none are available.
 *   If out_init is NULL, falls back to MSF timescale field.
 *   If neither initData nor MSF timescale exists, returns
 *   MOQ_ERR_INVAL (CMAF requires a usable timescale).
 *
 * Non-CMAF (RAW/LOC) handling:
 *   Timescale uses the MSF timescale field (or 0 if absent).
 *   A RAW/LOC track's initData is the encoder's decoder config
 *   (extradata) verbatim -- there is no container to parse. When
 *   the track has initData and out_init_buf is non-NULL, the
 *   base64 initData is decoded into *out_init_buf and (if out_init
 *   is non-NULL) out_init->codec_config is set to those bytes, so
 *   callers read decoder extradata from codec_config uniformly
 *   across packagings. The caller owns *out_init_buf
 *   (moq_rcbuf_decref when done); the other out_init fields stay
 *   zeroed: there is no parsed header. When the track has no
 *   initData, or out_init_buf is NULL, *out_init_buf stays NULL and
 *   out_init stays zeroed.
 *
 * MPEG-2 TS ("mpeg2ts", draft-gregoire-moq-msfts):
 *   The track must pass
 *   moq_msf_track_mpeg2ts_check() (otherwise MOQ_ERR_INVAL: a subscriber
 *   MUST reject it). Packaging MOQ_MEDIA_PACKAGING_MPEG2TS and timescale from
 *   the catalog or 0. Packet size stays in the typed catalog extension: pass
 *   it through moq_media_object_parse_cfg_t, never the frozen info. Media type:
 *   role "audio" is audio; a PSI/SI table role ("pat", "pmt", "nit",
 *   "sdt", "eit", "tdt", "scte35") or a reserved non-media role is
 *   MOQ_ERR_INVAL; any other role, or none, is video. With out_init_buf,
 *   initData (the PAT/PMT source packets) is decoded into *out_init_buf when
 *   it is whole source packets with their sync bytes, and left out
 *   otherwise; out_init->codec_config stays empty either way.
 *
 * LOCMAF ("locmaf", draft-einarsson-moq-locmaf-01 and -02):
 *   The track's packaging version is judged first
 *   (moq_msf_track_locmaf_check(): 0.3 and 0.4 are supported):
 *   a version this build does not support returns MOQ_ERR_UNSUPPORTED (a
 *   receiver MUST NOT subscribe to it), and a missing or malformed one
 *   MOQ_ERR_INVAL; either way out_info holds only transport_version. Then
 *   packaging MOQ_MEDIA_PACKAGING_LOCMAF, with media type, initData and
 *   timescale exactly as for CMAF above: the track's header is a CMAF Header.
 *
 * alloc is required to decode initData (CMAF, or RAW/LOC or MPEG2TS with
 * out_init_buf). If NULL for such tracks, returns MOQ_ERR_INVAL.
 *
 * Refuses rather than downgrading, writing nothing:
 *   - out_info_size too small to cover `transport_version` is MOQ_ERR_INVAL,
 *     NOT a v0 result: a caller that cannot hold the version would silently
 *     take the legacy draft-16 contract at parse time;
 *   - a transport_version of 0 is MOQ_ERR_INVAL, and any other version this
 *     build does not support is MOQ_ERR_UNSUPPORTED;
 *   - out_init != NULL with out_init_size below MOQ_CMAF_INIT_INFO_V0_SIZE
 *     is MOQ_ERR_INVAL.
 *
 * Returns MOQ_OK on success.
 * Returns MOQ_ERR_INVAL if:
 *   - track or out_info is NULL
 *   - track has a reserved non-media role (timeline/text/log/metrics)
 *   - track has neither "video"/"audio" role, nor (for any other/absent role) a
 *     classifiable audio/video codec
 *   - track has unsupported packaging
 *   - out_init != NULL but out_init_buf == NULL for CMAF with initData
 *   - out_init != NULL for CMAF without initData
 *   - CMAF without initData and without MSF timescale
 *   - alloc is NULL on an initData decode path that needs it
 *     (CMAF initData, or RAW/LOC initData with out_init_buf)
 * Returns MOQ_ERR_PROTO if CMAF initData is malformed.
 * Returns MOQ_ERR_UNSUPPORTED for a transport_version, or a LOCMAF track's
 *   packaging version, this build does not support.
 * Returns MOQ_ERR_NOMEM if base64 decode allocation fails.
 */
MOQ_API moq_result_t moq_msf_track_to_media_info_sized(
    const moq_alloc_t *alloc,
    const moq_msf_track_t *track,
    moq_media_track_info_t *out_info,
    size_t out_info_size,
    moq_version_t transport_version,
    moq_cmaf_init_info_t *out_init,
    size_t out_init_size,
    moq_rcbuf_t **out_init_buf);

#ifdef __cplusplus
}
#endif

#endif /* MOQ_MSF_MEDIA_H */
