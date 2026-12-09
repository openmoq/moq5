#ifndef MOQ_SERVICE_SHIM_H
#define MOQ_SERVICE_SHIM_H

/* The installed C service tier (pkg-config: libmoq5-service), built with
 * the playback engine (the media player). The service headers pull
 * types.h/session.h/media_object.h/cmaf.h/msf.h/playback.h transitively;
 * rcbuf.h is included for the sender's payload buffers. */
#include <moq/endpoint.h>
#include <moq/media_receiver.h>
#include <moq/media_sender.h>
#include <moq/media_player.h>
#include <moq/rcbuf.h>

/* Typed accessors also work when Swift cannot import a UINT16_C macro. */
static inline uint16_t moq_swift_tls_group_x25519(void)
{
    return MOQ_TLS_GROUP_X25519;
}

static inline uint16_t moq_swift_tls_group_secp256r1(void)
{
    return MOQ_TLS_GROUP_SECP256R1;
}

/* Swift does not import these UINT32_C macros. Keep their mapping in C so the
 * binding follows the SDK constants without publishing any library symbols. */
static inline moq_media_companion_profile_t moq_swift_media_companion_auto(void)
{
    return MOQ_MEDIA_COMPANION_AUTO;
}

static inline moq_media_companion_profile_t moq_swift_media_companion_legacy(void)
{
    return MOQ_MEDIA_COMPANION_LEGACY_MSF01_LOC01;
}

static inline moq_media_companion_profile_t moq_swift_media_companion_d22_public(void)
{
    return MOQ_MEDIA_COMPANION_D22_MSF01_LOC04_PUBLIC;
}

static inline moq_media_companion_profile_t moq_swift_media_companion_d22_loc05_public(void)
{
    return MOQ_MEDIA_COMPANION_D22_MSF01_LOC05_PUBLIC;
}

static inline uint32_t moq_swift_loc_ext_has_codec_string(void)
{
    return MOQ_LOC_EXT_HAS_CODEC_STRING;
}

static inline uint32_t moq_swift_loc_metadata_has_timestamp(void)
{
    return MOQ_LOC_METADATA_HAS_TIMESTAMP;
}

static inline uint32_t moq_swift_loc_metadata_has_timescale(void)
{
    return MOQ_LOC_METADATA_HAS_TIMESCALE;
}

static inline uint32_t moq_swift_loc_metadata_has_marking(void)
{
    return MOQ_LOC_METADATA_HAS_MARKING;
}

static inline uint32_t moq_swift_loc_metadata_has_audio_level(void)
{
    return MOQ_LOC_METADATA_HAS_AUDIO_LEVEL;
}

static inline uint32_t moq_swift_loc_metadata_has_video_config(void)
{
    return MOQ_LOC_METADATA_HAS_VIDEO_CONFIG;
}

static inline uint32_t moq_swift_loc_metadata_has_audio_config(void)
{
    return MOQ_LOC_METADATA_HAS_AUDIO_CONFIG;
}

static inline moq_media_time_domain_t moq_swift_media_time_domain_none(void)
{
    return MOQ_MEDIA_TIME_DOMAIN_NONE;
}

static inline moq_media_time_domain_t moq_swift_media_time_domain_unix_us(void)
{
    return MOQ_MEDIA_TIME_DOMAIN_UNIX_US;
}

static inline moq_media_time_domain_t moq_swift_media_time_domain_application_media(void)
{
    return MOQ_MEDIA_TIME_DOMAIN_APPLICATION_MEDIA;
}

static inline uint32_t moq_swift_media_init_source_none(void)
{
    return MOQ_MEDIA_INIT_SOURCE_NONE;
}

static inline uint32_t moq_swift_media_init_source_inline(void)
{
    return MOQ_MEDIA_INIT_SOURCE_INLINE;
}

static inline uint32_t moq_swift_media_init_source_track_property(void)
{
    return MOQ_MEDIA_INIT_SOURCE_TRACK_PROPERTY;
}

static inline uint32_t moq_swift_media_init_source_object_property(void)
{
    return MOQ_MEDIA_INIT_SOURCE_OBJECT_PROPERTY;
}

#endif
