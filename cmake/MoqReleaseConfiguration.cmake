# The release configuration of record: the option set a release's shared
# libraries are built with, and the one whose exports the committed symbol
# lists (<component>/abi/*.symbols and the media tiers' tests/*.symbols)
# describe exactly. Some libraries export more when more of the tree is
# built (the service with MPEG-TS, LOCMAF and the player; the catalog parser
# with the media object), so one configuration is named. Every other
# configuration is a supported build whose libraries export a subset of the
# lists.
#
#   on:  shared libraries; the simulator; every media tier (LOC, CMAF,
#        MPEG-TS, codec signaling, the CMAF writer, LOCMAF, the media object,
#        MSF, playback); the service; the PicoQUIC adapter with its threaded
#        helper; the PicoQUIC WebTransport adapter with its managed facade;
#        the OpenSSL certificate verifier;
#   off: the other transport adapters (mvfst, proxygen, wtquic, MsQuic, the
#        browser facade).
include_guard(GLOBAL)

set(MOQ_RELEASE_CONFIGURATION_ON
    BUILD_SHARED_LIBS MOQ_BUILD_SIM MOQ_BUILD_LOC MOQ_BUILD_CMAF MOQ_BUILD_MPEG2TS
    MOQ_BUILD_CODEC_SIGNALING MOQ_BUILD_CMAF_PACKAGER MOQ_BUILD_LOCMAF
    MOQ_BUILD_MEDIA_OBJECT MOQ_BUILD_MSF MOQ_BUILD_PLAYBACK MOQ_BUILD_SERVICE
    MOQ_BUILD_ADAPTER_PICOQUIC MOQ_BUILD_PQ_THREADED MOQ_BUILD_ADAPTER_PICO_WT
    MOQ_BUILD_PICO_WT_MANAGED)
set(MOQ_RELEASE_CONFIGURATION_OFF
    MOQ_BUILD_ADAPTER_MVFST MOQ_BUILD_ADAPTER_PROXYGEN MOQ_BUILD_ADAPTER_WTQUIC
    MOQ_BUILD_WTQUIC_NETWORK_MANAGED MOQ_BUILD_WTQUIC_MSQUIC_MANAGED
    MOQ_BUILD_ADAPTER_MSQUIC MOQ_BUILD_MSQUIC_MANAGED MOQ_BUILD_WASM_WT_MANAGED)

# out: TRUE when this build is the release configuration of record; why:
# the first option that differs, empty when it is.
function(moq_release_configuration out why)
    foreach(option IN LISTS MOQ_RELEASE_CONFIGURATION_ON)
        if(NOT ${option})
            set(${out} FALSE PARENT_SCOPE)
            set(${why} "${option} is OFF" PARENT_SCOPE)
            return()
        endif()
    endforeach()
    foreach(option IN LISTS MOQ_RELEASE_CONFIGURATION_OFF)
        if(${option})
            set(${out} FALSE PARENT_SCOPE)
            set(${why} "${option} is ON" PARENT_SCOPE)
            return()
        endif()
    endforeach()
    if(NOT MOQ_PICOQUIC_VERIFY_BACKEND MATCHES "^(auto|openssl)$")
        set(${out} FALSE PARENT_SCOPE)
        set(${why} "the certificate verifier is ${MOQ_PICOQUIC_VERIFY_BACKEND}" PARENT_SCOPE)
        return()
    endif()
    set(${out} TRUE PARENT_SCOPE)
    set(${why} "" PARENT_SCOPE)
endfunction()
