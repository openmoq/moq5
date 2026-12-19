# Stage a fresh install into a private directory and check its exact contents.
# Out-of-tree by construction: the prefix is created here and removed first, so
# the check never inspects a prefix another run left behind.
set(stage "${BUILDDIR}/relay-install-surface-stage")
file(REMOVE_RECURSE "${stage}")
file(MAKE_DIRECTORY "${stage}")

execute_process(
    COMMAND ${CMAKE_COMMAND} --install "${BUILDDIR}" --prefix "${stage}"
    RESULT_VARIABLE rc OUTPUT_QUIET)
if(NOT rc EQUAL 0)
    message(FATAL_ERROR "cmake --install failed: ${rc}")
endif()

if("${LIBRARY_VERSION}" STREQUAL "" OR "${LIBRARY_SOVERSION}" STREQUAL "" OR
   "${LINE_SOVERSION}" STREQUAL "")
    message(FATAL_ERROR "LIBRARY_VERSION, LIBRARY_SOVERSION and LINE_SOVERSION are required")
endif()
if(LINE_SOVERSION STREQUAL LIBRARY_SOVERSION)
    message(FATAL_ERROR "the relay libraries' SOVERSION ${LIBRARY_SOVERSION} is the line's")
endif()
set(guard_args "${stage}" "${SRCROOT}" "${DEPLIB}"
    "${LIBRARY_VERSION}" "${LIBRARY_SOVERSION}")

execute_process(COMMAND "${BASH}" "${GUARD}" ${guard_args} RESULT_VARIABLE rc)
if(NOT rc EQUAL 0)
    message(FATAL_ERROR "install-surface check failed")
endif()

# Controls on the same stage. The guard admits this version's versioned file
# names in both the Mach-O and the ELF forms, so both are checked on either
# platform, and refuses a versioned file of any other version.
function(surface_control label mode)
    set(planted "")
    foreach(name IN LISTS ARGN)
        if(NOT EXISTS "${stage}/lib/${name}")
            file(WRITE "${stage}/lib/${name}" "")
            list(APPEND planted "${stage}/lib/${name}")
        endif()
    endforeach()
    execute_process(COMMAND "${BASH}" "${GUARD}" ${guard_args}
        RESULT_VARIABLE crc OUTPUT_QUIET ERROR_VARIABLE err)
    if(planted)
        file(REMOVE ${planted})
    endif()
    if(mode STREQUAL "admit")
        if(NOT crc EQUAL 0)
            message(FATAL_ERROR "control ${label}: refused\n${err}")
        endif()
    else()
        list(GET ARGN 0 stray)
        string(FIND "${err}" "private artifact installed: lib/${stray}" at)
        if(crc EQUAL 0 OR at EQUAL -1)
            message(FATAL_ERROR "control ${label}: lib/${stray} was not refused (rc ${crc})\n${err}")
        endif()
    endif()
    message(STATUS "control ${label}: ok")
endfunction()

if(LIBRARY_SOVERSION STREQUAL "0.9")
    set(other "0.8")
else()
    set(other "0.9")
endif()
set(current "")
foreach(lib libmoq5-relay libmoq5-relay-core)
    list(APPEND current
        "${lib}.${LIBRARY_SOVERSION}.dylib" "${lib}.${LIBRARY_VERSION}.dylib"
        "${lib}.so.${LIBRARY_SOVERSION}" "${lib}.so.${LIBRARY_VERSION}")
endforeach()
surface_control("this version's names" admit ${current})
surface_control("another version, Mach-O" refuse "libmoq5-relay.${other}.dylib")
surface_control("another version, ELF" refuse "libmoq5-relay-core.so.${other}")
# The relay libraries' SONAME carries the release: a file named for the
# compatibility line is refused like any other version's.
surface_control("the line's name, Mach-O" refuse "libmoq5-relay-core.${LINE_SOVERSION}.dylib")
surface_control("the line's name, ELF" refuse "libmoq5-relay.so.${LINE_SOVERSION}")
