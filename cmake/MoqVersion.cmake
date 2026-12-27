# The library version, read from core/include/moq/version.h: the committed
# header is the one source of the version, so the build reads it rather than
# restating it. The root project includes this before project(); a helper
# that registers a library (MoqComponentExports.cmake) includes it too, so a
# project of its own that uses the helper gets the same version.
#
# Sets, as internal cache entries:
#   MOQ_VERSION_MAJOR, MOQ_VERSION_MINOR, MOQ_VERSION_PATCH
#       the numeric parts, which never carry a pre-release suffix;
#   MOQ_VERSION_FULL
#       MOQ_VERSION_STRING, pre-release suffix (-rc.1, -dev) included;
#   MOQ_LIBRARY_VERSION
#       MAJOR.MINOR.PATCH: a shared library's VERSION (its file name, and its
#       Mach-O current version), the CMake package version and pkg-config's
#       Version:, so version range checks hold during -rc and -dev; also the
#       SOVERSION of a library outside the line's promise (RELEASE_SONAME);
#   MOQ_LIBRARY_SOVERSION
#       the compatibility line, which a shared library's SONAME or install name
#       carries: MAJOR.MINOR while MAJOR is 0, MAJOR from 1.0.
#
# Reusable helpers read these, never PROJECT_VERSION, which belongs to
# whichever project included them.
include_guard(GLOBAL)

function(moq_read_version header)
    if(NOT EXISTS "${header}")
        message(FATAL_ERROR "Version header not found: ${header}")
    endif()
    file(STRINGS "${header}" lines
        REGEX "^[ \t]*#[ \t]*define[ \t]+MOQ_VERSION_(MAJOR|MINOR|PATCH|STRING)[ \t]")
    foreach(part IN ITEMS MAJOR MINOR PATCH STRING)
        set(found "")
        set(count 0)
        foreach(line IN LISTS lines)
            if(part STREQUAL "STRING")
                set(pattern "^[ \t]*#[ \t]*define[ \t]+MOQ_VERSION_STRING[ \t]+\"([^\"]*)\"[ \t]*$")
            else()
                set(pattern "^[ \t]*#[ \t]*define[ \t]+MOQ_VERSION_${part}[ \t]+(0|[1-9][0-9]*)[ \t]*$")
            endif()
            if(line MATCHES "^[ \t]*#[ \t]*define[ \t]+MOQ_VERSION_${part}[ \t]")
                math(EXPR count "${count} + 1")
                if(line MATCHES "${pattern}")
                    set(found "${CMAKE_MATCH_1}")
                endif()
            endif()
        endforeach()
        if(NOT count EQUAL 1 OR "${found}" STREQUAL "")
            message(FATAL_ERROR
                "${header}: expected one MOQ_VERSION_${part} definition "
                "(a number without leading zeros, or for STRING a quoted string); "
                "found ${count}")
        endif()
        set(v_${part} "${found}")
    endforeach()

    # The string is the numeric version, optionally followed by a semantic
    # versioning pre-release: dot-separated identifiers of [0-9A-Za-z-].
    set(numeric "${v_MAJOR}.${v_MINOR}.${v_PATCH}")
    string(LENGTH "${numeric}" numeric_length)
    string(SUBSTRING "${v_STRING}" 0 ${numeric_length} head)
    string(SUBSTRING "${v_STRING}" ${numeric_length} -1 tail)
    if(NOT head STREQUAL numeric OR
       NOT (tail STREQUAL "" OR tail MATCHES "^-[0-9A-Za-z-]+(\\.[0-9A-Za-z-]+)*$"))
        message(FATAL_ERROR
            "${header}: MOQ_VERSION_STRING \"${v_STRING}\" must be "
            "MOQ_VERSION_MAJOR.MINOR.PATCH (${numeric}), optionally followed by "
            "a pre-release such as -rc.1 or -dev")
    endif()

    if(v_MAJOR EQUAL 0)
        set(soversion "${v_MAJOR}.${v_MINOR}")
    else()
        set(soversion "${v_MAJOR}")
    endif()

    set(MOQ_VERSION_MAJOR "${v_MAJOR}" CACHE INTERNAL "libmoq5 major version")
    set(MOQ_VERSION_MINOR "${v_MINOR}" CACHE INTERNAL "libmoq5 minor version")
    set(MOQ_VERSION_PATCH "${v_PATCH}" CACHE INTERNAL "libmoq5 patch version")
    set(MOQ_VERSION_FULL "${v_STRING}" CACHE INTERNAL
        "libmoq5 version string, pre-release included")
    set(MOQ_LIBRARY_VERSION "${numeric}" CACHE INTERNAL
        "libmoq5 numeric version (MAJOR.MINOR.PATCH)")
    set(MOQ_LIBRARY_SOVERSION "${soversion}" CACHE INTERNAL
        "libmoq5 compatibility line carried by the SONAME / install name")

    # An existing build tree reconfigures when the header changes.
    set_property(DIRECTORY APPEND PROPERTY CMAKE_CONFIGURE_DEPENDS "${header}")
endfunction()

# moq_set_library_install_rpath(<target>)
#
# Give an installed shared library a relative runtime search path pointing at
# its own directory ($ORIGIN on ELF/UNIX, @loader_path on Apple) so sibling
# shared libraries installed alongside it load without relying on the
# consumer's DT_RUNPATH or host LC_RPATH. Static, interface, object and module
# targets, platforms without this mechanism (Windows, Android, Emscripten),
# and builds with CMAKE_SKIP_RPATH or CMAKE_SKIP_INSTALL_RPATH are left alone.
# If INSTALL_RPATH already carries entries (such as from -DCMAKE_INSTALL_RPATH),
# the sibling token is prepended so sibling lookups resolve first.
function(moq_set_library_install_rpath target)
    if(NOT TARGET "${target}")
        message(FATAL_ERROR "moq_set_library_install_rpath: no target ${target}")
    endif()
    get_target_property(type "${target}" TYPE)
    if(NOT type STREQUAL "SHARED_LIBRARY")
        return()
    endif()
    if(CMAKE_SKIP_RPATH OR CMAKE_SKIP_INSTALL_RPATH)
        return()
    endif()
    if(APPLE)
        set(token "@loader_path")
    elseif(UNIX AND NOT ANDROID AND NOT EMSCRIPTEN)
        set(token "$ORIGIN")
    else()
        return()
    endif()
    get_target_property(existing "${target}" INSTALL_RPATH)
    if(NOT existing OR existing STREQUAL "existing-NOTFOUND")
        set_target_properties("${target}" PROPERTIES INSTALL_RPATH "${token}")
    else()
        list(FIND existing "${token}" idx)
        if(idx EQUAL -1)
            list(PREPEND existing "${token}")
            set_target_properties("${target}" PROPERTIES INSTALL_RPATH "${existing}")
        endif()
    endif()
endfunction()

# moq_set_library_version(<target> [RELEASE_SONAME])
#
# VERSION and SOVERSION on a shared library: on Linux the SONAME
# lib<name>.so.<SOVERSION>, on Apple platforms the install name
# lib<name>.<SOVERSION>.dylib with compatibility version SOVERSION and current
# version VERSION. A static, interface or object library is left alone, and so
# is a platform without versioned names (Windows DLLs; Android, which ignores
# SOVERSION).
#
# SOVERSION is the compatibility line. RELEASE_SONAME, for a library outside
# the line's API and ABI promise, makes it the release (MOQ_LIBRARY_VERSION):
# its SONAME or install name is then the file itself, so a binary linked
# against one release never loads another.
function(moq_set_library_version target)
    cmake_parse_arguments(PARSE_ARGV 1 arg "RELEASE_SONAME" "" "")
    if(DEFINED arg_UNPARSED_ARGUMENTS)
        message(FATAL_ERROR
            "moq_set_library_version: unexpected arguments: ${arg_UNPARSED_ARGUMENTS}")
    endif()
    if(NOT TARGET "${target}")
        message(FATAL_ERROR "moq_set_library_version: no target ${target}")
    endif()
    get_target_property(type "${target}" TYPE)
    if(NOT type STREQUAL "SHARED_LIBRARY")
        return()
    endif()
    if("${MOQ_LIBRARY_VERSION}" STREQUAL "" OR "${MOQ_LIBRARY_SOVERSION}" STREQUAL "")
        message(FATAL_ERROR "moq_set_library_version: the version has not been read")
    endif()
    set(soversion "${MOQ_LIBRARY_SOVERSION}")
    if(arg_RELEASE_SONAME)
        set(soversion "${MOQ_LIBRARY_VERSION}")
    endif()
    set_target_properties("${target}" PROPERTIES
        VERSION "${MOQ_LIBRARY_VERSION}"
        SOVERSION "${soversion}")
    moq_set_library_install_rpath("${target}")
endfunction()

get_filename_component(_moq_version_header
    "${CMAKE_CURRENT_LIST_DIR}/../core/include/moq/version.h" ABSOLUTE)
moq_read_version("${_moq_version_header}")
unset(_moq_version_header)
