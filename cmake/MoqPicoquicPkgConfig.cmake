# <path> made absolute, normal and, as far as it exists, symlink-free: its
# longest existing ancestor is resolved and the rest appended as written, so
# a not-yet-created install prefix compares like an existing one.
function(_moq_pc_canonical path out_var)
    cmake_path(ABSOLUTE_PATH path NORMALIZE OUTPUT_VARIABLE _p)
    set(_head "${_p}")
    set(_tail "")
    while(NOT EXISTS "${_head}")
        cmake_path(GET _head FILENAME _leaf)
        cmake_path(GET _head PARENT_PATH _parent)
        if(_parent STREQUAL _head)
            break()
        endif()
        if(_tail STREQUAL "")
            set(_tail "${_leaf}")
        else()
            set(_tail "${_leaf}/${_tail}")
        endif()
        set(_head "${_parent}")
    endwhile()
    if(EXISTS "${_head}")
        file(REAL_PATH "${_head}" _head)
    endif()
    if(_tail STREQUAL "")
        set(${out_var} "${_head}" PARENT_SCOPE)
    else()
        cmake_path(APPEND _head "${_tail}" OUTPUT_VARIABLE _joined)
        set(${out_var} "${_joined}" PARENT_SCOPE)
    endif()
endfunction()

# How a .pc names an installed provider directory <dir>: "${prefix}/<rel>"
# when it lies inside CMAKE_INSTALL_PREFIX, its fixed absolute path when it
# lies outside (an external install the .pc cannot relocate); "" when it is
# exactly <prefix>/<same_as> (LibMoQ's own directory of that kind, which the
# .pc already names).
function(_moq_pc_provider_dir dir same_as out_var)
    _moq_pc_canonical("${dir}" _d)
    _moq_pc_canonical("${CMAKE_INSTALL_PREFIX}" _prefix)
    file(RELATIVE_PATH _rel "${_prefix}" "${_d}")
    if(_rel MATCHES "^\\.\\.(/|$)" OR IS_ABSOLUTE "${_rel}")
        set(${out_var} "${_d}" PARENT_SCOPE)
    elseif(_rel STREQUAL "${same_as}")
        set(${out_var} "" PARENT_SCOPE)
    elseif(_rel STREQUAL "")
        set(${out_var} "\${prefix}" PARENT_SCOPE)
    else()
        set(${out_var} "\${prefix}/${_rel}" PARENT_SCOPE)
    endif()
endfunction()

# The real target behind picoquic::<name> when it is an IMPORTED (installed
# package) target; "" when it is absent or built here.
function(_moq_picoquic_imported name out_var)
    set(${out_var} "" PARENT_SCOPE)
    if(NOT TARGET picoquic::${name})
        return()
    endif()
    get_target_property(_real picoquic::${name} ALIASED_TARGET)
    if(NOT _real)
        set(_real picoquic::${name})
    endif()
    get_target_property(_imp ${_real} IMPORTED)
    if(_imp)
        set(${out_var} "${_real}" PARENT_SCOPE)
    endif()
endfunction()

# The library directory an installed picoquic package's picoquic-core
# archive lies in, as _moq_pc_provider_dir names it against LibMoQ's own
# libdir; "" when picoquic is built here, its archive is in LibMoQ's libdir,
# or its location is not known.
function(_moq_picoquic_libdir_flag out_var)
    set(${out_var} "" PARENT_SCOPE)
    _moq_picoquic_imported(picoquic-core _real)
    if(NOT _real)
        return()
    endif()
    get_target_property(_loc ${_real} IMPORTED_LOCATION)
    if(NOT _loc)
        get_target_property(_cfgs ${_real} IMPORTED_CONFIGURATIONS)
        foreach(_cfg IN LISTS _cfgs)
            get_target_property(_loc ${_real} IMPORTED_LOCATION_${_cfg})
            if(_loc)
                break()
            endif()
        endforeach()
    endif()
    if(NOT _loc)
        return()
    endif()
    get_filename_component(_dir "${_loc}" DIRECTORY)
    _moq_pc_provider_dir("${_dir}" "${CMAKE_INSTALL_LIBDIR}" _named)
    if(_named)
        set(${out_var} "-L${_named}" PARENT_SCOPE)
    endif()
endfunction()

# The library a FindOpenSSL-style result names: <value> itself, or for a
# per-configuration pair ("optimized;<release>;debug;<debug>") its release
# library. "" when it names none.
function(_moq_pc_release_library value out_var)
    set(_skip FALSE)
    foreach(_item IN LISTS value)
        if(_skip)
            set(_skip FALSE)
        elseif(_item STREQUAL "debug")
            set(_skip TRUE)
        elseif(NOT _item MATCHES "^(optimized|general)$")
            set(${out_var} "${_item}" PARENT_SCOPE)
            return()
        endif()
    endforeach()
    set(${out_var} "" PARENT_SCOPE)
endfunction()

# The name a -l flag gives the library file <path> on this platform: its file
# name without the platform's import, static or shared library prefix and
# suffix. libssl.lib is -llibssl for MSVC, where -l<name> means <name>.lib;
# libssl.dll.a and libssl.a (MinGW), libssl.so and libssl.dylib are -lssl.
# <fallback> when <path> is empty or its name has none of those forms (a
# versioned libssl.so.3).
function(_moq_pc_link_name path fallback out_var)
    set(${out_var} "${fallback}" PARENT_SCOPE)
    _moq_pc_release_library("${path}" _path)
    if(_path STREQUAL "")
        return()
    endif()
    get_filename_component(_file "${_path}" NAME)
    string(LENGTH "${_file}" _n)
    # The import suffix first: MinGW's .dll.a also ends in its static .a.
    set(_forms
        "${CMAKE_IMPORT_LIBRARY_PREFIX}|${CMAKE_IMPORT_LIBRARY_SUFFIX}"
        "${CMAKE_STATIC_LIBRARY_PREFIX}|${CMAKE_STATIC_LIBRARY_SUFFIX}"
        "${CMAKE_SHARED_LIBRARY_PREFIX}|${CMAKE_SHARED_LIBRARY_SUFFIX}")
    foreach(_suffix IN LISTS CMAKE_EXTRA_SHARED_LIBRARY_SUFFIXES)
        list(APPEND _forms "${CMAKE_SHARED_LIBRARY_PREFIX}|${_suffix}")
    endforeach()
    foreach(_form IN LISTS _forms)
        string(REPLACE "|" ";" _form "${_form}")
        list(GET _form 0 _pre)
        list(LENGTH _form _parts)
        set(_suf "")
        if(_parts GREATER 1)
            list(GET _form 1 _suf)
        endif()
        string(LENGTH "${_pre}" _np)
        string(LENGTH "${_suf}" _ns)
        math(EXPR _stem "${_n} - ${_np} - ${_ns}")
        if(_ns EQUAL 0 OR _stem LESS 1)
            continue()
        endif()
        string(SUBSTRING "${_file}" 0 ${_np} _head)
        math(EXPR _at "${_n} - ${_ns}")
        string(SUBSTRING "${_file}" ${_at} -1 _tail)
        if(_head STREQUAL _pre AND _tail STREQUAL _suf)
            string(SUBSTRING "${_file}" ${_np} ${_stem} _name)
            set(${out_var} "${_name}" PARENT_SCOPE)
            return()
        endif()
    endforeach()
endfunction()

# The system libraries named on the link interfaces of <targets> and of every
# target they link, in first-seen order: bare names such as ws2_32, as
# target_link_libraries() declares a Windows system library. Paths, flags,
# other targets' names and generator expressions are not system libraries;
# a $<LINK_ONLY:...> entry (a static library's private dependency) is read
# through.
function(_moq_pc_system_libs out_var)
    set(_names "")
    set(_seen "")
    set(_todo ${ARGN})
    while(NOT "${_todo}" STREQUAL "")
        list(POP_FRONT _todo _target)
        if(NOT TARGET "${_target}")
            continue()
        endif()
        get_target_property(_real "${_target}" ALIASED_TARGET)
        if(NOT _real)
            set(_real "${_target}")
        endif()
        if(_real IN_LIST _seen)
            continue()
        endif()
        list(APPEND _seen "${_real}")
        get_target_property(_links "${_real}" INTERFACE_LINK_LIBRARIES)
        if(NOT _links)
            continue()
        endif()
        foreach(_item IN LISTS _links)
            if(_item MATCHES "^\\$<LINK_ONLY:([^$<>]+)>$")
                set(_item "${CMAKE_MATCH_1}")
            endif()
            if(TARGET "${_item}")
                list(APPEND _todo "${_item}")
            elseif(_item MATCHES "^([A-Za-z0-9_]+)(\\.lib)?$")
                list(APPEND _names "${CMAKE_MATCH_1}")
            endif()
        endforeach()
    endwhile()
    list(REMOVE_DUPLICATES _names)
    set(${out_var} "${_names}" PARENT_SCOPE)
endfunction()

# The libraries that end a picoquic link closure, after the archives: the
# OpenSSL pair when OpenSSL is linked, then the platform's own.
#   - OpenSSL: -L the directory of <crypto>, then each of <ssl> and <crypto>
#     by the name _moq_pc_link_name gives it (ssl and crypto when not found).
#   - Elsewhere than Windows: pthread.
#   - Windows: no pthread (LibMoQ's threading and picoquic's, which is built
#     with _WINDOWS, are Win32's), but the system libraries <system_libs>
#     names and, with OpenSSL, those a static OpenSSL needs. FindOpenSSL
#     declares only ws2_32 and crypt32 for it, because CMake links every
#     Windows program with the toolchain's default libraries too
#     (CMAKE_C_STANDARD_LIBRARIES), which a pkg-config consumer does not get;
#     so this lists what OpenSSL's own Windows configurations do
#     (Configurations/10-main.conf ex_libs). MinGW's compiler driver already
#     links advapi32 and user32. They are listed whether this OpenSSL is
#     static or not: a .lib does not say whether it is an archive or an
#     import library, and they cost a DLL-linked OpenSSL nothing.
function(_moq_pc_closure_tail out_var has_openssl ssl crypto system_libs)
    set(_libs "")
    if(has_openssl)
        _moq_pc_release_library("${crypto}" _crypto_lib)
        if(_crypto_lib)
            get_filename_component(_openssl_dir "${_crypto_lib}" DIRECTORY)
            string(APPEND _libs " -L${_openssl_dir}")
        endif()
        _moq_pc_link_name("${ssl}" ssl _ssl_name)
        _moq_pc_link_name("${crypto}" crypto _crypto_name)
        string(APPEND _libs " -l${_ssl_name} -l${_crypto_name}")
    endif()
    if(NOT WIN32)
        string(APPEND _libs " -lpthread")
    else()
        set(_system ${system_libs})
        if(has_openssl)
            if(MINGW)
                list(APPEND _system ws2_32 gdi32 crypt32)
            else()
                list(APPEND _system ws2_32 gdi32 advapi32 crypt32 user32)
            endif()
        endif()
        list(REMOVE_DUPLICATES _system)
        foreach(_name IN LISTS _system)
            string(APPEND _libs " -l${_name}")
        endforeach()
    endif()
    string(STRIP "${_libs}" _libs)
    set(${out_var} "${_libs}" PARENT_SCOPE)
endfunction()

# The prebuilt picotls archives that the picoquic built here links, in link
# order; empty when picoquic is not built here or builds picotls itself
# (PICOQUIC_FETCH_PTLS).
function(moq_picotls_linked_archives out_var)
    set(_archives "")
    if(MOQ_PICOQUIC_SOURCE_DIR AND TARGET picoquic-core)
        get_target_property(_links picoquic-core LINK_LIBRARIES)
        foreach(_part openssl fusion minicrypto core)
            foreach(_lib IN LISTS _links)
                get_filename_component(_name "${_lib}" NAME)
                if(_name MATCHES "^(lib)?picotls-${_part}[.]" AND
                   IS_ABSOLUTE "${_lib}" AND EXISTS "${_lib}")
                    list(APPEND _archives "${_lib}")
                endif()
            endforeach()
        endforeach()
        list(REMOVE_DUPLICATES _archives)
    endif()
    set(${out_var} "${_archives}" PARENT_SCOPE)
endfunction()

# Build the pkg-config link closure for the configured PicoQUIC provider.
# PicoQUIC does not ship pkg-config metadata, so consumers need its archives,
# picotls, and the selected TLS provider spelled out here, each before what it
# depends on. picoquic-core needs nothing from picoquic-log; pass WITH_LOG when
# the caller's own archives do (picohttp-core does), so picoquic-log is listed
# ahead of the picoquic-core it depends on. TARGETS names the caller's own
# targets whose archives its .pc lists: on Windows the system libraries they
# link go with the closure's.
function(moq_picoquic_pkgconfig_libs out_var)
    cmake_parse_arguments(_pc "WITH_LOG" "" "TARGETS" ${ARGN})
    set(_libs "")

    # An installed picoquic package's archives are where it put them:
    # name that directory unless it is LibMoQ's own libdir (built here, the
    # archives are expected there).
    _moq_picoquic_libdir_flag(_pq_libdir_flag)
    if(_pq_libdir_flag)
        string(APPEND _libs " ${_pq_libdir_flag}")
    endif()

    if(_pc_WITH_LOG)
        string(APPEND _libs " -lpicoquic-log")
    endif()
    string(APPEND _libs " -lpicoquic-core")

    # Installed beside LibMoQ's own archives, they need no directory of their own.
    moq_picotls_linked_archives(_picotls_archives)
    if(MOQ_PTLS_LIB_DIR AND NOT (_picotls_archives AND MOQ_INSTALL_PICOTLS))
        string(APPEND _libs " -L${MOQ_PTLS_LIB_DIR}")
    endif()

    set(_has_openssl OFF)
    if((DEFINED WITH_OPENSSL AND WITH_OPENSSL) OR
       MOQ_ADAPTER_PICOQUIC_NEEDS_OPENSSL)
        set(_has_openssl ON)
    endif()
    if(_has_openssl)
        string(APPEND _libs " -lpicotls-openssl")
    endif()
    if(_picotls_archives MATCHES "picotls-fusion")
        string(APPEND _libs " -lpicotls-fusion")
    endif()
    string(APPEND _libs " -lpicotls-minicrypto -lpicotls-core")

    if(DEFINED WITH_MBEDTLS AND WITH_MBEDTLS)
        set(_mbed_dirs "")
        foreach(_mbed_var MBEDTLS_LIBRARY MBEDTLS_X509 MBEDTLS_CRYPTO)
            if(DEFINED ${_mbed_var} AND NOT "${${_mbed_var}}" STREQUAL "")
                get_filename_component(_mbed_dir "${${_mbed_var}}" DIRECTORY)
                list(APPEND _mbed_dirs "${_mbed_dir}")
            endif()
        endforeach()
        list(REMOVE_DUPLICATES _mbed_dirs)
        foreach(_mbed_dir IN LISTS _mbed_dirs)
            string(APPEND _libs " -L${_mbed_dir}")
        endforeach()
        string(APPEND _libs " -lmbedtls -lmbedx509 -lmbedcrypto")
    endif()

    set(_ssl "")
    set(_crypto "")
    if(_has_openssl)
        find_package(OpenSSL QUIET)
        if(OPENSSL_FOUND AND OPENSSL_CRYPTO_LIBRARY)
            set(_ssl "${OPENSSL_SSL_LIBRARY}")
            set(_crypto "${OPENSSL_CRYPTO_LIBRARY}")
        endif()
    endif()
    set(_system "")
    if(WIN32)
        set(_closure picoquic::picoquic-core)
        if(_pc_WITH_LOG)
            list(APPEND _closure picoquic::picoquic-log)
        endif()
        _moq_pc_system_libs(_system ${_closure} ${_pc_TARGETS})
    endif()
    _moq_pc_closure_tail(_tail "${_has_openssl}" "${_ssl}" "${_crypto}"
        "${_system}")
    string(APPEND _libs " ${_tail}")
    string(STRIP "${_libs}" _libs)
    set(${out_var} "${_libs}" PARENT_SCOPE)
endfunction()

# The include roots a consumer needs, beyond LibMoQ's own includedir, for
# the PicoQUIC headers (core, and HTTP/3 and WebTransport) the public
# adapter headers include, as pkg-config Cflags. PicoQUIC's install layout is its own: it
# need not share LibMoQ's CMAKE_INSTALL_INCLUDEDIR.
#   - An installed picoquic package: the include directories its imported
#     targets declare, written under ${prefix} when they lie inside
#     CMAKE_INSTALL_PREFIX (installed together) and as they are otherwise
#     (an external install: a fixed path, which this .pc cannot relocate).
#   - A picoquic source tree built here: its libraries are installed with
#     LibMoQ, its headers are not. They are expected installed into the same
#     prefix (its archives come from ${libdir}). Its headers are then where
#     its own install puts them by default, include/ under ${prefix}.
# A root equal to LibMoQ's own includedir is not repeated.
function(moq_picoquic_pkgconfig_cflags out_var)
    set(_roots "")
    set(_imported OFF)
    foreach(_name picohttp-core picoquic-core)
        _moq_picoquic_imported(${_name} _real)
        if(NOT _real)
            continue()
        endif()
        set(_imported ON)
        get_target_property(_dirs ${_real} INTERFACE_INCLUDE_DIRECTORIES)
        if(_dirs)
            list(APPEND _roots ${_dirs})
        endif()
    endforeach()
    set(_flags "")
    if(_imported)
        set(_named_roots "")
        foreach(_dir IN LISTS _roots)
            _moq_pc_provider_dir("${_dir}" "${CMAKE_INSTALL_INCLUDEDIR}" _named)
            if(_named)
                list(APPEND _named_roots "${_named}")
            endif()
        endforeach()
        list(REMOVE_DUPLICATES _named_roots)
        foreach(_named IN LISTS _named_roots)
            string(APPEND _flags " -I${_named}")
        endforeach()
    elseif(NOT CMAKE_INSTALL_INCLUDEDIR STREQUAL "include")
        string(APPEND _flags " -I\${prefix}/include")
    endif()
    string(STRIP "${_flags}" _flags)
    set(${out_var} "${_flags}" PARENT_SCOPE)
endfunction()
