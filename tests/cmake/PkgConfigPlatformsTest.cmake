# The pkg-config flags the generators in cmake/ write for MSVC, MinGW, Linux
# and macOS builds (tests/cmake/pkgconfig_platforms). Configure-only (no
# compiler), and the configure must be free of diagnostics. The Windows
# builds are modeled on the host; this is not native qualification.
# Args (-D): SRC (repo root), WORK (scratch dir, recreated).
cmake_minimum_required(VERSION 3.20)
foreach(_v SRC WORK)
    if(NOT DEFINED ${_v})
        message(FATAL_ERROR "pass -D${_v}=<path>")
    endif()
endforeach()
# Developer warnings are errors. CMake 4.4 names that category "author" and
# deprecates -Werror=dev with a notice of its own; earlier versions ignore
# -Werror=author.
if(CMAKE_VERSION VERSION_GREATER_EQUAL 4.4)
    set(werror_author -Werror=author)
else()
    set(werror_author -Werror=dev)
endif()
file(REMOVE_RECURSE "${WORK}")
execute_process(
    COMMAND "${CMAKE_COMMAND}" ${werror_author}
        -S "${SRC}/tests/cmake/pkgconfig_platforms" -B "${WORK}"
        "-DMOQ_SOURCE_DIR=${SRC}"
    RESULT_VARIABLE rc OUTPUT_VARIABLE out ERROR_VARIABLE err)
file(WRITE "${WORK}.log" "${out}${err}")
if(NOT rc EQUAL 0)
    message(FATAL_ERROR "configure failed (${rc})\n${out}\n${err}")
endif()
if(NOT err STREQUAL "" OR out MATCHES "(CMake Warning|CMake Deprecation)")
    message(FATAL_ERROR "diagnostics\n${out}\n${err}")
endif()
message(STATUS "${out}")
