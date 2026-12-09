#!/usr/bin/env bash
#
# bump_version.sh - set the project version everywhere it is written.
#
#   scripts/release/bump_version.sh X.Y.Z[-PRE] [--no-regenerate]
#   scripts/release/bump_version.sh --self-test
#
# core/include/moq/version.h is the one source of the version. This script
# writes the new version there, then into every literal derived from it:
#
#   - the Rust workspace's [workspace.package] version and its
#     [workspace.dependencies] requirements (the full version, pre-release
#     included: a caret requirement on it admits the rest of the line);
#   - the Python binding: pyproject.toml (PEP 440: 0.2.0rc1, 0.3.0.dev0), the
#     CMake project version and find_package(libmoq5 X.Y) of the binding and
#     of its runtime fixture, the installed-smoke controls and the README;
#   - CHANGELOG.md, when there is one: a release or release candidate names
#     its version in the top section; a -dev version opens [Unreleased]. A
#     release or release candidate requires the file.
#
# Then it regenerates what is derived from those literals, which needs the
# Rust toolchain, libclang and a C compiler (the cargo, LIBCLANG_PATH and
# RUSTFMT that bindings/rust/scripts/update_snapshot.sh uses):
#
#   - the four Cargo.lock files (bindings/rust, its consumer, fake-tests and
#     examples/quinn-subscriber), with cargo update --workspace --offline;
#   - the moq5-sys docs.rs snapshots, which embed MOQ_VERSION_*: a static SDK
#     of the bumped tree is built in a scratch directory and
#     update_snapshot.sh regenerates all six tiers from it.
#
# The literals are written all or nothing: every one is found and replaced in
# memory first, and a bump that cannot finish (a literal not where it is
# expected, a release without CHANGELOG.md) leaves every file as it was.
#
# --no-regenerate writes the literals only and names what is left to
# regenerate.
#
# Last, it searches the tree for the old version (the X.Y.Z, X.Y and
# pre-release forms that changed) and for the C distribution's old names, and
# prints each hit. The synthetic version fixtures listed in
# scripts/release/version-fixtures.txt are never rewritten and are not
# searched, nor is CHANGELOG.md, whose history keeps old versions.
#
# Environment: CARGO (default cargo), CMAKE (default cmake), PYTHON (default
# python3), MOQ_BUMP_WORK (scratch directory for the SDK build; default a new
# temporary directory, removed afterwards).
#
# Exit: 0 when everything moved and nothing old is left; 1 on an error (a
# literal not found where it is expected, a version that is not semantic
# versioning, a regeneration that failed); 3 when the search found leftovers.
set -euo pipefail

HERE=$(cd "$(dirname "$0")" && pwd)
ROOT=$(cd "$HERE/../.." && pwd)
PYTHON=${PYTHON:-python3}
CARGO=${CARGO:-cargo}
CMAKE=${CMAKE:-cmake}

usage() {
    sed -n '4,6p' "$0" | sed 's/^# \{0,1\}//' >&2
    exit 2
}

# The edits, the version arithmetic and the leftover search, in Python.
# Commands: write ROOT VERSION (prints the old version), search ROOT OLD NEW,
# show ROOT (prints the version.h version), self-test.
edits() {
    "$PYTHON" -I - "$@" <<'PY'
import datetime, os, re, subprocess, sys

SEMVER = re.compile(r'^(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)'
                    r'(?:-([0-9A-Za-z-]+(?:\.[0-9A-Za-z-]+)*))?$')
VERSION_H = 'core/include/moq/version.h'
FIXTURES = 'scripts/release/version-fixtures.txt'


class Fail(Exception):
    pass


def parse(full):
    m = SEMVER.match(full)
    if not m:
        raise Fail(f'{full!r} is not MAJOR.MINOR.PATCH with an optional -PRE')
    return int(m.group(1)), int(m.group(2)), int(m.group(3)), m.group(4)


def pep440(full):
    """The Python package spelling: 0.2.0, 0.2.0rc1, 0.2.0a1, 0.2.0b1, 0.3.0.dev0."""
    major, minor, patch, pre = parse(full)
    base = f'{major}.{minor}.{patch}'
    if pre is None:
        return base
    if pre == 'dev':
        return base + '.dev0'
    m = re.fullmatch(r'(rc|alpha|beta)\.(0|[1-9][0-9]*)', pre)
    if not m:
        raise Fail(f'-{pre} has no PEP 440 spelling: use -rc.N, -alpha.N, -beta.N or -dev')
    return base + {'rc': 'rc', 'alpha': 'a', 'beta': 'b'}[m.group(1)] + m.group(2)


def read(root, path):
    with open(os.path.join(root, path), encoding='utf-8') as f:
        return f.read()


def write(root, path, text):
    with open(os.path.join(root, path), 'w', encoding='utf-8') as f:
        f.write(text)


def header_version(root):
    text = read(root, VERSION_H)
    parts = {}
    for name in ('MAJOR', 'MINOR', 'PATCH'):
        found = re.findall(rf'^#define MOQ_VERSION_{name} ([0-9]+)$', text, re.M)
        if len(found) != 1:
            raise Fail(f'{VERSION_H}: expected one MOQ_VERSION_{name}')
        parts[name] = found[0]
    found = re.findall(r'^#define MOQ_VERSION_STRING "([^"]*)"$', text, re.M)
    if len(found) != 1:
        raise Fail(f'{VERSION_H}: expected one MOQ_VERSION_STRING')
    full = found[0]
    if parse(full)[:3] != tuple(int(parts[n]) for n in ('MAJOR', 'MINOR', 'PATCH')):
        raise Fail(f'{VERSION_H}: MOQ_VERSION_STRING {full} disagrees with the numeric parts')
    return full


class Edits:
    """The rewrites of one bump, held in memory: every literal is found and
    replaced here first, and the files are written only once all of them
    have been, so a bump that cannot finish leaves the tree as it was."""

    def __init__(self, root):
        self.root = root
        self.texts = {}
        self.original = {}

    def text(self, path):
        if path not in self.texts:
            self.original[path] = self.texts[path] = read(self.root, path)
        return self.texts[path]

    def set(self, path, text):
        self.text(path)
        self.texts[path] = text

    def write(self):
        for path, text in self.texts.items():
            if text != self.original[path]:
                write(self.root, path, text)


def sub(edits, path, pattern, repl, count, flags=re.M):
    """Replace exactly `count` matches, or fail naming the literal."""
    new, n = re.subn(pattern, repl, edits.text(path), flags=flags)
    if n != count:
        raise Fail(f'{path}: expected {count} match(es) of {pattern!r}, found {n}')
    edits.set(path, new)


def section(edits, path, name, pattern, repl):
    """Replace the one match of `pattern` inside the TOML table [name]."""
    text = edits.text(path)
    m = re.search(rf'^\[{re.escape(name)}\]\n(.*?)(?=^\[|\Z)', text, re.M | re.S)
    if not m:
        raise Fail(f'{path}: no [{name}] table')
    body, n = re.subn(pattern, repl, m.group(1), flags=re.M)
    if n != 1:
        raise Fail(f'{path}: expected one match of {pattern!r} in [{name}], found {n}')
    edits.set(path, text[:m.start(1)] + body + text[m.end(1):])


def changelog(edits, full):
    pre = parse(full)[3]
    if not os.path.exists(os.path.join(edits.root, 'CHANGELOG.md')):
        if pre == 'dev':
            return 'CHANGELOG.md: none yet; a -dev version needs none'
        raise Fail('CHANGELOG.md is required for a release or release candidate: write its section first')
    text = edits.text('CHANGELOG.md')
    m = re.search(r'^## .*$', text, re.M)
    top = m.group(0) if m else None
    if pre == 'dev':
        if top == '## [Unreleased]':
            return 'CHANGELOG.md: [Unreleased] already on top'
        at = m.start() if m else len(text)
        edits.set('CHANGELOG.md', text[:at] + '## [Unreleased]\n\n' + text[at:])
        return 'CHANGELOG.md: [Unreleased] opened'
    heading = f'## [{full}] - {datetime.date.today().isoformat()}'
    if top and top.startswith(f'## [{full}]'):
        return f'CHANGELOG.md: [{full}] already on top'
    if top == '## [Unreleased]':
        edits.set('CHANGELOG.md', text[:m.start()] + heading + text[m.end():])
        return f'CHANGELOG.md: [Unreleased] is now [{full}]'
    at = m.start() if m else len(text)
    edits.set('CHANGELOG.md', text[:at] + heading + '\n\n' + text[at:])
    return f'CHANGELOG.md: [{full}] opened'


def write_all(root, full):
    major, minor, patch, _ = parse(full)
    old = header_version(root)
    numeric, line, py = f'{major}.{minor}.{patch}', f'{major}.{minor}', pep440(full)
    pep440(old)
    edits = Edits(root)
    # The CHANGELOG precondition first; every rewrite below is in memory.
    logged = changelog(edits, full)
    sub(edits, VERSION_H, r'^(#define MOQ_VERSION_MAJOR )[0-9]+$', rf'\g<1>{major}', 1)
    sub(edits, VERSION_H, r'^(#define MOQ_VERSION_MINOR )[0-9]+$', rf'\g<1>{minor}', 1)
    sub(edits, VERSION_H, r'^(#define MOQ_VERSION_PATCH )[0-9]+$', rf'\g<1>{patch}', 1)
    sub(edits, VERSION_H, r'^(#define MOQ_VERSION_STRING )"[^"]*"$', rf'\g<1>"{full}"', 1)
    cargo = 'bindings/rust/Cargo.toml'
    section(edits, cargo, 'workspace.package', r'^version = "[^"]*"$', f'version = "{full}"')
    sub(edits, cargo, r'^(moq5-(?:sys|core|media) = \{ version = )"[^"]*"', rf'\g<1>"{full}"', 3)
    section(edits, 'bindings/python/pyproject.toml', 'project', r'^version = "[^"]*"$', f'version = "{py}"')
    for path, project in (('bindings/python/CMakeLists.txt', 'moq5_python'),
                          ('bindings/python/tests/runtime/CMakeLists.txt', 'moq5_runtime_fixture')):
        sub(edits, path, rf'(project\({project} VERSION )[0-9]+\.[0-9]+\.[0-9]+', rf'\g<1>{numeric}', 1)
        sub(edits, path, r'(find_package\(libmoq5 )[0-9]+\.[0-9]+(?:\.[0-9]+)?(?= )', rf'\g<1>{line}', 1)
    sub(edits, 'bindings/python/tests/installed_smoke_controls.py',
        r'moq5-[0-9][0-9A-Za-z.]*\.dist-info', f'moq5-{py}.dist-info', 3)
    readme = 'bindings/python/README.md'
    sub(edits, readme, r'moq5-[0-9][0-9A-Za-z.]*-cp312', f'moq5-{py}-cp312', 1)
    sub(edits, readme, r'(--expected-package-version )\S+', rf'\g<1>{py}', 1)
    sub(edits, readme, r'(--expected-sdk-version )[^\s`]+', rf'\g<1>{full}', 1)
    edits.write()
    print(logged, file=sys.stderr)
    return old


def fixtures(root):
    out = set()
    for raw in read(root, FIXTURES).splitlines():
        line = raw.split('#', 1)[0].strip()
        if line:
            if not os.path.isfile(os.path.join(root, line)):
                raise Fail(f'{FIXTURES}: {line} does not exist')
            out.add(line)
    return out


def tree_files(root):
    """The repository's files when `root` is a checkout's top level; otherwise
    every file under it, build output aside."""
    top = subprocess.run(['git', '-C', root, 'rev-parse', '--show-toplevel'], capture_output=True, text=True)
    if top.returncode == 0 and os.path.realpath(top.stdout.strip()) == os.path.realpath(root):
        r = subprocess.run(['git', '-C', root, 'ls-files', '-z'], capture_output=True)
        if r.returncode == 0:
            return [p for p in r.stdout.decode().split('\0') if p]
    out = []
    for d, dirs, files in os.walk(root):
        dirs[:] = [x for x in dirs if x not in ('.git', 'build', 'target', '.build', 'node_modules')]
        out += [os.path.relpath(os.path.join(d, f), root) for f in files]
    return out


# The C distribution's old names, in the forms a build, a script or a
# document names them (prose about the project is not one).
OLD_NAMES = re.compile(
    r'(?<![A-Za-z0-9_])libmoq-(?!owned\b|OWNED\b|local\b|internal\b|only\b|inputs\.manifest|'
    r'tooling\.manifest|sub\b|build\b)'
    r'|(?<![A-Za-z0-9_])libmoq\.pc'
    r'|(?<![A-Za-z0-9_])libmoq(?:Config|ConfigVersion|Targets|[A-Z][A-Za-z]*Targets|RelayComponents)\b'
    r'|(?:find_package|find_dependency)\(\s*libmoq(?![-.A-Za-z0-9_])'
    r'|cmake/libmoq(?![-.A-Za-z0-9_])'
    r'|(?<![A-Za-z0-9_])-lmoq-'
    r'|OUTPUT_NAME moq-'
    r'|\bLIBMOQ_(?:[A-Z0-9_]+_)?(?:STATIC|DYNAMIC|NO_PKG_CONFIG)\b'
    r'|\bLIBMOQ_(?:CORE|SIM|MEDIA|LOCMAF|SERVICE)\b'
    r'|^links = "moq"$'
    r'|\bDEP_MOQ_'
    r'|libmoq_(?:DIR|FOUND)\b'
    r'|CMAKE_PROJECT_libmoq_INCLUDE', re.M)


def search(root, old, new):
    """Every hit of the old version's changed forms, and of the old names."""
    skip = fixtures(root) | {'CHANGELOG.md'}
    o_major, o_minor, o_patch, _ = parse(old)
    n_major, n_minor, n_patch, _ = parse(new)
    forms = []
    edge = r'(?<![0-9A-Za-z.+-])'
    tail = r'(?![0-9A-Za-z+]|\.[0-9A-Za-z]|-[0-9A-Za-z])'
    if old != new:
        if parse(old)[3] is not None:
            forms.append(('version', re.compile(edge + re.escape(old) + tail)))
        if pep440(old) != pep440(new) and pep440(old) != old:
            forms.append(('PEP 440 version', re.compile(edge + re.escape(pep440(old)) + tail)))
    if (o_major, o_minor, o_patch) != (n_major, n_minor, n_patch):
        forms.append(('X.Y.Z', re.compile(edge + re.escape(f'{o_major}.{o_minor}.{o_patch}') + r'(?![0-9]|\.[0-9])')))
    if (o_major, o_minor) != (n_major, n_minor):
        xy = re.escape(f'{o_major}.{o_minor}')
        forms.append(('X.Y', re.compile(
            r'(?:libmoq5[-a-z0-9]*\s*(?:>=|<=|=|<|>)?\s*|find_package\(\s*libmoq5\s+|'
            r'moq5(?:-sys|-core|-media)?\s*=\s*(?:\{[^}\n]*version\s*=\s*)?"[\^~=]?|'
            r'moq5~=|upToNextMinor\(from:\s*")' + xy + r'(?![0-9])')))
    forms.append(('old name', OLD_NAMES))
    hits = []
    for path in tree_files(root):
        if path in skip or path.startswith('patches/') or os.path.basename(path) == 'Cargo.lock':
            continue
        full = os.path.join(root, path)
        try:
            with open(full, encoding='utf-8') as f:
                lines = f.read().splitlines()
        except (UnicodeDecodeError, IsADirectoryError, FileNotFoundError):
            continue
        for i, text in enumerate(lines, 1):
            for what, rx in forms:
                if rx.search(text):
                    hits.append(f'{path}:{i}: {what}: {text.strip()[:140]}')
    # The Rust lock files keep third-party versions; only the members count.
    for lock in ('bindings/rust/Cargo.lock', 'bindings/rust/consumer/Cargo.lock',
                 'bindings/rust/fake-tests/Cargo.lock', 'bindings/rust/examples/quinn-subscriber/Cargo.lock'):
        if os.path.exists(os.path.join(root, lock)):
            for name, version in re.findall(r'^name = "(moq5(?:-sys|-core|-media)?)"\nversion = "([^"]*)"$',
                                            read(root, lock), re.M):
                if version != new:
                    hits.append(f'{lock}: {name} {version}, not {new}')
    return hits


def selftest():
    cases = {'0.2.0': '0.2.0', '0.2.0-rc.1': '0.2.0rc1', '0.3.0-dev': '0.3.0.dev0',
             '1.0.0-alpha.2': '1.0.0a2', '1.0.0-beta.3': '1.0.0b3', '10.20.30': '10.20.30'}
    bad = 0
    for full, want in cases.items():
        got = pep440(full)
        print(f'{"ok  " if got == want else "FAIL"}  {full} -> {got}')
        bad += got != want
    for full in ('0.2', '0.2.0.1', '01.2.0', '0.2.0-', '0.2.0+meta', 'v0.2.0', '0.2.0-preview'):
        try:
            pep440(full)
            print(f'FAIL  {full} accepted'); bad += 1
        except Fail:
            print(f'ok    {full} refused')
    return bad


def main():
    cmd = sys.argv[1]
    try:
        if cmd == 'write':
            print(write_all(sys.argv[2], sys.argv[3]))
        elif cmd == 'show':
            print(header_version(sys.argv[2]))
        elif cmd == 'search':
            for hit in search(sys.argv[2], sys.argv[3], sys.argv[4]):
                print(hit)
        elif cmd == 'self-test':
            return 1 if selftest() else 0
    except Fail as e:
        print(f'bump_version.sh: {e}', file=sys.stderr)
        return 1
    return 0


sys.exit(main())
PY
}

# --self-test: the version arithmetic, then every literal written on a copy of
# the files that hold one (no regeneration), each checked, and the search run
# on that copy.
# A scratch copy of the files that hold a literal, with an [Unreleased]
# CHANGELOG.md and an empty fixture list; prints its directory.
literal_copy() {
    local work f
    work=$(mktemp -d "${TMPDIR:-/tmp}/bump-selftest.XXXXXX")
    for f in core/include/moq/version.h bindings/rust/Cargo.toml bindings/python/pyproject.toml \
        bindings/python/CMakeLists.txt bindings/python/tests/runtime/CMakeLists.txt \
        bindings/python/tests/installed_smoke_controls.py bindings/python/README.md; do
        mkdir -p "$work/$(dirname "$f")"
        cp "$ROOT/$f" "$work/$f"
    done
    printf '# Changelog\n\n## [Unreleased]\n\n- An entry.\n' > "$work/CHANGELOG.md"
    mkdir -p "$work/scripts/release"
    : > "$work/scripts/release/version-fixtures.txt"
    echo "$work"
}

# Every file under a directory with its checksum, in a fixed order.
tree_sums() {
    ( cd "$1" && find . -type f | LC_ALL=C sort | while IFS= read -r f; do cksum "$f"; done )
}

self_test() {
    local work st=0 f before why
    edits self-test || st=1
    # A bump that cannot finish writes nothing: a release candidate without
    # CHANGELOG.md, and a literal missing from the last file it rewrites.
    for why in 'no CHANGELOG.md for a release candidate' 'a literal missing from the last file'; do
        work=$(literal_copy)
        case $why in
            no*) rm "$work/CHANGELOG.md" ;;
            a*) sed '/--expected-sdk-version/d' "$work/bindings/python/README.md" > "$work/readme.tmp" &&
                mv "$work/readme.tmp" "$work/bindings/python/README.md" ;;
        esac
        before=$(tree_sums "$work")
        if edits write "$work" 7.8.9-rc.4 >/dev/null 2>&1; then
            echo "FAIL  $why: the bump succeeded"; st=1
        elif [ "$(tree_sums "$work")" = "$before" ]; then
            echo "ok    $why: refused, every file unchanged"
        else
            echo "FAIL  $why: refused after changing files:"
            diff <(printf '%s\n' "$before") <(tree_sums "$work") | sed 's/^/      /' || true
            st=1
        fi
        rm -rf "$work"
    done
    work=$(literal_copy)
    if edits write "$work" 7.8.9-rc.4 >/dev/null 2>&1; then
        local want
        for want in 'core/include/moq/version.h:#define MOQ_VERSION_MAJOR 7' \
            'core/include/moq/version.h:#define MOQ_VERSION_MINOR 8' \
            'core/include/moq/version.h:#define MOQ_VERSION_PATCH 9' \
            'core/include/moq/version.h:#define MOQ_VERSION_STRING "7.8.9-rc.4"' \
            'bindings/rust/Cargo.toml:version = "7.8.9-rc.4"' \
            'bindings/rust/Cargo.toml:moq5-sys = { version = "7.8.9-rc.4"' \
            'bindings/rust/Cargo.toml:moq5-core = { version = "7.8.9-rc.4"' \
            'bindings/rust/Cargo.toml:moq5-media = { version = "7.8.9-rc.4"' \
            'bindings/python/pyproject.toml:version = "7.8.9rc4"' \
            'bindings/python/CMakeLists.txt:project(moq5_python VERSION 7.8.9 ' \
            'bindings/python/CMakeLists.txt:find_package(libmoq5 7.8 ' \
            'bindings/python/tests/runtime/CMakeLists.txt:project(moq5_runtime_fixture VERSION 7.8.9 ' \
            'bindings/python/tests/runtime/CMakeLists.txt:find_package(libmoq5 7.8 ' \
            'bindings/python/tests/installed_smoke_controls.py:moq5-7.8.9rc4.dist-info' \
            'bindings/python/README.md:moq5-7.8.9rc4-cp312' \
            'bindings/python/README.md:--expected-package-version 7.8.9rc4' \
            'bindings/python/README.md:--expected-sdk-version 7.8.9-rc.4' \
            'CHANGELOG.md:## [7.8.9-rc.4] - '; do
            if grep -q -F -- "${want#*:}" "$work/${want%%:*}"; then
                echo "ok    wrote ${want}"
            else
                echo "FAIL  did not write ${want}"; st=1
            fi
        done
        if [ -n "$(edits search "$work" "$(edits show "$ROOT")" 7.8.9-rc.4)" ]; then
            echo "FAIL  the search found the old version in the rewritten copy:"
            edits search "$work" "$(edits show "$ROOT")" 7.8.9-rc.4 | sed 's/^/      /'
            st=1
        else
            echo "ok    nothing old left in the rewritten copy"
        fi
        # A planted leftover of each form must be found.
        printf 'find_package(libmoq5 7.8 REQUIRED)\nlibmoq-core.pc\nmoq5 7.8.9-rc.4\n' > "$work/planted.txt"
        if [ "$(edits search "$work" 7.8.9-rc.4 8.0.0-dev | grep -c '^planted.txt:')" -eq 4 ]; then
            echo "ok    planted leftovers found (X.Y, old name, version, X.Y.Z)"
        else
            echo "FAIL  planted leftovers not all found:"; edits search "$work" 7.8.9-rc.4 8.0.0-dev; st=1
        fi
    else
        echo "FAIL  writing 7.8.9-rc.4 failed:"; edits write "$work" 7.8.9-rc.4 || true; st=1
    fi
    rm -rf "$work"
    [ "$st" -eq 0 ] && echo "bump_version.sh: self-test passed" || echo "bump_version.sh: self-test FAILED"
    return "$st"
}

regenerate() {
    local dir work keep=0 st=0
    for dir in bindings/rust bindings/rust/consumer bindings/rust/fake-tests \
        bindings/rust/examples/quinn-subscriber; do
        echo "bump_version.sh: cargo update --workspace --offline in $dir"
        (cd "$ROOT/$dir" && "$CARGO" update --workspace --offline) || return 1
    done
    if [ -n "${MOQ_BUMP_WORK:-}" ]; then work=$MOQ_BUMP_WORK; keep=1; mkdir -p "$work"
    else work=$(mktemp -d "${TMPDIR:-/tmp}/bump-sdk.XXXXXX"); fi
    echo "bump_version.sh: building a static SDK of the bumped tree in $work"
    "$CMAKE" -S "$ROOT" -B "$work/build" -DCMAKE_BUILD_TYPE=Debug -DBUILD_SHARED_LIBS=OFF \
        -DCMAKE_POSITION_INDEPENDENT_CODE=ON -DCMAKE_SKIP_INSTALL_RPATH=ON \
        -DMOQ_BUILD_TESTS=OFF -DMOQ_BUILD_SIM=ON -DMOQ_BUILD_EXAMPLES=OFF -DMOQ_BUILD_MSF=ON \
        -DMOQ_BUILD_MEDIA_OBJECT=ON -DMOQ_BUILD_SERVICE=ON -DMOQ_BUILD_PLAYBACK=ON \
        -DMOQ_BUILD_MPEG2TS=ON -DMOQ_BUILD_LOCMAF=ON "-DCMAKE_INSTALL_PREFIX=$work/sdk" \
        > "$work/configure.log" 2>&1 &&
    "$CMAKE" --build "$work/build" --parallel > "$work/build.log" 2>&1 &&
    "$CMAKE" --install "$work/build" > "$work/install.log" 2>&1 ||
        { echo "bump_version.sh: the SDK build failed; see $work" >&2; return 1; }
    echo "bump_version.sh: regenerating the moq5-sys snapshots"
    CARGO=$CARGO bash "$ROOT/bindings/rust/scripts/update_snapshot.sh" "$work/sdk" || st=1
    [ "$keep" -eq 1 ] || rm -rf "$work"
    return "$st"
}

[ $# -ge 1 ] || usage
case $1 in
    --self-test) self_test; exit $? ;;
    -*) usage ;;
esac
new=$1; shift
regen=1
while [ $# -gt 0 ]; do
    case $1 in
        --no-regenerate) regen=0 ;;
        *) usage ;;
    esac
    shift
done

old=$(edits write "$ROOT" "$new") || exit 1
echo "bump_version.sh: $old -> $new: literals written"
if [ "$regen" -eq 1 ]; then
    regenerate || exit 1
else
    echo "bump_version.sh: not regenerated: the four Cargo.lock files" \
        "(cargo update --workspace --offline) and the moq5-sys snapshots" \
        "(bindings/rust/scripts/update_snapshot.sh)"
fi
left=$(edits search "$ROOT" "$old" "$new")
if [ -n "$left" ]; then
    echo "bump_version.sh: left in the tree:"
    printf '%s\n' "$left" | sed 's/^/  /'
    exit 3
fi
echo "bump_version.sh: nothing of $old or the old names is left"
