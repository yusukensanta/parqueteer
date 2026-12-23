#!/usr/bin/env bash
# Runs a staged distribution the way a user does, with the java the launcher picks
# (JAVA_HOME, then the PATH): it must start, and stdout must hold only the command's own output. Unit tests never
# run the launch script or its JVM options, so CI runs this on every supported Java.
#
# Usage: scripts/smoke-test-launcher.sh [staged-dir]   (default: target/universal/stage)
set -euo pipefail

stage="${1:-target/universal/stage}"
work="$(mktemp -d)"
trap 'chmod -R u+w "$work"; rm -rf "$work"' EXIT

java="${JAVA_HOME:+$JAVA_HOME/bin/}java"
version="$("$java" -version 2>&1 | sed -n 's/.* version "\([^"]*\)".*/\1/p')"
echo "Java $version"

cp -R "$stage" "$work/app"
rm -f "$work"/app/lib/*.jsa

printf 'id,name\n1,a\n2,b\n' > "$work/in.csv"
expected='{"rows":[{"id":1,"name":"a"},{"id":2,"name":"b"}],"totalRows":2,"isPartial":false,"displayedRows":2}'

# check <label> <app dir>: reads the sample as JSON and compares stdout.
check() {
  local out
  if ! out="$("$2/bin/parqueteer" read "$work/data.parquet" --format json 2> "$work/stderr")"; then
    echo "FAIL ($1): the launcher exited non-zero" >&2
    printf '%s\n' "$out" >&2
    cat "$work/stderr" >&2
    exit 1
  fi
  if [ "$out" != "$expected" ]; then
    echo "FAIL ($1): unexpected stdout:" >&2
    printf '%s\n' "$out" >&2
    exit 1
  fi
  echo "ok: $1"
}

if ! "$work/app/bin/parqueteer" write "$work/in.csv" "$work/data.parquet" --input-format csv > "$work/write.log" 2>&1; then
  echo "FAIL (start): the launcher exited non-zero" >&2
  cat "$work/write.log" >&2
  exit 1
fi

# The JVM creates the CDS archive when the first command exits.
rm -f "$work"/app/lib/*.jsa
check "first run, no CDS archive" "$work/app"
# Without an archive the checks below would test nothing. JDK 19 added AutoCreateSharedArchive.
if [ "${version%%.*}" -ge 19 ] && [ ! -f "$work/app/lib/parqueteer.jsa" ]; then
  echo "FAIL: the first run did not create a CDS archive" >&2
  exit 1
fi
check "second run" "$work/app"

# Moving the install invalidates the archive, which records the jar paths.
mv "$work/app" "$work/moved"
check "stale CDS archive" "$work/moved"

# A system-wide install is not writable by the user who runs it. (Root ignores the mode.)
chmod a-w "$work/moved/lib"
check "unwritable lib, stale CDS archive" "$work/moved"
chmod u+w "$work/moved/lib"
rm -f "$work"/moved/lib/*.jsa
chmod a-w "$work/moved/lib"
check "unwritable lib, no CDS archive" "$work/moved"
