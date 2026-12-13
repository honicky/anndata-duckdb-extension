#!/usr/bin/env bash
# Regression test for issue #66: DuckDB must exit cleanly after the extension
# has opened an .h5ad file.
#
# The bug only shows when HDF5 is NOT threadsafe (Homebrew's HDF5, and our own
# Windows builds): H5GlobalLock's mutex was a function-local static created
# after the H5FileCache singleton, so it was destroyed first, and the cache's
# destructor then locked a dead mutex while closing cached file handles
# ("recursive_mutex lock failed: Invalid argument", abort on exit).
#
# ANNDATA_HDF5_FORCE_GLOBAL_LOCK=1 makes the extension take that serialized
# path even against a threadsafe HDF5, so CI's threadsafe builds cover it.
# A sqllogictest cannot check this: the failure happens after the last query,
# during process teardown.
#
# Usage: test/shutdown/check_clean_exit.sh <duckdb-cli> <file.h5ad> [extension]
#   [extension] is what to LOAD: a path to anndata.duckdb_extension, or
#   `anndata` (the default) when it is installed under ~/.duckdb/extensions.

set -u

DUCKDB="${1:?usage: $0 <duckdb-cli> <file.h5ad> [extension]}"
H5AD="${2:?usage: $0 <duckdb-cli> <file.h5ad> [extension]}"
EXT="${3:-anndata}"

failures=0

run_case() {
	local name="$1" force="$2" sql="$3"
	local err
	err="$(mktemp)"
	ANNDATA_HDF5_FORCE_GLOBAL_LOCK="$force" "$DUCKDB" -unsigned -batch -c "$sql" >/dev/null 2>"$err"
	local rc=$?
	if [ "$rc" -ne 0 ] || grep -qiE 'recursive_mutex|terminating|libc\+\+abi|HDF5-DIAG' "$err"; then
		echo "FAIL  $name (exit $rc)"
		sed 's/^/      /' "$err"
		failures=$((failures + 1))
	else
		echo "ok    $name"
	fi
	rm -f "$err"
}

SCAN="LOAD '$EXT'; SELECT count(*) FROM anndata_scan_obs('$H5AD');"
ATTACH="LOAD '$EXT'; ATTACH '$H5AD' AS ad (TYPE ANNDATA); SELECT count(*) FROM ad.obs; DETACH ad;"
LOAD_ONLY="LOAD '$EXT'; SELECT 1;"

run_case "load only, forced global lock" 1 "$LOAD_ONLY"
run_case "scan, default locking" 0 "$SCAN"
run_case "scan, forced global lock" 1 "$SCAN"
run_case "attach/detach, forced global lock" 1 "$ATTACH"

if [ "$failures" -ne 0 ]; then
	echo "$failures case(s) did not exit cleanly"
	exit 1
fi
echo "all cases exited cleanly"
