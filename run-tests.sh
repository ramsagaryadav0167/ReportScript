#!/usr/bin/env bash
# Compile src/ + test/ and run the JUnit suite.
#   ./run-tests.sh            unit + integration
#   ./run-tests.sh unit       DataPurgeTest only (Mockito, no DB)
#   ./run-tests.sh it         DataPurgeIT only   (in-memory H2, Oracle mode)
set -euo pipefail
cd "$(dirname "$0")"

SEP=':'; case "$(uname -s)" in MINGW*|MSYS*|CYGWIN*) SEP=';' ;; esac
OUT=out/test-build
CP="lib/*${SEP}test-lib/*"

rm -rf "$OUT" && mkdir -p "$OUT"
javac -d "$OUT" -cp "$CP" $(find src test -name '*.java')

case "${1:-all}" in
  unit) SELECT=(--select-class DataPurgeTest) ;;
  it)   SELECT=(--select-class DataPurgeIT) ;;
  *)    SELECT=(--select-class DataPurgeTest --select-class DataPurgeIT) ;;
esac

java -cp "$OUT${SEP}$CP" org.junit.platform.console.ConsoleLauncher execute \
     "${SELECT[@]}" --details=tree --disable-banner
