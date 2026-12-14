#!/usr/bin/env bash
set -euo pipefail
project_root="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")/.." && pwd)"
jar="$project_root/target/settlement-load-lab-0.1.0-SNAPSHOT.jar"

if [[ "${1:-}" == --help || "${1:-}" == -h ]]; then
  printf 'Usage: %s <manifest.jsonl> <durable.jsonl>\n' "${0##*/}"
  exit 0
fi
if (( $# != 2 )); then
  printf 'Usage: %s <manifest.jsonl> <durable.jsonl>\n' "${0##*/}" >&2
  exit 2
fi
if [[ ! -f "$jar" ]]; then
  printf 'Build the application with ./mvnw verify before using the manifest verifier.\n' >&2
  exit 2
fi
exec java -Xmx192m -jar "$jar" experiment verify "$@"
