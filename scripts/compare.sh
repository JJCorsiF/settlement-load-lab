#!/usr/bin/env bash
# Run isolated synthetic overload trials and retain successful and failed evidence.
set -Eeuo pipefail

project_root="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$project_root"
profile="$project_root/scripts/pilot-profile.json"
jar="$project_root/target/settlement-load-lab.jar"
original_arguments=("$@")
mode=comparison
runtime_image=
output=
active_command=
trial_pid=

usage() {
  cat <<'HELP'
Usage: ./scripts/compare.sh [--calibrate|--diagnose-bounded] [--runtime-image IMAGE] OUTPUT
Run three isolated matched pairs and write raw evidence and RESULT.md to a new directory.
  --calibrate          Run one matched pair without a measured conclusion.
  --diagnose-bounded   Run one bounded trial with additional diagnostics.
  --runtime-image      Mount the offline-built JAR in a cached compatible app image.
The default builds the application and its Docker image. The runtime-image option
uses cached Maven dependencies and Docker images. Trial containers and volumes are disposable.
HELP
}

while (($#)); do
  case "$1" in
    --help|-h) usage; exit 0 ;;
    --calibrate)
      [[ "$mode" == comparison ]] || { usage >&2; exit 2; }
      mode=calibration; shift ;;
    --diagnose-bounded)
      [[ "$mode" == comparison ]] || { usage >&2; exit 2; }
      mode=diagnostic; shift ;;
    --runtime-image|--diagnostic-runtime-image)
      [[ $# -ge 2 && -n "$2" ]] || { usage >&2; exit 2; }
      runtime_image="$2"; shift 2 ;;
    --*) usage >&2; exit 2 ;;
    *)
      [[ -z "$output" ]] || { usage >&2; exit 2; }
      output="$1"; shift ;;
  esac
done
[[ -n "$output" ]] || { usage >&2; exit 2; }

stop_process() {
  local pid="${1:-}"
  [[ -n "$pid" ]] || return 0
  if kill -0 "$pid" 2>/dev/null; then
    kill -TERM "$pid" 2>/dev/null || true
    local deadline=$((SECONDS + 5))
    while kill -0 "$pid" 2>/dev/null && ((SECONDS < deadline)); do sleep 0.25; done
    kill -KILL "$pid" 2>/dev/null || true
  fi
  wait "$pid" 2>/dev/null || true
}

# Bash's elapsed-time clock keeps deadlines independent of wall-clock adjustments.
run_timed() {
  local duration="$1"
  shift
  local status=0
  local deadline=$((SECONDS + duration))
  "$@" &
  active_command=$!
  while kill -0 "$active_command" 2>/dev/null; do
    if ((SECONDS >= deadline)); then
      printf 'Command exceeded its %s-second deadline\n' "$duration" >&2
      stop_process "$active_command"
      active_command=
      return 124
    fi
    sleep 0.25
  done
  wait "$active_command" || status=$?
  active_command=
  return "$status"
}

stop_runner() {
  trap - INT TERM
  if [[ -n "$trial_pid" ]]; then
    kill -TERM "$trial_pid" 2>/dev/null || true
    wait "$trial_pid" 2>/dev/null || true
  fi
  stop_process "$active_command"
  exit 130
}
trap stop_runner INT TERM

# Fresh output prevents accidental replacement of an earlier experiment's evidence.
mkdir -- "$output"
output="$(cd -- "$output" && pwd)"
revision=
image="settlement-overload:local"
if project_git_root="$(git rev-parse --show-toplevel 2>/dev/null)" && [[ "$project_git_root" == "$project_root" ]]; then
  revision="$(git rev-parse HEAD)"
  if [[ -n "$(git status --porcelain --untracked-files=no)" ]]; then
    printf 'Run from a source directory without uncommitted changes.\n' >&2
    exit 1
  fi
  image_revision="$(git log -1 --format=%H -- Dockerfile .mvn mvnw pom.xml src build)"
  image="settlement-overload:${image_revision:0:12}"
fi
export SETTLEMENT_APP_IMAGE="$image"

bootstrap_failure() {
  printf '{"result":"inconclusive","reason":"%s"}\n' "$1" > "$output/decision.json"
  printf '%s\n' "$1" >&2
  exit 1
}
probe_timeout=60
[[ "$mode" != diagnostic ]] || probe_timeout=15
run_timed "$probe_timeout" java -version > "$output/java-version.log" 2>&1 || bootstrap_failure 'Java preflight failed. See java-version.log.'
run_timed "$probe_timeout" docker version > "$output/docker-version.log" 2>&1 || bootstrap_failure 'Docker preflight failed. See docker-version.log.'
if [[ -n "$runtime_image" ]]; then
  run_timed 900 ./mvnw -o verify > "$output/build.log" 2>&1 || bootstrap_failure 'Offline build failed. See build.log.'
else
  run_timed 900 ./mvnw verify > "$output/build.log" 2>&1 || bootstrap_failure 'Build failed. See build.log.'
fi
experiment=(java -Xmx192m -jar "$jar" experiment)
"${experiment[@]}" metadata "$profile" "$output" "$revision" "$image" "$runtime_image" "$jar" "$0" "${original_arguments[@]}" ||
  bootstrap_failure 'Could not record the experiment setup metadata.'
if [[ -z "$runtime_image" ]]; then
  SETTLEMENT_RELEASE_VERSION= run_timed 900 docker compose --env-file /dev/null -f "$project_root/compose.yaml" build app > "$output/image.log" 2>&1 || {
    "${experiment[@]}" inconclusive "$output" 'Application image build failed. See image.log.'
    exit 1
  }
fi
"${experiment[@]}" profile "$profile" "$mode" > "$output/profile-values.txt" 2> "$output/profile.log" ||
  bootstrap_failure 'Could not read the experiment profile. See profile.log.'
profile_values=()
while IFS= read -r value; do profile_values+=("$value"); done < "$output/profile-values.txt"
[[ ${#profile_values[@]} -eq 6 ]] || bootstrap_failure 'Profile helper returned an invalid field count.'
run_id="${profile_values[0]}"
seed="${profile_values[1]}"
phases="${profile_values[2]}"
count="${profile_values[3]}"
hold="${profile_values[4]}"
sample_count="${profile_values[5]}"
run_timed 60 java -jar "$jar" manifest "$run_id" "$seed" "$count" > "$output/manifest.jsonl" 2> "$output/manifest.log" ||
  bootstrap_failure 'Manifest generation failed. See manifest.log.'
"${experiment[@]}" digest "$output/manifest.jsonl" > "$output/manifest.sha256" ||
  bootstrap_failure 'Could not checksum the generated manifest.'

trial() (
  set -Eeuo pipefail
  local trial_mode="$1"
  local suffix="$2"
  local directory="$output/$suffix"
  local sampler_pid=
  local producer_pid=
  local failed=false
  local compose=()
  local identifiers=()
  local launcher=(java -Xmx192m -jar "$jar")
  local producer_status=0
  local project
  mkdir -- "$directory"
  local allocation
  allocation="$(mktemp -d "$directory/stack-XXXXXXXXXX")"
  project="slab-$(basename -- "$allocation" | tr "[:upper:]" "[:lower:]")"
  rmdir -- "$allocation"
  compose=(docker compose --env-file /dev/null -f "$project_root/compose.yaml" -p "$project")

  mark_invalid() {
    failed=true
    "${experiment[@]}" invalid "$directory/result.json" "$trial_mode" "$1"
  }

  cleanup_trial() {
    local status=$?
    trap - ERR EXIT INT TERM
    set +e
    stop_process "$active_command"
    stop_process "$sampler_pid"
    stop_process "$producer_pid"
    if [[ "$status" -ne 0 && "$failed" == false ]]; then
      mark_invalid "Trial command failed with exit status $status. See trial.log."
    fi
    run_timed 180 "${compose[@]}" logs --tail=200 --no-color > "$directory/services.log" 2>&1 || mark_invalid 'Service log collection failed. See services.log.'
    if [[ "$mode" == diagnostic ]]; then
      run_timed 180 "${compose[@]}" logs --no-color postgres > "$directory/postgres.log" 2>&1 || mark_invalid 'PostgreSQL log collection failed. See postgres.log.'
    fi
    if ! run_timed 180 "${compose[@]}" down --volumes --timeout 10 > "$directory/cleanup.log" 2>&1; then
      mark_invalid 'Disposable stack cleanup failed. See cleanup.log.'
      printf 'Cleanup failed for %s. Stop before starting another trial.\n' "$project" >&2
      exit 1
    fi
    exit 0
  }
  trap cleanup_trial EXIT
  trap 'exit 130' INT TERM
  trap 'mark_invalid "Trial failed at shell line $LINENO. See trial.log."; exit 1' ERR

  unset DB_URL DB_USER DB_PASSWORD SETTLEMENT_ACTUATOR_URL KAFKA_BOOTSTRAP_SERVERS SETTLEMENT_TOPIC COMPOSE_FILE COMPOSE_PROFILES COMPOSE_ENV_FILES
  export SETTLEMENT_WRITER_TRANSACTION_HOLD="$hold"
  export SETTLEMENT_INGESTION_UNSAFE=false
  [[ "$trial_mode" != unbounded ]] || export SETTLEMENT_INGESTION_UNSAFE=true
  export SETTLEMENT_EXPERIMENT_LOG=DEBUG SETTLEMENT_OFFSETS_TOPIC_PARTITIONS=1
  if [[ "$mode" == diagnostic ]]; then
    cat > "$directory/diagnostics.compose.yaml" <<'YAML'
services:
  postgres:
    command: [postgres, -c, log_connections=on, -c, log_checkpoints=on, -c, log_min_duration_statement=50]
YAML
    compose+=(-f "$directory/diagnostics.compose.yaml")
  fi
  "${experiment[@]}" override "$directory/trial.compose.json" "$jar" "$runtime_image"
  compose+=(-f "$directory/trial.compose.json")
  run_timed 60 "${compose[@]}" config > "$directory/compose.yaml"
  run_timed 60 "${compose[@]}" config --format json > "$directory/compose.json"
  run_timed 450 "${compose[@]}" up -d --wait --wait-timeout 420 --no-build --pull never > "$directory/startup.log" 2>&1
  local postgres=("${compose[@]}" exec -T postgres psql -U lab -d settlement_lab -v ON_ERROR_STOP=1 -Atc)
  run_timed 180 "${postgres[@]}" 'SHOW fsync; SHOW synchronous_commit; CHECKPOINT;' > "$directory/postgres-durability.log"
  printf 'on\non\nCHECKPOINT\n' > "$directory/expected-durability.txt"
  cmp "$directory/expected-durability.txt" "$directory/postgres-durability.log"

  local deadline=$((SECONDS + 120))
  until grep -Fq 'partitions assigned: [synthetic-settlement-events-0]' "$directory/assignment.log" 2>/dev/null; do
    if ((SECONDS >= deadline)); then
      mark_invalid 'Consumer group did not obtain its partition before the readiness deadline.'
      exit 1
    fi
    run_timed 20 "${compose[@]}" logs --no-color --tail=80 app > "$directory/assignment.log"
    sleep 2
  done
  run_timed 60 "${compose[@]}" ps -q > "$directory/container-ids.txt"
  while IFS= read -r identifier; do identifiers+=("$identifier"); done < "$directory/container-ids.txt"
  [[ ${#identifiers[@]} -eq 3 ]]
  run_timed 60 docker inspect "${identifiers[@]}" > "$directory/inspect-initial.json"
  "${experiment[@]}" inspect initial "$directory/containers.json" < "$directory/inspect-initial.json"
  rm -- "$directory/inspect-initial.json"
  "${experiment[@]}" pressure "$directory/host-before-load.json"
  local producer=("${launcher[@]}" pace "$run_id" "$seed" "$phases")
  local sampler=("${launcher[@]}" sample "$run_id" settlement-lab "$sample_count" "$directory/samples.csv")
  "${experiment[@]}" commands "$directory/commands.json" "${producer[@]}" -- "${sampler[@]}" -- "${compose[@]}"
  "${sampler[@]}" > "$directory/sampler.log" 2>&1 &
  sampler_pid=$!
  deadline=$((SECONDS + 60))
  until [[ -f "$directory/samples.csv" ]] && [[ $(wc -l < "$directory/samples.csv") -ge 2 ]]; do
    if ! kill -0 "$sampler_pid" 2>/dev/null || ((SECONDS >= deadline)); then
      mark_invalid 'Sampler did not collect a baseline observation.'
      exit 1
    fi
    sleep 0.25
  done
  "${producer[@]}" > "$directory/producer.log" 2>&1 &
  producer_pid=$!
  deadline=$((SECONDS + sample_count + 20))
  : > "$directory/resources.jsonl"
  while kill -0 "$sampler_pid" 2>/dev/null; do
    if ((SECONDS >= deadline)); then
      mark_invalid 'Sampler exceeded its deadline.'
      exit 1
    fi
    if [[ "$mode" == diagnostic ]]; then
      "${experiment[@]}" diagnostics "$directory/diagnostics.jsonl"
    fi
    local observed_at
    observed_at="$(date -u +%Y-%m-%dT%H:%M:%SZ)"
    run_timed 15 docker stats --no-stream --format '{{json .}}' "${identifiers[@]}" > "$directory/latest-resources.jsonl"
    while IFS= read -r reading; do
      [[ "$reading" == \{* ]] || { mark_invalid 'Docker returned an invalid resource reading.'; exit 1; }
      printf '{"observed_at":"%s",%s\n' "$observed_at" "${reading#\{}" >> "$directory/resources.jsonl"
    done < "$directory/latest-resources.jsonl"
  done
  wait "$sampler_pid"
  sampler_pid=
  deadline=$((SECONDS + 15))
  while kill -0 "$producer_pid" 2>/dev/null && ((SECONDS < deadline)); do sleep 0.25; done
  if kill -0 "$producer_pid" 2>/dev/null; then
    mark_invalid 'Producer exceeded its completion deadline.'
    exit 1
  fi
  wait "$producer_pid" || producer_status=$?
  producer_pid=
  "${experiment[@]}" pressure "$directory/host-after-load.json"
  local sql="SELECT json_build_object('runId',run_id,'eventId',event_id,'merchantId',merchant_id,'settlementWindow',settlement_window,'sequenceNumber',sequence_number,'occurredAt',occurred_at,'producedAt',produced_at) FROM received_event ORDER BY sequence_number"
  run_timed 60 "${postgres[@]}" "$sql" > "$directory/durable.jsonl"
  run_timed 60 "${compose[@]}" logs --no-color app > "$directory/app.log"
  run_timed 60 docker inspect "${identifiers[@]}" > "$directory/inspect-final.json"
  "${experiment[@]}" inspect final "$directory/containers-final.json" < "$directory/inspect-final.json"
  rm -- "$directory/inspect-final.json"
  "${experiment[@]}" writer "$directory/writer-final.json"
  "${experiment[@]}" summarize "$profile" "$output/manifest.jsonl" "$directory" "$producer_status" "$trial_mode"
)

run_trial() {
  printf 'Running %s\n' "$2"
  trial "$1" "$2" > "$output/$2-trial.log" 2>&1 &
  trial_pid=$!
  local status=0
  wait "$trial_pid" || status=$?
  trial_pid=
  if ((status != 0)); then
    "${experiment[@]}" inconclusive "$output" 'A trial could not clean up its disposable stack. See trial logs.'
    return "$status"
  fi
}

if [[ "$mode" == diagnostic ]]; then
  run_trial bounded diagnostic-bounded
else
  pairs=3
  [[ "$mode" != calibration ]] || pairs=1
  for ((pair = 1; pair <= pairs; pair++)); do
    if ((pair % 2)); then modes=(bounded unbounded); else modes=(unbounded bounded); fi
    for trial_mode in "${modes[@]}"; do run_trial "$trial_mode" "$pair-$trial_mode"; done
  done
fi
"${experiment[@]}" finish "$profile" "$output" "$mode"
