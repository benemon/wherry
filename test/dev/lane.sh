#!/usr/bin/env bash
# The steps of the dev workflow's lane, one per call: init, unchanged, up, refusals, receivers, run, leak, fail, down,
# reset. Usage: lane.sh STEP. RUNTIME names the container runtime; STORAGE=true adds --storage-enabled. WHERRY is the
# wherry binary, by default $RUNNER_TEMP/wherry, and WORK the lane's own files, by default $RUNNER_TEMP/dev-lane. up
# and the steps after it read the mock's credential from WHERRY_DEV_MOCK_TOKEN.
set -euo pipefail
step=${1:?usage: lane.sh STEP}
runtime=${RUNTIME:?RUNTIME names docker or podman}
wherry=${WHERRY:-$RUNNER_TEMP/wherry}
work=${WORK:-$RUNNER_TEMP/dev-lane}
root=${XDG_DATA_HOME:-$HOME/.local/share}/wherry/dev/default
# up writes the default instance's host config at the standard path, which every host command reads.
config=${XDG_CONFIG_HOME:-$HOME/.config}/wherry/config.yaml
state=${XDG_STATE_HOME:-$HOME/.local/state}/wherry
# The instance CA is in every configuration up writes, so the lane exports nothing for trust.
mkdir -p "$work"

fail() { echo "FAIL: $*" >&2; exit 1; }

# refused CMD... runs a wherry command that must fail with exactly MESSAGE, the last argument, as its last line.
refused() {
  local message=${*: -1} output
  if output=$("$wherry" "${@:1:$#-1}" 2>&1); then fail "$* succeeded"; fi
  [ "$(tail -n 1 <<<"$output")" = "Error: $message" ] || fail "${*:1:$#-1}: got '$output', want '$message'"
}

# submit PROMPT [FLAG...] submits a mock run and prints its run ID.
submit() {
  "$wherry" submit --agent mock --format json --prompt "$@" | jq -r .run
}

case $step in
init)
  flags=(--runtime "$runtime" --agent mock)
  [ "${STORAGE:-false}" = true ] && flags+=(--storage-enabled)
  "$wherry" dev init "${flags[@]}"
  [ -f "$root/cache/manifest.json" ] || fail "no manifest"
  grep -q "\"runtime\": \"$runtime\"" "$root/cache/manifest.json" || fail "the manifest names another runtime"
  ;;
unchanged)
  flags=(--runtime "$runtime" --agent mock)
  [ "${STORAGE:-false}" = true ] && flags+=(--storage-enabled)
  output=$("$wherry" dev init "${flags[@]}" 2>/dev/null)
  [ "$output" = "instance default: unchanged" ] || fail "second init printed '$output'"
  ;;
up)
  : "${WHERRY_DEV_MOCK_TOKEN:?}"
  "$wherry" dev up | tee "$work/up.txt"
  grep -q '^ready: instance default (' "$work/up.txt" || fail "no ready line"
  grep -qx 'submit: wherry host submit --prompt "..."' "$work/up.txt" || fail "no submit line without a config"
  if grep -q -e --config-file -e WHERRY_CONFIG "$work/up.txt"; then fail "the ready output names a config"; fi
  if grep -q SSL_CERT_FILE "$work/up.txt"; then fail "the ready output names SSL_CERT_FILE"; fi
  [ -f "$config" ] || fail "no host config at $config"
  grep -q '^ca_cert: |' "$config" || fail "the host config holds no ca_cert"
  for file in operator.yaml operator.password .gitignore; do
    [ -f "$root/env/operator/$file" ] || fail "env/operator has no $file"
  done
  "$wherry" operator --dir "$root/env/operator" check
  ;;
refusals)
  refused dev up "instance default is already up"
  refused dev init "instance default is up; run wherry dev down first"
  refused dev down --reset "instance default is up; run wherry dev down first"
  ;;
receivers)
  "$wherry" host receivers --format json | tee "$work/receivers.json"
  jq -e '.receivers[] | select(.receiver == "dev-1" and .pool == "dev" and .status == "live")' "$work/receivers.json" \
    >/dev/null || fail "dev-1 is not live in pool dev"
  jq -e '.receivers[] | select(.receiver == "dev-1") | .profiles[] |
    select(.name == "mock" and .plugin == "nomad" and .agent == "mock" and .ready)' "$work/receivers.json" \
    >/dev/null || fail "profile mock is not ready"
  ;;
run)
  id=$(submit 'mock: ci' --output echo.txt)
  echo "$id" > "$work/run-id"
  "$wherry" result "$id" --timeout 5m --outputs-dir "$work/out" | tee "$work/watch.txt"
  "$wherry" logs "$id" > "$work/out/transcript.jsonl"
  [ "$("$wherry" status "$id" --format json | jq -r '.runs[0].state')" = TASK_STATE_COMPLETED ] || fail "run $id did not complete"
  [ "$(cat "$work/out/echo.txt")" = "mock: ci" ] || fail "echo.txt does not hold the prompt"
  grep -qx 'MOCK_TOKEN set' "$work/watch.txt" || fail "the mock had no MOCK_TOKEN"
  if [ "${STORAGE:-false}" = true ]; then
    # Over the broker's record limit, so the input travels through the bucket.
    head -c 2097152 /dev/zero | tr '\0' 's' > "$work/s3-input.txt"
    # big.bin is over the pool's 8 MiB output limit, so it returns through the bucket by size.
    id=$(submit 'mock: bytes 9437184' --input "$work/s3-input.txt" --output big.bin)
    "$wherry" result "$id" --timeout 5m --outputs-dir "$work/out-s3" | tee "$work/watch-s3.txt"
    [ "$(wc -c < "$work/out-s3/big.bin" | tr -d ' ')" = 9437184 ] || fail "the S3 big.bin is not 9437184 bytes"
    grep -q '^input s3-input.txt ' "$work/watch-s3.txt" || fail "the mock saw no S3 input"
  fi
  ;;
leak)
  : "${WHERRY_DEV_MOCK_TOKEN:?}"
  export NOMAD_ADDR=http://127.0.0.1:4646
  nomad=$root/cache/nomad
  "$nomad" alloc logs -job wherry-default-receiver receiver > "$work/receiver.log" 2>&1
  "$nomad" alloc logs -stderr -job wherry-default-receiver receiver >> "$work/receiver.log" 2>&1
  curl -fsS "$NOMAD_ADDR/v1/jobs" > "$work/jobs.json"
  for id in $(curl -fsS "$NOMAD_ADDR/v1/jobs" | jq -r '.[].ID'); do
    curl -fsS "$NOMAD_ADDR/v1/job/$id" >> "$work/jobs.json"
  done
  secrets=("the mock token=$WHERRY_DEV_MOCK_TOKEN")
  if [ "${STORAGE:-false}" = true ]; then
    secrets+=("the s3-secret-key=$(cat "$root/env/host/credentials/s3-secret-key")")
  fi
  for file in "$root/env/nomad/nomad.log" "$work/jobs.json" "$work/receiver.log" "$work/out/transcript.jsonl"; do
    [ -s "$file" ] || fail "$file is empty"
    for secret in "${secrets[@]}"; do
      [ -n "${secret#*=}" ] || fail "${secret%%=*} is empty"
      if grep -qF "${secret#*=}" "$file"; then fail "${secret%%=*} is in $file"; fi
    done
  done
  # A presigned URL names its access key ID in X-Amz-Credential (SigV4), and the agent's job fetches its S3 inputs by
  # presigned URL, so the job specs hold the ID by design; the ID appears nowhere else.
  if [ "${STORAGE:-false}" = true ]; then
    access=$(cat "$root/env/host/credentials/s3-access-key")
    [ -n "$access" ] || fail "the s3-access-key is empty"
    for file in "$root/env/nomad/nomad.log" "$work/receiver.log" "$work/out/transcript.jsonl"; do
      if grep -qF "$access" "$file"; then fail "the s3-access-key is in $file"; fi
    done
  fi
  ;;
fail)
  id=$(submit 'mock: fail')
  code=0
  "$wherry" result "$id" --timeout 5m --outputs-dir "$work/out-fail" > "$work/watch-fail.txt" || code=$?
  [ "$code" = 2 ] || fail "result of a failed run exited $code, want 2 (TASK_STATE_FAILED)"
  ;;
down)
  "$wherry" dev down
  if ss -ltn | awk '{print $4}' | grep -E ':(4646|4647|4648|9093|18080)$'; then fail "a port is still held"; fi
  [ -z "$("$runtime" ps -a -q --filter label=com.hashicorp.nomad.alloc_id)" ] || fail "a Nomad container is left"
  [ ! -e "$root/env" ] || fail "env/ is left"
  [ ! -e "$config" ] || fail "the host config is left"
  [ ! -e "$state" ] || fail "the host state is left"
  [ -d "$root/cache" ] || fail "cache/ is gone"
  ;;
reset)
  "$wherry" dev down --reset
  [ ! -e "$root/cache" ] || fail "cache/ is left"
  ;;
*)
  fail "unknown step $step"
  ;;
esac
