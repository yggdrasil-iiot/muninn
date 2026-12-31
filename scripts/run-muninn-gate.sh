#!/usr/bin/env bash
# CHUNK-4 ACCEPTANCE GATE: prove muninn stands the whole southbound->northbound spine end-to-end —
# a real MQTT broker + a live embedded OPC-UA sim + bifrost's provenance-publish + the shaded
# muninn feeder/observer. muninn PROVENANCE-VERIFIES a governed def, births it as a Sparkplug B
# NBIRTH carrying the EXACT verified registry bytes, samples the live sim instance over OPC-UA,
# egress-validates each sample, and publishes only conformant members as NDATA.
#
# This exercises separately-built artifacts with ZERO shared code:
#   target/muninn.jar                                — feeder + observer (this repo)
#   $BIFROST_DIR/sim/target/bifrost-sim.jar          — the embedded OPC-UA MixerType server + Line1/Mixer1
#   $BIFROST_DIR/gates/target/bifrost-gates.jar      — bifrost's provenance publisher (the unsigned registry)
#   $BIFROST_DIR/scripts/make-b2-fixtures.sh         — bifrost's signed B2 test material (run as a black box)
#   docker-compose.yml (hivemq-ce)                   — the MQTT broker
#
# BIFROST_DIR defaults to ../bifrost. With BIFROST_SHA set, that checkout must be at exactly that commit.
#
# Every case prints one '[GATE] PASS|FAIL|BLOCKED <case>' line. A missing prerequisite is BLOCKED (exit 3),
# a failed check is FAIL (exit 1); either stops the gate, and the cases it did not reach are reported
# BLOCKED. reports/<run-id>/summary.json holds caseId, result, expected and actual result, input hashes,
# skip reason and duration per case; reports/<run-id>/versions.json the commits and images used.
#
# Unsigned spine cases (inputs allowed by name, so they do not depend on Muninn's default):
#   HAPPY  : NBIRTH bytes are byte-IDENTICAL to the published registry recipe-setpoints.yaml
#            (the spine assertion), and all 4 conformant members (Rpm/Temp/Running/Secret) reach NDATA.
#            Each carries Quality 192, ua_statuscode 0, its source timestamp and its server timestamp.
#   DROP   : --inject-bogus Secret makes egress-validate drop Secret; only Rpm/Temp/Running reach NDATA.
#   TAMPER : appending a byte to a COPY of the published recipe makes muninn REFUSE to birth (exit 1).
#   LOCATION: --hierarchy against a mapping release Bifrost published (the committed fixture
#            src/test/resources/bifrost-mappings, Bifrost's own synthetic plant) keeps the NBIRTH
#            byte-identical and moves the members to DDATA on device synthetic-site:record-line-a.
#   HIER-TAMPER: one changed byte in a COPY of that release's hierarchy file -> REFUSE (exit 1).
#
# Signed input (E03: B2-01 Muninn start, M2-01..03). All signed material comes from Bifrost's own
# scripts/make-b2-fixtures.sh, used unchanged: its trust anchor, policy, publisher b2-publisher and its
# signed recipe mix-recipe@1.0.0 with the tamper and revoked variants, and under muninn/ the registry
# Muninn births from: the UDT Line1-Mixer@1.0.0 signed by b2-publisher and release 1.0.0 of the
# hierarchy-line stream signed by proposer and approver (head version 1), with its head-v2, other-head,
# tamper and revoked variants. The gate holds no private key and signs nothing; nothing signed is committed.
#   B2-01/bifrost-recipe   : Bifrost's positive publication unchanged: its attestation by b2-publisher verifies,
#                            then Muninn refuses it because a setpoint spec is not a UDT definition (0 messages).
#   B2-01/start            : default settings (no trust flag), signed UDT + signed hierarchy -> NBIRTH
#                            byte-identical, DDATA on the device, publisher b2-publisher.
#   B2-01/nc-*             : Bifrost's tamper-body, tamper-manifest, tamper-attestation and revoked
#                            variants, and its muninn/ tamper-udt-body, revoked-udt, tamper-hierarchy,
#                            tamper-head-attestation and revoked-hierarchy variants, are refused for their
#                            own reason (negative controls; each is one change against its positive, and
#                            B2-01/start births from that positive).
#   M2-01/*                : unsigned recipe and unsigned hierarchy each refused by default; each allow flag
#                            lifts only its own input and does not accept a bad signature on it.
#   M2-02/*                : head N-1 then N trusted with a persisted --hierarchy-floor; after a restart
#                            N-1 and another head body with version N are refused and the floor file is
#                            unchanged; without a floor both pass (separate runs).
#   M2-03/*                : refused starts (grant removed, rolled-back head) publish nothing; with grant
#                            and head restored a new session births the verified bytes and sends data.
#   Refusals check the refusal reason and that the observer, live before and after, saw 0 messages.
#
# Session cases:
#   SESSION: feed --session with --max-cycles: NBIRTH seq 0 bdSeq 0 (byte-identical), NDATA seq
#            1..N, then NDEATH bdSeq 0 and exit 0; a birth number on NBIRTH and NDATA, none on NDEATH.
#   REBIRTH: an NCMD Node Control/Rebirth -> a second NBIRTH seq 0 with the same bdSeq, data seq
#            restarts.
#   REBIRTH-TAMPER: the registry changes under a live session -> a rebirth uses the last verified
#            bytes; three mismatches later NDEATH, exit 1.
#   REBIRTH-REVOKED: the grant removed under a live signed session -> three mismatches, NDEATH, exit 1.
#   REGISTRY-AWAY: the registry is gone under a live session -> alarm, a rebirth still works, data
#            goes on; back again -> verified.
#   RESTART: started again with the numbers of the killed session -> bdSeq 1, and a larger birth number.
#   NUMBER-OFF: --no-birth-number -> no birth number on any message; on again -> a number not used before.
#   WILL   : the session process is killed -> the broker delivers its Will NDEATH bdSeq 0.
#   HOST   : --primary-host -> no birth until STATE online; an older offline is ignored; offline ->
#            NDEATH; online again -> NBIRTH with bdSeq 1.
#   BROKER-LOSS: the broker stops while a session waits for its host -> the session ends, exit 2.
#
# Run from anywhere (needs Docker, Java 17, Maven, Python 3, git, host port 1883 free):
#   bash scripts/run-muninn-gate.sh
#   # expect: [GATE] PASS run-muninn-gate.sh ... exit 0
set -euo pipefail
cd "$(dirname "$0")/.."

# cygpath exists only under Git Bash / Cygwin. Elsewhere a POSIX path is already what the JVM
# wants, so shim it to identity (drop the -m, keep the last argument) rather than making every
# call site conditional. Without this this gate only runs on Windows.
command -v cygpath >/dev/null 2>&1 || cygpath() { printf '%s\n' "${@: -1}"; }

WORK="build/gate"
SIM_LOG="$WORK/sim.log"
OBS_LOG="$WORK/observe.log"

BIFROST_DIR="${BIFROST_DIR:-../bifrost}"
BIFROST_SHA="${BIFROST_SHA:-}"
[ -d "$BIFROST_DIR" ] && BIFROST_DIR="$(cd "$BIFROST_DIR" && pwd)"
MUNINN_JAR="target/muninn.jar"
SIM_JAR="$BIFROST_DIR/sim/target/bifrost-sim.jar"
GATES_JAR="$BIFROST_DIR/gates/target/bifrost-gates.jar"
B2_SCRIPT="$BIFROST_DIR/scripts/make-b2-fixtures.sh"
# Relative to BIFROST_DIR: the generator resolves its output against its own checkout.
B2_OUT_REL="build/b2-muninn-gate"

ENDPOINT="opc.tcp://localhost:48400"
NS_URI="urn:bifrost:opcua:sim"
INSTANCE="Line1/Mixer1"
MQTT_URL="tcp://localhost:1883"
# A group of this run only: the 0-message checks count every message under spBv1.0/<group>/#, so another
# publisher on the same broker must not share it.
GROUP="${GATE_GROUP:-Bifrost:Line1-gate-$$}"
EDGE="recipe-edge"
REF="Line1-Mixer"
VERSION="1.0.0"
B2_REF="mix-recipe"
STREAM="hierarchy-line"
DEVICE="synthetic-site:record-line-a"
# The unsigned inputs below are allowed by name, whatever Muninn's default is.
UNSIGNED=(--allow-unsigned-recipe --allow-unsigned-hierarchy)

RUN_ID="${RUN_ID:-$(date -u +%Y%m%dT%H%M%SZ)-$$}"
REPORT_DIR="reports/$RUN_ID"
CASES_TSV="$WORK/cases.tsv"

# Every case this gate runs, in order. A case the gate does not reach is reported BLOCKED.
ALL_CASES=(
  PRE-TOOLS PRE-BIFROST PRE-BUILD PRE-BROKER PRE-SIM PRE-B2 PRE-SIGNED-REGISTRY
  HAPPY DROP TAMPER LOCATION HIER-TAMPER
  B2-01/bifrost-recipe
  B2-01/nc-tamper-body B2-01/nc-tamper-manifest B2-01/nc-tamper-attestation B2-01/nc-revoked
  B2-01/nc-tamper-udt-body B2-01/nc-revoked-udt B2-01/nc-tamper-hierarchy
  B2-01/nc-tamper-head-attestation B2-01/nc-revoked-hierarchy
  B2-01/start
  M2-01/recipe-unsigned-default M2-01/hierarchy-unsigned-default M2-01/recipe-unsigned-require-attestation
  M2-01/allow-recipe-keeps-hierarchy M2-01/allow-hierarchy-keeps-recipe
  M2-01/allow-recipe-keeps-signature M2-01/allow-hierarchy-keeps-signature
  M2-01/allow-recipe-control M2-01/allow-hierarchy-control
  M2-02/trust-head-n-1 M2-02/trust-head-n
  M2-02/floor-refuses-n-1 M2-02/floor-refuses-other-body-n M2-02/floor-accepts-n
  M2-02/no-floor-n-1 M2-02/no-floor-other-body-n
  SESSION REBIRTH REBIRTH-TAMPER REBIRTH-REVOKED REGISTRY-AWAY
  M2-03/refused-revoked-start M2-03/refused-rollback-start M2-03/restored-session
  WILL RESTART NUMBER-OFF HOST BROKER-LOSS
)

PY=""
for c in python3 python; do "$c" -c "import sys" >/dev/null 2>&1 && { PY="$c"; break; }; done

# ---------------------------------------------------------------------------
# Case bookkeeping. case_start names the running case; pass/fail/blocked close it.
CASE=""
CASE_EXPECTED=""
CASE_INPUTS=""
CASE_T0=0
REPORT_WRITTEN=0

now_ms() { date +%s%3N; }
clean() { printf '%s' "$*" | tr '\t\r\n' '   ' | cut -c1-600; }

case_start() {  # $1=case id  $2=expected result
  CASE="$1"; CASE_EXPECTED="$2"; CASE_INPUTS=""; CASE_T0="$(now_ms)"
  echo "[GATE] ===== $CASE: $CASE_EXPECTED ====="
}

sha_of() {  # sha256 of a file, or of a directory's sorted 'sha256  path' listing
  if [ -d "$1" ]; then
    (cd "$1" && find . -type f | LC_ALL=C sort | while IFS= read -r f; do sha256sum "$f"; done) | sha256sum | cut -c1-64
  else
    sha256sum "$1" | cut -c1-64
  fi
}

case_inputs() {  # files or directories this case reads; hashed now
  local p
  for p in "$@"; do CASE_INPUTS="${CASE_INPUTS:+$CASE_INPUTS;}${p}=$(sha_of "$p")"; done
}

record() {  # $1=result  $2=actual  $3=skip reason
  [ -n "$CASE" ] || return 0
  printf '%s\t%s\t%s\t%s\t%s\t%s\t%s\n' "$CASE" "$1" "$(clean "$CASE_EXPECTED")" "$(clean "$2")" \
    "$CASE_INPUTS" "$(clean "$3")" "$(( $(now_ms) - CASE_T0 ))" >>"$CASES_TSV"
  echo "[GATE] $1 $CASE: $2${3:+$3}"
  CASE=""
}

pass() { record PASS "$*" ""; }

fail() {
  local c="$CASE"
  record FAIL "$*" ""
  echo "[GATE] FAIL: ${c:+$c: }$*"
  echo "--- sim log tail ---";     tail -60 "$SIM_LOG" 2>/dev/null || true
  echo "--- observe log tail ---"; tail -60 "$OBS_LOG" 2>/dev/null || true
  write_report "stopped by FAIL in $c"
  exit 1
}

blocked() {
  local c="$CASE"
  record BLOCKED "" "$*"
  write_report "stopped by BLOCKED in $c"
  exit 3
}

write_versions() {
  mkdir -p "$REPORT_DIR"
  local hivemq_image="" hivemq_id=""
  hivemq_image="$(docker inspect muninn-hivemq-ce --format '{{.Config.Image}}' 2>/dev/null || true)"
  hivemq_id="$(docker inspect muninn-hivemq-ce --format '{{.Image}}' 2>/dev/null || true)"
  "$PY" - "$REPORT_DIR/versions.json" "$RUN_ID" \
    "$(git rev-parse HEAD 2>/dev/null || echo unknown)" "$(git status --porcelain 2>/dev/null | wc -l | tr -d ' ')" \
    "$(git -C "$BIFROST_DIR" rev-parse HEAD 2>/dev/null || echo unknown)" \
    "$(git -C "$BIFROST_DIR" status --porcelain 2>/dev/null | wc -l | tr -d ' ')" "$BIFROST_SHA" \
    "${B2_COMMIT:-}" "$hivemq_image" "$hivemq_id" \
    "$(java -version 2>&1 | head -1 | tr -d '\r')" \
    "$( [ -f "$MUNINN_JAR" ] && sha_of "$MUNINN_JAR" || true)" \
    "$( [ -f "$SIM_JAR" ] && sha_of "$SIM_JAR" || true)" \
    "$( [ -f "$GATES_JAR" ] && sha_of "$GATES_JAR" || true)" <<'PY'
import json, sys
(out, run, mc, md, bc, bd, bexp, b2c, img, imgid, java, mjar, sjar, gjar) = sys.argv[1:]
json.dump({"runId": run,
           "muninn": {"commit": mc, "dirtyFiles": int(md), "jarSha256": mjar or None},
           "bifrost": {"commit": bc, "dirtyFiles": int(bd) if bd.isdigit() else None,
                       "expectedCommit": bexp or None, "b2SummaryCommit": b2c or None,
                       "simJarSha256": sjar or None, "gatesJarSha256": gjar or None},
           "hivemq": {"image": img or None, "imageId": imgid or None},
           "java": java}, open(out, "w", encoding="utf-8"), indent=2)
PY
}

write_report() {  # $1=why the remaining cases were not reached ("" when the gate finished)
  [ "$REPORT_WRITTEN" = 0 ] || return 0
  REPORT_WRITTEN=1
  [ -n "$PY" ] || { echo "[GATE] no python: reports/$RUN_ID not written"; return 0; }
  mkdir -p "$REPORT_DIR"
  touch "$CASES_TSV"
  write_versions || true
  "$PY" - "$CASES_TSV" "$REPORT_DIR/summary.json" "$RUN_ID" "$1" "${ALL_CASES[@]}" <<'PY'
import json, sys
tsv, out, run, why = sys.argv[1:5]
order = sys.argv[5:]
seen = {}
for line in open(tsv, encoding="utf-8"):
    cid, res, exp, act, inputs, skip, dur = line.rstrip("\n").split("\t")
    seen[cid] = {"caseId": cid, "result": res, "expected": exp, "actual": act or None,
                 "inputSha256": dict(i.split("=", 1) for i in inputs.split(";") if i),
                 "skipReason": skip or None, "durationMs": int(dur)}
cases = []
for cid in order + [c for c in seen if c not in order]:
    cases.append(seen.get(cid) or {"caseId": cid, "result": "BLOCKED", "expected": None, "actual": None,
                                   "inputSha256": {}, "skipReason": "not reached: " + (why or "unknown"),
                                   "durationMs": 0})
counts = {r: sum(1 for c in cases if c["result"] == r) for r in ("PASS", "FAIL", "BLOCKED")}
json.dump({"gate": "run-muninn-gate.sh", "runId": run, "counts": counts,
           "result": "PASS" if counts["PASS"] == len(cases) else ("FAIL" if counts["FAIL"] else "BLOCKED"),
           "cases": cases}, open(out, "w", encoding="utf-8"), indent=2)
print("[GATE] report %s: %d PASS, %d FAIL, %d BLOCKED" % (out, counts["PASS"], counts["FAIL"], counts["BLOCKED"]))
PY
}

# ---------------------------------------------------------------------------
kill_pid() {
  if command -v taskkill >/dev/null 2>&1; then
    taskkill //F //T //PID "$1" >/dev/null 2>&1 || true
  else
    kill -9 "$1" >/dev/null 2>&1 || true
  fi
}

kill_by_mainclass() {  # $1=substring of the jps -lm line: this run's jar path, so other checkouts' JVMs are left alone
  [ -n "$1" ] || return 0
  { jps -lm 2>/dev/null | grep -iF -- "$1" || true; } | awk '{print $1}' | while read -r p; do
    kill_pid "$p"
  done
}

SIM_PID=""
OBS_PID=""
COMPOSE_WIN=""
MUNINN_JAR_WIN=""
SIM_JAR_WIN=""
cleanup() {
  local rc=$?
  [ -n "$SIM_PID" ] && kill_pid "$SIM_PID"
  [ -n "$OBS_PID" ] && kill_pid "$OBS_PID"
  # `$!` from an MSYS-backgrounded native `java -jar` does not reliably match the real Win32 PID
  # (a known MSYS fork/exec quirk); jps -lm on a `-jar` launch reports the JAR PATH, not the main
  # class, so match on the jar filename instead — the kills above are best-effort only.
  kill_by_mainclass "$SIM_JAR_WIN" || true
  kill_by_mainclass "$MUNINN_JAR_WIN" || true
  [ -n "$COMPOSE_WIN" ] && docker compose -f "$COMPOSE_WIN" stop hivemq-ce >/dev/null 2>&1 || true
  rm -rf "$BIFROST_DIR/$B2_OUT_REL" 2>/dev/null || true
  if [ "$REPORT_WRITTEN" = 0 ]; then
    [ -n "$CASE" ] && record FAIL "gate exited with status $rc inside the case" ""
    write_report "gate exited with status $rc"
  fi
}
trap cleanup EXIT

# ---------------------------------------------------------------------------
# Fresh workdir FIRST so sim.log/registry/srcrepo/out/cases all have a home.
rm -rf "$WORK"
mkdir -p "$WORK/registry" "$WORK/srcrepo" "$WORK/out"
: >"$CASES_TSV"

case_start PRE-TOOLS "docker, java, jps, mvn, python 3, git, sha256sum on PATH"
for t in docker java jps mvn git sha256sum; do
  command -v "$t" >/dev/null 2>&1 || blocked "$t not found on PATH"
done
[ -n "$PY" ] || blocked "python not found on PATH"
pass "all tools found"

case_start PRE-BIFROST "a Bifrost checkout at BIFROST_DIR${BIFROST_SHA:+ at commit $BIFROST_SHA}"
[ -e "$BIFROST_DIR/.git" ] || blocked "no Bifrost checkout at $BIFROST_DIR"
[ -f "$B2_SCRIPT" ] || blocked "scripts/make-b2-fixtures.sh missing in BIFROST_DIR (Bifrost before #74?)"
BIFROST_HEAD="$(git -C "$BIFROST_DIR" rev-parse HEAD)"
if [ -n "$BIFROST_SHA" ] && [ "$BIFROST_HEAD" != "$BIFROST_SHA" ]; then
  blocked "Bifrost checkout is at $BIFROST_HEAD, expected $BIFROST_SHA"
fi
pass "Bifrost at $BIFROST_HEAD"

case_start PRE-BUILD "target/muninn.jar, bifrost-sim.jar and bifrost-gates.jar built"
mvn -q package ${GATE_SKIP_TESTS:+-DskipTests} || blocked "muninn build failed"
[ -f "$MUNINN_JAR" ] || blocked "$MUNINN_JAR missing after build"
if [ ! -f "$SIM_JAR" ] || [ ! -f "$GATES_JAR" ]; then
  ( cd "$BIFROST_DIR" && mvn -q -pl core,sim,gates -am package -DskipTests ) || blocked "bifrost build failed"
fi
[ -f "$SIM_JAR" ]   || blocked "$SIM_JAR missing after build"
[ -f "$GATES_JAR" ] || blocked "$GATES_JAR missing after build"
CASE_INPUTS="muninn.jar=$(sha_of "$MUNINN_JAR");bifrost-sim.jar=$(sha_of "$SIM_JAR");bifrost-gates.jar=$(sha_of "$GATES_JAR")"
pass "jars present"

MUNINN_JAR_WIN="$(cygpath -m "$(pwd)/$MUNINN_JAR")"
SIM_JAR_WIN="$(cygpath -m "$SIM_JAR")"
# Mop up this checkout's orphans + any earlier broker of this gate BEFORE starting anything new.
kill_by_mainclass "$SIM_JAR_WIN" || true
kill_by_mainclass "$MUNINN_JAR_WIN" || true
docker rm -f bifrost-hivemq-ce muninn-hivemq-ce >/dev/null 2>&1 || true

GATES_JAR_WIN="$(cygpath -m "$GATES_JAR")"
COMPOSE_WIN="$(cygpath -m "$(pwd)/docker-compose.yml")"
echo "[GATE] muninn=$MUNINN_JAR_WIN"
echo "[GATE] sim=$SIM_JAR_WIN"
echo "[GATE] gates=$GATES_JAR_WIN"
gates() { java -jar "$GATES_JAR_WIN" "$@"; }

REGISTRY_WIN="$(cygpath -m "$(pwd)/$WORK/registry")"
SRCREPO_WIN="$(cygpath -m "$(pwd)/$WORK/srcrepo")"
REGISTRY_TAMPERED_WIN="$(cygpath -m "$(pwd)/$WORK/registry-tampered")"

# ---------------------------------------------------------------------------
case_start PRE-BROKER "HiveMQ CE accepts connections on :1883"
docker compose -f "$COMPOSE_WIN" up -d hivemq-ce >/dev/null 2>&1 || blocked "failed to start hivemq-ce"
ok=0
for i in $(seq 1 30); do
  bash -c "echo > /dev/tcp/localhost/1883" >/dev/null 2>&1 && { ok=1; break; }
  sleep 2
done
if [ "$ok" != "1" ]; then
  docker compose -f "$COMPOSE_WIN" logs --tail 40 hivemq-ce 2>/dev/null || true
  blocked "HiveMQ CE did not open :1883"
fi
pass "HiveMQ CE up on :1883"

# ---------------------------------------------------------------------------
case_start PRE-SIM "the embedded OPC-UA sim logs 'OPC-UA sim listening'"
: > "$SIM_LOG"
java -jar "$SIM_JAR_WIN" > "$SIM_LOG" 2>&1 &
SIM_PID=$!
ok=0
for i in $(seq 1 30); do
  grep -q "OPC-UA sim listening" "$SIM_LOG" 2>/dev/null && { ok=1; break; }
  sleep 1
done
[ "$ok" = "1" ] || blocked "OPC-UA sim did not start (pid $SIM_PID)"
pass "OPC-UA sim listening"

# ---------------------------------------------------------------------------
# Bifrost's own B2 generator, as a black box. Without KEEP_KEYS it deletes its private keys on exit:
# the gate only reads what Bifrost signed.
case_start PRE-B2 "Bifrost make-b2-fixtures.sh prints [B2] PASS; SHA256SUMS hold; b2-summary names this Bifrost commit"
B2="$WORK/b2"
rm -rf "$BIFROST_DIR/$B2_OUT_REL"
( cd "$BIFROST_DIR" && bash scripts/make-b2-fixtures.sh "$B2_OUT_REL" ) >"$WORK/out/b2.log" 2>&1 \
  || { cat "$WORK/out/b2.log"; blocked "make-b2-fixtures.sh failed"; }
grep -q "^\[B2\] PASS muninn material" "$WORK/out/b2.log" \
  || blocked "make-b2-fixtures.sh printed no [B2] PASS muninn material (Bifrost before #77?)"
grep -q "^\[B2\] PASS make-b2-fixtures.sh" "$WORK/out/b2.log" || blocked "make-b2-fixtures.sh printed no [B2] PASS"
cp -R "$BIFROST_DIR/$B2_OUT_REL" "$B2"
rm -rf "$BIFROST_DIR/$B2_OUT_REL" "$B2/.src" "$B2/.scratch" "$B2/.keys"
( cd "$B2" && sha256sum -c --quiet SHA256SUMS ) || blocked "B2 files do not match their SHA256SUMS"
b2_get() {  # $1=python expression over the summary d; prints its value
  "$PY" -c 'import json,sys; d=json.load(open(sys.argv[1])); print(eval(sys.argv[2]))' "$B2/b2-summary.json" "$1" | tr -d '\r'
}
B2_COMMIT="$(b2_get 'd["bifrostCommit"]')"
B2_PUBLISHER="$(b2_get 'd["principals"]["publisher"]')"
[ "$B2_COMMIT" = "$BIFROST_HEAD" ] || blocked "b2-summary.json names Bifrost $B2_COMMIT, the checkout is $BIFROST_HEAD"
case_inputs "$B2/SHA256SUMS" "$B2/b2-summary.json"
pass "B2 material from Bifrost $B2_COMMIT, publisher $B2_PUBLISHER, $(wc -l <"$B2/SHA256SUMS" | tr -d ' ') files verified"
B2_POS="$B2/positive/registry"

# ---------------------------------------------------------------------------
echo "[GATE] seed the source repository the unsigned publication reads"
cp scripts/fixtures/Line1-Mixer-1.0.0.json "$WORK/srcrepo/"
git -C "$SRCREPO_WIN" init -q
git -C "$SRCREPO_WIN" config core.autocrlf false
git -C "$SRCREPO_WIN" config user.email gate@local
git -C "$SRCREPO_WIN" config user.name gate
git -C "$SRCREPO_WIN" add Line1-Mixer-1.0.0.json
git -C "$SRCREPO_WIN" commit -qm seed

# ---------------------------------------------------------------------------
# The signed registries, copied unchanged from Bifrost's muninn/ material. SREG (positive): the UDT signed
# by b2-publisher and release 1.0.0 at head version 1, signed by proposer and approver. OREG (other-head):
# release 1.0.1 instead, renewed to head version 2, a validly signed version 2 whose head bytes differ
# from SREG's. HEAD_V2_ATT (head-v2): SREG's head renewed to version 2 with the same head bytes. The
# names the gate checks below are read from b2-summary.json and must be the ones it expects.
case_start PRE-SIGNED-REGISTRY "Bifrost's signed UDT and two-key hierarchy registries (muninn positive, other-head, head-v2) as this gate expects them"
SREG="$WORK/registry-signed"
OREG="$WORK/registry-other"
SREG_WIN="$(cygpath -m "$(pwd)/$SREG")"
OREG_WIN="$(cygpath -m "$(pwd)/$OREG")"
want="$REF $VERSION $B2_PUBLISHER $STREAM 1.0.0 record-line-a approval-1 proposer approver 1"
got="$(b2_get '" ".join(str(x) for x in (m["udt"]["ref"], m["udt"]["version"], m["udt"]["publisher"], m["hierarchy"]["stream"], m["hierarchy"]["version"], m["hierarchy"]["record"], m["hierarchy"]["approval"], m["hierarchy"]["proposer"], m["hierarchy"]["approver"], m["hierarchy"]["headVersion"])) if (m := d.get("muninn")) else ""')" || got=""
[ -n "$got" ] || blocked "b2-summary.json has no muninn block (Bifrost before #77?)"
[ "$got" = "$want" ] || blocked "b2-summary.json muninn names '$got', the gate expects '$want'"
cp -R "$B2/$(b2_get 'd["muninn"]["registries"]["positive"]')" "$SREG"
cp -R "$B2/$(b2_get 'd["muninn"]["registries"]["otherHead"]')" "$OREG"
B2_HEADV2="$B2/$(b2_get 'd["muninn"]["registries"]["headV2"]')"
B2M="$B2/muninn"
POLICY="$SREG/identity/activation-policy.json"
HEAD_ATT="$SREG/mappings/head-attestations/$STREAM.dsse.json"
HEAD_V2_ATT="$B2_HEADV2/mappings/head-attestations/$STREAM.dsse.json"
[ -f "$SREG/recipe/$REF/$VERSION/manifest.dsse.json" ] || blocked "no signed $REF@$VERSION in Bifrost's muninn registry"
[ -f "$HEAD_ATT" ] || blocked "no head attestation in Bifrost's muninn registry"
[ -f "$HEAD_V2_ATT" ] || blocked "no head attestation in Bifrost's head-v2 registry"
cmp -s "$SREG/mappings/heads/$STREAM.json" "$B2_HEADV2/mappings/heads/$STREAM.json" \
  || blocked "head-v2 holds other head bytes than the muninn registry"
cmp -s "$HEAD_ATT" "$HEAD_V2_ATT" && blocked "head-v2 holds the same head attestation as the muninn registry"
cmp -s "$SREG/mappings/heads/$STREAM.json" "$OREG/mappings/heads/$STREAM.json" \
  && blocked "the two registries hold the same head bytes"
cmp -s "$POLICY" "$B2M/revoked-udt/registry/identity/activation-policy.json" \
  && blocked "Bifrost's revoked-udt policy equals the muninn positive policy"
case_inputs "$SREG" "$OREG" "$HEAD_V2_ATT"
pass "UDT $REF@$VERSION signed by $B2_PUBLISHER; release 1.0.0 at head v1; head-v2: same head at v2; other registry: release 1.0.1 at head v2"
CANON="$WORK/registry/recipe/$REF/$VERSION/recipe-setpoints.yaml"
SCANON="$SREG/recipe/$REF/$VERSION/recipe-setpoints.yaml"

# ---------------------------------------------------------------------------
case_start HAPPY "unsigned provenance pair minted; NBIRTH byte-identical, all 4 members reach NDATA"
set +e
gates provenance publish "$REGISTRY_WIN" "$SRCREPO_WIN" Line1-Mixer-1.0.0.json "$REF" "$VERSION"
code=$?
set -e
[ "$code" -eq 0 ] || fail "provenance publish returned $code — expected 0"
[ -f "$CANON" ] || fail "provenance publish did not write $CANON"
[ -f "$WORK/registry/recipe/$REF/$VERSION/manifest.json" ] || fail "provenance publish did not write manifest.json"

# Poll two capture files until non-empty (an MSYS-safe substitute for `wait $OBS_PID` on a
# backgrounded native JVM whose $! may not be the real Win32 PID).
poll_ndata() {  # $1=ndata file  $2=birth file  $3=label
  local t=0
  while [ "$t" -lt 40 ]; do
    if [ -s "$1" ] && [ -s "$2" ]; then return 0; fi
    sleep 0.5; t=$((t + 1))
  done
  return 1
}

wait_observer_ready() {  # waits for '[OBSERVE] subscribed' in $OBS_LOG
  local t=0
  while [ "$t" -lt 20 ]; do
    grep -q "\[OBSERVE\] subscribed" "$OBS_LOG" 2>/dev/null && return 0
    sleep 0.5; t=$((t + 1))
  done
  return 1
}

BIRTH_WIN="$(cygpath -m "$(pwd)/$WORK/out/birth.bin")"
NDATA_WIN="$(cygpath -m "$(pwd)/$WORK/out/ndata.txt")"
: > "$OBS_LOG"
java -jar "$MUNINN_JAR_WIN" observe "$MQTT_URL" "$GROUP" "$BIRTH_WIN" "$NDATA_WIN" \
  --expect-ndata 4 --timeout-ms 20000 > "$OBS_LOG" 2>&1 &
OBS_PID=$!
wait_observer_ready || fail "observer never printed '[OBSERVE] subscribed'"

set +e
java -jar "$MUNINN_JAR_WIN" feed "$REGISTRY_WIN" "$REF" "$VERSION" "$ENDPOINT" "$NS_URI" "$INSTANCE" \
  "$MQTT_URL" "$GROUP" "$EDGE" "${UNSIGNED[@]}"
code=$?
set -e
[ "$code" -eq 0 ] || fail "feed (happy) returned $code — expected 0"

poll_ndata "$WORK/out/ndata.txt" "$WORK/out/birth.bin" happy || fail "happy: observer never captured birth+ndata"
OBS_PID=""
case_inputs "$WORK/registry/recipe/$REF/$VERSION"

cmp -s "$WORK/out/birth.bin" "$CANON" \
  || fail "NBIRTH bytes NOT byte-identical to published recipe-setpoints.yaml (spine assertion)"
for mem in Rpm Temp Running Secret; do
  grep -q "^$mem$" "$WORK/out/ndata.txt" || fail "happy: NDATA missing member $mem"
done
# Each member carries what the OPC-UA read returned: Quality, the raw StatusCode, the source
# timestamp as the metric timestamp and the server timestamp. The sim serves them Good.
for mem in Rpm Temp Running Secret; do
  grep -Eq "^\[OBSERVE\] sample $mem quality=192 ua_statuscode=0x00000000 ts=[0-9]+ server=[0-9]+"$'\r'"?$" "$OBS_LOG" \
    || fail "happy: $mem does not carry Quality, ua_statuscode, source and server timestamps"
done
pass "NBIRTH byte-identical; NDATA carried Rpm/Temp/Running/Secret with Quality, status and timestamps"

# ---------------------------------------------------------------------------
case_start DROP "--inject-bogus Secret -> Secret dropped, only 3 members reach NDATA"
BIRTH_DROP_WIN="$(cygpath -m "$(pwd)/$WORK/out/birth-drop.bin")"
NDATA_DROP_WIN="$(cygpath -m "$(pwd)/$WORK/out/ndata-drop.txt")"
: > "$OBS_LOG"
java -jar "$MUNINN_JAR_WIN" observe "$MQTT_URL" "$GROUP" "$BIRTH_DROP_WIN" "$NDATA_DROP_WIN" \
  --expect-ndata 3 --timeout-ms 20000 > "$OBS_LOG" 2>&1 &
OBS_PID=$!
wait_observer_ready || fail "drop: observer never printed '[OBSERVE] subscribed'"

set +e
java -jar "$MUNINN_JAR_WIN" feed "$REGISTRY_WIN" "$REF" "$VERSION" "$ENDPOINT" "$NS_URI" "$INSTANCE" \
  "$MQTT_URL" "$GROUP" "$EDGE" "${UNSIGNED[@]}" --inject-bogus Secret
code=$?
set -e
[ "$code" -eq 0 ] || fail "feed (drop) returned $code — expected 0"

poll_ndata "$WORK/out/ndata-drop.txt" "$WORK/out/birth-drop.bin" drop || fail "drop: observer never captured birth+ndata"
OBS_PID=""

grep -q "^Rpm$" "$WORK/out/ndata-drop.txt"      || fail "drop: NDATA missing Rpm"
grep -q "^Temp$" "$WORK/out/ndata-drop.txt"     || fail "drop: NDATA missing Temp"
grep -q "^Running$" "$WORK/out/ndata-drop.txt"  || fail "drop: NDATA missing Running"
grep -q "^Secret$" "$WORK/out/ndata-drop.txt"   && fail "drop: Secret reached NDATA — inject-bogus did NOT drop it"
pass "Rpm/Temp/Running birthed, Secret dropped by egress-validate"

# ---------------------------------------------------------------------------
case_start TAMPER "appended byte in a registry copy -> refused (exit 1)"
cp -r "$WORK/registry" "$WORK/registry-tampered"
printf 'X' >> "$WORK/registry-tampered/recipe/$REF/$VERSION/recipe-setpoints.yaml"
case_inputs "$WORK/registry-tampered/recipe/$REF/$VERSION"

set +e
java -jar "$MUNINN_JAR_WIN" feed "$REGISTRY_TAMPERED_WIN" "$REF" "$VERSION" "$ENDPOINT" "$NS_URI" "$INSTANCE" \
  "$MQTT_URL" "$GROUP" "$EDGE" "${UNSIGNED[@]}"
code=$?
set -e
[ "$code" -eq 1 ] || fail "feed (tamper) returned $code — expected 1 (provenance refuse before MQTT connect)"
pass "provenance mismatch refused (exit 1), no birth"

# ---------------------------------------------------------------------------
case_start LOCATION "--hierarchy -> NBIRTH unchanged, members on device $DEVICE"
MAPPINGS_WIN="$(cygpath -m "$(pwd)/src/test/resources/bifrost-mappings")"
BIRTH_LOC_WIN="$(cygpath -m "$(pwd)/$WORK/out/birth-loc.bin")"
NDATA_LOC_WIN="$(cygpath -m "$(pwd)/$WORK/out/ndata-loc.txt")"
: > "$OBS_LOG"
java -jar "$MUNINN_JAR_WIN" observe "$MQTT_URL" "$GROUP" "$BIRTH_LOC_WIN" "$NDATA_LOC_WIN" \
  --expect-ndata 4 --timeout-ms 20000 > "$OBS_LOG" 2>&1 &
OBS_PID=$!
wait_observer_ready || fail "location: observer never printed '[OBSERVE] subscribed'"

set +e
java -jar "$MUNINN_JAR_WIN" feed "$REGISTRY_WIN" "$REF" "$VERSION" "$ENDPOINT" "$NS_URI" "$INSTANCE" \
  "$MQTT_URL" "$GROUP" "$EDGE" "${UNSIGNED[@]}" --hierarchy "$MAPPINGS_WIN" "$STREAM" record-line-a
code=$?
set -e
[ "$code" -eq 0 ] || fail "feed (location) returned $code — expected 0"

poll_ndata "$WORK/out/ndata-loc.txt" "$WORK/out/birth-loc.bin" location || fail "location: observer never captured birth+ddata"
OBS_PID=""
case_inputs src/test/resources/bifrost-mappings

cmp -s "$WORK/out/birth-loc.bin" "$CANON" || fail "location: NBIRTH bytes changed under --hierarchy"
for mem in Rpm Temp Running Secret; do
  grep -q "^$mem$" "$WORK/out/ndata-loc.txt" || fail "location: DDATA missing member $mem"
done
grep -q "\[OBSERVE\] device $DEVICE$" "$OBS_LOG" || fail "location: no DDATA on device $DEVICE"
pass "NBIRTH byte-identical; DDATA on device $DEVICE"

# ---------------------------------------------------------------------------
case_start HIER-TAMPER "changed byte in the release's hierarchy file -> refused (exit 1)"
cp -r src/test/resources/bifrost-mappings "$WORK/mappings-tampered"
sed -i 's/"Line A"/"Line X"/' "$WORK/mappings-tampered/releases/release/1.0.0/payload/hierarchy/0.json"
cmp -s "$WORK/mappings-tampered/releases/release/1.0.0/payload/hierarchy/0.json" \
  src/test/resources/bifrost-mappings/releases/release/1.0.0/payload/hierarchy/0.json \
  && fail "hier-tamper: the edit did not change the hierarchy file"
case_inputs "$WORK/mappings-tampered"

set +e
java -jar "$MUNINN_JAR_WIN" feed "$REGISTRY_WIN" "$REF" "$VERSION" "$ENDPOINT" "$NS_URI" "$INSTANCE" \
  "$MQTT_URL" "$GROUP" "$EDGE" "${UNSIGNED[@]}" --hierarchy "$(cygpath -m "$(pwd)/$WORK/mappings-tampered")" "$STREAM" record-line-a
code=$?
set -e
[ "$code" -eq 1 ] || fail "feed (hier-tamper) returned $code — expected 1 (refuse before MQTT connect)"
pass "hierarchy digest mismatch refused (exit 1), no birth"

# ---------------------------------------------------------------------------
# Observer windows. One observer runs across a group of refused starts: every refusal must leave the
# message count where it was, and the window closes with a start that must publish, which proves the
# observer was listening (a 0 count on a dead observer is not a pass).
start_session_observer() {  # $1=label
  : > "$OBS_LOG"
  java -jar "$MUNINN_JAR_WIN" observe "$MQTT_URL" "$GROUP" \
    "$(cygpath -m "$(pwd)/$WORK/out/birth-$1.bin")" "$(cygpath -m "$(pwd)/$WORK/out/ndata-$1.txt")" \
    --expect-ndata 1000000 --timeout-ms 300000 > "$OBS_LOG" 2>&1 &
  wait_observer_ready || fail "$1: observer never printed '[OBSERVE] subscribed'"
}

wait_log() {  # $1=extended regex over the observer log  $2=what  — up to 20 s
  local t=0
  while [ "$t" -lt 40 ]; do
    grep -Eq "$1" "$OBS_LOG" 2>/dev/null && return 0
    sleep 0.5; t=$((t + 1))
  done
  fail "$2 (no line matching '$1')"
}

count_log() {  # $1=extended regex
  grep -Ec "$1" "$OBS_LOG" 2>/dev/null || true
}

MSG_RE='^\[OBSERVE\] (NBIRTH|DBIRTH|NDATA|DDATA|NDEATH|DDEATH)\b'
msg_count() { count_log "$MSG_RE"; }

feed_to() {  # $1=log file  $2=registry  $3=ref  $@=flags; one-shot feed, sets $code
  local log="$1" reg="$2" ref="$3"; shift 3
  set +e
  java -jar "$MUNINN_JAR_WIN" feed "$reg" "$ref" "$VERSION" "$ENDPOINT" "$NS_URI" "$INSTANCE" \
    "$MQTT_URL" "$GROUP" "$EDGE" "$@" >"$log" 2>&1
  code=$?
  set -e
}

expect_refused() {  # $1=refusal reason (ERE)  $2=registry  $3=ref  $@=flags; needs an open observer window
  local reason="$1" log="$WORK/out/${CASE//\//_}.log" before
  shift
  before="$(msg_count)"
  feed_to "$log" "$@"
  [ "$code" -eq 1 ] || { cat "$log"; fail "exit $code, expected 1"; }
  grep -Eq "^\[MUNINN\] refuse: .*($reason)" "$log" \
    || fail "refusal reason is not /$reason/: $(grep -m1 'refuse' "$log" || echo none)"
  grep -q "\[MUNINN\] birthed" "$log" && fail "a refused start reports a birth"
  sleep 1
  [ "$(msg_count)" -eq "$before" ] || fail "$(( $(msg_count) - before )) messages published during a refused start"
  REFUSAL="exit 1; $(grep -m1 '\[MUNINN\] refuse' "$log" | tr -d '\r'); 0 messages"
}

expect_published() {  # $1=label  $2=message count before the start; the start must add messages
  local before="$2"
  wait_log "^\[OBSERVE\] (NDATA|DDATA)" "$1: the control start published nothing, so the observer cannot vouch for 0 counts"
  [ "$(msg_count)" -gt "$before" ] || fail "$1: no messages after the control start"
}

# ---------------------------------------------------------------------------
# B2-01: Muninn reads Bifrost's own B2 publication. Its signed recipe is a setpoint spec: the attestation
# verifies (the refusal names b2-publisher) and Muninn then refuses it as not a UDT, before any connect.
start_session_observer b2-nc
WIN_BEFORE="$(msg_count)"
case_start B2-01/bifrost-recipe "Bifrost's positive $B2_REF@$VERSION, attested by $B2_PUBLISHER, refused as not a UDT definition; 0 messages"
case_inputs "$B2_POS"
expect_refused "definition refused: $B2_REF@$VERSION \\(attested by $B2_PUBLISHER\\) is not a UDT definition: no templateRef" \
  "$(cygpath -m "$(pwd)/$B2_POS")" "$B2_REF"
pass "$REFUSAL"
for v in "tamper-body|provenance mismatch" "tamper-manifest|provenance mismatch" \
         "tamper-attestation|attestation refused: no signature verifies for publisher '$B2_PUBLISHER'" \
         "revoked|attestation refused: policy does not grant '$B2_PUBLISHER' publish on recipe-setpoints $B2_REF"; do
  name="${v%%|*}"; reason="${v#*|}"
  bifrost_reason="$("$PY" -c 'import json,sys; print([c["reason"] for c in json.load(open(sys.argv[1]))["cases"] if c["id"]==sys.argv[2]][0])' "$B2/b2-summary.json" "$name")"
  case_start "B2-01/nc-$name" "refused: $reason; 0 messages (Bifrost: $bifrost_reason)"
  case_inputs "$B2/$name/registry"
  expect_refused "$reason" "$(cygpath -m "$(pwd)/$B2/$name/registry")" "$B2_REF"
  pass "$REFUSAL"
done
# A head attestation with one changed signature character: Bifrost's tamper-head-attestation,
# muninn positive with only that change (also M2-01/allow-hierarchy-keeps-signature).
BADHEAD="$B2M/tamper-head-attestation/registry"
BADHEAD_RE="head attestation refused: no signature verifies for 'proposer'"
# Bifrost's muninn variants: each is one change against muninn positive (SREG, which B2-01/start births
# from below). Each is fed whole, UDT and hierarchy from the variant registry, with default settings.
for v in "tamper-udt-body|provenance mismatch: computed" \
         "revoked-udt|attestation refused: policy does not grant '$B2_PUBLISHER' publish on recipe-setpoints $REF" \
         "tamper-hierarchy|provenance mismatch on payload/hierarchy/0.json" \
         "tamper-head-attestation|$BADHEAD_RE" \
         "revoked-hierarchy|head attestation refused: policy does not grant 'approver' approve on mapping-release $STREAM"; do
  name="${v%%|*}"; reason="${v#*|}"
  bifrost_reason="$("$PY" -c 'import json,sys; print([c["reason"] for c in json.load(open(sys.argv[1]))["cases"] if c["id"]==sys.argv[2]][0])' "$B2/b2-summary.json" "muninn-$name")"
  case_start "B2-01/nc-$name" "refused: $reason; 0 messages (Bifrost: $bifrost_reason)"
  case_inputs "$B2M/$name/registry"
  vreg="$(cygpath -m "$(pwd)/$B2M/$name/registry")"
  expect_refused "$reason" "$vreg" "$REF" --hierarchy "$vreg/mappings" "$STREAM" record-line-a
  pass "$REFUSAL"
done

case_start B2-01/start "default settings (no trust flag): signed UDT + signed hierarchy birth, publisher $B2_PUBLISHER, DDATA on $DEVICE"
case_inputs "$SREG/recipe/$REF/$VERSION" "$SREG/mappings/heads/$STREAM.json" "$HEAD_ATT"
feed_to "$WORK/out/b2-start.log" "$SREG_WIN" "$REF" --hierarchy "$SREG_WIN/mappings" "$STREAM" record-line-a
[ "$code" -eq 0 ] || { cat "$WORK/out/b2-start.log"; fail "exit $code, expected 0"; }
expect_published B2-01/start "$WIN_BEFORE"
grep -q "^\[MUNINN\] $REF@$VERSION attested by $B2_PUBLISHER" "$WORK/out/b2-start.log" || fail "recipe not attested by $B2_PUBLISHER"
grep -q "hierarchy $STREAM: approval approval-1 attested; head version 1 attested by proposer and approver" \
  "$WORK/out/b2-start.log" || fail "hierarchy attestations not logged"
wait_log "^\[OBSERVE\] device $DEVICE" "B2-01/start: no DDATA on $DEVICE"
cmp -s "$WORK/out/birth-b2-nc.bin" "$SCANON" || fail "NBIRTH bytes not byte-identical to the signed registry"
[ "$(count_log '^\[OBSERVE\] NBIRTH')" -eq 1 ] || fail "expected exactly one NBIRTH in the window (the refusals published none)"
for mem in Rpm Temp Running Secret; do grep -q "^$mem$" "$WORK/out/ndata-b2-nc.txt" || fail "DDATA missing $mem"; done
kill_by_mainclass "$MUNINN_JAR_WIN observe"
pass "exit 0; attested by $B2_PUBLISHER; approval and head v1 attested; NBIRTH byte-identical; 4 members on $DEVICE"

# ---------------------------------------------------------------------------
# M2-01: each unsigned input refused by default; each allow flag lifts only its own input.
UNSIGNED_RECIPE_RE="attestation refused: $REF@$VERSION is an unsigned publication"
UNSIGNED_HIER_RE="has no approval attestation"
BADHEAD_WIN="$(cygpath -m "$(pwd)/$BADHEAD")"
UNS_HIER=(--hierarchy "$MAPPINGS_WIN" "$STREAM" record-line-a)
SIG_HIER=(--hierarchy "$SREG_WIN/mappings" "$STREAM" record-line-a)

start_session_observer m2-01
WIN_BEFORE="$(msg_count)"
case_start M2-01/recipe-unsigned-default "unsigned recipe, no flag -> refused: unsigned publication; 0 messages"
case_inputs "$WORK/registry/recipe/$REF/$VERSION"
expect_refused "$UNSIGNED_RECIPE_RE" "$REGISTRY_WIN" "$REF"
pass "$REFUSAL"

case_start M2-01/hierarchy-unsigned-default "signed recipe + unsigned hierarchy, no flag -> refused: no approval attestation; 0 messages"
case_inputs "$SREG/recipe/$REF/$VERSION" src/test/resources/bifrost-mappings
expect_refused "$UNSIGNED_HIER_RE" "$SREG_WIN" "$REF" "${UNS_HIER[@]}"
pass "$REFUSAL"

case_start M2-01/recipe-unsigned-require-attestation "unsigned recipe under --require-attestation -> refused; 0 messages"
case_inputs "$WORK/registry/recipe/$REF/$VERSION"
expect_refused "$UNSIGNED_RECIPE_RE" "$REGISTRY_WIN" "$REF" --require-attestation
pass "$REFUSAL"

case_start M2-01/allow-recipe-keeps-hierarchy "--allow-unsigned-recipe, unsigned recipe + unsigned hierarchy -> refused for the hierarchy"
case_inputs "$WORK/registry/recipe/$REF/$VERSION" src/test/resources/bifrost-mappings
expect_refused "$UNSIGNED_HIER_RE" "$REGISTRY_WIN" "$REF" --allow-unsigned-recipe "${UNS_HIER[@]}"
pass "$REFUSAL"

case_start M2-01/allow-hierarchy-keeps-recipe "--allow-unsigned-hierarchy, unsigned recipe + unsigned hierarchy -> refused for the recipe"
case_inputs "$WORK/registry/recipe/$REF/$VERSION" src/test/resources/bifrost-mappings
expect_refused "$UNSIGNED_RECIPE_RE" "$REGISTRY_WIN" "$REF" --allow-unsigned-hierarchy "${UNS_HIER[@]}"
pass "$REFUSAL"

case_start M2-01/allow-recipe-keeps-signature "both allow flags do not accept Bifrost's tamper-attestation recipe"
case_inputs "$B2/tamper-attestation/registry"
expect_refused "attestation refused: no signature verifies for publisher '$B2_PUBLISHER'" \
  "$(cygpath -m "$(pwd)/$B2/tamper-attestation/registry")" "$B2_REF" "${UNSIGNED[@]}"
pass "$REFUSAL"

case_start M2-01/allow-hierarchy-keeps-signature "both allow flags do not accept a head attestation with a changed signature"
case_inputs "$BADHEAD/mappings/head-attestations/$STREAM.dsse.json"
expect_refused "$BADHEAD_RE" "$SREG_WIN" "$REF" "${UNSIGNED[@]}" --hierarchy "$BADHEAD_WIN/mappings" "$STREAM" record-line-a
pass "$REFUSAL"

case_start M2-01/allow-recipe-control "--allow-unsigned-recipe, unsigned recipe + signed hierarchy -> births (the flag works)"
case_inputs "$WORK/registry/recipe/$REF/$VERSION" "$SREG/mappings/heads/$STREAM.json"
feed_to "$WORK/out/m2-01-allow-recipe.log" "$REGISTRY_WIN" "$REF" --allow-unsigned-recipe "${SIG_HIER[@]}"
[ "$code" -eq 0 ] || { cat "$WORK/out/m2-01-allow-recipe.log"; fail "exit $code, expected 0"; }
grep -q "is unsigned: content hash checked" "$WORK/out/m2-01-allow-recipe.log" || fail "unsigned recipe not logged as unsigned"
grep -q "head version 1 attested by proposer and approver" "$WORK/out/m2-01-allow-recipe.log" || fail "signed head not logged"
expect_published M2-01/allow-recipe-control "$WIN_BEFORE"
pass "exit 0; recipe unsigned (content hash checked), hierarchy head v1 attested; messages published"

case_start M2-01/allow-hierarchy-control "--allow-unsigned-hierarchy, signed recipe + unsigned hierarchy -> births (the flag works)"
case_inputs "$SREG/recipe/$REF/$VERSION" src/test/resources/bifrost-mappings
before="$(msg_count)"
feed_to "$WORK/out/m2-01-allow-hier.log" "$SREG_WIN" "$REF" --allow-unsigned-hierarchy "${UNS_HIER[@]}"
[ "$code" -eq 0 ] || { cat "$WORK/out/m2-01-allow-hier.log"; fail "exit $code, expected 0"; }
grep -q "^\[MUNINN\] $REF@$VERSION attested by $B2_PUBLISHER" "$WORK/out/m2-01-allow-hier.log" || fail "signed recipe not attested"
t=0; until [ "$(msg_count)" -gt "$before" ]; do sleep 0.5; t=$((t + 1)); [ "$t" -lt 40 ] || fail "no messages after the start"; done
kill_by_mainclass "$MUNINN_JAR_WIN observe"
pass "exit 0; recipe attested by $B2_PUBLISHER, unsigned hierarchy allowed by name; messages published"

# ---------------------------------------------------------------------------
# M2-02: the head floor is a file outside the registry that outlives the process. Head version 1, then
# the renewed version 2 (= N) are trusted and recorded; each later start is a new process.
FLOOR="$WORK/floor/head-floor.json"
FLOOR_WIN="$(cygpath -m "$(pwd)/$FLOOR")"
rm -rf "$WORK/floor" "$WORK/head-v1"
mkdir -p "$WORK/head-v1"
cp "$HEAD_ATT" "$WORK/head-v1/"

case_start M2-02/trust-head-n-1 "head version 1 trusted with --hierarchy-floor; the floor records version 1"
case_inputs "$SREG/mappings/heads/$STREAM.json" "$HEAD_ATT"
feed_to "$WORK/out/floor-v1.log" "$SREG_WIN" "$REF" "${SIG_HIER[@]}" --hierarchy-floor "$FLOOR_WIN"
[ "$code" -eq 0 ] || { cat "$WORK/out/floor-v1.log"; fail "exit $code, expected 0"; }
grep -q '"headVersion" : 1' "$FLOOR" || { cat "$FLOOR"; fail "head version 1 not recorded"; }
pass "exit 0; floor records head version 1"

case_start M2-02/trust-head-n "head renewed to version 2 (N) by Bifrost (B2 head-v2, same head bytes); trusted and recorded"
cp "$HEAD_V2_ATT" "$HEAD_ATT"
case_inputs "$SREG/mappings/heads/$STREAM.json" "$HEAD_ATT"
feed_to "$WORK/out/floor-v2.log" "$SREG_WIN" "$REF" "${SIG_HIER[@]}" --hierarchy-floor "$FLOOR_WIN"
[ "$code" -eq 0 ] || { cat "$WORK/out/floor-v2.log"; fail "exit $code, expected 0"; }
grep -q "head version 2 attested" "$WORK/out/floor-v2.log" || fail "head version 2 not logged"
grep -q '"headVersion" : 2' "$FLOOR" || { cat "$FLOOR"; fail "head version 2 not recorded"; }
cp "$FLOOR" "$WORK/floor-after-v2.json"
pass "exit 0; floor records head version 2"

start_session_observer m2-02
WIN_BEFORE="$(msg_count)"
case_start M2-02/floor-refuses-n-1 "restart with the floor, head version 1 back in place -> refused as a rollback; floor unchanged; 0 messages"
cp "$WORK/head-v1/$STREAM.dsse.json" "$HEAD_ATT"
case_inputs "$HEAD_ATT" "$FLOOR"
expect_refused "head rollback: $STREAM head version 1 is below version 2" "$SREG_WIN" "$REF" "${SIG_HIER[@]}" --hierarchy-floor "$FLOOR_WIN"
cmp -s "$FLOOR" "$WORK/floor-after-v2.json" || fail "the refused start changed the floor file"
pass "$REFUSAL; floor file unchanged"

case_start M2-02/floor-refuses-other-body-n "restart with the floor, a validly signed head version 2 with other bytes -> refused; floor unchanged; 0 messages"
cp "$HEAD_V2_ATT" "$HEAD_ATT"
case_inputs "$OREG/mappings/heads/$STREAM.json" "$OREG/mappings/head-attestations/$STREAM.dsse.json" "$FLOOR"
expect_refused "head floor refused: $STREAM head version 2 has other bytes than when it was trusted" \
  "$SREG_WIN" "$REF" --hierarchy "$OREG_WIN/mappings" "$STREAM" record-line-a --hierarchy-floor "$FLOOR_WIN"
cmp -s "$FLOOR" "$WORK/floor-after-v2.json" || fail "the refused start changed the floor file"
pass "$REFUSAL; floor file unchanged"

case_start M2-02/floor-accepts-n "restart with the floor, the trusted head version 2 -> births (control)"
case_inputs "$HEAD_ATT" "$FLOOR"
feed_to "$WORK/out/floor-n.log" "$SREG_WIN" "$REF" "${SIG_HIER[@]}" --hierarchy-floor "$FLOOR_WIN"
[ "$code" -eq 0 ] || { cat "$WORK/out/floor-n.log"; fail "exit $code, expected 0"; }
expect_published M2-02/floor-accepts-n "$WIN_BEFORE"
cmp -s "$FLOOR" "$WORK/floor-after-v2.json" || fail "the same head changed the floor file"
kill_by_mainclass "$MUNINN_JAR_WIN observe"
pass "exit 0; head version 2 births; floor file unchanged"

# Without a floor file the same inputs pass, so the refusals above come from the floor (separate runs).
case_start M2-02/no-floor-n-1 "no floor: head version 1 -> births"
cp "$WORK/head-v1/$STREAM.dsse.json" "$HEAD_ATT"
case_inputs "$HEAD_ATT"
feed_to "$WORK/out/no-floor-v1.log" "$SREG_WIN" "$REF" "${SIG_HIER[@]}"
cp "$HEAD_V2_ATT" "$HEAD_ATT"
[ "$code" -eq 0 ] || { cat "$WORK/out/no-floor-v1.log"; fail "exit $code, expected 0"; }
grep -q "head version 1 attested" "$WORK/out/no-floor-v1.log" || fail "head version 1 not logged"
pass "exit 0; head version 1 attested"

case_start M2-02/no-floor-other-body-n "no floor: the other head version 2 -> births"
case_inputs "$OREG/mappings/heads/$STREAM.json"
feed_to "$WORK/out/no-floor-other.log" "$SREG_WIN" "$REF" --hierarchy "$OREG_WIN/mappings" "$STREAM" record-line-a
[ "$code" -eq 0 ] || { cat "$WORK/out/no-floor-other.log"; fail "exit $code, expected 0"; }
grep -q "head version 2 attested" "$WORK/out/no-floor-other.log" || fail "head version 2 not logged"
cmp -s "$FLOOR" "$WORK/floor-after-v2.json" || fail "a run without --hierarchy-floor changed the floor file"
pass "exit 0; the other head version 2 attested"

# ---------------------------------------------------------------------------
# Session cases (feed --session). The observer logs one '[OBSERVE] <type> seq=.. bdSeq=..' line per
# message; each case starts its own observer and kills it afterwards.
# Every session starts with numbers of its own (bdSeq 0), so no case depends on an earlier one or on ~/.muninn.
SESSION_N=0
session_store() {  # sets SESSION_STORE to a new directory
  SESSION_N=$((SESSION_N + 1))
  SESSION_STORE="$(cygpath -m "$(pwd)/$WORK")/session-$SESSION_N"
}

session_feed() {  # $1=registry dir  $@=extra flags; runs in the background, sets FEED_JOB
  local reg="$1"; shift
  session_store
  java -jar "$MUNINN_JAR_WIN" feed "$reg" "$REF" "$VERSION" "$ENDPOINT" "$NS_URI" "$INSTANCE" \
    "$MQTT_URL" "$GROUP" "$EDGE" "${UNSIGNED[@]}" --session-store "$SESSION_STORE" "$@" > "$WORK/out/feed.log" 2>&1 &
  FEED_JOB=$!
}

host() {
  java -jar "$MUNINN_JAR_WIN" host "$MQTT_URL" "$@" >/dev/null || fail "host $* failed"
}

# The observer prints '[OBSERVE] birth <type> <stream>/<number>' for a message that carries a birth number, and
# '[OBSERVE] birth <type> misplaced' for one that carries a part of it, or carries it on another metric.
birth_numbers() { sed -n 's/^\[OBSERVE\] birth \([A-Z]*\) /\1 /p' "$OBS_LOG" | tr -d '\r'; }
one_birth_number() {  # $1=label  $2=the message types that must carry it, in order; sets BIRTH_NUMBER
  local n; n="$(birth_numbers)"
  [ "$(printf '%s\n' "$n" | cut -d' ' -f1 | tr '\n' ' ')" = "$2" ] || fail "$1: expected a birth number on '$2' and on nothing else, got: $n"
  [ "$(printf '%s\n' "$n" | cut -d' ' -f2 | sort -u | wc -l)" -eq 1 ] || fail "$1: more than one birth number: $n"
  BIRTH_NUMBER="$(printf '%s\n' "$n" | head -1 | cut -d' ' -f2)"
  [ "$BIRTH_NUMBER" != misplaced ] || fail "$1: a birth number is not whole on the first metric: $n"
}
larger_birth_number() {  # $1=label  $2=the number before
  [ "${BIRTH_NUMBER%/*}" = "${2%/*}" ] && [ "${BIRTH_NUMBER#*/}" -gt "${2#*/}" ] \
    || fail "$1: expected a larger number of the same stream after $2, got $BIRTH_NUMBER"
}

# ---------------------------------------------------------------------------
case_start SESSION "--session 300 --max-cycles 4 -> NBIRTH seq 0, NDATA seq 1..4, NDEATH"
start_session_observer session
session_store
set +e
java -jar "$MUNINN_JAR_WIN" feed "$REGISTRY_WIN" "$REF" "$VERSION" "$ENDPOINT" "$NS_URI" "$INSTANCE" \
  "$MQTT_URL" "$GROUP" "$EDGE" "${UNSIGNED[@]}" --session-store "$SESSION_STORE" --session 300 --max-cycles 4
code=$?
set -e
[ "$code" -eq 0 ] || fail "session returned $code — expected 0"
wait_log "^\[OBSERVE\] NDEATH bdSeq=0$" "session: no NDEATH bdSeq=0 after the last cycle"
one_birth_number session "NBIRTH NDATA NDATA NDATA NDATA "
grep -q "^\[OBSERVE\] NBIRTH seq=0 bdSeq=0$" "$OBS_LOG" || fail "session: no NBIRTH seq=0 bdSeq=0"
for n in 1 2 3 4; do
  grep -q "^\[OBSERVE\] NDATA seq=$n$" "$OBS_LOG" || fail "session: no NDATA seq=$n"
done
[ "$(count_log '^\[OBSERVE\] NDATA')" -eq 4 ] || fail "session: expected exactly 4 NDATA"
cmp -s "$WORK/out/birth-session.bin" "$CANON" || fail "session: NBIRTH bytes not byte-identical to the registry"
kill_by_mainclass "$MUNINN_JAR_WIN observe"
pass "NBIRTH seq 0 bdSeq 0 byte-identical; NDATA seq 1..4; NDEATH bdSeq 0; one birth number on NBIRTH and NDATA; exit 0"

# ---------------------------------------------------------------------------
case_start REBIRTH "NCMD rebirth -> NBIRTH seq 0 with the same bdSeq, from the last verified definition"
start_session_observer rebirth
session_feed "$REGISTRY_WIN" --session 300 --max-cycles 15
wait_log "^\[OBSERVE\] NDATA seq=2$" "rebirth: session never reached NDATA seq=2"
host rebirth "$GROUP" "$EDGE"
wait_log "^\[OBSERVE\] NDEATH bdSeq=0$" "rebirth: session did not end"
set +e; wait "$FEED_JOB"; code=$?; set -e
[ "$code" -eq 0 ] || fail "rebirth: session returned $code — expected 0"
[ "$(count_log '^\[OBSERVE\] NBIRTH seq=0 bdSeq=0$')" -eq 2 ] || fail "rebirth: expected two NBIRTH seq=0 bdSeq=0"
awk '/NBIRTH/{b++} b==2 && /NDATA seq=1$/{ok=1} END{exit !ok}' "$OBS_LOG" \
  || fail "rebirth: seq did not restart at 1 after the second NBIRTH"
cmp -s "$WORK/out/birth-rebirth.bin" "$CANON" || fail "rebirth: second NBIRTH not byte-identical"
kill_by_mainclass "$MUNINN_JAR_WIN observe"
pass "second NBIRTH seq 0 bdSeq 0 byte-identical; data seq restarted"

# ---------------------------------------------------------------------------
# SB8: Muninn verifies again on its own every 60 s, and only a third mismatch in a row, 5 s apart, ends the session.
wait_end() {  # $1=what; the session must end with 1 within 90 s, and not before a second mismatch
  local t=0
  while kill -0 "$FEED_JOB" 2>/dev/null; do
    sleep 0.5; t=$((t + 1)); [ "$t" -lt 180 ] || fail "$1: the session did not end within 90 s"
  done
  set +e; wait "$FEED_JOB"; code=$?; set -e
  [ "$code" -eq 1 ] || fail "$1: session returned $code — expected 1"
  grep -q "does not match (1 of 3" "$WORK/out/feed.log" || fail "$1: no alarm at the first mismatch"
  grep -q "does not match (2 of 3" "$WORK/out/feed.log" || fail "$1: ended without a second look"
  wait_log "^\[OBSERVE\] NDEATH bdSeq=0$" "$1: no NDEATH at the end"
}

case_start REBIRTH-TAMPER "registry changed under a live session -> a rebirth uses the last verified bytes; three mismatches later NDEATH, exit 1"
rm -rf "$WORK/registry-live"
cp -r "$WORK/registry" "$WORK/registry-live"
start_session_observer rebirth-tamper
session_feed "$(cygpath -m "$(pwd)/$WORK/registry-live")" --session 300
wait_log "^\[OBSERVE\] NDATA seq=2$" "rebirth-tamper: session never reached NDATA seq=2"
printf 'X' >> "$WORK/registry-live/recipe/$REF/$VERSION/recipe-setpoints.yaml"
host rebirth "$GROUP" "$EDGE"
wait_end rebirth-tamper
[ "$(count_log '^\[OBSERVE\] NBIRTH')" -eq 2 ] || fail "rebirth-tamper: expected the first NBIRTH and one for the request"
cmp -s "$WORK/out/birth-rebirth-tamper.bin" "$CANON" || fail "rebirth-tamper: the second NBIRTH does not carry the verified bytes"
grep -q "\[MUNINN\] refuse: provenance mismatch" "$WORK/out/feed.log" || fail "rebirth-tamper: no provenance mismatch refusal logged"
kill_by_mainclass "$MUNINN_JAR_WIN observe"
pass "second NBIRTH with the verified bytes; three mismatches, NDEATH bdSeq 0, exit 1"

# ---------------------------------------------------------------------------
# Muninn checks the publisher's grant when it verifies a recipe: at start, on a new connection and every 60 s (M2,
# the revocation table). Removing the grant ends the session and refuses the next start; restoring it lets a
# new session birth.
# The revoked policy is Bifrost's revoked-udt one: muninn positive's without the b2-publish-udt rule.
cp "$POLICY" "$WORK/policy-granted.json"
cp "$B2M/revoked-udt/registry/identity/activation-policy.json" "$WORK/policy-revoked.json"
REVOKED_RE="attestation refused: policy does not grant '$B2_PUBLISHER' publish on recipe-setpoints $REF"

case_start REBIRTH-REVOKED "publish grant removed under a live signed session -> three mismatches, NDEATH, exit 1"
signed_session() {  # $@=extra flags; signed recipe, no allow flag; runs in the background, sets FEED_JOB
  session_store
  java -jar "$MUNINN_JAR_WIN" feed "$SREG_WIN" "$REF" "$VERSION" "$ENDPOINT" "$NS_URI" "$INSTANCE" \
    "$MQTT_URL" "$GROUP" "$EDGE" --session-store "$SESSION_STORE" "$@" > "$WORK/out/feed.log" 2>&1 &
  FEED_JOB=$!
}
start_session_observer rebirth-revoked
signed_session --session 300
wait_log "^\[OBSERVE\] NDATA seq=2$" "rebirth-revoked: session never reached NDATA seq=2"
cp "$WORK/policy-revoked.json" "$POLICY"
case_inputs "$POLICY"
wait_end rebirth-revoked
[ "$(count_log '^\[OBSERVE\] NBIRTH')" -eq 1 ] || fail "rebirth-revoked: a second NBIRTH was published"
grep -Eq "\[MUNINN\] refuse: $REVOKED_RE" "$WORK/out/feed.log" || fail "rebirth-revoked: refusal reason is not the missing grant"
cp "$WORK/out/feed.log" "$WORK/out/rebirth-revoked-feed.log"
kill_by_mainclass "$MUNINN_JAR_WIN observe"
pass "three mismatches (grant missing), NDEATH, exit 1, one NBIRTH"

# ---------------------------------------------------------------------------
case_start REGISTRY-AWAY "registry gone under a live session -> alarm, a rebirth still works, data goes on; back again -> verified"
rm -rf "$WORK/registry-live" "$WORK/registry-away"
cp -r "$WORK/registry" "$WORK/registry-live"
start_session_observer registry-away
session_feed "$(cygpath -m "$(pwd)/$WORK/registry-live")" --session 300
wait_log "^\[OBSERVE\] NDATA seq=2$" "registry-away: session never reached NDATA seq=2"
mv "$WORK/registry-live" "$WORK/registry-away"
t=0; until grep -q "ALARM: registry cannot be read" "$WORK/out/feed.log"; do
  sleep 0.5; t=$((t + 1)); [ "$t" -lt 180 ] || fail "registry-away: no alarm within 90 s"
done
host rebirth "$GROUP" "$EDGE"
t=0; until [ "$(count_log '^\[OBSERVE\] NBIRTH seq=0 bdSeq=0$')" -eq 2 ]; do
  sleep 0.5; t=$((t + 1)); [ "$t" -lt 40 ] || fail "registry-away: no NBIRTH for the request"
done
cmp -s "$WORK/out/birth-registry-away.bin" "$CANON" || fail "registry-away: the NBIRTH does not carry the verified bytes"
before="$(count_log '^\[OBSERVE\] NDATA')"
t=0; until [ "$(count_log '^\[OBSERVE\] NDATA')" -ge $((before + 3)) ]; do
  sleep 0.5; t=$((t + 1)); [ "$t" -lt 40 ] || fail "registry-away: no data while the registry was away"
done
mv "$WORK/registry-away" "$WORK/registry-live"
t=0; until grep -q "registry verified again" "$WORK/out/feed.log"; do
  sleep 0.5; t=$((t + 1)); [ "$t" -lt 180 ] || fail "registry-away: not verified again within 90 s"
done
kill -0 "$FEED_JOB" 2>/dev/null || fail "registry-away: the session ended"
kill_by_mainclass "$MUNINN_JAR_WIN feed"
set +e; wait "$FEED_JOB"; set -e
kill_by_mainclass "$MUNINN_JAR_WIN observe"
pass "alarm, second NBIRTH with the verified bytes, data went on, verified again"

# ---------------------------------------------------------------------------
# M2-03: one observer from the first refused start to the end of the restored session. Nothing may be
# published while a start is refused; after the grant and the head are restored a new session births the
# verified bytes and sends data, and the floor still holds the trusted head.
start_session_observer m2-03
case_start M2-03/refused-revoked-start "grant removed -> next start refused for the grant; published files unchanged; 0 messages"
RECIPE_SUM_BEFORE="$(sha_of "$SREG/recipe/$REF/$VERSION")"
case_inputs "$POLICY" "$SREG/recipe/$REF/$VERSION"
expect_refused "$REVOKED_RE" "$SREG_WIN" "$REF" "${SIG_HIER[@]}" --hierarchy-floor "$FLOOR_WIN"
[ "$(sha_of "$SREG/recipe/$REF/$VERSION")" = "$RECIPE_SUM_BEFORE" ] || fail "the published recipe files changed"
pass "$REFUSAL; published files unchanged"

case_start M2-03/refused-rollback-start "grant restored, head version 1 in place -> refused as a rollback; 0 messages"
cp "$WORK/policy-granted.json" "$POLICY"
cp "$WORK/head-v1/$STREAM.dsse.json" "$HEAD_ATT"
case_inputs "$POLICY" "$HEAD_ATT" "$FLOOR"
expect_refused "head rollback: $STREAM head version 1 is below version 2" "$SREG_WIN" "$REF" "${SIG_HIER[@]}" --hierarchy-floor "$FLOOR_WIN"
pass "$REFUSAL"

case_start M2-03/restored-session "grant and head version 2 restored -> new session: one NBIRTH byte-identical, DBIRTH, DDATA x3 on $DEVICE; nothing before it"
cp "$HEAD_V2_ATT" "$HEAD_ATT"
case_inputs "$POLICY" "$HEAD_ATT" "$FLOOR" "$SREG/recipe/$REF/$VERSION"
[ "$(msg_count)" -eq 0 ] || fail "the observer saw $(msg_count) messages before the restored session"
session_store
set +e
java -jar "$MUNINN_JAR_WIN" feed "$SREG_WIN" "$REF" "$VERSION" "$ENDPOINT" "$NS_URI" "$INSTANCE" \
  "$MQTT_URL" "$GROUP" "$EDGE" "${SIG_HIER[@]}" --hierarchy-floor "$FLOOR_WIN" --session-store "$SESSION_STORE" --session 300 --max-cycles 3 \
  > "$WORK/out/restored.log" 2>&1
code=$?
set -e
[ "$code" -eq 0 ] || { cat "$WORK/out/restored.log"; fail "restored: session returned $code — expected 0"; }
wait_log "^\[OBSERVE\] NDEATH bdSeq=0" "restored: no NDEATH after the last cycle"
grep -q "^\[MUNINN\] $REF@$VERSION attested by $B2_PUBLISHER" "$WORK/out/restored.log" || fail "restored: recipe not attested by $B2_PUBLISHER"
grep -q "head version 2 attested" "$WORK/out/restored.log" || fail "restored: head version 2 not logged"
[ "$(count_log '^\[OBSERVE\] NBIRTH seq=0 bdSeq=0')" -eq 1 ] || fail "restored: expected one NBIRTH seq=0 bdSeq=0"
[ "$(count_log '^\[OBSERVE\] NBIRTH')" -eq 1 ] || fail "restored: more than one NBIRTH in the window"
[ "$(count_log '^\[OBSERVE\] DBIRTH')" -eq 1 ] || fail "restored: expected one DBIRTH"
[ "$(count_log '^\[OBSERVE\] DDATA')" -eq 3 ] || fail "restored: expected exactly 3 DDATA"
[ "$(count_log '^\[OBSERVE\] NDATA')" -eq 0 ] || fail "restored: NDATA on the node while a device is named"
[ "$(grep -c "^\[OBSERVE\] device " "$OBS_LOG")" = "$(grep -c "^\[OBSERVE\] device $DEVICE" "$OBS_LOG")" ] \
  || fail "restored: data on a device other than $DEVICE"
grep -Em1 "$MSG_RE" "$OBS_LOG" | grep -q "NBIRTH" || fail "restored: the first message in the window is not the new NBIRTH"
cmp -s "$WORK/out/birth-m2-03.bin" "$SCANON" || fail "restored: NBIRTH bytes not byte-identical to the signed registry"
cmp -s "$FLOOR" "$WORK/floor-after-v2.json" || fail "restored: the floor no longer holds the trusted head version 2"
kill_by_mainclass "$MUNINN_JAR_WIN observe"
pass "exit 0; refusals published 0 messages; one NBIRTH byte-identical, one DBIRTH, DDATA x3 on $DEVICE; floor still head v2"

# ---------------------------------------------------------------------------
case_start WILL "session killed without NDEATH -> broker delivers the Will NDEATH"
start_session_observer will
session_feed "$REGISTRY_WIN" --session 300
wait_log "^\[OBSERVE\] NDATA seq=2$" "will: session never reached NDATA seq=2"
kill_by_mainclass "$MUNINN_JAR_WIN feed"
wait_log "^\[OBSERVE\] NDEATH bdSeq=0$" "will: broker did not deliver the Will NDEATH"
KILLED_NUMBER="$(birth_numbers | sed -n 's/^NBIRTH //p')"   # RESTART goes on from it
kill_by_mainclass "$MUNINN_JAR_WIN observe"
pass "forced kill -> Will NDEATH bdSeq 0 from the broker"

# ---------------------------------------------------------------------------
case_start RESTART "the killed session starts again with its numbers -> the next bdSeq, not 0"
start_session_observer restart
set +e
java -jar "$MUNINN_JAR_WIN" feed "$REGISTRY_WIN" "$REF" "$VERSION" "$ENDPOINT" "$NS_URI" "$INSTANCE" \
  "$MQTT_URL" "$GROUP" "$EDGE" "${UNSIGNED[@]}" --session-store "$SESSION_STORE" --session 300 --max-cycles 2
code=$?
set -e
[ "$code" -eq 0 ] || fail "restart: session returned $code — expected 0"
wait_log "^\[OBSERVE\] NDEATH bdSeq=1$" "restart: no NDEATH bdSeq=1"
grep -q "^\[OBSERVE\] NBIRTH seq=0 bdSeq=1$" "$OBS_LOG" || fail "restart: no NBIRTH with the next bdSeq"
one_birth_number restart "NBIRTH NDATA NDATA "
larger_birth_number restart "$KILLED_NUMBER"
cmp -s "$WORK/out/birth-restart.bin" "$CANON" || fail "restart: a birth number changed the governed definition bytes"
kill_by_mainclass "$MUNINN_JAR_WIN observe"
pass "bdSeq goes on after a kill; NBIRTH and data carry one birth number, NDEATH none; the definition bytes stay byte-identical"

# ---------------------------------------------------------------------------
case_start NUMBER-OFF "--no-birth-number -> no birth number; the next session without it -> the same stream, a larger number"
before="$BIRTH_NUMBER"   # of RESTART, whose store this case goes on with
start_session_observer number-off
set +e
java -jar "$MUNINN_JAR_WIN" feed "$REGISTRY_WIN" "$REF" "$VERSION" "$ENDPOINT" "$NS_URI" "$INSTANCE" \
  "$MQTT_URL" "$GROUP" "$EDGE" "${UNSIGNED[@]}" --session-store "$SESSION_STORE" --session 300 --max-cycles 2 --no-birth-number
code=$?
set -e
[ "$code" -eq 0 ] || fail "number-off: session returned $code — expected 0"
wait_log "^\[OBSERVE\] NDEATH bdSeq=2$" "number-off: no NDEATH bdSeq=2"
[ "$(count_log '^\[OBSERVE\] NBIRTH')" -eq 1 ] && grep -Eq "^\[OBSERVE\] NBIRTH seq=0 bdSeq=2"$'\r'"?$" "$OBS_LOG" \
  || fail "number-off: expected exactly one NBIRTH, seq 0 bdSeq 2"
cmp -s "$WORK/out/birth-number-off.bin" "$CANON" || fail "number-off: NBIRTH bytes differ from the published definition"
[ "$(count_log '^\[OBSERVE\] NDATA')" -eq 2 ] || fail "number-off: expected exactly 2 NDATA"
[ -z "$(birth_numbers)" ] || fail "number-off: a message carries a birth number: $(birth_numbers)"
kill_by_mainclass "$MUNINN_JAR_WIN observe"
start_session_observer number-on
set +e
java -jar "$MUNINN_JAR_WIN" feed "$REGISTRY_WIN" "$REF" "$VERSION" "$ENDPOINT" "$NS_URI" "$INSTANCE" \
  "$MQTT_URL" "$GROUP" "$EDGE" "${UNSIGNED[@]}" --session-store "$SESSION_STORE" --session 300 --max-cycles 1
code=$?
set -e
[ "$code" -eq 0 ] || fail "number-on: session returned $code — expected 0"
wait_log "^\[OBSERVE\] NDEATH bdSeq=3$" "number-on: no NDEATH bdSeq=3"
one_birth_number number-on "NBIRTH NDATA "
larger_birth_number number-on "$before"
kill_by_mainclass "$MUNINN_JAR_WIN observe"
pass "off: no number on any message; on again: $before -> $BIRTH_NUMBER"

# ---------------------------------------------------------------------------
case_start HOST "--primary-host -> birth waits for online; offline -> NDEATH, next bdSeq"
HOST_ID="gate-host-$$-$RANDOM"
start_session_observer host
session_feed "$REGISTRY_WIN" --session 300 --primary-host "$HOST_ID"
sleep 3
[ "$(count_log '^\[OBSERVE\] (NBIRTH|NDATA)')" -eq 0 ] || fail "host: birth or data before the host was online"
host state "$HOST_ID" true 1000
wait_log "^\[OBSERVE\] NDATA seq=1$" "host: no birth and data after STATE online"
grep -q "^\[OBSERVE\] NBIRTH seq=0 bdSeq=0$" "$OBS_LOG" || fail "host: first NBIRTH not bdSeq=0"
host state "$HOST_ID" false 500
sleep 1
[ "$(count_log '^\[OBSERVE\] NDEATH')" -eq 0 ] || fail "host: an older offline STATE ended the session"
host state "$HOST_ID" false 1000
wait_log "^\[OBSERVE\] NDEATH bdSeq=0$" "host: no NDEATH after STATE offline"
host state "$HOST_ID" true 2000
wait_log "^\[OBSERVE\] NBIRTH seq=0 bdSeq=1$" "host: no NBIRTH with the next bdSeq after STATE online"
kill_by_mainclass "$MUNINN_JAR_WIN feed"
wait_log "^\[OBSERVE\] NDEATH bdSeq=1$" "host: Will of the second session did not carry bdSeq=1"
kill_by_mainclass "$MUNINN_JAR_WIN observe"
pass "birth waited for online; stale offline ignored; offline -> NDEATH 0; online -> NBIRTH bdSeq 1"

# ---------------------------------------------------------------------------
# Last on purpose: it stops the broker.
case_start BROKER-LOSS "broker stops while the session waits for its host -> exit 2"
session_feed "$REGISTRY_WIN" --session 300 --primary-host "gate-absent-host-$$-$RANDOM"
t=0
# Wait for "broker connected" (printed after the connect and subscriptions), not "session up" (printed
# before them): stopping the broker during the connect fails the connect instead of the waiting session.
until grep -q "\[MUNINN\] broker connected" "$WORK/out/feed.log" 2>/dev/null; do
  sleep 0.5; t=$((t + 1)); [ "$t" -lt 40 ] || fail "broker-loss: session never connected"
done
docker compose -f "$COMPOSE_WIN" stop hivemq-ce >/dev/null 2>&1 || fail "broker-loss: could not stop the broker"
set +e; wait "$FEED_JOB"; code=$?; set -e
[ "$code" -eq 2 ] || fail "broker-loss: session returned $code — expected 2"
grep -q "broker connection lost" "$WORK/out/feed.log" || fail "broker-loss: no 'broker connection lost' in the feed log"
pass "lost broker connection while waiting for the host ended the session (exit 2)"

# ---------------------------------------------------------------------------
echo "[GATE] teardown"
[ -n "$SIM_PID" ] && kill_pid "$SIM_PID"
kill_by_mainclass "$SIM_JAR_WIN" || true
kill_by_mainclass "$MUNINN_JAR_WIN" || true
docker compose -f "$COMPOSE_WIN" stop hivemq-ce >/dev/null 2>&1 || true

write_report ""
echo ""
echo "[GATE] PASS run-muninn-gate.sh (${#ALL_CASES[@]} cases, report $REPORT_DIR)"
exit 0
