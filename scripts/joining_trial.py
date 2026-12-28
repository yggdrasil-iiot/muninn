"""Failure trial of `feed --joining-results` between a joining simulator, a real broker, Kafka and the Forseti bridge.

The reference is a second OPC UA client on the simulator (JoiningTrialDriver.java). Each result event it saw must be in
Kafka as a `joining-result` or a `rejected`; one that is not is allowed only when a `lost` record tells of it.

    python scripts/joining_trial.py --work <new dir> --muninn target/muninn.jar --confirm <muninn-confirm.jar> \
        --bridge <forseti-bridge.jar> --image <simulator image> [--only NAME,...]

The simulator is the OPC Foundation's IJT reference server, built by the user from its public release; nothing of it is
in this repository. It shows no behaviour of a real tool. Needs Docker and Java 17. Starts its own three containers
(joining-trial-sim and reconnect-trial-*) and removes them at the end. Exit 0 when every case passes.
"""

from __future__ import annotations

import argparse
import hashlib
import json
import struct
import subprocess
import sys
import threading
import time
from collections import Counter
from pathlib import Path

import reconnect_trial as t

HERE = Path(__file__).resolve().parent
SIM, WIRE = 40452, 40451        # the simulator names port 40451 in its endpoint; Muninn's relay listens there
DEVICE = "synthetic-site:line2:station1:joining1"
EDGE = "joining-edge"
PUBLISH_RESPONSE = struct.pack("<BBH", 1, 0, 829)
EVENT_BYTES = 1_000             # a response with a result is larger, a keep-alive smaller
SERVICES = {527: "Browse", 631: "Read", 787: "CreateSubscription", 826: "Publish"}
FORBIDDEN = {664: "HistoryRead", 673: "Write", 700: "HistoryUpdate", 712: "Call"}
SINGLE = "SimulateSingleResult,u2,bfalse"
A = t.A


class Wire(t.Relay):
    """The relay between Muninn and the simulator. It counts the services Muninn asks for. Mode `lose` drops the next
    PublishResponse that carries an event, once. Mode `mute` drops every PublishResponse and renumbers the rest, so the
    server still answers reads while its subscription says nothing."""

    def __init__(self):
        self.muted, self.asked = 0, Counter()
        super().__init__(WIRE)

    def _accept(self) -> None:
        while True:
            client, _ = self.server.accept()
            if self.mode == "down":
                client.close()
                continue
            try:
                server = t.socket.create_connection(("127.0.0.1", SIM), 3)
                server.settimeout(None)
            except OSError:
                client.close()
                continue
            with self.lock:
                self.pairs.append((client, server))
            threading.Thread(target=self._requests, args=(client, server), daemon=True).start()
            threading.Thread(target=self._frames, args=(server, client), daemon=True).start()

    def _requests(self, a, b) -> None:
        """Client to server, unchanged; the type id of each request is counted."""
        buffer, more = b"", set()
        try:
            while data := a.recv(65536):
                buffer += data
                while len(buffer) >= 8 and len(buffer) >= (n := struct.unpack_from("<I", buffer, 4)[0]):
                    chunk, buffer = buffer[:n], buffer[n:]
                    if chunk[:3] == b"MSG":
                        request = struct.unpack_from("<I", chunk, 20)[0]
                        if request not in more:
                            encoding, namespace, service = struct.unpack_from("<BBH", chunk, 24)
                            self.asked[service if (encoding, namespace) == (1, 0) else chunk[24:28]] += 1
                        (more.discard if chunk[3:4] == b"F" else more.add)(request)
                if self.mode != "silent":
                    b.sendall(data)
        except OSError:
            pass
        for s in (a, b):
            try:
                s.close()
            except OSError:
                pass

    def _frames(self, a, b) -> None:
        """Server to client, one OPC UA chunk at a time (security policy None: nothing is signed)."""
        dropped, buffer, dropping = 0, b"", set()
        try:
            while data := a.recv(65536):
                buffer += data
                while len(buffer) >= 8 and len(buffer) >= (n := struct.unpack_from("<I", buffer, 4)[0]):
                    chunk, buffer = buffer[:n], buffer[n:]
                    if chunk[:3] == b"MSG":
                        sequence, request = struct.unpack_from("<II", chunk, 16)
                        first = chunk[24:28] == PUBLISH_RESPONSE
                        lose = first and self.mode == "lose" and n > EVENT_BYTES
                        if lose:
                            self.mode = "up"
                        if request in dropping or lose or first and self.mode == "mute":
                            (dropping.discard if chunk[3:4] == b"F" else dropping.add)(request)
                            dropped += 1
                            self.muted += 1
                            continue
                        chunk = chunk[:16] + struct.pack("<I", sequence - dropped) + chunk[20:]
                    elif chunk[:3] == b"OPN" and dropped:
                        raise OSError("a renewed channel is not renumbered")
                    if self.mode != "silent":
                        b.sendall(chunk)
        except OSError:
            pass
        for s in (a, b):
            try:
                s.close()
            except OSError:
                pass


class Driver:
    def __init__(self):
        self.n = 0
        self.job = None
        self.seen: list[tuple[int, str, str]] = []      # time, classification, ResultId: events of the wanted type
        self.start()

    def start(self) -> None:
        self.n += 1
        self.log = A.work / f"driver-{self.n}.log"
        self.p = subprocess.Popen(["java", "-Xmx256m", f"-Dlogback.configurationFile={A.work / 'logback.xml'}", "-cp",
                                   str(A.muninn), str(HERE / "JoiningTrialDriver.java"), str(SIM)],
                                  stdin=subprocess.PIPE, stdout=open(self.log, "wb"), stderr=subprocess.STDOUT)
        t.wait("the driver", lambda: "READY" in self.text(), 60)

    def text(self) -> str:
        return self.log.read_text("utf-8", "replace")

    def do(self, *steps: str) -> None:
        for step in steps:
            before = self.text().count("CALLED")
            self.p.stdin.write((step + "\n").encode())
            self.p.stdin.flush()
            t.wait(step, lambda: self.text().count("CALLED") > before, 30)
            assert "CALLED " + step.split(",")[0] + " false" not in self.text(), f"the simulator refused {step}"
        time.sleep(1)

    def stop(self) -> None:
        self.p.kill()
        self.p.wait()

    def events(self) -> list[tuple[int, str, str]]:
        found = []
        for f in sorted(A.work.glob("driver-*.log")):
            for x in f.read_text("utf-8", "replace").splitlines():
                p = x.split(" ")
                if p[0] == "EVENT" and p[1] == "true":
                    found.append((int(p[2]), p[3], p[4]))
        return found


def registry() -> Path:
    """An unsigned registry with the definition of the contract's cases and one joining device under station 1."""
    root, cases = A.work / "registry", json.loads((HERE.parent / "docs/contracts/q-wire-event-v2-cases.json").read_text("utf-8"))
    sha = lambda b: hashlib.sha256(b).hexdigest()  # noqa: E731

    def put(path: str, body: bytes) -> bytes:
        f = root / path
        f.parent.mkdir(parents=True, exist_ok=True)
        f.write_bytes(body)
        return body

    definition = put("recipe/Test-JoiningResult/1.0.0/recipe-setpoints.yaml", cases["governed_definition"].encode())
    put("recipe/Test-JoiningResult/1.0.0/manifest.json", json.dumps({
        "kind": "recipe-setpoints", "ref": "Test-JoiningResult", "version": "1.0.0", "defRef": "0" * 40,
        "contentSha256": sha(definition), "sourcePath": "test", "publishedAt": 1}).encode())
    ids = DEVICE.split(":")
    nodes = [{"equipmentInstanceId": x, "parentEquipmentInstanceId": ids[i - 1] if i else None} for i, x in enumerate(ids)]
    base = "mappings/releases/joining/1.0.0/"
    payload = {"hierarchy/0.json": json.dumps({"kind": "equipment-hierarchy", "schemaVersion": "2.23.0", "nodes": nodes}),
               "proposal.json": json.dumps({"files": [{"kind": "equipment-hierarchy", "path": "hierarchy/0.json"}]})}
    files = [{"path": "payload/" + k, "sha256": sha(put(base + "payload/" + k, v.encode()))} for k, v in payload.items()]
    release = put(base + "release.json", json.dumps({"streamId": "joining", "files": files,
                                                      "approval": {"payload": {"approvalId": "none"}}}).encode())
    put("mappings/heads/joining.json", json.dumps({"id": "joining", "version": "1.0.0", "sha256": sha(release)}).encode())
    (A.work / "pins.json").write_text(json.dumps({DEVICE: sha(definition)}))
    (A.work / "joining.json").write_text(json.dumps([DEVICE]))
    unit = {"namespaceUri": "http://www.opcfoundation.org/UA/units/un/cefact", "unitId": 20053}
    (A.work / "intake.json").write_text(json.dumps({
        "version": 1, "lifetimeMs": 10_000, "silentMs": 4_000, "idleMs": 5_000, "members": {
            "ResultId": {"metadata": "ResultId"}, "SequenceNumber": {"metadata": "SequenceNumber"},
            "IsPartial": {"metadata": "IsPartial"}, "IsSimulated": {"metadata": "IsSimulated"},
            "ResultEvaluation": {"metadata": "ResultEvaluation"}, "VehicleId": {"entity": 20}, "JointId": {"entity": 23},
            "Torque": {"quantity": 2, "tag": 1, "field": "MeasuredValue", "unit": unit}}}, indent=1))
    return root


class Joining(t.Muninn):
    def __init__(self, root: Path):
        self.edge, self.port = EDGE, next(self.ports)
        self.relay = t.Relay(self.port)
        self.dir = A.work / "store"
        self.root = root
        self.start()

    def start(self) -> None:
        self.job = t.Job(self.edge, *t.java(
            A.muninn, "feed", str(self.root), "Test-JoiningResult", "1.0.0", f"opc.tcp://localhost:{WIRE}", "-", "-",
            f"tcp://127.0.0.1:{self.port}", t.GROUP, self.edge, "--allow-unsigned-recipe", "--allow-unsigned-hierarchy",
            "--hierarchy", str(self.root / "mappings"), "joining", "joining1", "--session", "100", "--reconnect",
            "--keepalive", "3", "--detect-margin", "15s", "--primary-host", t.HOST, "--store", str(self.dir),
            "--store-max-bytes", "50000000", "--store-max-age", "1h", "--confirm", "--confirm-retry", "4s",
            "--joining-results", str(A.work / "intake.json")))


def entries(kind: str | None = None) -> list[dict]:
    """The distinct records in Kafka in the order of their stream, as metric -> value with `kind`."""
    found = {}
    for m in t.Kafka.messages(EDGE):
        found.setdefault((m["sampleStream"], m["sampleSeq"]),
                         {"kind": m["recordKind"], **{x["metric"]: x["value"] for x in m["members"]}})
    return [v for v in found.values() if kind is None or v["kind"] == kind]


def intake(entry: str) -> list[str]:
    return [x.get("Intake/Reason", "") for x in entries("intake-coverage") if x["Intake/Entry"] == entry]


def main() -> int:
    p = argparse.ArgumentParser()
    for name in ("work", "muninn", "confirm", "bridge"):
        p.add_argument(f"--{name}", type=lambda x: Path(x).resolve(), required=True)
    p.add_argument("--image", required=True)
    p.add_argument("--only", default="")
    p.parse_args(namespace=A)
    A.work.mkdir(parents=True)
    root = registry()
    t.java(A.muninn)            # writes the logging configuration the driver uses too
    only = set(filter(None, A.only.split(",")))
    failed = 0
    jobs: list = []
    driver = None
    try:
        t.docker("run", "-d", "--name", "joining-trial-sim", "-p", f"127.0.0.1:{SIM}:40451", "-e",
                 "OPCUA_HOSTNAME=localhost", "--cpus", "1", "--memory", "512m", "--cap-drop", "ALL", "--security-opt",
                 "no-new-privileges", A.image)
        t.start_brokers()
        t.Kafka.follow()
        wire = Wire()
        driver = started(Driver)
        jobs.append(t.Job("bridge", *t.java(A.bridge, "--mqtt", f"tcp://127.0.0.1:{t.MQTT}", "--kafka",
                                            f"localhost:{t.KAFKA}", "--reconnect", "true", "--pins",
                                            str(A.work / "pins.json"), "--joining-devices", str(A.work / "joining.json"))))
        t.wait("bridge subscribed", lambda: "[BRIDGE] subscribed" in jobs[0].text(), 15)
        jobs.append(t.Job("confirm", *t.java(A.confirm, "--kafka", f"localhost:{t.KAFKA}", "--mqtt",
                                             f"tcp://127.0.0.1:{t.MQTT}", "--lookback-ms", "3600000")))
        m = Joining(root)
        t.settle(m, 1)
        t.wait("opened", lambda: intake("opened"))
        t.log("stack up")

        def account(since: int, lost_allowed: bool) -> str:
            """Every event the reference saw from `since` on, against Kafka."""
            t.compare(m)
            want = Counter(e[2] for e in driver.events()[since:])
            got = Counter([x["ResultId"] for x in entries("joining-result")]
                          + [x["Intake/ResultId"] for x in entries("intake-coverage") if x["Intake/Entry"] == "rejected"])
            missing = {k: n - got[k] for k, n in want.items() if got[k] < n}
            assert want, "the reference saw nothing"
            assert lost_allowed or not missing, f"not in Kafka: {missing}"
            return f"{sum(want.values())} events, {sum(missing.values())} not in Kafka"

        def kinds() -> str:
            since = len(driver.events())
            driver.do(*[SINGLE] * 3, "SimulateSingleResult,u1,bfalse", "SimulateBatch_Or_Sync_Result,y3,u3,bfalse,btrue", "SimulateJobResult,bfalse")
            driver.do("RequestResults,U1000,U1001")
            t.wait("a requested result", lambda: "requested-result" in intake("rejected"), 10)
            detail = account(since, False)
            assert not intake("lost"), intake("lost")
            torque = [x["Torque"] for x in entries("joining-result")]
            assert "unsupported-classification" in intake("rejected"), intake("rejected")
            return f"{detail}; torque {torque}; rejected {dict(Counter(intake('rejected')))}"

        def broker_gone() -> str:
            since = len(driver.events())
            m.relay.down()
            driver.do(*[SINGLE] * 4)
            time.sleep(4)
            m.relay.up()
            t.settle(m, 2)
            return account(since, False)

        def short_cut() -> str:
            since, before = len(driver.events()), len(intake("lost"))
            wire.down()
            driver.do(*[SINGLE] * 3)
            wire.up()
            time.sleep(8)
            driver.do(SINGLE)
            return account(since, len(intake("lost")) > before) + f"; lost {intake('lost')[before:]}"

        def broken_subscription(break_it, reason: set[str]) -> str:
            since, lost, opened = len(driver.events()), len(intake("lost")), len(intake("opened"))
            break_it()
            t.wait("a new subscription", lambda: len(intake("opened")) > opened, 60)
            new = intake("lost")[lost:]
            assert new and set(new) <= reason, f"lost: {new}"
            driver.do(SINGLE)
            last = driver.events()[-1][2]
            t.wait("a result on the new subscription",
                   lambda: any(x["ResultId"] == last for x in entries("joining-result")), 20)
            return account(since, True) + f"; lost {new}"

        def long_cut() -> None:
            wire.down()
            driver.do(*[SINGLE] * 2)
            time.sleep(14)              # longer than the lifetime of the subscription
            wire.up()

        def restart() -> None:
            driver.stop()
            t.docker("restart", "-t", "2", "joining-trial-sim")
            started(driver.start)

        def mute() -> None:
            before = m.job.text().count("subscription-silent")
            wire.mode = "mute"
            driver.do(SINGLE)
            t.wait("silence noticed", lambda: m.job.text().count("subscription-silent") > before, 30)
            assert wire.muted
            wire.up()
            wire.cut()                  # the renumbered connection has done its work

        def one_lost() -> str:
            since, lost, muted = len(driver.events()), len(intake("lost")), wire.muted
            asked = wire.asked[832]
            wire.mode = "lose"
            driver.do(*[SINGLE] * 3)
            t.wait("a dropped notification", lambda: wire.muted > muted, 10)
            time.sleep(3)
            new = intake("lost")[lost:]
            detail = account(since, bool(new)) + f"; Republish asked {wire.asked[832] - asked} times; lost {new}"
            wire.cut()                  # the renumbered connection has done its work
            time.sleep(8)               # what the cut itself may lose must not count in the next case
            return detail

        def check_store() -> str:
            f = A.work / "intake.json"
            before = f.read_text()
            check = lambda: subprocess.run(t.java(A.muninn, "check-store", str(m.dir)), capture_output=True, text=True)  # noqa: E731
            m.job.kill()
            f.write_text(json.dumps(json.loads(before) | {"idleMs": 600_000}))
            births, opened = t.live(m), len(intake("opened"))
            m.start()
            t.settle(m, births + 1)
            t.wait("opened", lambda: len(intake("opened")) > opened)
            driver.do(SINGLE)
            assert (r := check()).returncode == 2, f"in use: {r.returncode} {r.stdout} {r.stderr}"
            time.sleep(17)              # a missed confirmation comes again after 10 s, numbers are saved every 5 s
            m.job.kill()
            assert (r := check()).returncode == 0, f"all confirmed: {r.returncode} {r.stdout} {r.stderr}"
            m.relay.down()
            driver_since, subscribed = len(driver.events()), m.job.text().count("joining: subscribed")
            m.start()
            t.wait("a subscription", lambda: m.job.text().count("joining: subscribed") > subscribed, 30)
            driver.do(SINGLE)
            time.sleep(1)
            m.job.kill()
            assert (r := check()).returncode == 1 and "not confirmed" in r.stdout, f"{r.returncode} {r.stdout} {r.stderr}"
            m.relay.up()
            f.write_text(before)
            births = t.live(m)
            m.start()
            t.settle(m, births + 1)
            return account(driver_since, False) + "; exit 2 in use, 0 all confirmed, 1 with a result not sent"

        def killed() -> str:
            since = len(driver.events())
            m.relay.down()
            driver.do(*[SINGLE] * 2)
            m.job.kill()                # what was stored must come out of the next process
            m.relay.up()
            births = t.live(m)
            m.start()
            t.settle(m, births + 1)
            return account(since, False)

        def overflow() -> str:
            m.job.kill()
            f = A.work / "intake.json"
            f.write_text(json.dumps(json.loads(f.read_text()) | {"queueSize": 5, "silentMs": 20_000}))
            births, opened, lost = t.live(m), len(intake("opened")), len(intake("lost"))
            m.start()
            t.settle(m, births + 1)
            t.wait("opened", lambda: len(intake("opened")) > opened)
            since = len(driver.events())
            wire.down()
            driver.do("SimulateBulkResults,u1,bfalse,U1000,U1039,l1,btrue")
            t.wait("all 40 results", lambda: len(driver.events()) >= since + 40)
            wire.up()
            t.wait("the overflow", lambda: "queue-overflow" in intake("lost")[lost:], 20)
            return account(since, True) + f"; lost {intake('lost')[lost:]}"

        for name, run in [("KINDS", kinds), ("BROKER", broker_gone), ("SHORT-CUT", short_cut),
                          ("EXPIRED", lambda: broken_subscription(long_cut, {"subscription-lost", "subscription-silent"})),
                          ("SILENT", lambda: broken_subscription(mute, {"subscription-silent", "notification-lost"})),
                          ("ONE-LOST", one_lost),
                          ("KILLED", killed), ("CHECK", check_store),
                          ("RESTART", lambda: broken_subscription(restart, {"subscription-lost"})),
                          ("OVERFLOW", overflow)]:
            if only and name not in only:
                continue
            try:
                detail, verdict = run(), "PASS"
            except Exception as e:  # noqa: BLE001 - every failure of a case is its result
                detail, verdict = f"{type(e).__name__}: {e}", "FAIL"
                failed += 1
            t.log(f"{verdict} {name}: {detail}")
        asked = {FORBIDDEN.get(k) or SERVICES.get(k) or k: n for k, n in wire.asked.items()}
        t.log(f"services Muninn asked for: {asked}")
        if any(wire.asked[k] for k in FORBIDDEN) or not all(wire.asked[k] for k in SERVICES):
            t.log("FAIL a forbidden service was asked for, or the count does not work")
            failed += 1
        dead = t.Kafka.read("ot.dead-letter")
        t.log(f"dead letters {Counter(x.get('reason') for x in dead)}; records {Counter(x['kind'] for x in entries())}")
        failed += any("joining" in str(x.get("reason")) for x in dead)
        if (code := m.job.p.poll()) is not None:
            t.log(f"FAIL Muninn ended with {code}")
            failed += 1
    finally:
        if driver:
            driver.stop()
        for j in t.Job.all:
            if j.p.poll() is None:
                j.kill()
        for name in ("joining-trial-sim", "reconnect-trial-mqtt", "reconnect-trial-kafka"):
            subprocess.run(["docker", "rm", "-f", name], capture_output=True)
    return 1 if failed else 0


def started(run):
    """The simulator takes about 12 s to answer."""
    end = time.monotonic() + 60
    while True:
        try:
            return run()
        except AssertionError:
            raise
        except Exception:  # noqa: BLE001
            if time.monotonic() > end:
                raise
            time.sleep(1)


if __name__ == "__main__":
    sys.exit(main())
