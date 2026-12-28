"""Failure trial of `feed --session --reconnect` against a real broker, Kafka, the Forseti bridge and the confirmer.

It compares three sets of sample numbers per edge: what Muninn stored (its segment files, read here from their
format), what Kafka holds (ot.messages) and what Vor's cache showed as current. The jars are black boxes; nothing
here imports the products except Vor's reader, which is the consumer under test.

    python scripts/reconnect_trial.py --work <dir> --muninn target/muninn.jar --confirm confirm/target/muninn-confirm.jar \
        --bridge <forseti-bridge.jar> --sim <bifrost-sim.jar> --registry <dir> --vor <vor checkout>/src [--only NAME,...]

Needs Docker, Java 17, `paho-mqtt` and Vor's dependencies. It starts its own two containers (names reconnect-trial-*)
on ports 21883 and 29092 and removes them at the end. Muninn and the bridge reach the broker through TCP relays in
this process, which can refuse, cut or silently swallow a connection. Prints one line per case; exit 0 when all pass.
"""

from __future__ import annotations

import argparse
import json
import socket
import struct
import subprocess
import sys
import threading
import time
import zlib
from collections import defaultdict
from pathlib import Path

MQTT, KAFKA, BRIDGE_PORT = 21883, 29092, 21900
HIVEMQ = "hivemq/hivemq-ce@sha256:bac6d4d1d815bffe4bc9a7fca8d06ea12b32d34f84ef2f1851ff4548560ee67b"
KAFKA_IMAGE = "apache/kafka@sha256:1213eb3943d551e5ed1fca7a4e109001cee35770b66a02a0c37a8964efe09b69"
GROUP, HOST, PERIOD_MS = "reconnect-trial", "trial-host", 200
A = argparse.Namespace()


def log(text: str) -> None:
    print(f"{time.strftime('%H:%M:%S')} {text}", flush=True)


def wait(what: str, condition, limit: float = 45.0) -> None:
    end = time.monotonic() + limit
    while not condition():
        if time.monotonic() > end:
            raise AssertionError(f"never: {what}")
        time.sleep(0.2)


class Relay:
    """localhost:port -> the broker. `mode` is up, down (refuses and has cut everything) or silent (keeps the
    connections open and drops every byte, both ways: a dead link nobody has noticed)."""

    def __init__(self, port: int):
        self.mode, self.pairs, self.lock = "up", [], threading.Lock()
        self.server = socket.create_server(("127.0.0.1", port))
        threading.Thread(target=self._accept, daemon=True).start()

    def _accept(self) -> None:
        while True:
            client, _ = self.server.accept()
            if self.mode == "down":
                client.close()
                continue
            try:
                broker = socket.create_connection(("127.0.0.1", MQTT), 3)
                broker.settimeout(None)   # the limit was for connecting; a quiet broker is not a dead one
            except OSError:
                client.close()
                continue
            with self.lock:
                self.pairs.append((client, broker))
            for a, b in ((client, broker), (broker, client)):
                threading.Thread(target=self._pump, args=(a, b), daemon=True).start()

    def _pump(self, a: socket.socket, b: socket.socket) -> None:
        try:
            while data := a.recv(65536):
                if self.mode != "silent":
                    b.sendall(data)
        except OSError:
            pass
        for s in (a, b):
            try:
                s.close()
            except OSError:
                pass

    def cut(self) -> None:
        with self.lock:
            pairs, self.pairs = self.pairs, []
        for pair in pairs:
            for s in pair:
                try:
                    s.shutdown(socket.SHUT_RDWR)
                except OSError:
                    pass
                s.close()

    def down(self) -> None:
        self.mode = "down"
        self.cut()

    def up(self) -> None:
        if self.mode == "silent":
            self.cut()
        self.mode = "up"


class Job:
    """A child process of this trial and its log file."""

    all: list["Job"] = []

    def __init__(self, name: str, *cmd: str):
        self.log = A.work / f"{name}.log"
        self.out = open(self.log, "ab")
        self.p = subprocess.Popen(cmd, stdout=self.out, stderr=subprocess.STDOUT)
        Job.all.append(self)

    def text(self) -> str:
        return self.log.read_text("utf-8", "replace")

    def kill(self) -> None:
        self.p.kill()
        self.p.wait()
        self.out.close()


def java(jar: Path, *args: str) -> list[str]:
    quiet = A.work / "logback.xml"
    if not quiet.exists():
        quiet.write_text('<configuration><appender name="A" class="ch.qos.logback.core.ConsoleAppender"><encoder>'
                         '<pattern>%d %-5level %logger{20} %msg%n</pattern></encoder></appender>'
                         '<root level="WARN"><appender-ref ref="A"/></root></configuration>', "utf-8")
    return ["java", "-Xmx256m", f"-Dlogback.configurationFile={quiet}", "-jar", str(jar), *args]


class Muninn:
    """One edge with its own relay and store; `start` may be called again after `kill`."""

    ports = iter(range(21910, 21999))

    def __init__(self, name: str, *, store: bool = True, confirm: bool = False, batch: int = 50,
                 max_bytes: int = 50_000_000, broker: bool = True):
        self.edge, self.port = name, next(self.ports)
        self.relay = Relay(self.port)
        if not broker:
            self.relay.down()
        self.dir = A.work / f"store-{name}"
        self.flags = ["--reconnect", "--keepalive", "3", "--detect-margin", "15s", "--primary-host", HOST]
        if store:
            self.flags += ["--store", str(self.dir), "--store-max-bytes", str(max_bytes), "--store-max-age", "1h",
                           "--replay-batch", str(batch)]
        if confirm:
            self.flags += ["--confirm", "--confirm-retry", "4s"]
        self.start()

    def start(self) -> None:
        self.job = Job(self.edge, *java(A.muninn, "feed", str(A.registry), "Line1-Mixer", "1.0.0",
                                        "opc.tcp://localhost:48400", "urn:bifrost:opcua:sim", "Line1/Mixer1",
                                        f"tcp://127.0.0.1:{self.port}", GROUP, self.edge, "--allow-unsigned-recipe",
                                        "--allow-unsigned-hierarchy", "--hierarchy", str(A.registry / "mappings"),
                                        "hierarchy-line", "record-line-a", "--session", str(PERIOD_MS), *self.flags))

    def stored(self) -> dict[str, set[int]]:
        """Stream -> numbers in the segment files (length, CRC-32, then format byte, stream, number)."""
        found: dict[str, set[int]] = defaultdict(set)
        for f in sorted((self.dir / "segments").glob("*.seg")):
            b, i = f.read_bytes(), 7
            while i + 8 <= len(b):
                n, crc = struct.unpack_from(">iI", b, i)
                record = b[i + 8:i + 8 + n]
                if n <= 0 or len(record) < n:
                    break
                if zlib.crc32(record) == crc:
                    k = struct.unpack_from(">i", record, 1)[0]
                    found[record[5:5 + k].decode()].add(struct.unpack_from(">q", record, 5 + k)[0])
                i += 8 + n
        return found


class Kafka:
    """What the bridge wrote, read by console consumers of the broker's own image that keep running and append to files."""

    topics = ("ot.messages", "ot.sessions", "ot.dead-letter")
    readers: list[Job] = []
    rounds = 0

    @classmethod
    def follow(cls) -> None:
        """Reads both topics from the beginning into new files (again after the broker was stopped)."""
        for r in cls.readers:
            r.kill()
        cls.rounds += 1
        cls.readers = [Job(f"kafka-{t}-{cls.rounds}", "docker", "exec", "reconnect-trial-kafka",
                           "/opt/kafka/bin/kafka-console-consumer.sh", "--bootstrap-server", f"localhost:{KAFKA}",
                           "--topic", t, "--from-beginning") for t in cls.topics]

    @classmethod
    def read(cls, topic: str) -> list[dict]:
        text = cls.readers[cls.topics.index(topic)].text()
        return [json.loads(x) for x in text[:text.rfind("\n") + 1].splitlines() if x.startswith("{")]

    @classmethod
    def messages(cls, edge: str) -> list[dict]:
        return [m for m in cls.read("ot.messages") if m["edge"] == edge]

    @classmethod
    def sessions(cls, edge: str) -> list[str]:
        return [m["kind"] for m in cls.read("ot.sessions") if m["edge"] == edge]


def numbers(messages: list[dict]) -> dict[str, set[int]]:
    found: dict[str, set[int]] = defaultdict(set)
    for m in messages:
        found[m["sampleStream"]].add(m["sampleSeq"])
    return found


def holes(found: dict[str, set[int]]) -> int:
    return sum(max(n) + 1 - len(n) for n in found.values())


def compare(m: Muninn, limit: float = 60.0) -> str:
    """Waits until Kafka holds every number stored up to now; also checks that one number has one content (W23)."""
    want = m.stored()
    end = time.monotonic() + limit
    while True:
        messages = Kafka.messages(m.edge)
        got = numbers(messages)
        missing = {s: sorted(n - got.get(s, set())) for s, n in want.items()}
        if not any(missing.values()):
            break
        if time.monotonic() > end:
            raise AssertionError(f"{m.edge}: stored but not in Kafka: "   # stream: count, first ten
                                 + str({s[:8]: (len(n), n[:10]) for s, n in missing.items() if n}))
        time.sleep(1)
    content: dict[tuple, str] = {}
    replays = 0
    for x in messages:
        key, body = (x["sampleStream"], x["sampleSeq"]), json.dumps(x["members"], sort_keys=True)
        if content.setdefault(key, body) != body:
            raise AssertionError(f"{m.edge}: {key} has two contents")
        replays += x.get("isHistorical", False)
    total = sum(len(n) for n in want.values())
    return f"{total} stored in {len(want)} stream(s), all in Kafka; {len(messages)} messages, {replays} replayed"


def live(m: Muninn) -> int:
    return m.job.text().count("] born,")


def unbroken(m: Muninn) -> None:
    """The case is about the break it makes itself; one that came before would hide what it tests."""
    assert "; next attempt in" not in m.job.text(), f"{m.edge}: the connection broke on its own"


def settle(m: Muninn, births: int) -> None:
    wait(f"{m.edge}: birth {births}", lambda: live(m) >= births)


# --- cases: each edge has its own relay, so these run at the same time -------------------------------------------

def control() -> str:
    m = Muninn("control", store=False)
    settle(m, 1)
    time.sleep(3)
    m.relay.down()
    time.sleep(6)
    m.relay.up()
    settle(m, 2)
    time.sleep(4)
    lost = holes(numbers(Kafka.messages(m.edge)))
    assert lost >= 20, f"only {lost} numbers missing: this trial would not notice a loss"
    return f"without a store {lost} numbers are missing, and they show"


def broker_gone() -> str:                                                                          # R-02, R-03
    m = Muninn("link-down")
    settle(m, 1)
    time.sleep(8)
    unbroken(m)
    m.relay.down()
    time.sleep(12)
    m.relay.up()
    settle(m, 2)
    time.sleep(2)
    return compare(m)


def silent_link() -> str:                                                                          # R-04
    m = Muninn("silent-link")
    settle(m, 1)
    time.sleep(3)
    unbroken(m)
    m.relay.mode = "silent"
    t = time.monotonic()
    wait("the silence is noticed", lambda: "; next attempt in" in m.job.text(), 30)
    noticed = time.monotonic() - t
    m.relay.up()
    settle(m, 2)
    time.sleep(2)
    return f"noticed after {noticed:.1f} s (keepalive 3 s); " + compare(m)


def again_and_again() -> str:                                                                      # R-05
    m = Muninn("break-in-replay", batch=2)
    settle(m, 1)
    time.sleep(2)
    m.relay.down()
    time.sleep(8)
    m.relay.up()
    settle(m, 2)
    time.sleep(2)
    assert m.job.text().count("replay sent") <= 1, "the replay was over before the second break"
    m.relay.down()
    time.sleep(2)
    m.relay.up()
    settle(m, 3)
    done = m.job.text().count("replay sent")
    wait("the replay ends", lambda: m.job.text().count("replay sent") > done, 60)
    m.relay.mode = "silent"
    time.sleep(1.5)
    m.relay.up()
    settle(m, 4)
    time.sleep(2)
    return compare(m)


def killed() -> str:                                                                               # R-06
    m = Muninn("killed")
    for i, pause in enumerate((3.0, 2.3, 2.7), start=1):
        settle(m, i)
        time.sleep(pause)
        m.job.kill()
        m.start()
    settle(m, 4)
    time.sleep(2)
    return "3 kills; " + compare(m)


def no_broker_at_first() -> str:                                                                   # R-13
    m = Muninn("late-broker", broker=False)
    wait("samples before the first connection", lambda: sum(map(len, m.stored().values())) >= 25)
    m.relay.up()
    settle(m, 1)
    time.sleep(2)
    return compare(m)


# --- cases that hit every edge, one after another -----------------------------------------------------------------

class Stack:
    def __init__(self):
        self.relay = Relay(BRIDGE_PORT)
        self.starts = 0
        self.bridge()

    def bridge(self) -> None:
        self.starts += 1
        self.job = Job(f"bridge-{self.starts}", *java(A.bridge, "--mqtt", f"tcp://127.0.0.1:{BRIDGE_PORT}", "--kafka",
                                                     f"localhost:{KAFKA}", "--reconnect", "true"))
        wait("bridge subscribed", lambda: "[BRIDGE] subscribed" in self.job.text())


def everything_again(m: Muninn, births: int) -> str:
    settle(m, births)
    time.sleep(2)
    return compare(m, 90)


def host_state(online: bool) -> None:
    subprocess.run(java(A.muninn, "host", f"tcp://127.0.0.1:{MQTT}", "state", HOST, str(online).lower(),
                        str(int(time.time() * 1000))), check=True, capture_output=True, timeout=60)


def docker(*args: str) -> None:
    subprocess.run(["docker", *args], check=True, capture_output=True, timeout=120)


def kafka_ready() -> bool:
    return subprocess.run(["docker", "exec", "reconnect-trial-kafka", "/opt/kafka/bin/kafka-topics.sh",
                           "--bootstrap-server", f"localhost:{KAFKA}", "--list"], capture_output=True).returncode == 0


def mqtt_open() -> bool:
    try:
        socket.create_connection(("127.0.0.1", MQTT), 1).close()
        host_state(True)
        return True
    except (OSError, subprocess.SubprocessError):
        return False


def start_brokers() -> None:
    """HiveMQ and Kafka with its topics, and the primary host online."""
    docker("run", "-d", "--name", "reconnect-trial-mqtt", "-e", "HIVEMQ_ALLOW_ALL_CLIENTS=true", "-p",
           f"{MQTT}:1883", HIVEMQ)
    env = {"NODE_ID": "1", "PROCESS_ROLES": "broker,controller",
           "CONTROLLER_QUORUM_VOTERS": "1@localhost:9093",
           "LISTENERS": f"PLAINTEXT://:{KAFKA},CONTROLLER://:9093",
           "ADVERTISED_LISTENERS": f"PLAINTEXT://localhost:{KAFKA}",
           "LISTENER_SECURITY_PROTOCOL_MAP": "CONTROLLER:PLAINTEXT,PLAINTEXT:PLAINTEXT",
           "CONTROLLER_LISTENER_NAMES": "CONTROLLER", "INTER_BROKER_LISTENER_NAME": "PLAINTEXT",
           "AUTO_CREATE_TOPICS_ENABLE": "false", "OFFSETS_TOPIC_REPLICATION_FACTOR": "1",
           "TRANSACTION_STATE_LOG_REPLICATION_FACTOR": "1", "TRANSACTION_STATE_LOG_MIN_ISR": "1",
           "GROUP_INITIAL_REBALANCE_DELAY_MS": "0", "LOG_DIRS": "/tmp/kraft-combined-logs"}
    docker("run", "-d", "--name", "reconnect-trial-kafka", "-p", f"{KAFKA}:{KAFKA}",
           *[x for k, v in env.items() for x in ("-e", f"KAFKA_{k}={v}")], KAFKA_IMAGE)
    wait("kafka", kafka_ready, 90)
    for topic in ("ot.messages", "ot.sessions", "ot.dead-letter"):
        docker("exec", "reconnect-trial-kafka", "/opt/kafka/bin/kafka-topics.sh", "--bootstrap-server",
               f"localhost:{KAFKA}", "--create", "--topic", topic, "--partitions", "3", "--config",
               "message.timestamp.type=LogAppendTime")

    wait("hivemq", mqtt_open, 60)


class VorWatch(threading.Thread):
    """Vor's own cache on the live broker: the source time of a current value must never go back."""

    def __init__(self, edges: list[str]):
        super().__init__(daemon=True)
        sys.path.insert(0, str(A.vor))
        from vor.stream import MqttFeed, SampleCache
        self.cache, self.edges = SampleCache(), edges
        self.feed = MqttFeed(f"tcp://127.0.0.1:{MQTT}", self.cache, "trial-vor")
        self.looks, self.back, self.done = 0, [], False
        self.seen: set[str] = set()

    def run(self) -> None:
        self.feed.start()
        last: dict[str, int] = {}
        while not self.done:
            with self.cache._lock:
                samples = [(k[1], k[3], s.source_timestamp) for k, s in self.cache._samples.items()]
            for edge, metric, ts in samples:
                if ts is None:
                    continue
                self.looks += 1
                self.seen.add(edge)
                if ts < last.get(f"{edge}/{metric}", 0):
                    self.back.append((edge, metric, last[f"{edge}/{metric}"] - ts))
                last[f"{edge}/{metric}"] = max(ts, last.get(f"{edge}/{metric}", 0))
            time.sleep(0.02)
        self.feed.stop()


def main() -> int:
    p = argparse.ArgumentParser()
    for name in ("work", "muninn", "confirm", "bridge", "sim", "registry", "vor"):
        p.add_argument(f"--{name}", type=lambda x: Path(x).resolve(), required=True)
    p.add_argument("--only", default="")
    p.parse_args(namespace=A)
    A.work.mkdir(parents=True)
    only = set(filter(None, A.only.split(",")))
    jobs: list[Job] = []
    results: list[tuple[str, str, str]] = []

    def case(name: str, run) -> None:
        if only and name not in only:
            return
        try:
            detail, verdict = run(), "PASS"
        except Exception as e:  # noqa: BLE001 - every failure of a case is its result
            detail, verdict = f"{type(e).__name__}: {e}", "FAIL"
        results.append((verdict, name, detail))
        log(f"{verdict} {name}: {detail}")

    try:
        jobs.append(Job("sim", *java(A.sim)))
        wait("the sim", lambda: "OPC-UA sim listening" in jobs[0].text())
        start_brokers()
        Kafka.follow()
        stack = Stack()
        jobs.append(Job("confirm", *java(A.confirm, "--kafka", f"localhost:{KAFKA}", "--mqtt",
                                         f"tcp://127.0.0.1:{MQTT}", "--lookback-ms", "3600000")))
        edges = ["link-down", "silent-link", "break-in-replay", "killed", "late-broker"]
        vor = VorWatch(edges)
        vor.start()
        log("stack up")

        together = [("CONTROL", control), ("R-03", broker_gone), ("R-04", silent_link), ("R-05", again_and_again),
                    ("R-06", killed), ("R-13", no_broker_at_first)]
        threads = [threading.Thread(target=case, args=c) for c in together]
        for t in threads:
            t.start()
            time.sleep(0.3)
        for t in threads:
            t.join()

        def vor_verdict() -> str:                                                                  # R-09, R-14
            assert vor.seen >= set(edges), f"Vor saw only {sorted(vor.seen)}"
            assert not vor.back, f"a current value went back in time {len(vor.back)} times, e.g. {vor.back[:3]}"
            return f"{vor.looks} looks at {len(vor.seen)} edges, no current value older than the one before"
        case("R-09", vor_verdict)

        plain, confirmed = Muninn("bridge-plain"), Muninn("bridge-confirmed", confirm=True)
        settle(plain, 1)
        settle(confirmed, 1)
        time.sleep(4)

        def bridge_link() -> str:
            stack.relay.down()
            time.sleep(6)
            stack.relay.up()
            detail = everything_again(confirmed, live(confirmed))
            kinds = Kafka.sessions(confirmed.edge)
            assert "session-down" in kinds, f"the break left no session-down: {kinds}"
            return f"{detail}; sessions {kinds}"
        case("BRIDGE-LINK", bridge_link)

        def bridge_killed() -> str:                                                                # R-15
            stack.job.kill()
            time.sleep(6)
            stack.bridge()
            detail = everything_again(confirmed, live(confirmed))
            want, got = plain.stored(), numbers(Kafka.messages(plain.edge))
            lost = sum(len(n - got.get(s, set())) for s, n in want.items())
            assert lost > 0, "the control without confirmations lost nothing"
            return f"{detail}; without confirmations {lost} samples stay missing"
        case("R-15", bridge_killed)

        def kafka_stopped() -> str:
            docker("stop", "-t", "5", "reconnect-trial-kafka")
            time.sleep(8)
            docker("start", "reconnect-trial-kafka")
            wait("kafka again", kafka_ready, 90)
            Kafka.follow()
            if stack.job.p.poll() is not None:
                stack.bridge()
            return ("bridge restarted; " if stack.starts > 2 else "bridge kept running; ") + compare(confirmed, 120)
        case("KAFKA-STOP", kafka_stopped)

        def host_offline() -> str:
            n = live(confirmed)
            host_state(False)
            time.sleep(6)
            host_state(True)
            settle(confirmed, n + 1)
            time.sleep(2)
            return compare(confirmed, 90)
        case("HOST-OFFLINE", host_offline)

        def broker_restart() -> str:
            n = live(confirmed)
            docker("restart", "-t", "5", "reconnect-trial-mqtt")
            wait("hivemq again", mqtt_open, 90)
            settle(confirmed, n + 1)
            time.sleep(2)
            return compare(confirmed, 120)
        case("BROKER-RESTART", broker_restart)
        vor.done = True
    finally:
        for j in list(Job.all):
            if j.p.poll() is None:
                j.kill()
        for name in ("reconnect-trial-mqtt", "reconnect-trial-kafka"):
            subprocess.run(["docker", "rm", "-f", name], capture_output=True)
    bad = [r for r in results if r[0] != "PASS"]
    log(f"{len(results) - len(bad)} of {len(results)} cases passed")
    return 1 if bad or not results else 0


if __name__ == "__main__":
    sys.exit(main())
