"""Проверка кворума, эфемерной сессии и восстановления расчёта ДЗ № 3."""

import argparse
from contextlib import redirect_stdout
import gzip
import json
import os
from pathlib import Path
import re
import shlex
import shutil
import signal
import socket
import subprocess
import sys
import threading
import time
import uuid

from kazoo.client import KazooClient
from kazoo.handlers.threading import KazooTimeoutError

from coordinator import DEFAULT_HOSTS, ROOT, connection, encode, event, load_job
from hw3_mapreduce import sha256

ZK = "./scripts/zk.sh"
PORTS = {member: 2180 + member for member in (1, 2, 3)}


def wait_for(predicate, label, timeout=20):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        result = predicate()
        if result:
            return result
        time.sleep(0.05)
    raise TimeoutError(label)


def srvr(member):
    try:
        with socket.create_connection(("127.0.0.1", PORTS[member]), timeout=1) as sock:
            sock.sendall(b"srvr")
            with sock.makefile("r", encoding="utf-8") as stream:
                return stream.read().strip()
    except OSError as exc:
        return f"{type(exc).__name__}: {exc}"


def await_quorum(count):
    def roles():
        found = {}
        for member in PORTS:
            match = re.search(r"^Mode: (\w+)$", srvr(member), re.MULTILINE)
            if match:
                found[member] = match[1]
        return found if len(found) == count and list(found.values()).count("leader") == 1 else None

    return wait_for(roles, f"quorum with {count} serving nodes")


def show_status():
    for member, port in PORTS.items():
        print(f"$ printf srvr | nc 127.0.0.1 {port}\n{srvr(member)}")
    print()


def start_member(member, processes, logs):
    command = [ZK, "start-foreground", str(member)]
    with (logs / f"zk{member}.log").open("ab") as out:
        server = subprocess.Popen(command, stdout=out, stderr=subprocess.STDOUT)
    processes[member] = server
    print(f"$ {shlex.join(command)}  [pid={server.pid}]", flush=True)


def terminate(process):
    if process.poll() is None:
        process.terminate()
        try:
            process.wait(timeout=8)
        except subprocess.TimeoutExpired:
            process.kill()
            process.wait()


class Cli:
    """Живой процесс zkCli с открытой сессией до команды quit."""

    def __init__(self, hosts, log):
        self.command_line = [ZK, "cli", "-server", hosts]
        self.log = log
        self.lines = []

    def capture(self):
        for line in self.process.stdout:
            self.lines.append(line)
            print(line, file=self.log, end="", flush=True)

    def expect(self, text, start=0):
        wait_for(lambda: any(text in line for line in self.lines[start:]),
                 f"zkCli output {text!r}", timeout=12)

    def command(self, command, expect=None):
        start = len(self.lines)
        print(f"> {command}", file=self.log, flush=True)
        self.process.stdin.write(command + "\n")
        self.process.stdin.flush()
        if expect:
            self.expect(expect, start)

    def __enter__(self):
        print(f"$ {shlex.join(self.command_line)}", file=self.log, flush=True)
        self.process = subprocess.Popen(self.command_line, stdin=subprocess.PIPE, stdout=subprocess.PIPE,
                                        stderr=subprocess.STDOUT, text=True, encoding="utf-8")
        self.reader = threading.Thread(target=self.capture, daemon=True)
        self.reader.start()
        try:
            self.expect("SyncConnected")
        except BaseException:
            self.__exit__()
            raise
        return self

    def __exit__(self, *_):
        try:
            if self.process.poll() is None:
                self.command("quit")
                self.process.wait(timeout=5)
        finally:
            terminate(self.process)
            self.reader.join(timeout=2)
            self.process.stdout.close()
            self.process.stdin.close()


def ensemble_check(processes, logs, parent):
    servers = logs / "servers"
    servers.mkdir()
    with (logs / "ensemble.txt").open("w", encoding="utf-8") as log, redirect_stdout(log):
        for member in PORTS:
            start_member(member, processes, servers)
        initial = await_quorum(3)
        print("\n=== Все три сервера ===")
        for member in PORTS:
            command = [ZK, "status", str(member)]
            status = subprocess.run(command, capture_output=True, text=True, timeout=8, check=True)
            print(f"$ {shlex.join(command)}\n{status.stderr}{status.stdout}".rstrip())
            assert f"Mode: {initial[member]}" in status.stdout
        show_status()

        leader = next(member for member in initial if initial[member] == "leader")
        print(f"=== Остановка лидера ансамбля zk{leader} ===")
        print(f"$ kill -TERM {processes[leader].pid}")
        terminate(processes[leader])
        remaining = await_quorum(2)
        show_status()
        with connection(DEFAULT_HOSTS) as client:
            client.ensure_path(parent)

        persistent = parent + "/quorum"
        live = next(iter(remaining))
        with Cli(f"127.0.0.1:{PORTS[live]}", log) as client:
            client.command(f"create {persistent} committed-with-2-of-3", f"Created {persistent}")
            client.command(f"get {persistent}", "committed-with-2-of-3")

        second = next(member for member in remaining if remaining[member] == "follower")
        lone = next(member for member in remaining if member != second)
        print(f"\n=== Остановка второго сервера zk{second} ===")
        print(f"$ kill -TERM {processes[second].pid}")
        terminate(processes[second])
        wait_for(lambda: "not currently serving requests" in srvr(lone), "loss of quorum")
        show_status()
        hosts = f"127.0.0.1:{PORTS[lone]}"
        print(f"$ KazooClient(hosts='{hosts}').start(timeout=3)")
        disconnected = KazooClient(hosts=hosts)
        try:
            disconnected.start(timeout=3)
        except KazooTimeoutError as exc:
            print(f"{type(exc).__name__}: {exc}\n")
        else:
            raise RuntimeError("A client unexpectedly connected with one server out of three")
        finally:
            disconnected.stop()
            disconnected.close()

        print("=== Возвращение обоих серверов ===")
        for member in (leader, second):
            start_member(member, processes, servers)
        restored = await_quorum(3)
        show_status()
        with Cli(DEFAULT_HOSTS, log) as client:
            client.command(f"get {persistent}", "committed-with-2-of-3")

        ephemeral = parent + "/ephemeral"
        print("\n=== Эфемерный узел в двух сессиях zkCli ===")
        with (logs / "ephemeral-observer.txt").open("w", encoding="utf-8") as observer_log:
            with (logs / "ephemeral-owner.txt").open("w", encoding="utf-8") as owner_log:
                with Cli(DEFAULT_HOSTS, observer_log) as observer:
                    with Cli(DEFAULT_HOSTS, owner_log) as owner:
                        owner.command(f"create -e {ephemeral} owner-session", f"Created {ephemeral}")
                        observer.command(f"sync {ephemeral}", "Sync is OK")
                        observer.command(f"get -s {ephemeral}", "dataLength")
                        match = re.search(r"ephemeralOwner = (0x[0-9a-f]+)", "".join(observer.lines))
                        assert match and int(match[1], 16)
                    observer.command(f"sync {ephemeral}", "Sync is OK")
                    observer.command(f"get {ephemeral}", "Node does not exist")
        print("Сеансы владельца и наблюдателя сохранены в отдельных файлах.")
    return {"initial": initial, "after_first_stop": remaining, "lone": lone, "restored": restored}


def find_event(path, name, **expected):
    for line in path.read_text(encoding="utf-8").splitlines():
        if line.startswith("{"):
            data = json.loads(line)
            if data["event"] == name and all(data.get(key) == val for key, val in expected.items()):
                return data
    return None


def await_event(path, name, **expected):
    return wait_for(lambda: find_event(path, name, **expected),
                    f"{path.name} {name} {expected}", timeout=30)


def launch(run, workspace, mode, who, logfile):
    command = [sys.executable, "src/coordinator.py", "--name", who, "--run", run,
               "--work", str(workspace), "--chunk-delay", "1.5"]
    event("COMMAND", command=f"FENCING={mode} {shlex.join(command)}")
    with logfile.open("wb") as out:
        return subprocess.Popen(command, env={**os.environ, "FENCING": str(mode)},
                                stdout=out, stderr=subprocess.STDOUT)


def inspect_pointer(client, run, cli_log):
    pointer = run + "/result"
    client.sync(pointer)
    raw, stat = client.get(pointer)
    with cli_log.open("a", encoding="utf-8") as log, Cli(DEFAULT_HOSTS, log) as cli:
        cli.command(f"sync {pointer}", "Sync is OK")
        cli.command(f"get -s {pointer}", "dataLength")
    data = json.loads(raw)
    event("RESULT_POINTER", version=stat.version, **data)
    return data, stat.version


def experiment(mode, pause, run, workspace, logs, results, baseline):
    workspace.mkdir()
    logs.mkdir()
    path_a, path_b = (logs / f"coordinator-{name}.log" for name in ("A", "B"))
    cli_log = logs / "result-pointer.txt"
    with (logs / "experiment.log").open("w", encoding="utf-8") as timeline:
        with redirect_stdout(timeline), connection(DEFAULT_HOSTS) as observer:
            observer.ensure_path(run)
            observer.create(run + "/epoch", b"0")
            observer.create(run + "/checkpoint", encode({"parts": []}))
            observer.create(run + "/result", b"{}")
            event("INITIALIZED", run=run, fencing=mode, pointer_version=0)
            a = launch(run, workspace, mode, "A", path_a)
            b = None
            try:
                leader_a = await_event(path_a, "LEADER", epoch=1)
                b = launch(run, workspace, mode, "B", path_b)
                await_event(path_b, "WAIT_LEADER")
                await_event(path_a, "CHECKPOINT_SAVED", chunk=3)
                await_event(path_a, "MAP_START", chunk=4)
                os.kill(a.pid, signal.SIGSTOP)
                stopped = time.monotonic_ns()
                event("SIGSTOP", command=f"kill -STOP {a.pid}", pid=a.pid, signal_ns=stopped)

                leader_b = await_event(path_b, "LEADER", epoch=2)
                failover = (leader_b["monotonic_ns"] - stopped) / 1e9
                event("FAILOVER", seconds=round(failover, 3), leader_b_ns=leader_b["monotonic_ns"])
                resume = await_event(path_b, "RESUME_CHECKPOINT", next_chunk=4, committed_chunks=3)
                await_event(path_b, "PUBLISHED", pointer_version=1)
                assert b.wait(timeout=10) == 0
                first, first_version = inspect_pointer(observer, run, cli_log)
                assert (first["coordinator"], first["epoch"], first_version) == ("B", 2, 1)

                time.sleep(max(0, pause - (time.monotonic_ns() - stopped) / 1e9))
                os.kill(a.pid, signal.SIGCONT)
                duration = (time.monotonic_ns() - stopped) / 1e9
                event("SIGCONT", command=f"kill -CONT {a.pid}", pid=a.pid, pause_seconds=round(duration, 3))
                assert a.wait(timeout=25) == 0

                published = [find_event(path, "PUBLISHED") for path in (path_b, path_a)]
                rejected = find_event(path_a, "PUBLISH_REJECTED")
                if mode:
                    assert published[1] is None and rejected["error"] == "BadVersionError"
                else:
                    assert rejected is None and published[1]["pointer_version"] == 2
                for path in (path_a, path_b):
                    assert find_event(path, "VERIFIED", exact_hw3=True)

                final, version = inspect_pointer(observer, run, cli_log)
                assert (final["coordinator"], final["epoch"], version) == (
                    ("B", 2, 1) if mode else ("A", 1, 2)
                )
                output = workspace / final["file"]
                assert sha256(output) == baseline["csv_sha256"]
                file_count = len(list(workspace.glob("result-*.csv")))
                assert file_count == version
                with output.open("rb") as source, gzip.open(results / f"fencing-{mode}.csv.gz", "wb") as out:
                    shutil.copyfileobj(source, out)
                event("VERIFIED_FINAL", exact_hw3=True, sha256=final["sha256"], files=file_count)
                return {
                    "run": run, "a_session": leader_a["session"], "b_session": leader_b["session"],
                    "fencing": mode, "failover_seconds": round(failover, 3),
                    "pause_seconds": round(duration, 3), "resume_from_chunk": resume["next_chunk"],
                    "checkpoint_version": resume["checkpoint_version"],
                    "committed_rows": resume["committed_rows"],
                    "successful_publications": sum(item is not None for item in published),
                    "rejection": rejected["error"] if rejected else None,
                    "pointer_version": version, "final": final,
                }
            finally:
                if a.poll() is None:
                    os.kill(a.pid, signal.SIGCONT)
                    terminate(a)
                if b:
                    terminate(b)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--evidence", type=Path, required=True, help="Новый каталог журналов и результатов")
    parser.add_argument("--pause-seconds", type=float, default=40)
    args = parser.parse_args()
    evidence = args.evidence.resolve()
    runtime = Path(os.environ.get("ZK_RUNTIME_DIR", ROOT / ".runtime")).resolve()
    os.environ["ZK_RUNTIME_DIR"] = str(runtime)
    os.chdir(ROOT)
    evidence.mkdir(parents=True)
    results = evidence / "results"
    results.mkdir()
    _, baseline = load_job()
    run_id = "hw4-" + uuid.uuid4().hex[:8]
    workspace = runtime / "runs" / run_id
    workspace.mkdir(parents=True)
    parent = "/" + run_id
    processes = {}
    try:
        print("Проверка кворума и эфемерного узла", flush=True)
        ensemble = ensemble_check(processes, evidence, parent)
        trials = []
        for mode in (0, 1):
            print(f"Опыт FENCING={mode}", flush=True)
            name = f"fencing-{mode}"
            trials.append(experiment(mode, args.pause_seconds, f"{parent}/{name}", workspace / name,
                                     evidence / name, results, baseline))
        summary = {"ensemble": ensemble, "trials": trials, "baseline": baseline}
        rendered = json.dumps(summary, ensure_ascii=False, indent=2) + "\n"
        (results / "summary.json").write_text(rendered)
        print(rendered, end="")
    finally:
        for server in processes.values():
            terminate(server)


if __name__ == "__main__":
    main()
