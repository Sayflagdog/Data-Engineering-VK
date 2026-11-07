"""Координатор расчёта ДЗ № 3 с выборами лидера в ZooKeeper."""

import argparse
from collections import Counter
from contextlib import contextmanager
from datetime import datetime
import gzip
import json
import os
from pathlib import Path
import threading
import time
import uuid
from zoneinfo import ZoneInfo

from kazoo.client import KazooClient, KazooState
from kazoo.exceptions import BadVersionError, ConnectionLoss, NodeExistsError, RolledBackError
from kazoo.exceptions import SessionExpiredError

from hw3_mapreduce import CAP, CHUNK_ROWS, map_chunk, save_counts, sha256

ROOT = Path(__file__).resolve().parents[1]
DEFAULT_HOSTS = "127.0.0.1:2181,127.0.0.1:2182,127.0.0.1:2183"
SESSION_TIMEOUT = 10.0
TIMEZONE = ZoneInfo("Europe/Moscow")


def encode(value):
    return json.dumps(value, ensure_ascii=False, separators=(",", ":")).encode()


def event(name, **values):
    entry = {
        "time": datetime.now(TIMEZONE).isoformat(timespec="milliseconds"),
        "monotonic_ns": time.monotonic_ns(),
        "event": name,
        **values,
    }
    print(json.dumps(entry, ensure_ascii=False), flush=True)


@contextmanager
def connection(hosts, on_state=None):
    client = KazooClient(hosts=hosts, timeout=SESSION_TIMEOUT)
    if on_state:
        client.add_listener(on_state)
    try:
        client.start(timeout=15)
        yield client
    finally:
        client.stop()
        client.close()


def commit(transaction):
    replies = transaction.commit()
    for reply in replies:
        if isinstance(reply, Exception) and not isinstance(reply, RolledBackError):
            raise reply
    if any(isinstance(reply, Exception) for reply in replies):
        raise RuntimeError(f"ZooKeeper rolled back the transaction: {replies}")
    return replies


def acquire_leadership(client, run, name):
    leader = run + "/leader"
    epoch_path = run + "/epoch"
    event("WAIT_LEADER", coordinator=name)
    while True:
        wake = threading.Event()
        try:
            if client.exists(leader, watch=lambda _: wake.set()):
                wake.wait(timeout=1)
                continue
            raw, stat = client.get(epoch_path)
            epoch = int(raw) + 1
            transaction = client.transaction()
            transaction.create(leader, encode({"coordinator": name, "epoch": epoch}), ephemeral=True)
            transaction.set_data(epoch_path, str(epoch).encode(), version=stat.version)
            commit(transaction)
        except (NodeExistsError, BadVersionError):
            continue
        epoch_version = stat.version + 1
        event("LEADER", coordinator=name, epoch=epoch, epoch_version=epoch_version,
              session=hex(client.client_id[0]))
        return epoch, epoch_version


def load_job():
    baseline = json.loads((ROOT / "data/hw3_baseline.json").read_text())
    with gzip.open(ROOT / "data/devops_skills.jsonl.gz", "rt", encoding="utf-8") as stream:
        rows = [json.loads(line) for line in stream]
    chunks = [rows[i:i + CHUNK_ROWS] for i in range(0, len(rows), CHUNK_ROWS)]
    if (len(rows), len(chunks), CAP) != (baseline["vacancies"], baseline["chunks"], baseline["cap"]):
        raise ValueError("Размер входа не соответствует ДЗ № 3")
    return chunks, baseline


def restore(client, checkpoint, work):
    raw, stat = client.get(checkpoint)
    parts = json.loads(raw)["parts"]
    counters = [Counter(), Counter(), Counter()]
    for filename in parts:
        with gzip.open(work / filename, "rt", encoding="utf-8") as stream:
            for target, source in zip(counters, json.load(stream)):
                target.update({tuple(key): value for key, value in source})
    return parts, counters, stat.version


def save_partial(work, epoch, chunk, partial):
    filename = f"part-e{epoch}-{chunk:02d}.json.gz"
    with (work / filename).open("xb") as file:
        with gzip.GzipFile(fileobj=file, mode="wb") as stream:
            stream.write(encode([list(counter.items()) for counter in partial]))
        file.flush()
        os.fsync(file.fileno())
    return filename


def calculate(client, args, lost, epoch, epoch_version, chunks, baseline):
    checkpoint = args.run + "/checkpoint"
    parts, counters, checkpoint_version = restore(client, checkpoint, args.work)
    start = len(parts)
    event("RESUME_CHECKPOINT", coordinator=args.name, epoch=epoch, next_chunk=start + 1,
          committed_chunks=start, committed_rows=sum(map(len, chunks[:start])),
          checkpoint_version=checkpoint_version)
    checkpoint_writable = True
    for chunk, rows in enumerate(chunks[start:], start=start + 1):
        event("MAP_START", coordinator=args.name, epoch=epoch, chunk=chunk, rows=len(rows))
        if args.chunk_delay:
            time.sleep(args.chunk_delay)
        partial = map_chunk(rows)
        for total, delta in zip(counters, partial):
            total.update(delta)

        if not checkpoint_writable:
            continue
        try:
            if lost.is_set():
                raise SessionExpiredError()
            filename = save_partial(args.work, epoch, chunk, partial)
            transaction = client.transaction()
            transaction.check(args.run + "/epoch", version=epoch_version)
            transaction.set_data(checkpoint, encode({"parts": parts + [filename]}),
                                 version=checkpoint_version)
            commit(transaction)
        except (BadVersionError, SessionExpiredError, ConnectionLoss) as exc:
            checkpoint_writable = False
            event("CHECKPOINT_READONLY", coordinator=args.name, epoch=epoch, chunk=chunk,
                  error=type(exc).__name__)
        else:
            parts.append(filename)
            checkpoint_version += 1
            event("CHECKPOINT_SAVED", coordinator=args.name, epoch=epoch, chunk=chunk,
                  checkpoint_version=checkpoint_version)

    output = args.work / f"result-e{epoch}-{args.name}.csv"
    save_counts(output, counters)
    control = {
        "vacancies": sum(map(len, chunks)),
        "chunks": len(chunks),
        "unique_keys": list(map(len, counters)),
        "emissions": [sum(counter.values()) for counter in counters],
    }
    digest = sha256(output)
    exact = digest == baseline["csv_sha256"] and all(
        value == baseline[key] for key, value in control.items()
    )
    event("VERIFIED", coordinator=args.name, epoch=epoch, sha256=digest, exact_hw3=exact, **control)
    if not exact:
        raise RuntimeError("Контрольные суммы расходятся с ДЗ № 3")
    return {"coordinator": args.name, "epoch": epoch, "file": output.name, "sha256": digest}


def publish(args, result, epoch_version):
    pointer = args.run + "/result"
    with connection(args.hosts) as receiver:
        try:
            if args.fencing:
                transaction = receiver.transaction()
                transaction.check(args.run + "/epoch", version=epoch_version)
                transaction.set_data(pointer, encode(result))
                _, stat = commit(transaction)
            else:
                stat = receiver.set(pointer, encode(result))
        except BadVersionError as exc:
            receiver.sync(args.run + "/epoch")
            epoch, _ = receiver.get(args.run + "/epoch")
            event("PUBLISH_REJECTED", coordinator=args.name, epoch=result["epoch"],
                  current_epoch=int(epoch), error=type(exc).__name__,
                  message="получатель отклонил устаревшую запись")
            (args.work / result["file"]).unlink()
        else:
            event("PUBLISHED", coordinator=args.name, epoch=result["epoch"],
                  pointer_version=stat.version, message="записал результат")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--name", choices=("A", "B"), required=True)
    parser.add_argument("--run", required=True, help="Путь к подготовленному каталогу znodes")
    parser.add_argument("--hosts", default=DEFAULT_HOSTS)
    parser.add_argument("--work", type=Path, required=True)
    parser.add_argument("--chunk-delay", type=float, default=0.0)
    args = parser.parse_args()
    args.fencing = os.environ.get("FENCING", "1") == "1"

    chunks, baseline = load_job()
    lost = threading.Event()

    def session_state(state):
        if state == KazooState.LOST:
            lost.set()
        event("SESSION", coordinator=args.name, state=state)

    with connection(args.hosts, session_state) as client:
        event("START", coordinator=args.name, pid=os.getpid(), fencing=args.fencing,
              requested_timeout_ms=int(SESSION_TIMEOUT * 1000))
        epoch, epoch_version = acquire_leadership(client, args.run, args.name)
        result = calculate(client, args, lost, epoch, epoch_version, chunks, baseline)
        publish(args, result, epoch_version)


if __name__ == "__main__":
    main()
