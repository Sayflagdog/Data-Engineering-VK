import argparse
import csv
import json
import os
import platform
import re
import shlex
import subprocess
import sys
import time
from collections import Counter
from datetime import datetime
from pathlib import Path

from shared import (ANSWER_FIELDS, ANSWERS, DECISION_GROUP, DELAY, SINK_GROUP, TABLE,
                    VACANCIES, log, now, open_catalog, read_batch, schema)


PROJECT = Path(__file__).absolute().parent
BROKER = "kafka:29092"
COMPOSE = ["docker", "compose", "--file", str(PROJECT / "compose.yaml")]
PAUSE_SECONDS = 120


def command(args, trace):
    process = subprocess.run(args, cwd=PROJECT, text=True, capture_output=True, timeout=100)
    with trace.open("a", encoding="utf-8") as stream:
        stream.write(f"\n[{now()}] $ {shlex.join(map(str, args))}\n{process.stdout}{process.stderr}\n")
    process.check_returncode()
    return process.stdout


def kafka(tool, args, trace):
    return command([*COMPOSE, "exec", "-T", "kafka", f"/opt/kafka/bin/kafka-{tool}.sh",
                    "--bootstrap-server", BROKER, *args], trace)


def records(path, event):
    return [record for line in path.read_text(encoding="utf-8").splitlines()
            if line.endswith("}") and line.startswith("{")
            and (record := json.loads(line))["event"] == event]


def wait_record(process, path, event, predicate, timeout):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        for record in reversed(records(path, event)):
            if predicate(record):
                return record
        if process.poll() is not None:
            raise RuntimeError(f"Сервис завершился с кодом {process.returncode}, см. {path}")
        time.sleep(0.08)
    raise TimeoutError(f"Не дождались {event} в {path}")


def lag_sample(label, group, topic, trace, sink_log, total):
    text = kafka("consumer-groups", ["--describe", "--group", group], trace)
    pattern = rf"^\s*{re.escape(group)}\s+{re.escape(topic)}\s+0\s+(\d+)\s+(\d+)\s+(\d+)\s+"
    if not (match := re.search(pattern, text, re.MULTILINE)):
        raise ValueError(f"Не найдена строка {group}/{topic}, см. {trace}")
    current, end, lag = (int(value) for value in match.groups())
    if end != total or lag != end - current:
        raise ValueError(f"Несогласованный снимок группы {group}: {match.group()}")
    written = len(records(sink_log, "answer_written"))
    sample = {"stage": label, "ts_utc": now(), "group": group, "topic": topic,
              "current_offset": current, "log_end_offset": end, "lag": lag,
              "iceberg_rows": written, "not_in_iceberg": total - written}
    log("lag_sample", **sample)
    return sample


def write_json(path, value):
    path.write_text(json.dumps(value, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")


def export_and_verify(lake, identifier, expected, output):
    table = open_catalog(lake).load_table(identifier)
    arrow = table.scan().to_arrow()
    if tuple(arrow.column_names) != ANSWER_FIELDS:
        raise ValueError(f"Колонки таблицы не совпадают со схемой Kafka: {arrow.column_names}")
    rows = arrow.to_pylist()
    for row in rows:
        schema(ANSWERS).validate(row)
    expected_ids = {row["vacancy_id"] for row in expected}
    counts = Counter(row["vacancy_id"] for row in rows)
    checks = {
        "table": "lake." + identifier, "location": table.location(),
        "snapshot_id": table.current_snapshot().snapshot_id,
        "columns": list(arrow.column_names), "expected": len(expected), "row_count": len(rows),
        "distinct_ids": len(counts), "duplicate_ids": sorted(k for k, n in counts.items() if n > 1),
        "missing_ids": sorted(expected_ids - counts.keys()), "extra_ids": sorted(counts.keys() - expected_ids),
        "grade_counts": dict(sorted(Counter(row["grade"] for row in rows).items())),
        "work_format_counts": dict(sorted(Counter(row["work_format"] for row in rows).items())),
    }
    write_json(output / "verification.json", checks)
    if len(rows) != len(expected) or any(checks[key] for key in ("duplicate_ids", "missing_ids", "extra_ids")):
        raise ValueError("Таблица не прошла сверку, см. verification.json")
    by_id = {row["vacancy_id"]: row for row in rows}
    with (output / "answers.csv").open("w", encoding="utf-8", newline="") as stream:
        writer = csv.DictWriter(stream, fieldnames=ANSWER_FIELDS)
        writer.writeheader()
        writer.writerows(by_id[row["vacancy_id"]] for row in expected)
    return checks


def seconds(start, end):
    return (datetime.fromisoformat(end) - datetime.fromisoformat(start)).total_seconds()


def demo(lake, batch, table, logs, output):
    for directory in (logs, output):
        directory.mkdir(parents=True, exist_ok=True)
    expected = read_batch(batch)
    total = len(expected)
    if total < 150:
        raise ValueError("Для теста требуется минимум 150 вакансий")
    if open_catalog(lake).table_exists(table):
        raise ValueError(f"Для контрольного прогона укажите новое имя таблицы: {table}")
    trace = logs / "kafka-cli.log"
    if trace.exists():
        raise FileExistsError(f"Для прогона нужна новая папка журналов: {trace}")
    command([*COMPOSE, "ps"], trace)
    topics = kafka("topics", ["--list"], trace)
    if {VACANCIES, ANSWERS}.intersection(topics.splitlines()):
        raise RuntimeError("Для контрольного прогона нужны новые топики vacancies и answers")
    for topic in (VACANCIES, ANSWERS):
        kafka("topics", ["--create", "--topic", topic, "--partitions", "1", "--replication-factor", "1"], trace)
        kafka("topics", ["--describe", "--topic", topic], trace)

    processes = []

    def start(script, filename, *options):
        path = logs / filename
        with path.open("x", encoding="utf-8") as stream:
            process = subprocess.Popen([sys.executable, "-u", str(PROJECT / script), *map(str, options)],
                                       cwd=PROJECT, stdout=stream, stderr=subprocess.STDOUT)
        processes.append(process)
        return process, path

    samples = []
    try:
        sink, sink_path = start("sink.py", "sink.jsonl", "--lake", lake, "--table", table)
        wait_record(sink, sink_path, "sink_started", lambda event: event["existing_ids"] == 0, 40)
        decision, first_path = start("decision.py", "decision-before.jsonl")
        producer, producer_path = start("producer.py", "producer.jsonl", "--batch", batch)
        if producer.wait(timeout=90):
            raise RuntimeError(f"Отправитель завершился с ошибкой, см. {producer_path}")
        wait_record(decision, first_path, "answer_committed", lambda event: event["next_offset"] >= 2, 45)
        samples.append(lag_sample("running", DECISION_GROUP, VACANCIES, trace, sink_path, total))
        container = f"{os.environ.get('COMPOSE_PROJECT_NAME') or 'dz7-devops'}-kafka-1"
        memory = command(["docker", "stats", "--no-stream",
                          "--format", "{{.Name}}\t{{.MemUsage}}\t{{.CPUPerc}}", container], trace).strip()

        cutoff = total // 2
        interrupted = wait_record(decision, first_path, "vacancy_received",
                                  lambda event: event["offset"] == cutoff, cutoff * 3)
        decision.kill()
        pause_started = time.monotonic()
        killed_at = now()
        exit_code = decision.wait(timeout=10)
        previous = records(first_path, "answer_committed")[-1]
        log("decision_killed", signal="SIGKILL", exit_code=exit_code,
            last_confirmed=previous["input_offset"], next_offset=previous["next_offset"],
            interrupted_offset=interrupted["offset"], interrupted_vacancy_id=interrupted["vacancy_id"])
        samples.append(lag_sample("paused_start", DECISION_GROUP, VACANCIES, trace, sink_path, total))
        time.sleep(max(0, pause_started + 60 - time.monotonic()))
        samples.append(lag_sample("paused_middle", DECISION_GROUP, VACANCIES, trace, sink_path, total))
        time.sleep(max(0, pause_started + PAUSE_SECONDS - time.monotonic()))

        pause_actual = time.monotonic() - pause_started
        resumed_at = now()
        second, second_path = start("decision.py", "decision-after.jsonl")
        first_resumed = wait_record(second, second_path, "vacancy_received", lambda event: True, 90)
        if (exit_code != -9 or first_resumed["offset"] != previous["next_offset"]
                or interrupted["offset"] != first_resumed["offset"]
                or first_resumed["vacancy_id"] != interrupted["vacancy_id"]):
            raise RuntimeError("После SIGKILL группа не продолжила с сохранённого offset")
        log("decision_resumed", pause_seconds=round(pause_actual, 3),
            offset=first_resumed["offset"], vacancy_id=first_resumed["vacancy_id"])
        wait_record(second, second_path, "answer_committed", lambda event: event["next_offset"] == total, total * 3)
        final_sink = wait_record(sink, sink_path, "answer_written", lambda event: event["rows"] == total, 60)
        samples.append(lag_sample("finished", DECISION_GROUP, VACANCIES, trace, sink_path, total))
        samples.append(lag_sample("finished", SINK_GROUP, ANSWERS, trace, sink_path, total))

        before = records(first_path, "answer_committed")
        after = records(second_path, "answer_committed")
        sent = records(producer_path, "vacancy_sent")
        written = records(sink_path, "answer_written")
        expected_order = [row["vacancy_id"] for row in expected]
        if any([event["vacancy_id"] for event in stream] != expected_order for stream in (sent, before + after, written)):
            raise ValueError("Порядок или состав записей расходится с подготовленной выборкой")
        if [event["input_offset"] for event in before + after] != list(range(total)):
            raise ValueError("Подтверждённые offset не образуют непрерывную последовательность")
        if any(sample["lag"] for sample in samples[-2:]):
            raise ValueError("В конце у групп остался лаг")

        checks = export_and_verify(lake, table, expected, output)
        first = records(first_path, "vacancy_received")[0]
        active = seconds(first["ts"], before[-1]["ts"]) + seconds(first_resumed["ts"], after[-1]["ts"])
        wall = seconds(sent[0]["ts"], final_sink["ts"])
        metrics = {
            "platform": f"{platform.system()} {platform.machine()}",
            "python": platform.python_version(), "broker_image": "apache/kafka:4.1.1",
            "docker_stats_running": memory, "decision_delay_seconds": DELAY,
            "sent": total, "committed_before_kill": len(before), "committed_after_restart": len(after),
            "kill_signal": "SIGKILL", "decision_exit_code": exit_code, "killed_at_utc": killed_at,
            "restarted_at_utc": resumed_at, "simulated_outage_seconds": round(pause_actual, 3),
            "last_committed_input_offset": previous["input_offset"],
            "kafka_committed_next_offset": previous["next_offset"], "interrupted_input_offset": interrupted["offset"],
            "first_input_offset_after_restart": first_resumed["offset"], "replayed_vacancy_id": interrupted["vacancy_id"],
            "decision_active_seconds": round(active, 3), "decision_active_per_minute": round(total * 60 / active, 3),
            "end_to_end_seconds": round(wall, 3), "end_to_end_per_minute": round(total * 60 / wall, 3),
            "iceberg_rows": checks["row_count"], "lag_samples": samples,
        }
        write_json(output / "metrics.json", metrics)
        with (output / "lag.csv").open("w", encoding="utf-8", newline="") as stream:
            writer = csv.DictWriter(stream, fieldnames=samples[0])
            writer.writeheader()
            writer.writerows(samples)
        (logs / "broker.log").write_text(
            command([*COMPOSE, "logs", "--no-color", "--no-log-prefix", "kafka"], logs / "broker-command.log"),
            encoding="utf-8",
        )
        log("demo_verified", rows=checks["row_count"], active_per_minute=metrics["decision_active_per_minute"],
            end_to_end_per_minute=metrics["end_to_end_per_minute"])
    finally:
        for process in processes:
            if process.poll() is None:
                process.terminate()
                process.wait(timeout=10)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Запустить три сервиса, провести SIGKILL и собрать доказательства полного прогона.")
    parser.add_argument("--lake", type=Path, required=True)
    parser.add_argument("--batch", type=Path, default=PROJECT / "data/batch.jsonl")
    parser.add_argument("--table", default=TABLE)
    parser.add_argument("--logs", type=Path, default=PROJECT / "logs")
    parser.add_argument("--output", type=Path, default=PROJECT / "results")
    args = parser.parse_args()
    demo(args.lake.absolute(), args.batch.absolute(), args.table, args.logs.absolute(), args.output.absolute())
