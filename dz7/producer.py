import argparse
from pathlib import Path

from shared import BOOTSTRAP, VACANCIES, log, now, producer, publish, read_batch


def run(batch, bootstrap):
    rows = read_batch(batch)
    if len(rows) < 150 or len({row["vacancy_id"] for row in rows}) != len(rows):
        raise ValueError("Ожидается минимум 150 вакансий с уникальными ID")
    client = producer(bootstrap)
    log("producer_started", topic=VACANCIES, rows=len(rows))
    for row in rows:
        message = {field: row[field] for field in ("vacancy_id", "name", "description")}
        message["sent_at"] = now()
        offset = publish(client, VACANCIES, message)
        log("vacancy_sent", offset=offset, vacancy_id=row["vacancy_id"])
    log("producer_finished", rows=len(rows))


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="По порядку опубликовать вакансии подготовленной выборки.")
    parser.add_argument("--batch", type=Path, default=Path("data/batch.jsonl"))
    parser.add_argument("--bootstrap", default=BOOTSTRAP)
    args = parser.parse_args()
    run(args.batch, args.bootstrap)
