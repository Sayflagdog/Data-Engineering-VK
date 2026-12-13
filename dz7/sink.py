import argparse
from pathlib import Path

import pyarrow as pa
from pyiceberg.schema import Schema
from pyiceberg.types import LongType, NestedField, StringType

from shared import ANSWER_FIELDS, ANSWERS, BOOTSTRAP, SINK_GROUP, TABLE, commit, consumer, decode, log, open_catalog


ICEBERG_SCHEMA = Schema(
    NestedField(1, "vacancy_id", LongType(), required=True),
    NestedField(2, "grade", StringType(), required=True),
    NestedField(3, "work_format", StringType(), required=True),
    NestedField(4, "model", StringType(), required=True),
    NestedField(5, "answered_at", StringType(), required=True),
    identifier_field_ids=[1],
)
ARROW_SCHEMA = pa.schema(
    [pa.field(field, pa.int64() if field == "vacancy_id" else pa.string(), nullable=False)
     for field in ANSWER_FIELDS]
)


def open_table(lake, identifier):
    catalog = open_catalog(lake)
    table = catalog.create_table_if_not_exists(identifier, ICEBERG_SCHEMA, properties={"format-version": "2"})
    if table.schema().fields != ICEBERG_SCHEMA.fields:
        raise ValueError(f"Существующая таблица отличается от контракта: {identifier}")
    return table


def run(lake, identifier, bootstrap, group):
    table = open_table(lake, identifier)
    ids = set(table.scan(selected_fields=("vacancy_id",)).to_arrow()["vacancy_id"].to_pylist())
    incoming = consumer(bootstrap, group, ANSWERS)
    log("sink_started", table=identifier, location=table.location(), existing_ids=len(ids), group=group)
    try:
        while True:
            message = incoming.poll(1)
            if message is None:
                continue
            answer = decode(ANSWERS, message)
            vacancy_id = answer["vacancy_id"]
            inserted = vacancy_id not in ids
            if inserted:
                table.append(pa.Table.from_pylist([answer], schema=ARROW_SCHEMA))
                ids.add(vacancy_id)
            next_offset = commit(incoming, message)
            log("answer_written" if inserted else "answer_duplicate_skipped",
                vacancy_id=vacancy_id, offset=message.offset(), next_offset=next_offset,
                rows=len(ids), snapshot_id=table.current_snapshot().snapshot_id)
    finally:
        incoming.close()


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Записать ответы в Iceberg и подтвердить Kafka после записи.")
    parser.add_argument("--lake", type=Path, required=True)
    parser.add_argument("--table", default=TABLE)
    parser.add_argument("--bootstrap", default=BOOTSTRAP)
    parser.add_argument("--group", default=SINK_GROUP)
    args = parser.parse_args()
    run(args.lake, args.table, args.bootstrap, args.group)
