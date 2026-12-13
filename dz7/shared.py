import json
from datetime import datetime, timezone
from functools import lru_cache
from pathlib import Path

from confluent_kafka import Consumer, Producer
from jsonschema import Draft202012Validator
from pyiceberg.catalog import load_catalog


BOOTSTRAP = "127.0.0.1:19092"
VACANCIES = "vacancies"
ANSWERS = "answers"
DECISION_GROUP = "dz7-devops-decision"
SINK_GROUP = "dz7-devops-sink"
TABLE = "silver.vacancy_answers"
MODEL = "regex-devops-v1"
DELAY = 1.5
ANSWER_FIELDS = ("vacancy_id", "grade", "work_format", "model", "answered_at")


def now():
    return datetime.now(timezone.utc).isoformat(timespec="milliseconds")


def log(event, **details):
    print(json.dumps({"ts": now(), "event": event, **details}, ensure_ascii=False), flush=True)


@lru_cache
def schema(topic):
    path = Path(__file__).parent / "schemas" / f"{topic}.schema.json"
    contract = json.loads(path.read_text(encoding="utf-8"))
    return Draft202012Validator(contract, format_checker=Draft202012Validator.FORMAT_CHECKER)


def read_batch(path):
    with path.open(encoding="utf-8") as stream:
        return [json.loads(line) for line in stream]


def producer(bootstrap):
    return Producer({"bootstrap.servers": bootstrap, "enable.idempotence": True,
                     "acks": "all", "message.timeout.ms": 30000})


def publish(client, topic, payload):
    schema(topic).validate(payload)
    result = []
    client.produce(topic, key=str(payload["vacancy_id"]),
                   value=json.dumps(payload, ensure_ascii=False).encode("utf-8"),
                   on_delivery=lambda error, message: result.append((error, message)))
    if client.flush(35) or not result:
        raise RuntimeError(f"Таймаут подтверждения записи в {topic}")
    error, message = result[0]
    if error is not None:
        raise RuntimeError(f"Kafka не приняла запись в {topic}: {error}")
    return message.offset()


def consumer(bootstrap, group, topic):
    client = Consumer({"bootstrap.servers": bootstrap, "group.id": group,
                       "auto.offset.reset": "earliest", "enable.auto.commit": False,
                       "enable.auto.offset.store": False})
    client.subscribe([topic])
    return client


def decode(topic, message):
    if message.error():
        raise RuntimeError(str(message.error()))
    payload = json.loads(message.value())
    schema(topic).validate(payload)
    if message.key() != str(payload["vacancy_id"]).encode():
        raise ValueError(f"Ключ сообщения не совпадает с vacancy_id: {message.offset()}")
    return payload


def commit(client, message):
    offsets = client.commit(message=message, asynchronous=False)
    if len(offsets) != 1 or offsets[0].error or offsets[0].offset != message.offset() + 1:
        raise RuntimeError(f"Не удалось сохранить позицию Kafka: {offsets}")
    return offsets[0].offset


def open_catalog(lake):
    root = lake.absolute()
    sqlite_path = root / "catalog.sqlite"
    if not sqlite_path.is_file():
        raise FileNotFoundError(sqlite_path)
    return load_catalog("lake", type="sql", uri=f"sqlite:///{sqlite_path}",
                        warehouse=(root / "warehouse").as_uri(), init_catalog_tables="false")
