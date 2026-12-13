import argparse
import time

from rules import classify
from shared import (ANSWERS, BOOTSTRAP, DECISION_GROUP, DELAY, MODEL, VACANCIES,
                    commit, consumer, decode, log, now, producer, publish)


def run(bootstrap, group):
    incoming = consumer(bootstrap, group, VACANCIES)
    outgoing = producer(bootstrap)
    log("decision_started", group=group, model=MODEL, delay_seconds=DELAY)
    try:
        while True:
            message = incoming.poll(1)
            if message is None:
                continue
            vacancy = decode(VACANCIES, message)
            vacancy_id = vacancy["vacancy_id"]
            log("vacancy_received", offset=message.offset(), vacancy_id=vacancy_id)
            grade, work_format = classify(vacancy["name"], vacancy["description"])
            time.sleep(DELAY)
            answer = {"vacancy_id": vacancy_id, "grade": grade, "work_format": work_format,
                      "model": MODEL, "answered_at": now()}
            output_offset = publish(outgoing, ANSWERS, answer)
            next_offset = commit(incoming, message)
            log("answer_committed", vacancy_id=vacancy_id, input_offset=message.offset(),
                answer_offset=output_offset, next_offset=next_offset, grade=grade, work_format=work_format)
    finally:
        incoming.close()


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Определить грейд и формат, затем подтвердить прочитанную вакансию.")
    parser.add_argument("--bootstrap", default=BOOTSTRAP)
    parser.add_argument("--group", default=DECISION_GROUP)
    args = parser.parse_args()
    run(args.bootstrap, args.group)
