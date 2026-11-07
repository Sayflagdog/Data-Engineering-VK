"""Подготовить данные эксперимента из исходного CSV и результатов ДЗ № 3."""

import argparse
import csv
import gzip
import hashlib
import json
from pathlib import Path

from hw3_mapreduce import CAP, CHUNK_ROWS, SOURCE_SHA256, selected, sha256, skills

ROOT = Path(__file__).resolve().parents[1]


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("source_csv", type=Path)
    parser.add_argument("hw3_results", type=Path)
    args = parser.parse_args()
    if sha256(args.source_csv) != SOURCE_SHA256:
        raise SystemExit("SHA-256 исходного CSV отличается от ДЗ № 3")
    reference = args.hw3_results / "mapreduce_cap30_run1.csv"
    meta = json.loads(reference.with_suffix(".meta.json").read_text(encoding="utf-8"))

    inputs = ROOT / "data"
    inputs.mkdir(exist_ok=True)
    temporary = inputs / "devops_skills.jsonl.gz.tmp"
    vacancies = 0
    payload_hash = hashlib.sha256()
    with args.source_csv.open(encoding="utf-8-sig", newline="") as source:
        with temporary.open("wb") as output:
            with gzip.GzipFile(filename="", fileobj=output, mode="wb", mtime=0) as encoded:
                for row in csv.DictReader(source):
                    if selected(row):
                        payload = (json.dumps(skills(row["key_skills"]), ensure_ascii=False) + "\n").encode()
                        payload_hash.update(payload)
                        encoded.write(payload)
                        vacancies += 1
    if vacancies != meta["vacancies"]:
        raise SystemExit(f"Ожидалось {meta['vacancies']} вакансий, получено {vacancies}")
    temporary.replace(inputs / "devops_skills.jsonl.gz")

    baseline = {
        "reference": reference.name,
        "source_csv": args.source_csv.name,
        "source_sha256": SOURCE_SHA256,
        "input_sha256_uncompressed": payload_hash.hexdigest(),
        "csv_sha256": sha256(reference),
        "cap": CAP,
        "chunk_rows": CHUNK_ROWS,
        "vacancies": vacancies,
        "chunks": meta["chunks_committed"],
        "unique_keys": meta["unique_keys"],
        "emissions": meta["emissions"],
    }
    rendered = json.dumps(baseline, ensure_ascii=False, indent=2) + "\n"
    (inputs / "hw3_baseline.json").write_text(rendered, encoding="utf-8")
    print(rendered, end="")


if __name__ == "__main__":
    main()
