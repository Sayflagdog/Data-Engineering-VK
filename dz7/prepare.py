import argparse
import csv
import hashlib
import json
import shutil
import tempfile
from pathlib import Path

from shared import open_catalog


EXPECTED_CSV_SHA256 = "303db922b541e4440906f5a7e8be32fb55e8808f950ffddb8c272f1548212a65"


def sha256(path):
    with path.open("rb") as stream:
        return hashlib.file_digest(stream, "sha256").hexdigest()


def restore_archive(source):
    manifest = json.loads((source / "archive_manifest.json").read_text())
    target = Path(manifest["restore_to"])
    if not target.is_absolute():
        raise ValueError(f"В манифесте нужен абсолютный путь: {target}")
    paths = {Path(relative): digest for relative, digest in manifest["sha256"].items()}
    if any(path.is_absolute() or ".." in path.parts for path in paths):
        raise ValueError("Недопустимый путь в манифесте")
    for path, digest in paths.items():
        if sha256(source / path) != digest:
            raise ValueError(f"Контрольная сумма файла ДЗ6 не совпала: {path}")
    if not target.exists():
        with tempfile.TemporaryDirectory(prefix="dz7-restore-", dir=target.parent) as temp:
            stage = Path(temp) / "lake"
            for path in paths:
                (stage / path).parent.mkdir(parents=True, exist_ok=True)
                shutil.copyfile(source / path, stage / path)
            stage.rename(target)
    for path, digest in paths.items():
        if path != Path("catalog.sqlite") and sha256(target / path) != digest:
            raise ValueError(f"Неполное или изменённое восстановление ДЗ6: {target / path}")
    print(json.dumps({"lake": str(target), "archive_files_verified": len(paths)}), flush=True)
    return target


def prepare(lake, source, output, evidence, count):
    if count < 150:
        raise ValueError("По заданию нужно не меньше 150 вакансий")
    csv_sha = sha256(source)
    if csv_sha != EXPECTED_CSV_SHA256:
        raise ValueError(f"Используйте исходный CSV ДЗ6, получен SHA-256 {csv_sha}")

    table = open_catalog(lake).load_table("silver.vacancies_devops")
    silver = table.scan(selected_fields=("vacancy_id", "published_at", "name")).to_arrow().to_pylist()
    silver.sort(key=lambda row: (row["published_at"], row["vacancy_id"]), reverse=True)
    silver_ids = {row["vacancy_id"] for row in silver}
    if len(silver_ids) != len(silver):
        raise ValueError("В исходной таблице Silver повторяются vacancy_id")

    descriptions = {}
    csv.field_size_limit(16 * 1024 * 1024)
    with source.open(encoding="utf-8-sig", newline="") as stream:
        for row in csv.DictReader(stream):
            raw_id = row["vacancy_id"]
            if not raw_id or int(raw_id) not in silver_ids:
                continue
            vacancy_id = int(raw_id)
            if vacancy_id in descriptions and descriptions[vacancy_id] != row["description"]:
                raise ValueError(f"Разные описания в исходном CSV для ID {vacancy_id}")
            descriptions[vacancy_id] = row["description"]
    missing = silver_ids - descriptions.keys()
    if missing:
        raise ValueError(f"В CSV нет описаний для {len(missing)} ID из Silver")

    seen = set()
    selected = []
    skipped = 0
    for row in silver:
        description = descriptions[row["vacancy_id"]]
        if description in seen:
            skipped += 1
            continue
        seen.add(description)
        selected.append({**row, "published_at": row["published_at"].isoformat(), "description": description})
        if len(selected) == count:
            break
    if len(selected) != count:
        raise ValueError(f"Доступно только {len(selected)} уникальных описаний")

    output.parent.mkdir(parents=True, exist_ok=True)
    with output.open("w", encoding="utf-8") as stream:
        for row in selected:
            stream.write(json.dumps(row, ensure_ascii=False) + "\n")

    index = evidence / "selection_index.csv"
    evidence.mkdir(parents=True, exist_ok=True)
    with index.open("w", encoding="utf-8", newline="") as stream:
        writer = csv.writer(stream)
        writer.writerow(("rank", "vacancy_id", "published_at", "description_sha256"))
        for rank, row in enumerate(selected, 1):
            digest = hashlib.sha256(row["description"].encode("utf-8")).hexdigest()
            writer.writerow((rank, row["vacancy_id"], row["published_at"], digest))

    summary = {
        "table": "lake.silver.vacancies_devops",
        "silver_rows": len(silver),
        "silver_snapshot_id": table.current_snapshot().snapshot_id,
        "csv_sha256": csv_sha,
        "joined_descriptions": len(descriptions),
        "rows_examined_to_cutoff": count + skipped,
        "duplicate_descriptions_skipped_to_cutoff": skipped,
        "selected": count,
        "first": {field: selected[0][field] for field in ("vacancy_id", "published_at")},
        "last": {field: selected[-1][field] for field in ("vacancy_id", "published_at")},
        "batch_sha256": sha256(output),
    }
    text = json.dumps(summary, ensure_ascii=False, indent=2)
    (evidence / "selection.json").write_text(text + "\n", encoding="utf-8")
    print(text, flush=True)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Подготовить источник стрима по Iceberg Silver из ДЗ6 и исходному полю description.")
    source_group = parser.add_mutually_exclusive_group(required=True)
    source_group.add_argument("--dz6-archive", type=Path)
    source_group.add_argument("--lake", type=Path)
    parser.add_argument("--csv", type=Path, required=True)
    parser.add_argument("--output", type=Path, default=Path("data/batch.jsonl"))
    parser.add_argument("--evidence", type=Path, default=Path("results"))
    parser.add_argument("--count", type=int, default=150)
    args = parser.parse_args()
    lake = restore_archive(args.dz6_archive) if args.dz6_archive else args.lake
    prepare(lake, args.csv, args.output, args.evidence, args.count)
