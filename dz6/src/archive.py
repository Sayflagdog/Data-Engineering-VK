"""Экспорт и восстановление SQLite-каталога, Silver и двух снапшотов Gold."""
import argparse
import csv
import hashlib
import json
from pathlib import Path, PurePosixPath
import shutil
from tempfile import TemporaryDirectory
from urllib.parse import urlparse
from zipfile import ZIP_DEFLATED, ZipFile

from lakehouse import CATALOG, PROJECT, WAREHOUSE, make_spark

DEFAULT_ROOT = Path("/tmp/itmo-dz6-makar-489608")
TABLES = ("silver.vacancies_devops", "gold.skill_salary")
MANIFEST = "archive_manifest.json"


def local_path(uri):
    parsed = urlparse(uri)
    if parsed.scheme != "file" or parsed.netloc:
        raise ValueError(f"Ожидался локальный путь Iceberg: {uri}")
    return Path(parsed.path)


def digest(path):
    with path.open("rb") as stream:
        return hashlib.file_digest(stream, "sha256").hexdigest()


def sql_literal(value):
    return "'" + str(value).replace("\\", "\\\\").replace("'", "\\'") + "'"


def rewrite(spark, table, source, target, stage):
    plan = spark.sql(f"""CALL lake.system.rewrite_table_path(
        table => {sql_literal(table)},
        source_prefix => {sql_literal(f"file:{source / WAREHOUSE}/")},
        target_prefix => {sql_literal(f"file:{target / WAREHOUSE}/")},
        staging_location => {sql_literal(f"file:{stage}/")})
    """).first()
    with local_path(plan.file_list_location).open(newline="", encoding="utf-8") as file:
        for from_uri, to_uri in csv.reader(file):
            before, after = local_path(from_uri), local_path(to_uri)
            after.relative_to(target / WAREHOUSE)
            after.parent.mkdir(parents=True, exist_ok=True)
            shutil.copyfile(before, after)
    ns, name = table.split(".")
    return f"file:{target / WAREHOUSE / ns / name / 'metadata' / plan.latest_version}"


def pack(source, output, target, jars):
    from pyiceberg.catalog import load_catalog

    if output.exists():
        raise FileExistsError(output)
    if not (source / CATALOG).is_file():
        raise FileNotFoundError(source / CATALOG)
    # Отдельный каталог исключает изменение исходного SQLite и его таблиц.
    target.mkdir(mode=0o700, parents=True, exist_ok=False)
    with TemporaryDirectory(prefix="iceberg-rewrite-", dir=output.parent) as temp:
        spark = make_spark(source, jars)
        try:
            target_metadata = {
                table: rewrite(spark, table, source, target, Path(temp) / table)
                for table in TABLES
            }
        finally:
            spark.stop()
    catalog = load_catalog("lake", type="sql", uri=f"sqlite:///{target / CATALOG}",
                           warehouse=f"file:{target / WAREHOUSE}")
    for table, metadata in target_metadata.items():
        catalog.create_namespace_if_not_exists(table.split(".")[0])
        catalog.register_table(table, metadata)
    files = sorted(path for path in target.rglob("*") if path.is_file())
    checksums = {path.relative_to(target).as_posix(): digest(path) for path in files}
    manifest = {"restore_to": str(target), "tables": list(TABLES), "sha256": checksums}
    with ZipFile(output, "x", ZIP_DEFLATED) as archive:
        archive.writestr(MANIFEST, json.dumps(manifest, indent=2) + "\n")
        for path in files:
            archive.write(path, path.relative_to(target))
    print(f"Архив: {output} ({len(files)} файлов), распаковка: {target}")


def restore(archive_path):
    with ZipFile(archive_path) as archive:
        manifest = json.loads(archive.read(MANIFEST))
        target = Path(manifest["restore_to"])
        paths = manifest["sha256"]
        if not target.is_absolute() or set(archive.namelist()) != {MANIFEST, *paths}:
            raise ValueError("Состав архива отличается от манифеста")
        for name in paths:
            path = PurePosixPath(name)
            if path.is_absolute() or ".." in path.parts or path.as_posix() != name:
                raise ValueError(f"Недопустимый путь в архиве: {name}")
        # Сначала проверяем содержимое. После этого извлекаем в новую директорию без перезаписи.
        for name, expected in paths.items():
            with archive.open(name) as stream:
                if hashlib.file_digest(stream, "sha256").hexdigest() != expected:
                    raise ValueError(f"SHA-256 не совпадает: {name}")
        target.mkdir(mode=0o700, parents=True, exist_ok=False)
        for name in paths:
            archive.extract(name, target)
    print(f"Восстановлено: {target} ({len(paths)} файлов проверено по SHA-256)")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    cli = parser.add_subparsers(dest="command", required=True)
    pack_parser = cli.add_parser("pack")
    pack_parser.add_argument("--lake", type=Path, required=True)
    pack_parser.add_argument("--output", type=Path, required=True)
    pack_parser.add_argument("--restore-at", type=Path, default=DEFAULT_ROOT)
    pack_parser.add_argument("--jars", type=Path, default=PROJECT / ".jars")
    restore_parser = cli.add_parser("restore")
    restore_parser.add_argument("archive", type=Path)
    args = parser.parse_args()
    if args.command == "pack":
        pack(args.lake.resolve(), args.output.resolve(), args.restore_at.absolute(), args.jars)
    else:
        restore(args.archive)
