"""ДЗ №6. Загрузка, расчёт витрины и проверка Iceberg на полном наборе вакансий."""
import argparse
import hashlib
import json
import os
from pathlib import Path

from pyspark.sql import SparkSession, functions as F
from pyspark.sql.functions.partitioning import months
from pyspark.sql.types import StringType

PROJECT = Path(__file__).resolve().parents[1]
WAREHOUSE = "warehouse"
CATALOG = "catalog.sqlite"
SQL_CATALOG = "lake"
BRONZE = "lake.bronze.vacancies_raw"
SILVER = "lake.silver.vacancies_devops"
GOLD = "lake.gold.skill_salary"
TAG = "hw3"
SOURCE_SHA = "303db922b541e4440906f5a7e8be32fb55e8808f950ffddb8c272f1548212a65"
ROW_COUNT = 229388
PATTERN = r"(^|[^a-zа-яё0-9])(dev[ -]*ops|дев[ -]*опс)([^a-zа-яё0-9]|$)"
COLUMNS = (
    "source vacancy_id status snapshot_date published_at area employer_id employer_inn "
    "employer_ogrn employer_name name role sphere salary_from salary_to currency gross "
    "experience schedule employment key_skills description url"
).split()
JARS = (
    "iceberg-spark-runtime-4.0_2.13-1.10.1.jar",
    "sqlite-jdbc-3.49.1.0.jar",
)


def make_spark(root, jar_dir, master="local[4]"):
    jars = [(jar_dir / jar).resolve() for jar in JARS]
    for jar in jars:
        if not jar.is_file():
            raise FileNotFoundError(f"{jar}. Выполните scripts/setup_jars.py")
    os.environ.setdefault("SPARK_LOCAL_IP", "127.0.0.1")
    os.environ.setdefault("SPARK_LOCAL_HOSTNAME", "localhost")
    catalog = f"spark.sql.catalog.{SQL_CATALOG}"
    settings = {
        "spark.jars": ",".join(map(str, jars)),
        "spark.sql.extensions": "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions",
        catalog: "org.apache.iceberg.spark.SparkCatalog",
        f"{catalog}.type": "jdbc",
        f"{catalog}.uri": f"jdbc:sqlite:{root / CATALOG}",
        f"{catalog}.warehouse": f"file:{root / WAREHOUSE}",
        f"{catalog}.jdbc.schema-version": "V0",
        f"{catalog}.cache-enabled": "false",
        "spark.driver.host": "127.0.0.1",
        "spark.driver.bindAddress": "127.0.0.1",
        "spark.driver.memory": "3g",
        "spark.ui.enabled": "false",
        "spark.sql.session.timeZone": "UTC",
        "spark.sql.shuffle.partitions": "12",
        "spark.sql.ansi.enabled": "true",
        "spark.ui.showConsoleProgress": "false",
    }
    builder = SparkSession.builder.appName("ДЗ6 / DevOps Iceberg").master(master)
    for k, v in settings.items():
        builder = builder.config(k, v)
    session = builder.getOrCreate()
    session.sparkContext.setLogLevel("WARN")
    return session


def dump(path, obj):
    path.write_text(json.dumps(obj, ensure_ascii=False, indent=2, default=str) + "\n", encoding="utf-8")


def rows(df):
    return [r.asDict(recursive=True) for r in df.collect()]


def bronze(spark, source):
    print("Bronze: CSV -> Iceberg", flush=True)
    raw = spark.read.options(
        header=True, inferSchema=False, multiLine=True, quote='"', escape='"',
        mode="FAILFAST", maxCharsPerColumn=16777216, encoding="UTF-8",
    ).csv(str(source))
    if raw.columns != COLUMNS or any(not isinstance(f.dataType, StringType) for f in raw.schema):
        raise ValueError(f"Неожиданная схема CSV: {raw.schema}")
    (raw.repartition(8).writeTo(BRONZE).using("iceberg")
     .tableProperty("format-version", "2")
     .tableProperty("write.format.default", "parquet").create())
    persisted = spark.table(BRONZE)
    assert persisted.count() == ROW_COUNT
    assert all(isinstance(f.dataType, StringType) for f in persisted.schema)
    return {
        "rows": ROW_COUNT,
        "columns": persisted.columns,
        "types": dict(persisted.dtypes),
        "formats": rows(spark.sql(f"SELECT file_format, count(*) AS files, sum(record_count) AS records "
                                  f"FROM {BRONZE}.files GROUP BY file_format")),
    }


def silver(spark, rates_path):
    print("Silver: DevOps, типы, зарплата и проверки", flush=True)
    rates = spark.read.csv(str(rates_path), header=True, mode="FAILFAST",
                           schema="published_at date, currency string, fx_rate decimal(12,6), fx_date date")
    assert rates.count() == rates.select("published_at", "currency").distinct().count()
    assert rates.where("published_at IS NULL OR fx_date IS NULL OR fx_date > published_at "
                       "OR fx_rate IS NULL OR fx_rate <= 0").count() == 0
    rates.createOrReplaceTempView("cbr_rates")
    selected = (spark.table(BRONZE)
                .where((F.trim("role") == "DevOps-инженер") | F.lower("name").rlike(PATTERN)))
    selected.createOrReplaceTempView("devops_source")

    prepared = spark.sql(r"""
        WITH typed AS (
            SELECT source, try_cast(vacancy_id AS BIGINT) AS vacancy_id, status,
                   try_cast(snapshot_date AS DATE) AS snapshot_date,
                   try_cast(published_at AS DATE) AS published_at, area,
                   try_cast(employer_id AS BIGINT) AS employer_id, employer_inn, employer_ogrn,
                   employer_name, name, role, sphere, experience, schedule, employment, url,
                   try_cast(salary_from AS DECIMAL(18,2)) AS salary_from,
                   try_cast(salary_to AS DECIMAL(18,2)) AS salary_to,
                   CASE lower(trim(gross)) WHEN 'true' THEN true WHEN 'false' THEN false END AS gross,
                   CASE upper(trim(currency))
                       WHEN 'BYR' THEN 'BYN' WHEN 'RUR' THEN 'RUB'
                       ELSE upper(trim(currency)) END AS currency,
                   salary_from IS NOT NULL OR salary_to IS NOT NULL AS salary_supplied,
                   salary_from AS raw_from, salary_to AS raw_to, key_skills,
                   array_sort(array_distinct(filter(
                       transform(split(coalesce(key_skills, ''), ';'),
                           x -> lower(regexp_replace(x, r'^[ \t\r\n]+|[ \t\r\n]+$', ''))),
                       x -> x <> ''))) AS skills
            FROM devops_source
        ), converted AS (
            SELECT /*+ BROADCAST(r) */ t.*, r.fx_date,
                   CASE WHEN t.currency = 'RUB' THEN CAST(1 AS DECIMAL(12,6))
                        ELSE r.fx_rate END AS fx_rate,
                   CASE WHEN t.salary_from IS NULL OR t.salary_to IS NULL
                        THEN coalesce(t.salary_from, t.salary_to)
                        ELSE (t.salary_from + t.salary_to) / 2 END AS salary_nominal
            FROM typed t LEFT JOIN cbr_rates r
                ON t.published_at = r.published_at AND t.currency = r.currency
        ), rubles AS (
            SELECT *, CAST(salary_nominal * fx_rate AS DECIMAL(26,6)) AS salary_rub
            FROM converted
        )
        SELECT *,
            CAST(CASE WHEN gross = false THEN salary_rub
                      WHEN gross = true THEN salary_rub * 0.87
                          - greatest(salary_rub * 12 - 5000000, 0) * 0.02 / 12
                 END AS DECIMAL(18,2)) AS net_candidate
        FROM rubles
    """)

    # Ключ и название обязательны: пустой ключ или заголовок делают запись непригодной для учёта.
    required = (F.col("vacancy_id").isNull() | (F.col("vacancy_id") <= 0)
                | (F.trim(F.coalesce("name", F.lit(""))) == ""))
    # Проверка календаря ловит неприводимые и будущие даты, которые портят месячные партиции.
    publication = F.col("published_at").isNull() | (F.col("published_at") > F.current_date())
    # Порядок дат ловит запись, датированную снимком раньше её публикации.
    snapshot = (F.col("snapshot_date").isNull() | (F.col("snapshot_date") > F.current_date())
                | (F.col("snapshot_date") < F.col("published_at")))
    # Каждый навык должен появляться один раз: пустые элементы, дубли и пробелы завышают частоты.
    skill = F.expr(r"""skills IS NULL OR size(skills) <> size(array_distinct(skills))
        OR skills <> array_sort(skills) OR exists(skills, x ->
            x IS NULL OR x = '' OR x <> lower(x) OR x RLIKE r'^[ \t\r\n]|[ \t\r\n]$')""")
    # Порядок и знаки границ ловят перепутанные поля, отрицательные и непарсируемые суммы.
    bad_bounds = ((F.col("raw_from").isNotNull() & F.col("salary_from").isNull())
                  | (F.col("raw_to").isNotNull() & F.col("salary_to").isNull())
                  | (F.col("salary_from") <= 0) | (F.col("salary_to") <= 0)
                  | (F.col("salary_from") > F.col("salary_to")))
    bad_bounds = F.coalesce(bad_bounds, F.lit(False))
    # Курс обязателен для иностранной валюты, а gross нужен для выбора налогового правила.
    rate_or_gross = F.col("salary_supplied") & (F.col("fx_rate").isNull() | F.col("gross").isNull())
    # Диапазон относится к чистой сумме в RUB: ловит выбросы и ошибочные денежные единицы.
    salary_range = F.coalesce(~F.col("net_candidate").between(10000, 2000000), F.lit(False))

    checked = (prepared.withColumn("bad_required", required).withColumn("bad_publication", publication)
               .withColumn("bad_snapshot", snapshot).withColumn("bad_skills", skill)
               .withColumn("bad_bounds", bad_bounds).withColumn("bad_fx_or_gross", rate_or_gross)
               .withColumn("bad_net_range", salary_range).cache())
    checks = [c for c in checked.columns if c.startswith("bad_")]
    info = checked.agg(
        F.count("*").alias("selected"),
        F.count_distinct("vacancy_id").alias("distinct_ids"),
        F.count_if(F.size("skills") == 0).alias("empty_skills"),
        F.count_if("salary_supplied").alias("salary_supplied"),
        F.max(F.size("skills")).alias("max_skills"),
        F.count_if(F.col("snapshot_date").isNull()).alias("snapshot_missing_or_invalid"),
        F.count_if(F.col("snapshot_date") > F.current_date()).alias("snapshot_in_future"),
        F.count_if(F.col("snapshot_date") < F.col("published_at")).alias("snapshot_before_publication"),
        *[F.count_if(F.col(c)).alias(c) for c in checks],
    ).first().asDict()
    # Неповторяемый ID защищает зерно «одна вакансия»: дубль иначе удваивает вклад во все стеки.
    info["duplicate_valid_ids"] = (checked.where(F.col("vacancy_id").isNotNull()).count()
                                   - info["distinct_ids"])
    fatal = ("bad_required", "bad_publication", "bad_skills", "duplicate_valid_ids")
    if any(info[c] for c in fatal):
        raise ValueError(f"Структурные проверки DevOps не прошли: {info}")

    # Подозрительная дата снимка сохраняется как флаг: месяц берётся из корректной даты публикации.
    # Сомнительную зарплату убираем только из зарплатной выборки, сохраняя частоту вакансии.
    clean = (checked
             .withColumn("salary_quality", F.when(~F.col("salary_supplied"), "missing")
                         .when(F.col("bad_bounds"), "bounds")
                         .when(F.col("bad_fx_or_gross"), "fx_or_gross")
                         .when(F.col("bad_net_range"), "net_range").otherwise("ok"))
             .withColumn("salary_net_rub", F.when(F.col("salary_quality") == "ok", F.col("net_candidate")))
             .withColumn("salary_hw3", F.when(
                 (F.col("currency") == "RUB") & (F.col("gross") == F.lit(False))
                 & F.col("salary_nominal").isNotNull() & ~F.col("bad_bounds"),
                 F.col("salary_nominal").cast("decimal(18,2)")))
             .drop("raw_from", "raw_to", "key_skills", "net_candidate", *[c for c in checks if c != "bad_snapshot"]))
    (clean.writeTo(SILVER).using("iceberg").partitionedBy(months("published_at"))
     .tableProperty("format-version", "2").tableProperty("write.format.default", "parquet").create())
    checked.unpersist()
    persisted = spark.table(SILVER)
    info["rows_written"] = persisted.count()
    assert info["selected"] == info["rows_written"] == 6503
    info["salary_status"] = rows(persisted.groupBy("salary_quality").count().orderBy("salary_quality"))
    info["salary_modes"] = rows(persisted.where("salary_supplied").groupBy("currency", "gross")
                                .agg(F.count("*").alias("supplied"), F.count("salary_net_rub").alias("net_valid"),
                                     F.count("salary_hw3").alias("hw3_valid")).orderBy("currency", "gross"))
    info["partitions"] = rows(spark.sql(f"""
        SELECT partition.published_at_month AS month_number, record_count, file_count
        FROM {SILVER}.partitions ORDER BY month_number
    """))
    info["date_range"] = persisted.agg(F.min("published_at").alias("first"),
                                       F.max("published_at").alias("last")).first().asDict()
    info["median_salary"] = persisted.agg(F.median("salary_hw3").alias("hw3"),
                                          F.median("salary_net_rub").alias("net")).first().asDict()
    return info


def stacks(spark):
    # Индексы возрастают, поэтому перестановки одного сочетания не дублируют вакансию.
    first = spark.sql(f"""
        SELECT vacancy_id, salary_net_rub, salary_hw3, skills, posexplode(skills) AS (i, a)
        FROM {SILVER}
    """).withColumn("tail", F.expr("slice(skills, i + 2, size(skills) - i - 1)"))
    second = first.select("*", F.posexplode("tail").alias("j", "b"))
    third = second.withColumn("c", F.explode(F.expr("slice(tail, j + 2, size(tail) - j - 1)")))
    def keys(frame, *columns):
        return frame.select("salary_net_rub", "salary_hw3", F.array(*columns).alias("skills"))
    return keys(first, "a").unionByName(keys(second, "a", "b")).unionByName(keys(third, "a", "b", "c"))


def gold(spark, compare):
    print("Gold: точные медианы, тег hw3 и INSERT OVERWRITE", flush=True)
    multiset = stacks(spark)
    grouped = (multiset.groupBy("skills").agg(
        F.count("*").alias("vacancies"), F.count("salary_net_rub").alias("salary_n"),
        F.median("salary_net_rub").cast("decimal(18,3)").alias("median_exact"),
        F.count("salary_hw3").alias("hw3_salary_n"),
        F.median("salary_hw3").cast("decimal(18,3)").alias("hw3_median_exact"),
    ).withColumn("k", F.size("skills")).cache())
    def result(threshold):
        return grouped.select(
            "k", "skills", "vacancies", "salary_n",
            F.when(F.col("salary_n") >= threshold, F.col("median_exact")).alias("median_net_rub"),
            F.lit(threshold).alias("min_salary_n"),
        )

    (result(30).writeTo(GOLD).using("iceberg").tableProperty("format-version", "2")
     .tableProperty("write.format.default", "parquet").create())
    # Сначала сверяем уже записанную витрину с файлами ДЗ 3 и только после успеха ставим тег.
    compare(spark.table(GOLD), grouped)
    spark.sql(f"ALTER TABLE {GOLD} CREATE TAG {TAG}")
    result(10).createOrReplaceTempView("gold_threshold10")
    spark.sql(f"INSERT OVERWRITE {GOLD} SELECT * FROM gold_threshold10")
    grouped.unpersist()


def run(args):
    from verify import compare_homework, version_evidence
    source = args.csv.resolve()
    with source.open("rb") as stream:
        actual = hashlib.file_digest(stream, "sha256").hexdigest()
    if actual != SOURCE_SHA:
        raise ValueError(f"CSV отличается от исходного файла ДЗ 3. SHA-256={actual}")
    lake = args.lake.resolve()
    lake.mkdir(parents=True, exist_ok=False)
    evidence = args.evidence.resolve()
    evidence.mkdir(parents=True, exist_ok=True)
    spark = make_spark(lake, args.jars, args.master)
    try:
        for namespace in ("bronze", "silver", "gold"):
            spark.sql(f"CREATE NAMESPACE {SQL_CATALOG}.{namespace}")
        dump(evidence / "bronze.json", {"sha256": actual, **bronze(spark, source)})
        dump(evidence / "silver.json", silver(spark, PROJECT / "reference" / "cbr_rates.csv"))
        gold(spark, lambda old, grouped: compare_homework(spark, old, grouped, args.reference, evidence))
        version_evidence(spark, lake, evidence, include_bronze=True)
    finally:
        spark.stop()


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--csv", type=Path, required=True)
    parser.add_argument("--lake", type=Path, required=True, help="Новая локальная директория каталога")
    parser.add_argument("--reference", type=Path, default=PROJECT / "reference" / "hw3",
                        help="Папка с эталонными результатами ДЗ 3")
    parser.add_argument("--evidence", type=Path, required=True)
    parser.add_argument("--jars", type=Path, default=PROJECT / ".jars")
    parser.add_argument("--master", default="local[4]")
    run(parser.parse_args())
