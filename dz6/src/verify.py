"""Сверка с файлами ДЗ 3 и проверка двух сохранённых версий Iceberg."""
import argparse
import csv
from pathlib import Path

from pyspark.sql import Window, functions as F

from lakehouse import BRONZE, CATALOG, GOLD, PROJECT, SILVER, TAG, dump, make_spark, rows


def top10(frame, *ordering):
    rank = Window.partitionBy("k").orderBy(*ordering, "skills")
    return frame.withColumn("rank", F.row_number().over(rank)).where("rank <= 10").orderBy("k", "rank")


def csv_out(path, entries):
    with path.open("w", newline="", encoding="utf-8-sig") as file:
        csv_writer = csv.DictWriter(file, entries[0].keys())
        csv_writer.writeheader()
        csv_writer.writerows(entries)


def compare_homework(spark, old, computed, ref, evidence):
    frequency_file = ref / "mapreduce_cap30_run1.csv"
    if not frequency_file.is_file():
        frequency_file = frequency_file.with_suffix(".csv.gz")
    hw3 = spark.read.options(header=True, mode="FAILFAST", escape='"').schema(
        "k int, skills string, frequency long").csv(str(frequency_file.resolve()))
    hw3 = hw3.select("k", F.from_json("skills", "array<string>").alias("skills"),
                     F.col("frequency").alias("hw3_vacancies"))
    old = old.join(computed.select("k", "skills", "hw3_salary_n", "hw3_median_exact"), ["k", "skills"])

    # Полное внешнее соединение проверяет пропущенные и лишние ключи, частоту и топ-10.
    comparison = old.join(hw3, ["k", "skills"], "full").cache()
    mismatch = comparison.where(~F.col("vacancies").eqNullSafe(F.col("hw3_vacancies"))).count()
    assert mismatch == 0, f"Расхождения частот с ДЗ 3: {mismatch}"
    top = rows(top10(comparison, F.desc("vacancies")))
    old_top = rows(top10(hw3, F.desc("hw3_vacancies")))
    assert [(r["k"], r["skills"]) for r in top] == [(r["k"], r["skills"]) for r in old_top]
    csv_out(evidence / "top10_frequency_comparison.csv", top)

    # Дополнительная сверка с сохранённым DuckDB-результатом: все опубликованные пары и тройки.
    pay = (spark.read.options(header=True, mode="FAILFAST", escape='"')
           .csv(str((ref / "salary_all_supported.csv").resolve()))
           .select(F.col("k").cast("int"), F.col("skills").alias("label"),
                   F.col("n_pay").cast("long").alias("n_ref"),
                   F.col("median_rub_net").cast("decimal(18,3)").alias("median_ref")))
    bridge = computed.withColumn("label", F.concat_ws(" + ", "skills"))
    checked = (pay.join(bridge, ["k", "label"], "left")
               .select("k", "skills", "n_ref", "hw3_salary_n", "median_ref", "hw3_median_exact",
                       "salary_n", "median_exact").cache())
    assert checked.count() == pay.count() == 1285
    assert checked.where(~F.col("n_ref").eqNullSafe(F.col("hw3_salary_n"))
                         | ~F.col("median_ref").eqNullSafe(F.col("hw3_median_exact"))).count() == 0
    csv_out(evidence / "salary_reference_comparison.csv", rows(checked.orderBy("k", "skills")))
    by_k = rows(comparison.groupBy("k").agg(
        F.count("*").alias("stacks"), F.sum("vacancies").alias("occurrences")).orderBy("k"))
    pay_by_k = rows(checked.groupBy("k").count().orderBy("k"))
    top_by_k = rows(top10(comparison, F.desc("vacancies")).groupBy("k").agg(
        F.count("*").alias("top"),
        F.count_if(~F.col("median_net_rub").eqNullSafe(
            F.when(F.col("hw3_salary_n") >= 30, F.col("hw3_median_exact")))).alias("top30_median_differences"),
        F.count_if(F.col("hw3_salary_n") < 30).alias("top_below_30_under_hw3_rule"),
    ).orderBy("k"))
    dump(evidence / "homework3_comparison.json", {
        "frequency_files": [frequency_file.name],
        "salary_files": ["salary_all_supported.csv"],
        "frequency_mismatches": mismatch, "top_rank_mismatches": 0, "salary_legacy_mismatches": 0,
        "frequency_by_k": by_k, "legacy_medians_checked_by_k": pay_by_k, "top_comparison": top_by_k,
    })
    comparison.unpersist()
    checked.unpersist()


def independent_read(lake, old_id, new_id, include_bronze):
    from pyiceberg.catalog import load_catalog
    from pyiceberg.expressions import IsNull

    catalog = load_catalog("lake", type="sql", uri=f"sqlite:///{lake / CATALOG}",
                           init_catalog_tables="false")
    if include_bronze:
        bronze_table = catalog.load_table("bronze.vacancies_raw")
        assert bronze_table.scan().count() == 229388
        assert {str(f.field_type) for f in bronze_table.schema().fields} == {"string"}
    silver = catalog.load_table("silver.vacancies_devops")
    assert str(silver.spec().fields[0].transform) == "month"
    assert silver.scan(selected_fields=("vacancy_id", "published_at")).to_arrow().num_rows == 6503
    table = catalog.load_table("gold.skill_salary")
    assert table.metadata.refs[TAG].snapshot_id == old_id
    assert table.current_snapshot().snapshot_id == new_id
    verification = {"silver_rows": 6503, "silver_partition_transform": "month",
                    "catalog_client": "PyIceberg", "refs": {}}
    for ref, sid, expected in ((TAG, old_id, 30), ("main", new_id, 10)):
        scan = table.scan(snapshot_id=sid)
        read = scan.to_arrow()
        assert set(read["min_salary_n"].to_pylist()) == {expected}
        assert table.scan(snapshot_id=sid, row_filter=IsNull("median_net_rub")).count() == (
            read["median_net_rub"].null_count)
        verification["refs"][ref] = {
            "snapshot_id": sid, "rows": read.num_rows,
            "non_null_medians": read.num_rows - read["median_net_rub"].null_count,
        }
    if include_bronze:
        verification["bronze_rows"] = 229388
    return verification


def version_evidence(spark, lake, evidence, include_bronze):
    evidence.mkdir(parents=True, exist_ok=True)
    old_sql = f"SELECT * FROM {GOLD} VERSION AS OF '{TAG}'"
    old = spark.sql(old_sql)
    current = spark.table(GOLD)
    compared = (old.alias("a").join(current.alias("b"), ["k", "skills"], "full")
                .select("k", "skills", F.col("a.vacancies").alias("old_vacancies"),
                        F.col("b.vacancies").alias("new_vacancies"),
                        F.col("a.salary_n").alias("old_salary_n"), F.col("b.salary_n").alias("new_salary_n"),
                        F.col("a.median_net_rub").alias("old_median"),
                        F.col("b.median_net_rub").alias("new_median")).cache())
    stable_keys = (F.col("old_vacancies").eqNullSafe(F.col("new_vacancies"))
                   & F.col("old_salary_n").eqNullSafe(F.col("new_salary_n"))
                   & F.col("old_vacancies").isNotNull())
    assert compared.where(~stable_keys).count() == 0
    assert compared.where(F.col("old_median").isNotNull() &
                          ~F.col("old_median").eqNullSafe(F.col("new_median"))).count() == 0
    assert compared.where(
        (F.col("old_median").isNotNull() != (F.col("old_salary_n") >= 30))
        | (F.col("new_median").isNotNull() != (F.col("new_salary_n") >= 10))
    ).count() == 0
    diff = compared.groupBy("k").agg(
        F.count("*").alias("stacks"), F.count("old_median").alias("medians_hw3"),
        F.count("new_median").alias("medians_main"),
        F.count_if(F.col("old_median").isNull() & F.col("new_median").isNotNull()).alias("added"),
    ).orderBy("k")
    refs_sql = f"SELECT name, type, snapshot_id FROM {GOLD}.refs ORDER BY name"
    snapshots_sql = (f"SELECT CAST(committed_at AS STRING) AS committed_at_utc, snapshot_id, parent_id, operation "
                     f"FROM {GOLD}.snapshots ORDER BY committed_at")
    history_sql = (f"SELECT CAST(made_current_at AS STRING) AS made_current_at_utc, "
                   f"snapshot_id, parent_id, is_current_ancestor FROM {GOLD}.history ORDER BY made_current_at")
    refs = rows(spark.sql(refs_sql))
    snapshots = rows(spark.sql(snapshots_sql))
    ids = {x["name"]: x["snapshot_id"] for x in refs}
    assert [s["snapshot_id"] for s in snapshots] == [ids[TAG], ids["main"]]
    assert snapshots[1]["operation"] == "overwrite" and snapshots[1]["parent_id"] == ids[TAG]
    verification = independent_read(lake, ids[TAG], ids["main"], include_bronze)
    evidence_data = {"spark": spark.version, "refs": refs, "snapshots": snapshots,
                     "history": rows(spark.sql(history_sql)), "by_size": rows(diff),
                     "pyiceberg": verification, "missing_or_changed_counts": 0,
                     "changed_old_medians": 0, "threshold_violations": 0}
    dump(evidence / "versions.json", evidence_data)
    sample = compared.where(F.col("old_median").isNull() & F.col("new_median").isNotNull())
    examples = top10(sample, F.desc("new_salary_n"))
    csv_out(evidence / "new_medians_examples.csv", rows(examples))
    for label, frame in ((TAG, old), ("main", current)):
        csv_out(evidence / f"top10_median_{label}.csv",
                rows(top10(frame.where("median_net_rub IS NOT NULL"), F.desc("median_net_rub"),
                           F.desc("salary_n"))))
    with (evidence / "spark_sql.txt").open("w", encoding="utf-8") as file:
        for query in (
            snapshots_sql, history_sql, refs_sql,
            f"SELECT min_salary_n, count(*) AS stacks, count(median_net_rub) AS medians "
            f"FROM ({old_sql}) GROUP BY min_salary_n",
            f"SELECT min_salary_n, count(*) AS stacks, count(median_net_rub) AS medians "
            f"FROM {GOLD} GROUP BY min_salary_n",
            f"""SELECT 'hw3' AS version, vacancies, salary_n, median_net_rub
                FROM ({old_sql}) WHERE k = 1 AND element_at(skills, 1) = 'centos'
                UNION ALL SELECT 'main', vacancies, salary_n, median_net_rub
                FROM {GOLD} WHERE k = 1 AND element_at(skills, 1) = 'centos'""",
        ):
            print(query, file=file)
            print(spark.sql(query)._jdf.showString(20, 0, False), file=file)
        print("Сравнение версий по размеру стека", file=file)
        print(diff._jdf.showString(20, 0, False), file=file)
        if include_bronze:
            print(BRONZE, file=file)
            print(spark.table(BRONZE)._jdf.schema().treeString(), file=file)
        print(f"SHOW CREATE TABLE {SILVER}", file=file)
        print(spark.sql(f"SHOW CREATE TABLE {SILVER}").first()[0], file=file)
        print(f"SELECT * FROM {SILVER}.partitions", file=file)
        print(spark.sql(f"SELECT partition, record_count, file_count FROM {SILVER}.partitions "
                        f"ORDER BY partition.published_at_month")._jdf.showString(20, 0, False), file=file)
    compared.unpersist()
    print(evidence_data, flush=True)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--lake", type=Path, required=True)
    parser.add_argument("--evidence", type=Path, required=True)
    parser.add_argument("--jars", type=Path, default=PROJECT / ".jars")
    parser.add_argument("--include-bronze", action="store_true")
    args = parser.parse_args()
    session = make_spark(args.lake.resolve(), args.jars)
    try:
        version_evidence(session, args.lake.resolve(), args.evidence.resolve(), args.include_bronze)
    finally:
        session.stop()
