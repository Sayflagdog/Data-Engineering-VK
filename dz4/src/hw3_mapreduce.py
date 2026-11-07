"""Алгоритм ДЗ № 3, вариант 11, адаптированный для локального входа."""

import csv
import hashlib
import itertools
import json
import re
from collections import Counter

PATTERN = r"(^|[^a-zа-яё0-9])(dev[ -]*ops|дев[ -]*опс)([^a-zа-яё0-9]|$)"
SOURCE_SHA256 = "303db922b541e4440906f5a7e8be32fb55e8808f950ffddb8c272f1548212a65"
CAP = 30
CHUNK_ROWS = 1000


def selected(row):
    return row.get("role", "").strip() == "DevOps-инженер" or bool(
        re.search(PATTERN, row.get("name", "").lower())
    )


def skills(value):
    return sorted({s.strip(" \t\r\n").lower() for s in (value or "").split(";") if s.strip(" \t\r\n")})


def map_chunk(rows):
    counters = [Counter(), Counter(), Counter()]
    for row in rows:
        for k, counter in enumerate(counters, start=1):
            counter.update(itertools.combinations(row[:CAP], k))
    return counters


def save_counts(path, counters):
    with path.open("w", encoding="utf-8-sig", newline="") as stream:
        writer = csv.writer(stream)
        writer.writerow(("k", "skills", "frequency"))
        for k, counter in enumerate(counters, start=1):
            for key, frequency in sorted(counter.items()):
                writer.writerow((k, json.dumps(key, ensure_ascii=False), frequency))


def sha256(path):
    with path.open("rb") as stream:
        return hashlib.file_digest(stream, "sha256").hexdigest()
