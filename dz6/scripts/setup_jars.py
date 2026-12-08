"""Загрузка закреплённых JDBC и Iceberg JAR из Maven Central."""
import hashlib
from pathlib import Path
from urllib.request import urlretrieve

BASE = "https://repo.maven.apache.org/maven2/"
ARTIFACTS = {
    "org/apache/iceberg/iceberg-spark-runtime-4.0_2.13/1.10.1/iceberg-spark-runtime-4.0_2.13-1.10.1.jar":
        "2192a0881ed0f5773b5a83a8820d2b0b2069beec203028643a1c338551007f09",
    "org/xerial/sqlite-jdbc/3.49.1.0/sqlite-jdbc-3.49.1.0.jar":
        "5c8609d2ca341deb8c6f71778974b5ba4995c7d32d7c7c89d9392a3e72c39291",
}


def sha256(path):
    with path.open("rb") as file:
        return hashlib.file_digest(file, "sha256").hexdigest()


def setup():
    jar_dir = Path(__file__).resolve().parents[1] / ".jars"
    jar_dir.mkdir(exist_ok=True)
    for artifact, expected in ARTIFACTS.items():
        dest = jar_dir / Path(artifact).name
        if not dest.is_file() or sha256(dest) != expected:
            temp = dest.with_suffix(".download")
            try:
                urlretrieve(BASE + artifact, temp)
                if sha256(temp) != expected:
                    raise ValueError(f"Контрольная сумма JAR не совпала: {dest.name}")
                temp.replace(dest)
            finally:
                temp.unlink(missing_ok=True)
        print(dest)


if __name__ == "__main__":
    setup()
