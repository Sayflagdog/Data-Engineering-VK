#!/usr/bin/env bash
set -euo pipefail
root=$(cd "$(dirname "$0")/.." && pwd)
runtime=${ZK_RUNTIME_DIR:-"$root/.runtime"}
mkdir -p "$runtime"
cd "$runtime"

name=apache-zookeeper-3.9.6-bin
source=https://archive.apache.org/dist/zookeeper/zookeeper-3.9.6
for file in "$name.tar.gz" "$name.tar.gz.sha512"; do
  if [[ ! -s "$file" ]]; then
    curl -fLS --retry 2 "$source/$file" -o "$file.part"
    mv "$file.part" "$file"
  fi
done

python3 - "$name" <<'PY'
import hashlib
from pathlib import Path
import re
import sys

archive = Path(sys.argv[1] + ".tar.gz")
checksum = Path(str(archive) + ".sha512").read_text()
expected = re.search(r"[0-9a-fA-F]{128}", checksum).group().lower()
with archive.open("rb") as stream:
    actual = hashlib.file_digest(stream, "sha512").hexdigest()
if actual != expected:
    raise SystemExit(f"SHA-512 mismatch for {archive}")
print(f"SHA-512 verified: {actual}  {archive}")
PY
for member in zk1 zk2 zk3; do
  mkdir -p "$member"
  tar -xzf "$name.tar.gz" -C "$member"
  printf 'Распаковано: %s/%s\n' "$member" "$name"
done
