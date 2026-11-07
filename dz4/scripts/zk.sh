#!/usr/bin/env bash
set -euo pipefail
root=$(cd "$(dirname "$0")/.." && pwd)
runtime=${ZK_RUNTIME_DIR:-"$root/.runtime"}
dist=apache-zookeeper-3.9.6-bin
if [[ ! -d "$runtime/zk1/$dist" ]]; then
  echo 'Run scripts/fetch-zookeeper.sh first.' >&2
  exit 2
fi
runtime=$(cd "$runtime" && pwd)
cd "$runtime"

if [[ ${1:-} == cli ]]; then
  shift
  export ZOO_LOG_DIR="$runtime"
  export JDK_JAVA_OPTIONS="${JDK_JAVA_OPTIONS:-} -Duser.home=."
  exec "$runtime/zk1/$dist/bin/zkCli.sh" "$@"
fi

case "${1:-}" in
  start|start-foreground|stop|status) ;;
  *) echo "Usage: $0 {start|start-foreground|stop|status} [1|2|3] or cli [zkCli arguments]" >&2; exit 2 ;;
esac
action=$1
case "${2:-all}" in
  all) members=(1 2 3) ;;
  1|2|3) members=("$2") ;;
  *) echo "Invalid member: $2" >&2; exit 2 ;;
esac

if [[ "$action" == start-foreground && ${#members[@]} -ne 1 ]]; then
  echo 'Specify one member for start-foreground.' >&2
  exit 2
fi
export JMXDISABLE=true

rc=0
for id in "${members[@]}"; do
  name=zk$id
  member="$runtime/$name"
  config="$root/conf/$name/zoo.cfg"
  bin="$member/$dist/bin"
  mkdir -p "$member/data" "$member/logs"
  cp "$root/conf/$name/myid" "$member/data/myid"
  printf '\n[%s]\n' "$name"
  export ZOO_LOG_DIR="$member/logs" ZOOPIDFILE="$member/server.pid"
  if [[ "$action" == start-foreground ]]; then
    exec "$bin/zkServer.sh" "$action" "$config"
  fi
  "$bin/zkServer.sh" "$action" "$config" || rc=1
done
exit "$rc"
