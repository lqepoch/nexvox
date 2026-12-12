#!/bin/bash
# Only this anchored hosted job owns the namespace and disposable child processes.
# 仅本次受控托管作业拥有命名空间和一次性子进程。
set -euo pipefail
umask 077
[[ $# == 1 && "$1" == /* && -d "$1" ]]
root=$1
script=$(cd -- "$(dirname -- "$0")" && pwd)
cd "$root"
sha256sum --check --status executables.sha256
host_ns=$(readlink /proc/self/ns/net)
uid=$(id -u)
gid=$(id -g)
[[ "$uid" != 0 ]]
status=0

for arm in stock parent head; do
  mkdir -m 700 "$root/$arm"
  result="$root/$arm/output"
  # Supervisor needs network setup inside each fresh namespace only; the test
  # child runs as the ordinary runner UID/GID with no capabilities.
  # 管理进程只在新命名空间内配置网络；测试以普通用户运行且无特权。
  set +e
  (
    ulimit -f 2048
    sudo -n /usr/bin/unshare --net --pid --fork --kill-child -- \
      /usr/bin/env -i PATH=/usr/bin:/bin LC_ALL=C /usr/bin/python3 -I -S \
      "$script/namespace.py" "$root" "$arm" "$uid" "$gid" "$host_ns"
  ) </dev/null >"$result" 2>&1
  returned=$?
  set -e
  if ! grep -Fxq "qualification=owned_lo_only arm=$arm" "$result"; then
    printf 'arm=%s outcome=held_missing_isolation exit=%s\n' "$arm" "$returned"
    exit 1
  fi
  # Only archival fixed-schema evidence leaves the job, never raw child logs.
  # 作业只输出固定结构的证据，不发布子进程原始日志。
  printf 'arm=%s workload_exit=%s\n' "$arm" "$returned"
  awk '/^qualification=owned_lo_only arm=(stock|parent|head)$/ {print}
    /^    cluster_retained_test\.go:[0-9]+: (arm|topology|sample)=[a-z0-9_=-]+( [a-z0-9_=-]+)*$/ && count++ < 24 {print}' "$result"
  if (( returned == 0 )); then
    # A green process without every expected exact row is missing evidence.
    # 进程成功但缺少任一确切记录，不能视为证据充分。
    for name in moved_old_before control_old_before moved_old_after control_old_after \
        moved_retained_fresh control_retained_fresh moved_fresh_host control_fresh_host; do
      if [[ $(grep -Ec "^    cluster_retained_test\.go:[0-9]+: arm=$name data_and_terminal=exact$" "$result") != 1 ]]; then
        printf 'arm=%s outcome=missing_expected_witness\n' "$arm"
        returned=125
        break
      fi
    done
    if (( returned == 0 )) && ! grep -Eq '^    cluster_retained_test\.go:[0-9]+: topology=all_owned_peers_agree moved_slot=[0-9]+ control_slot=[0-9]+$' "$result"; then
      printf 'arm=%s outcome=missing_topology_witness\n' "$arm"
      returned=125
    fi
  fi
  if (( returned == 0 )); then
    printf 'arm=%s outcome=exact_witnesses\n' "$arm"
  else
    printf 'arm=%s outcome=failed_or_incomplete_first_workload\n' "$arm"
  fi
  if (( returned != 0 )); then status=1; fi
done
exit "$status"
