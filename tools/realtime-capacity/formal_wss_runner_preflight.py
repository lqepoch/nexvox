"""Passive, bounded diagnostics; never opens a workload socket.
有界的被动诊断，不打开任何负载套接字。
"""
import errno
import ipaddress
import json
import os
import re
import resource
import stat
import subprocess
import sys

LIMIT = 65536


class Incomplete(Exception):
    pass


def require(condition, reason):
    if not condition:
        raise Incomplete(reason)


def read(path):
    with open(path, encoding="ascii") as source:
        value = source.read(LIMIT + 1)
    require(len(value) <= LIMIT, "bounded_read")
    return value


def number(raw):
    require(re.fullmatch(r"[0-9]{1,19}", raw) is not None, "integer")
    return int(raw)


def ip(*args):
    with subprocess.Popen(
        ["/usr/bin/timeout", "--kill-after=1s", "2s", "/usr/sbin/ip", "-j", *args],
        stdin=subprocess.DEVNULL, stdout=subprocess.PIPE, stderr=subprocess.DEVNULL,
    ) as child:
        value = child.stdout.read(LIMIT + 1)
        if len(value) > LIMIT:
            child.kill()
        require(child.wait(timeout=2) == 0 and len(value) <= LIMIT, "net_query")
    rows = json.loads(value)
    require(isinstance(rows, list) and len(rows) <= 64, "net_query")
    return rows


def namespace(outer):
    inner = os.readlink("/proc/self/ns/net")
    require(re.fullmatch(r"net:\[[0-9]+\]", outer) and outer != inner, "network_namespace")
    require(os.getuid() == os.geteuid() != 0 and os.getgid() == os.getegid() != 0
            and not os.getgroups(), "uid_groups")
    status = dict(line.split(":", 1) for line in read("/proc/self/status").splitlines() if ":" in line)
    require(status.get("NoNewPrivs", "").strip() == "1"
            and all(re.fullmatch(r"0+", status.get(field, "").strip())
                    for field in ("CapInh", "CapPrm", "CapEff", "CapBnd", "CapAmb")), "privilege")
    require(set(os.environ) == {"LC_ALL"} and os.environ["LC_ALL"] == "C", "ambient_env")
    inherited = os.listdir("/proc/self/fd")
    require(len(inherited) <= 4, "inherited_descriptors")
    vanished = 0
    for fd in inherited:
        descriptor = number(fd)
        try:
            mode = os.fstat(descriptor).st_mode
        except OSError as exc:
            # Only listdir's single ephemeral directory descriptor may vanish.
            # 仅允许 listdir 使用的一个临时目录描述符消失。
            require(exc.errno == errno.EBADF and descriptor > 2 and vanished == 0,
                    "inherited_descriptors")
            vanished += 1
            continue
        require(number(fd) <= 2 and (stat.S_ISFIFO(mode) or stat.S_ISCHR(mode) or stat.S_ISREG(mode)),
                "inherited_descriptors")
    links = ip("address", "show")
    require(len(links) == 1 and links[0].get("ifname") == "lo"
            and "LOOPBACK" in links[0].get("flags", []) and "UP" in links[0].get("flags", []), "loopback_link")
    addresses = {item["local"] for item in links[0]["addr_info"]}
    require(addresses == {"127.0.0.1", "::1"}, "loopback_addresses")
    for family in ("-4", "-6"):
        for row in ip(family, "route", "show", "table", "all"):
            dst = row.get("dst", "")
            require(row.get("dev") == "lo" and "gateway" not in row and "via" not in row
                    and dst != "default", "nonlocal_route")
            sub = ipaddress.ip_network(dst, strict=False)
            if row.get("type") == "broadcast" and family == "-4":
                require(sub.subnet_of(ipaddress.ip_network("127.0.0.0/8")), "nonlocal_route")
            else:
                require(sub.network_address.is_loopback and sub.broadcast_address.is_loopback, "nonlocal_route")


def hierarchy(mountinfo, membership):
    mounts = []
    for line in mountinfo.splitlines():
        fields = line.split()
        if "-" in fields and fields[fields.index("-") + 1] == "cgroup2":
            mounts.append((fields[3], fields[4]))
    require(mounts == [("/", "/sys/fs/cgroup")], "cgroup_mount_root")
    rows = membership.splitlines()
    require(len(rows) == 1 and rows[0].startswith("0::/"), "cgroup_membership")
    path = rows[0][3:]
    require(len(path) <= 4096, "cgroup_membership")
    parts = [] if path == "/" else path[1:].split("/")
    require(len(parts) <= 32 and all(re.fullmatch(r"[a-zA-Z0-9_.:@-]{1,255}", part)
                                     and part not in {".", ".."} for part in parts), "cgroup_membership")
    return ["/sys/fs/cgroup" + ("/" + "/".join(parts[:n]) if n else "")
            for n in range(len(parts) + 1)]


def scalar(raw, maximum=False):
    return "unlimited" if maximum and raw == "max" else number(raw)


def slots(raw, maximum):
    found = set()
    if not raw:
        return found
    for chunk in raw.split(","):
        bounds = chunk.split("-")
        require(len(bounds) <= 2, "range")
        first, last = number(bounds[0]), number(bounds[-1])
        require(first <= last <= maximum and len(found) <= maximum + 1, "range")
        for bit in range(first, last + 1):
            require(bit not in found, "range_overlap")
            found.add(bit)
    return found


def controllers(paths):
    outcome = []
    for level, path in enumerate(paths):
        row = {}
        for name in ("memory.max", "memory.high", "memory.current", "pids.max",
                     "pids.current", "cpu.max", "cpuset.cpus.effective"):
            try:
                v = read(path + "/" + name).strip()
            except FileNotFoundError:
                require(level == 0 and name in {"memory.max", "memory.high", "memory.current", "pids.max", "pids.current", "cpu.max"},
                        "missing_cgroup_controller")
                row[name] = "not_applicable_at_visible_root"
                continue
            if name == "cpu.max":
                f = v.split()
                require(len(f) == 2 and number(f[1]) > 0, "cpu_period")
                row[name] = {"quota": scalar(f[0], True), "period": number(f[1])}
            elif name == "cpuset.cpus.effective":
                count = len(slots(v, 8191))
                require(count > 0, "effective_cpus")
                row[name] = count
            else:
                row[name] = scalar(v, not name.endswith(".current"))
        outcome.append(row)
    return outcome


def passive(outer):
    namespace(outer)
    # Root identity is scoped to this visible cgroup namespace; no hidden-ancestor claim.
    # 根身份仅限于当前可见的控制组命名空间；不推断隐藏祖先。
    paths = hierarchy(read("/proc/self/mountinfo"), read("/proc/self/cgroup"))
    require(os.readlink("/proc/self/ns/cgroup") == os.readlink("/proc/1/ns/cgroup"),
            "cgroup_namespace_differs_from_init")
    rows = controllers(paths)
    soft, _ = resource.getrlimit(resource.RLIMIT_NOFILE)
    ports = read("/proc/sys/net/ipv4/ip_local_port_range").split()
    require(len(ports) == 2, "port_range")
    first, last = map(number, ports)
    require(0 < first <= last <= 65535, "port_range")
    reserved = slots(read("/proc/sys/net/ipv4/ip_local_reserved_ports").strip(), 65535)
    print(json.dumps({"status": "observed_visible_hierarchy", "scope": "passive_only",
                      "hidden_ancestor_attestation": "not_established",
                      "network": "distinct_loopback_only", "cgroup_levels_root_first": rows,
                      "fd_soft": "unlimited" if soft == resource.RLIM_INFINITY else soft,
                      "ephemeral_range": [first, last],
                      "ephemeral_reserved_in_range": sum(first <= port <= last for port in reserved)},
                     sort_keys=True))


if __name__ == "__main__":
    try:
        require(len(sys.argv) == 2, "invocation")
        passive(sys.argv[1])
    except Incomplete as exc:
        print(json.dumps({"status": "incomplete", "reason": str(exc)}))
        sys.exit(1)
    except (OSError, ValueError, KeyError, IndexError, TypeError, subprocess.SubprocessError):
        print('{"status":"incomplete","reason":"missing_or_unreadable_observation"}')
        sys.exit(1)
