"""Attest one empty network namespace and execute its one owned test arm.
检查一个空网络命名空间并执行其中唯一的受控试验。
"""
import errno
import ipaddress
import json
import os
from pathlib import Path
import stat
import subprocess
import sys


def holds(condition):
    if not condition:
        raise RuntimeError("owned namespace qualification failed")


def ip(*args):
    return json.loads(subprocess.check_output(
        ["/usr/sbin/ip", "-j", *args], stdin=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL, close_fds=True))


def fds_are_owned():
    seen = set()
    closed_enum = []
    for name in os.listdir("/proc/self/fd"):
        number = int(name)
        try:
            mode = os.fstat(number).st_mode
        except OSError as exc:
            if exc.errno == errno.EBADF and number > 2:
                closed_enum.append(number)
                continue  # /proc enumeration descriptor already closed.
            raise
        holds(number in {0, 1, 2} and not stat.S_ISSOCK(mode))
        seen.add(number)
    holds(seen == {0, 1, 2} and len(closed_enum) == 1)


def network_is_empty(host_ns):
    holds(os.readlink("/proc/self/ns/net") != host_ns)
    links = ip("link", "show")
    holds(len(links) == 1 and links[0]["ifname"] == "lo")
    holds("UP" in links[0]["flags"] and "LOOPBACK" in links[0]["flags"])
    families = [
        ("-4", "inet", "127.0.0.1/8", "127.0.0.0/8"),
        ("-6", "inet6", "::1/128", "::1/128"),
    ]
    for proto, family, addr, subnet in families:
        interfaces = ip(proto, "addr", "show", "dev", "lo")
        holds(len(interfaces) == 1 and interfaces[0]["ifname"] == "lo")
        addresses = interfaces[0]["addr_info"]
        holds(len(addresses) == 1 and addresses[0]["family"] == family)
        info = addresses[0]
        holds(info["scope"] == "host" and
              ipaddress.ip_interface(f'{info["local"]}/{info["prefixlen"]}') == ipaddress.ip_interface(addr))
        loopback = ipaddress.ip_network(subnet)
        routes = ip(proto, "route", "show", "table", "all")
        holds(bool(routes))
        for route in routes:
            holds(route.get("dev") == "lo" and route.get("type") in {"local", "broadcast"}
                  and route.get("table") == "local"
                  and not {"gateway", "via", "nexthops", "nhid", "encap", "from"}.intersection(route)
                  and ipaddress.ip_network(route.get("dst", "default")).subnet_of(loopback))
    for name in ("tcp", "tcp6", "udp", "udp6", "unix"):
        holds(len(Path(f"/proc/net/{name}").read_text().splitlines()) == 1)
    fds_are_owned()


def main():
    root, arm, uid, gid, host_ns = sys.argv[1:]
    holds(arm in {"stock", "parent", "head"} and uid.isdecimal() and gid.isdecimal())
    holds(os.getpid() == 1 and int(uid) > 0 and os.geteuid() == 0)
    holds(os.readlink("/proc/self/ns/net") != host_ns)
    links = ip("link", "show")
    holds(len(links) == 1 and links[0]["ifname"] == "lo")
    subprocess.run(["/usr/sbin/ip", "link", "set", "dev", "lo", "up"],
                   stdin=subprocess.DEVNULL, stderr=subprocess.DEVNULL,
                   check=True, close_fds=True)
    network_is_empty(host_ns)

    scratch = Path(root) / arm
    binary = Path(root) / f"{arm}.test"
    valkey = Path(root) / "valkey-server"
    for executable in (binary, valkey):
        meta = executable.lstat()
        holds(stat.S_ISREG(meta.st_mode) and meta.st_uid == int(uid)
              and not meta.st_mode & 0o022)
    os.environ.clear()
    env = {
        "PATH": "/usr/bin:/bin", "LC_ALL": "C", "HOME": str(scratch),
        "TMPDIR": str(scratch), "GOMAXPROCS": "2",
        "NEXVOX_VALKEY_TLS_CLUSTER_SERVER": str(valkey),
        "NEXVOX_VALKEY_RETAINED_DIAGNOSTIC": "1",
    }
    os.execve("/usr/bin/setpriv", [
        "/usr/bin/setpriv", "--no-new-privs", "--bounding-set=-all",
        "--inh-caps=-all", "--ambient-caps=-all", "--clear-groups",
        "--reuid", uid, "--regid", gid, "--",
        "/usr/bin/python3", "-I", "-S", __file__, "child", root, arm, uid, gid, host_ns,
    ], env)


def child():
    root, arm, uid, gid, host_ns = sys.argv[2:]
    holds(os.readlink("/proc/self/ns/net") != host_ns)
    status = dict(line.split(":", 1) for line in Path("/proc/self/status").read_text().splitlines())
    holds(os.getpid() == 1 and os.geteuid() == int(uid) and os.getegid() == int(gid))
    holds(status["NoNewPrivs"].strip() == "1")
    holds(all(int(status[key], 16) == 0 for key in ("CapPrm", "CapEff", "CapInh", "CapAmb", "CapBnd")))
    os.chdir(Path(root) / arm)
    network_is_empty(host_ns)
    binary = str(Path(root) / f"{arm}.test")
    print(f"qualification=owned_lo_only arm={arm}", flush=True)
    os.execve(binary, [
        binary, "-test.v", "-test.run=^TestLocalValkeyTLSClusterRetainedHandoffDiagnostic$",
        "-test.count=1", "-test.timeout=90s",
    ], dict(os.environ))


if __name__ == "__main__":
    try:
        if len(sys.argv) > 1 and sys.argv[1] == "child":
            child()
        else:
            main()
    except (OSError, ValueError, RuntimeError, subprocess.SubprocessError):
        raise SystemExit(125) from None
