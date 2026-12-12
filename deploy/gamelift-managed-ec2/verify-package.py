"""Verify an owned offline archive and exercise its extracted local binary."""

import base64
import hashlib
import http.client
import json
import os
from pathlib import Path
import re
import signal
import subprocess
import sys
import tarfile
import time


def check(condition):
    if not condition:
        raise ValueError("offline package verification failed")


def file_bytes(file, limit):
    with file.open("rb") as stream:
        return stream.read(limit)


def verify_build_info(work):
    raw = file_bytes(work / "buildinfo.json", 128 * 1024)
    info = json.loads(raw)
    check(info["GoVersion"] == "go1.27.5")
    check(info["Path"] == "github.com/lqepoch/nexvox/cmd/nexvox")
    check(info["Main"] == {"Path": "github.com/lqepoch/nexvox", "Version": "(devel)"})
    check(all("Replace" not in dep for dep in info["Deps"]))
    settings = info["Settings"]
    check(len(settings) == 7 and {item["Key"]: item["Value"] for item in settings} == {
        "-buildmode": "exe", "-compiler": "gc", "-trimpath": "true",
        "CGO_ENABLED": "0", "GOARCH": "amd64", "GOOS": "linux", "GOAMD64": "v1",
    })



def verify(archive, work, commit, tree, digest):
    verify_build_info(work)
    extracted = work / "extracted"
    extracted.mkdir(mode=0o700)
    # Only the two known regular files are read; never auto-extract an archive.
    # 仅提取两个已知的普通文件，不自动展开归档。
    with tarfile.open(archive, "r:gz") as package:
        manifest, binary = package.next(), package.next()
        check(manifest is not None and binary is not None and package.next() is None)
        for entry, filename, mode, limit in (
            (manifest, "MANIFEST", 0o644, 2048),
            (binary, "nexvox", 0o755, 64 * 1024 * 1024),
        ):
            check(
                entry.isreg() and entry.name == filename and entry.mode == mode
                and entry.mtime == 0 and (entry.uid, entry.gid) == (0, 0)
                and 0 < entry.size <= limit
            )
            with package.extractfile(entry) as contents:
                data = contents.read(limit + 1)
            check(len(data) == entry.size)
            if filename == "nexvox":
                # ELF64 little endian, x86-64.
                check(data[:6] == b"\x7fELF\x02\x01" and data[18:20] == b"\x3e\x00")
                check(hashlib.sha256(data).hexdigest() == digest)
            else:
                expected = (
                    f"source_commit={commit}\nsource_tree={tree}\ntoolchain=go1.27.5\n"
                    f"target=linux/amd64/v1\nentry=./nexvox\nmode=local-only\nbinary_sha256={digest}\n"
                )
                check(data == expected.encode("ascii"))
            target = extracted / filename
            fd = os.open(target, os.O_WRONLY | os.O_CREAT | os.O_EXCL, mode)
            with os.fdopen(fd, "wb") as stream:
                stream.write(data)
            target.chmod(mode)
    return extracted / "nexvox"


def smoke(binary, work):
    child_env = {"PATH": "/usr/bin:/bin", "HOME": str(work / "home")}
    rejected = subprocess.run(
        [binary, "--mode", "gamelift-managed-ec2", "--fixture", work / "absent.json"],
        capture_output=True, env=child_env, cwd=work, timeout=5, check=False,
    )
    check(rejected.returncode == 2 and rejected.stdout == b"")
    check(rejected.stderr == b"runtime mode unavailable; currently supported: local\n")

    # The fixture and the child output never enter the archive or terminal.
    # 合成夹具及子进程输出不会进入归档或终端。
    fixture = work / "owner-only.json"
    payload = {
        "syntheticBearer": "nexvox-local-test-" + base64.urlsafe_b64encode(os.urandom(32)).decode().rstrip("="),
        "tenant": "package-fixture", "world": "local-world", "channel": "local-channel",
        "actor": "local-actor", "allowSend": False, "allowSubscribe": True,
    }
    fd = os.open(fixture, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
    with os.fdopen(fd, "w", encoding="ascii") as stream:
        json.dump(payload, stream)

    stdout, stderr = work / "child.stdout", work / "child.stderr"
    with stdout.open("wb") as out, stderr.open("wb") as err:
        child = subprocess.Popen(
            [binary, "--mode", "local", "--fixture", fixture, "--bind", "127.0.0.1:0"],
            stdin=subprocess.DEVNULL, stdout=out, stderr=err, env=child_env, cwd=work,
        )
        try:
            stop = time.monotonic() + 8
            while time.monotonic() < stop:
                check(child.poll() is None)
                line = file_bytes(stdout, 128)
                match = re.fullmatch(rb"http://127\.0\.0\.1:([1-9][0-9]{0,4})\n", line)
                if match:
                    break
                check(len(line) < 128)
                time.sleep(0.025)
            else:
                check(False)
            port = int(match[1])
            check(1 <= port <= 65535)
            con = http.client.HTTPConnection("127.0.0.1", port, timeout=2)
            try:
                con.request("GET", "/readyz")
                reply = con.getresponse()
                check(reply.status == 200 and reply.read(16) == b"ready\n")
            finally:
                con.close()
            child.send_signal(signal.SIGTERM)
            check(child.wait(timeout=5) == 0 and file_bytes(stdout, 128) == line)
        finally:
            if child.poll() is None:
                child.kill()
                child.wait(timeout=2)


if __name__ == "__main__":
    try:
        package, directory = map(Path, sys.argv[1:3])
        smoke(verify(package, directory, *sys.argv[3:]), directory)
    except (KeyError, TypeError, ValueError, OSError, tarfile.TarError, subprocess.SubprocessError, http.client.HTTPException):
        sys.exit("NexVox offline adjunct verification failed.")
