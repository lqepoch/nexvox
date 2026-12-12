# Browser REST interoperability: awaiting a sandbox-capable runner

**Result on the tested Linux environment:** browser startup was blocked before any test page or NexVox fixture was loaded. No browser, deployed CORS, identity-provider, or engine verification is claimed. The existing Node Fetch proof remains a distinct non-browser test.

**本次 Linux 环境结果：** 浏览器在加载任何测试页面或 NexVox 测试输入前即无法启动。不宣称浏览器、部署后的 CORS、身份提供商或引擎验证通过。现有 Node Fetch 验证仍属于独立的非浏览器测试。

## Reproduction and provenance

The preinstalled `/usr/bin/chromium` wrapper reported that its browser binary was absent. Independently, the Debian security archive's signed InRelease was verified against the installed trixie-security archive keyring, the amd64 Packages index was checked against that signed Release, and both extracted packages were checked against their index SHA-256 values:

| Artifact | Version | SHA-256 |
|---|---|---|
| chromium amd64 | 156.0.8078.149-1~deb13u1 | `1d901a16f457fd451e817d84a806f67e74575c13b59a9ada23fe9040fac32399` |
| chromium-common amd64 | 156.0.8078.149-1~deb13u1 | `e2fc6da8ca5ca6687f22335ab1033a345b8ca5e9035c51f35b7ba5c4e97110e3` |

The extracted binary reported `Chromium 156.0.8078.149`. The reproduction uses an empty private profile, never a signed-in desktop session:

```sh
umask 077
work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT
timeout 15 "$CHROMIUM" --headless --user-data-dir="$work/profile" \
  --no-first-run --disable-background-networking --disable-component-update \
  --disable-sync --no-proxy-server --host-resolver-rules='MAP * ~NOTFOUND' \
  --dump-dom 'about:blank'
```

It exited with status 134. The browser logged `chrome/browser/process_singleton_posix.cc:297`: `socket() failed: Operation not permitted (1)`. A separate socket check in the same environment got `EPERM` for `AF_UNIX` stream sockets while `AF_INET` streams were available. A supplemental private network-namespace setup could not open a netlink socket. These were environment barriers; no sandbox disabling, process-model changes, or fallback to a signed-in browser was attempted.

命令以状态 134 退出；Chromium 初始化进程单例使用的套接字被拒绝。同环境的单独检查中，`AF_UNIX` 流套接字得到 `EPERM`，而 `AF_INET` 可用。另一次私有网络命名空间初始化也无法打开 netlink 套接字。未关闭浏览器沙盒、改变进程模型或改用已登录的浏览器。

References: [Debian Chromium package](https://packages.debian.org/en/stable/chromium), [Debian archive authentication](https://manpages.debian.org/trixie/apt/apt-secure.8.en.html), [Chromium POSIX process singleton](https://chromium.googlesource.com/chromium/src/+/main/chrome/browser/process_singleton_posix.cc).

## Pending browser acceptance

- Require a pinned browser and verify startup under its normal sandbox with a disposable profile. Stop if this is not possible. No external navigation, proxy forwarding outside literal loopback, or existing browser profile.
- Build the actual `sdk/typescript` browser module and the actual `cmd/nexvox-local` binary. Start the app on an ephemeral literal loopback port using an owner-only synthetic fixture. Serve the page and module from a second literal loopback listener; allow same-origin access to the exact send route only. Avoid introducing a public CORS policy or storing/printing the bearer in the browser result.
- From real browser JavaScript, submit the same body and idempotency key twice and assert the same immutable ID with only witnessed acceptance. Check a changed-body replay conflicts if supported by the fixture and that an already-aborted send never crosses the proxy. Record browser/compiler/app revisions and distinguish the result from Node Fetch, browser login, or a deployed endpoint.

后续应在正常沙盒中用一次性配置启动固定版本浏览器，实际构建浏览器 SDK 和本地服务，通过仅在字面回环可访问的同源测试端点校验相同请求重放、已证实接收及取消。在验证完成前不得把 Node Fetch 当作浏览器结果，也不得宣称部署或 CORS 已验证。

## Owned loopback fixture (no Chromium launch)

With previously verified Go 1.27.5, Node 24.24.0, TypeScript 5.8.3,
a warmed Go module cache, and the native Go race-test prerequisites, run
from the repository root:

```text
go run -mod=readonly ./tools/local-test browser-node --go "<absolute Go executable>" --node "<absolute Node executable>" --tsc "<absolute TypeScript compiler script>"
```

The native launcher uses private scratch and direct subprocess arguments,
accepts only the canonical literal loopback readiness reported by its own
relay, and supplies a scrubbed environment. Native execution was verified
on Linux only. Windows and macOS runtime behavior is not qualified.

原生启动器通过直接参数启动受控子进程，使用私有临时目录；仅接受自有中继的
规范字面回环就绪地址，并清理传入子进程的环境。本次仅实测 Linux，
未验证 Windows 和 macOS 上的运行行为。

This builds the actual `cmd/nexvox-local` and browser SDK, checks relay
rejections, and runs the checked-in page assertions with a small **Node-only**
DOM and Origin shim. It is a host/relay/module contract check, not browser
evidence. It downloads nothing and never starts Chromium. The wrapper uses
only the fresh host, relay, and SDK artifacts it builds from this checkout;
it does not accept a preexisting upstream URL, host process, or SDK module.

The fixture owns both IPv4 loopback listeners. Its browser-facing relay accepts
only one exact send path, same-origin POST with the fixture marker, and bounded
requests/responses; it does not use proxies, DNS, redirects, forwarded headers
or a browser credential store. The actual host sees only a generated synthetic
bearer from a disposable owner-only fixture, not the browser marker. The
relay exposes no history, CORS, WebSocket, ingress policy or production endpoint.
Its CSP permits only same-origin scripts and connections and forbids frames;
this is defense in depth, not a browser process or network sandbox. The
response guard checks bounded JSON and rejects a literal bearer echo. It is
not a sanitizer for an arbitrary backend. The SDK still sees the accepted
response bytes and validates their contract.
Run the fixture on an isolated local runner, never on a public interface or
a machine shared with untrusted local processes.

For browser acceptance, first qualify the approved Chromium binary with the
sandboxed `about:blank` probe above. On that same isolated, loopback-only runner
and with a new disposable profile, start the fixture using
`browser-fixture --host /absolute/nexvox-local --module /absolute/client.mjs`.
Use only artifacts you built from the reviewed checkout: direct `--host`
is a trusted child executable, not proof of listener OS ownership, and
`--module` is trusted page code. The relay treats the exact literal loopback
readiness address as that child’s report, not as an independent identity check.
Navigate only to the single origin the fixture prints. An approved browser controller must use
a private pipe, never a DevTools TCP listener. Require the page's
`#result` to change to `passed` under the normal browser sandbox. That assertion
covers same-ID accepted-only replay, changed-body conflict and no fourth POST
after a pre-aborted send. Until then keep browser/hosted CI held; the Node check
does not establish browser, deployed CORS, Unity, Unreal or provider behavior.
