//go:build linux

package devhost

import (
	"archive/tar"
	"bytes"
	"compress/gzip"
	"context"
	"crypto/sha256"
	"crypto/sha512"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
	"time"
)

const jsArchiveDigest = "5c545a3a496314df06bcdd19fbc83f9e19537fddcf205f67cfd7965ee67f39fbe25245ee41f3691b3cd030058caeb3e7402a9535710af16c496e9ae84f64d29f"
const jsBundleDigest = "2618225331520881cb15537befcab766ef1b77f7ab995b281adcee52b1aa6518"

func verifiedJSBundle(t *testing.T, archive string) string {
	t.Helper()
	info, err := os.Lstat(archive)
	if err != nil || !info.Mode().IsRegular() || info.Size() > 1<<20 {
		t.Fatal("expected the bounded official SDK archive regular file")
	}
	file, err := os.Open(archive)
	if err != nil {
		t.Fatal("open official SDK archive")
	}
	defer file.Close()
	zip, err := io.ReadAll(io.LimitReader(file, 1<<20+1))
	if err != nil || fmt.Sprintf("%x", sha512.Sum512(zip)) != jsArchiveDigest {
		t.Fatal("official SDK archive digest mismatch")
	}
	stream, err := gzip.NewReader(bytes.NewReader(zip))
	if err != nil {
		t.Fatal("open verified SDK compression")
	}
	defer stream.Close()
	tarball := tar.NewReader(io.LimitReader(stream, 4<<20))
	for {
		header, err := tarball.Next()
		if err != nil {
			t.Fatal("official SDK bundle member not found")
		}
		if header.Name != "package/dist/centrifuge.js" {
			continue
		}
		if header.Typeflag != tar.TypeReg || header.Size > 128<<10 {
			t.Fatal("invalid official SDK bundle member")
		}
		dist, err := io.ReadAll(tarball)
		if err != nil || fmt.Sprintf("%x", sha256.Sum256(dist)) != jsBundleDigest {
			t.Fatal("official SDK bundle digest mismatch")
		}
		path := filepath.Join(t.TempDir(), "centrifuge.js")
		if err := os.WriteFile(path, dist, 0600); err != nil {
			t.Fatal("write only the verified JavaScript bundle")
		}
		return path
	}
}

func TestActualNexVoxOfficialJavaScriptTradeWSS(t *testing.T) {
	node, archive := os.Getenv("NEXVOX_JS_WSS_NODE"), os.Getenv("NEXVOX_JS_WSS_ARCHIVE")
	if node == "" && archive == "" {
		t.Skip("explicit offline official JavaScript SDK test; see tests/interop/javascript/README.md")
	}
	if !filepath.IsAbs(node) || !filepath.IsAbs(archive) {
		t.Fatal("expected exact absolute opt-in inputs")
	}
	env := []string{"HOME=" + t.TempDir(), "PATH=/usr/bin:/bin", "LANG=C"}
	version := exec.CommandContext(t.Context(), node, "--version")
	version.Env = env
	if got, err := version.Output(); err != nil || string(got) != "v24.24.0\n" {
		t.Fatal("requires verified Node v24.24.0")
	}

	dist := verifiedJSBundle(t, archive)
	bin := filepath.Join(t.TempDir(), "nexvox")
	build, stopBuild := context.WithTimeout(t.Context(), 45*time.Second)
	out, err := exec.CommandContext(build, filepath.Join(runtime.GOROOT(), "bin", "go"), "build", "-mod=readonly", "-o", bin, "../../../cmd/nexvox").CombinedOutput()
	stopBuild()
	if err != nil {
		t.Fatalf("build formal executable: %v\n%s", err, out)
	}
	doc := fixtureWithAllRoles(t)
	doc.Tenant, doc.World, doc.Channel = "test-tenant", "test-world", "test-chat"
	// Select only roles required for this proof.
	// 仅选择本验证所需的角色。
	doc.Alliance, doc.Guild, doc.Party, doc.Raid = nil, nil, nil, nil
	doc.Map, doc.Proximity, doc.System, doc.OwnBlocks, doc.WorldMute, doc.WorldBroadcast = nil, nil, nil, nil, nil, nil
	file := filepath.Join(t.TempDir(), "owner.json")
	data, err := json.Marshal(doc)
	if err != nil || os.WriteFile(file, data, 0600) != nil {
		t.Fatal("write protected synthetic fixture")
	}
	cert, key, _, ca := newLocalTLSFixtureWithCA(t, net.IPv4(127, 0, 0, 1))
	_, _, _, wrong := newLocalTLSFixtureWithCA(t, net.IPv4(127, 0, 0, 1))
	addr, stop := startFormalLocalTLS(t, bin, file, cert, key)
	defer stop()

	for _, tc := range []struct{ mode, root, witness string }{
		{"default", "", "Official JavaScript SDK rejected the untrusted WSS certificate before admission."},
		{"wrong", wrong, "Official JavaScript SDK rejected the untrusted WSS certificate before admission."},
		{"trusted", ca, "Official JavaScript native JSON WSS received the exact owned HTTPS Trade publication."},
	} {
		t.Run(tc.mode, func(t *testing.T) {
			params := map[string]string{"origin": "https://" + addr.String(), "bundle": dist, "mode": tc.mode}
			if tc.root != "" {
				params["caPath"] = tc.root
			}
			if tc.mode == "trusted" {
				params["player"], params["manager"] = doc.Bearer, doc.Trade.ManagerBearer
			}
			stdin, err := json.Marshal(params)
			if err != nil {
				t.Fatal("encode private probe input")
			}
			ctx, cancel := context.WithTimeout(t.Context(), 12*time.Second)
			defer cancel()
			probe := exec.CommandContext(ctx, node, "../../../tests/interop/javascript/trade-wss.mjs")
			probe.Env, probe.Stdin = env, bytes.NewReader(stdin)
			got, err := probe.Output()
			if err != nil || strings.TrimSpace(string(got)) != tc.witness {
				t.Fatalf("bounded JavaScript WSS verification failed: %v", err)
			}
		})
	}
}
