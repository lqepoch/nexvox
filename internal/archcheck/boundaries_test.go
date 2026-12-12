package archcheck

import (
	"go/parser"
	"go/token"
	"io/fs"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
)

const module = "github.com/lqepoch/nexvox"

// within matches a whole segment instead of a look-alike package prefix.
// within 按完整路径段匹配，不接受形似的包前缀。
func within(value, root string) bool {
	return value == root || strings.HasPrefix(value, root+"/")
}

// permitted keeps domain and service packages independent of infrastructure and delivery.
// permitted 使领域与用例层独立于基础设施和交付适配层。
func permitted(packagePath, importPath string) bool {
	first, _, _ := strings.Cut(importPath, "/")
	isStdlib := !strings.Contains(first, ".")
	if within(packagePath, "internal/domain") {
		return isStdlib || within(importPath, module+"/internal/domain")
	}
	if within(packagePath, "internal/service") {
		return isStdlib || within(importPath, module+"/internal/domain") || within(importPath, module+"/internal/service")
	}
	if within(packagePath, "internal/app/dispatch") && within(importPath, module+"/internal/infrastructure/memory") {
		return false
	}
	if within(packagePath, "internal/app/send") &&
		(within(importPath, module+"/internal/app/dispatch") || within(importPath, module+"/internal/infrastructure/memory")) {
		return false
	}
	if within(importPath, "github.com/centrifugal/centrifuge") {
		return within(packagePath, "internal/realtime/centrifuge")
	}
	return true
}

// inspectFile returns disallowed direct imports without processing function bodies.
// inspectFile 只解析导入声明并返回越界依赖，不处理函数体。
func inspectFile(rel, file string) ([]string, error) {
	node, err := parser.ParseFile(token.NewFileSet(), file, nil, parser.ImportsOnly)
	if err != nil {
		return nil, err
	}
	var failures []string
	for _, spec := range node.Imports {
		p, err := strconv.Unquote(spec.Path.Value)
		if err != nil {
			return nil, err
		}
		if !permitted(rel, p) {
			failures = append(failures, p)
		}
	}
	return failures, nil
}

func TestBoundaryPolicy(t *testing.T) {
	for _, tc := range []struct {
		pkg, dep string
		allow    bool
	}{
		{"internal/domain/player", "context", true},
		{"internal/domain/player", module + "/internal/domain/tenant", true},
		{"internal/domain/player", module + "/internal/domainx", false},
		{"internal/domain/player", module + "/internal/service/identity", false},
		{"internal/domainx/utility", "example.org/client", true},
		{"internal/service/channel", module + "/internal/domain/tenant", true},
		{"internal/service/chat", module + "/internal/infrastructure/aws", false},
		{"internal/service/chat", "github.com/aws/aws-sdk-go-v2/aws", false},
		{"internal/app/send", module + "/internal/app/dispatch", false},
		{"internal/app/send", module + "/internal/infrastructure/memory", false},
		{"internal/infrastructure/memory", module + "/internal/app/send", true},
		{"internal/app/send", module + "/internal/app/publication", true},
		{"internal/app/dispatch", module + "/internal/app/publication", true},
		{"internal/app/dispatch", module + "/internal/infrastructure/memory", false},
		{"internal/app/localchat", module + "/internal/infrastructure/memory", true},
		{"cmd/nexvox", "github.com/centrifugal/centrifuge", false},
		{"internal/realtime/centrifuge", "github.com/centrifugal/centrifuge", true},
		{"internal/realtime/centrifugex", "github.com/centrifugal/centrifuge", false},
		{"tests/integration/realtime", "github.com/centrifugal/centrifuge-go", true},
	} {
		t.Run(tc.pkg+"/"+tc.dep, func(t *testing.T) {
			if got := permitted(tc.pkg, tc.dep); got != tc.allow {
				t.Fatalf("got %t, want %t", got, tc.allow)
			}
		})
	}
}

func TestInspectFileReportsDisallowedImports(t *testing.T) {
	file := filepath.Join(t.TempDir(), "sample.go")
	code := "package player\nimport (\"context\"\n \"github.com/aws/aws-sdk-go-v2/aws\")\n"
	if err := os.WriteFile(file, []byte(code), 0600); err != nil {
		t.Fatal(err)
	}
	bad, err := inspectFile("internal/domain/player", file)
	if err != nil || len(bad) != 1 || bad[0] != "github.com/aws/aws-sdk-go-v2/aws" {
		t.Fatalf("bad=%v err=%v", bad, err)
	}
}

func TestRepositoryImportBoundaries(t *testing.T) {
	root, err := filepath.Abs("../..")
	if err != nil {
		t.Fatal(err)
	}
	for _, dir := range []string{"internal", "cmd", "sdk"} {
		start := filepath.Join(root, dir)
		walkErr := filepath.WalkDir(start, func(p string, d fs.DirEntry, err error) error {
			if err != nil {
				return err
			}
			if d.IsDir() || !strings.HasSuffix(d.Name(), ".go") || strings.HasSuffix(d.Name(), "_test.go") {
				return nil
			}
			rel, err := filepath.Rel(root, filepath.Dir(p))
			if err != nil {
				return err
			}
			bad, err := inspectFile(filepath.ToSlash(rel), p)
			if err != nil {
				return err
			}
			for _, x := range bad {
				t.Errorf("%s imports forbidden package %s", rel, x)
			}
			return nil
		})
		if walkErr != nil && !os.IsNotExist(walkErr) {
			t.Fatal(walkErr)
		}
	}
}
