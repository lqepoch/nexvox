// Package loggingguard checks direct diagnostic bypasses in runtime Go source.
// loggingguard 包检查 Go 运行时代码直接绕过诊断管线的情况。
package loggingguard

import (
	"fmt"
	"go/ast"
	"go/parser"
	"go/token"
	"io/fs"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
)

// TestRuntimeUsesDiagnosticBoundary guards obvious source-level bypasses, not
// arbitrary writer dataflow or third-party logging behavior.
// TestRuntimeUsesDiagnosticBoundary 约束显而易见的源码绕过，不分析任意写入器
// 的数据流，也不判断第三方日志行为。
func TestRuntimeUsesDiagnosticBoundary(t *testing.T) {
	root := filepath.Join("..", "..", "..")
	for _, dir := range []string{"cmd/nexvox", "cmd/nexvox-local", "internal"} {
		err := filepath.WalkDir(filepath.Join(root, dir), func(path string, entry fs.DirEntry, err error) error {
			if err != nil || entry.IsDir() || !strings.HasSuffix(path, ".go") || strings.HasSuffix(path, "_test.go") {
				return err
			}
			rel, err := filepath.Rel(root, path)
			if err != nil {
				return err
			}
			src, err := os.ReadFile(path)
			if err != nil {
				return err
			}
			problems, err := checkSource(filepath.ToSlash(rel), src)
			for _, problem := range problems {
				t.Error(problem)
			}
			return err
		})
		if err != nil {
			t.Fatal(err)
		}
	}
}

func checkSource(path string, source []byte) ([]string, error) {
	set := token.NewFileSet()
	file, err := parser.ParseFile(set, path, source, 0)
	if err != nil {
		return nil, err
	}
	var bad []string
	report := func(pos token.Pos, what string) {
		bad = append(bad, fmt.Sprintf("%s: direct diagnostic bypass: %s", set.Position(pos), what))
	}
	imports := make(map[string]string)
	for _, spec := range file.Imports {
		pkg, err := strconv.Unquote(spec.Path.Value)
		if err != nil {
			return nil, err
		}
		name := pkg[strings.LastIndexByte(pkg, '/')+1:]
		if spec.Name != nil {
			name = spec.Name.Name
		}
		switch pkg {
		case "fmt", "os", "log", "log/slog":
			if name == "." || name == "_" && (pkg == "log" || pkg == "log/slog") {
				report(spec.Pos(), pkg+" import without a usable qualifier")
			}
		}
		imports[name] = pkg
	}
	sel := func(expr ast.Expr, pkg, name string) bool {
		s, ok := expr.(*ast.SelectorExpr)
		if !ok || s.Sel.Name != name {
			return false
		}
		id, ok := s.X.(*ast.Ident)
		return ok && id.Obj == nil && imports[id.Name] == pkg
	}
	exempt := make(map[ast.Node]bool)
	for _, decl := range file.Decls {
		f, ok := decl.(*ast.FuncDecl)
		if !ok || f.Recv != nil || f.Body == nil {
			continue
		}
		ast.Inspect(f.Body, func(n ast.Node) bool {
			switch n := n.(type) {
			case *ast.CallExpr:
				if path == "cmd/nexvox-local/main.go" && f.Name.Name == "main" &&
					sel(n.Fun, "github.com/lqepoch/nexvox/internal/platform/devhost", "Run") && len(n.Args) == 5 &&
					sel(n.Args[2], "os", "Stdout") && sel(n.Args[3], "os", "Stderr") && sel(n.Args[4], "os", "LookupEnv") {
					exempt[n.Args[2]], exempt[n.Args[3]] = true, true
				}
				if path == "cmd/nexvox/main.go" && f.Name.Name == "main" &&
					isName(n.Fun, "run") && len(n.Args) == 4 && sel(n.Args[2], "os", "Stdout") && sel(n.Args[3], "os", "Stderr") {
					exempt[n.Args[2]], exempt[n.Args[3]] = true, true
				}
				if len(n.Args) == 2 && sel(n.Fun, "fmt", "Fprintln") {
					switch {
					case path == "cmd/nexvox/main.go" && f.Name.Name == "runInput" && isParameter(n.Args[0], f, "errOut"):
						// The command owns fixed protocol statuses, not arbitrary diagnostics.
						// 该命令只拥有固定协议状态，不负责输出任意诊断。
						switch {
						case isLiteral(n.Args[1], token.STRING, `"use --mode local --fixture <owner-only JSON file> [--bind <literal loopback>]"`),
							isLiteral(n.Args[1], token.STRING, `"runtime mode unavailable; currently supported: local, protected-emulator, receiver-gateway"`),
							isLiteral(n.Args[1], token.STRING, `"use --mode receiver-gateway <candidate-file> <approval-manifest> <detached-signature> <certificate> <private-key> <edge-client-ca>"`),
							isLiteral(n.Args[1], token.STRING, `"approved receiver gateway unavailable"`),
							isLiteral(n.Args[1], token.STRING, `"use --mode protected-emulator --stdin-config"`),
							isLiteral(n.Args[1], token.STRING, `"protected emulator startup or runtime failed"`):
							exempt[n.Fun] = true
						}
					case path == "cmd/nexvox/main.go" && f.Name.Name == "verifyDeployment":
						// This offline protocol may emit only its fixed status and usage results.
						// 此离线协议仅允许输出固定状态和用法结果。
						switch {
						case isParameter(n.Args[0], f, "out") &&
							isLiteral(n.Args[1], token.STRING, `"matches trusted signed approval bytes; production not started"`),
							isParameter(n.Args[0], f, "errOut") &&
								(isLiteral(n.Args[1], token.STRING, `"use verify-deployment <candidate-file> <approval-manifest> <detached-signature>"`) ||
									isLiteral(n.Args[1], token.STRING, `"deployment artifact verification failed"`)):
							exempt[n.Fun] = true
						}
					case path == "internal/platform/devhost/main.go" && f.Name.Name == "run" && isName(n.Args[0], "output"):
						if add, ok := n.Args[1].(*ast.BinaryExpr); ok && add.Op == token.ADD &&
							(isLiteral(add.X, token.STRING, `"http://"`) || isLiteral(add.X, token.STRING, `"https://"`)) &&
							isName(add.Y, "address") {
							exempt[n.Fun] = true
						}
					case path == "internal/platform/devhost/diagnostics.go" && f.Name.Name == "Run" && isName(n.Args[0], "stderr"):
						switch {
						case isName(n.Args[1], "errDiagnostics"), isName(n.Args[1], "errUsage"),
							isName(n.Args[1], "errBind"), isName(n.Args[1], "errFixture"), isName(n.Args[1], "errLocalTLS"), isName(n.Args[1], "errRuntime"),
							sel(n.Args[1], "github.com/lqepoch/nexvox/internal/observability/logging", "ErrLevel"):
							exempt[n.Fun] = true
						}
					}
				}
			case *ast.CompositeLit:
				devHTTP := path == "internal/platform/devhost/main.go" && f.Name.Name == "run"
				protectedHTTP := path == "internal/platform/protectedruntime/host.go" && f.Name.Name == "start"
				if !sel(n.Type, "net/http", "Server") || (!devHTTP && !protectedHTTP) {
					break
				}
				for _, elt := range n.Elts {
					kv, ok := elt.(*ast.KeyValueExpr)
					if !ok || !isName(kv.Key, "ErrorLog") {
						continue
					}
					c, ok := kv.Value.(*ast.CallExpr)
					if ok && len(c.Args) == 3 && sel(c.Fun, "log", "New") && sel(c.Args[0], "io", "Discard") &&
						isLiteral(c.Args[1], token.STRING, `""`) && isLiteral(c.Args[2], token.INT, "0") {
						exempt[c.Fun] = true
					}
				}
			}
			return true
		})
	}
	ast.Inspect(file, func(n ast.Node) bool {
		if exempt[n] {
			return true
		}
		switch n := n.(type) {
		case *ast.SelectorExpr:
			id, ok := n.X.(*ast.Ident)
			if !ok || id.Obj != nil {
				break
			}
			pkg, name := imports[id.Name], n.Sel.Name
			switch {
			case pkg == "log", pkg == "log/slog",
				pkg == "os" && (name == "Stdout" || name == "Stderr"),
				pkg == "fmt" && strings.HasPrefix(name, "Print"),
				pkg == "fmt" && strings.HasPrefix(name, "Fprint") && (strings.HasPrefix(path, "cmd/nexvox/") || strings.HasPrefix(path, "cmd/nexvox-local/") || strings.HasPrefix(path, "internal/platform/devhost/")):
				report(n.Pos(), pkg+"."+name)
			}
		case *ast.CallExpr:
			if id, ok := n.Fun.(*ast.Ident); ok && id.Obj == nil && (id.Name == "print" || id.Name == "println") {
				report(id.Pos(), id.Name)
			}
		}
		return true
	})
	return bad, nil
}

func isName(expr ast.Expr, name string) bool {
	id, ok := expr.(*ast.Ident)
	return ok && id.Name == name
}

func isLiteral(expr ast.Expr, kind token.Token, value string) bool {
	lit, ok := expr.(*ast.BasicLit)
	return ok && lit.Kind == kind && lit.Value == value
}

func isParameter(expr ast.Expr, f *ast.FuncDecl, name string) bool {
	id, ok := expr.(*ast.Ident)
	if !ok || id.Name != name || id.Obj == nil || f.Type.Params == nil {
		return false
	}
	for _, field := range f.Type.Params.List {
		for _, param := range field.Names {
			if param.Name == name && param.Obj == id.Obj {
				return true
			}
		}
	}
	return false
}

// TestLocalTLSReadinessDoesNotBroadenOutput ensures the exemption is only for
// the literal schemes on the existing readiness writer and address variable.
// TestLocalTLSReadinessDoesNotBroadenOutput 确保例外仅限现有就绪写出及地址变量的字面协议。
func TestLocalTLSReadinessDoesNotBroadenOutput(t *testing.T) {
	for _, test := range []struct {
		name, statement string
		allowed         bool
	}{
		{"plain protocol", `fmt.Fprintln(output, "http://"+address)`, true},
		{"native TLS protocol", `fmt.Fprintln(output, "https://"+address)`, true},
		{"unexpected protocol", `fmt.Fprintln(output, "wss://"+address)`, false},
		{"dynamic protocol", `fmt.Fprintln(output, scheme+"://"+address)`, false},
		{"untyped material", `fmt.Fprintln(output, "https://"+private)`, false},
		{"wrong writer", `fmt.Fprintln(other, "https://"+address)`, false},
	} {
		t.Run(test.name, func(t *testing.T) {
			source := []byte("package devhost\nimport \"fmt\"\nfunc run(){ " + test.statement + " }")
			issues, err := checkSource("internal/platform/devhost/main.go", source)
			if err != nil || (len(issues) == 0) != test.allowed {
				t.Fatalf("unexpected readiness exemption: %v %v", err, issues)
			}
		})
	}
}

func TestOfflineDeploymentOutputDoesNotBroadenDiagnosticBoundary(t *testing.T) {
	const (
		usage   = `"use verify-deployment <candidate-file> <approval-manifest> <detached-signature>"`
		failure = `"deployment artifact verification failed"`
		success = `"matches trusted signed approval bytes; production not started"`
	)
	for _, test := range []struct {
		name, file, function, statement string
		allowed                         bool
	}{
		{"fixed usage", "cmd/nexvox/main.go", "verifyDeployment", `fmt.Fprintln(errOut, ` + usage + `)`, true},
		{"fixed failure", "cmd/nexvox/main.go", "verifyDeployment", `fmt.Fprintln(errOut, ` + failure + `)`, true},
		{"fixed success", "cmd/nexvox/main.go", "verifyDeployment", `fmt.Fprintln(out, ` + success + `)`, true},
		{"raw error", "cmd/nexvox/main.go", "verifyDeployment", `fmt.Fprintln(errOut, err)`, false},
		{"raw path", "cmd/nexvox/main.go", "verifyDeployment", `fmt.Fprintln(errOut, candidate)`, false},
		{"dynamic success", "cmd/nexvox/main.go", "verifyDeployment", `fmt.Fprintln(out, result)`, false},
		{"different literal", "cmd/nexvox/main.go", "verifyDeployment", `fmt.Fprintln(out, "deployment started")`, false},
		{"concatenated input", "cmd/nexvox/main.go", "verifyDeployment", `fmt.Fprintln(errOut, ` + failure + `+candidate)`, false},
		{"wrong writer", "cmd/nexvox/main.go", "verifyDeployment", `fmt.Fprintln(out, ` + failure + `)`, false},
		{"wrong writer reversed", "cmd/nexvox/main.go", "verifyDeployment", `fmt.Fprintln(errOut, ` + success + `)`, false},
		{"shadow writer", "cmd/nexvox/main.go", "verifyDeployment", `{ out := alternate; fmt.Fprintln(out, ` + success + `) }`, false},
		{"different function", "cmd/nexvox/main.go", "other", `fmt.Fprintln(out, ` + success + `)`, false},
		{"different file", "cmd/nexvox/other.go", "verifyDeployment", `fmt.Fprintln(out, ` + success + `)`, false},
	} {
		t.Run(test.name, func(t *testing.T) {
			source := []byte("package main\nimport \"fmt\"\nfunc " + test.function + "(out, errOut any){ " + test.statement + " }")
			issues, err := checkSource(test.file, source)
			if err != nil || (len(issues) == 0) != test.allowed {
				t.Fatalf("unexpected offline-deployment exemption: %v %v", err, issues)
			}
		})
	}
}

func TestProtectedHostDiscardsOnlyNativeHTTPDiagnostics(t *testing.T) {
	const owner = "internal/platform/protectedruntime/host.go"
	for _, tc := range []struct {
		name, path, function, field, writer string
		allowed                             bool
	}{
		{"exact discard", owner, "start", "ErrorLog", "io.Discard", true},
		{"different writer", owner, "start", "ErrorLog", "other", false},
		{"different field", owner, "start", "different", "io.Discard", false},
		{"old function", owner, "Start", "ErrorLog", "io.Discard", false},
		{"different path", "internal/platform/protectedruntime/other.go", "start", "ErrorLog", "io.Discard", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			source := []byte(`package fixture
import ("net/http";"log";"io")
func ` + tc.function + `() { _ = &http.Server{` + tc.field + `: log.New(` + tc.writer + `, "", 0)} }`)
			problems, err := checkSource(tc.path, source)
			if err != nil || (len(problems) == 0) != tc.allowed {
				t.Fatalf("unexpected discard exception: %v %v", err, problems)
			}
		})
	}
}

func TestProtectedCommandGuardAllowsOnlyFixedProtocolStatus(t *testing.T) {
	for _, tc := range []struct {
		statement string
		want      int
	}{
		{`fmt.Fprintln(errOut, "protected emulator startup or runtime failed")`, 0},
		{`fmt.Fprintln(errOut, "approved receiver gateway unavailable")`, 0},
		{`fmt.Fprintln(errOut, "use --mode receiver-gateway <candidate-file> <approval-manifest> <detached-signature> <certificate> <private-key> <edge-client-ca>")`, 0},
		{`fmt.Fprintln(errOut, "runtime mode unavailable; currently supported: local, protected-emulator, receiver-gateway")`, 0},
		{`fmt.Fprintln(errOut, "approved receiver gateway unavailable"+detail)`, 1},
		{`fmt.Fprintln(out, "approved receiver gateway unavailable")`, 1},
		{`{ errOut := out; fmt.Fprintln(errOut, "approved receiver gateway unavailable") }`, 1},
		{`fmt.Fprintln(errOut, detail)`, 1},
		{`fmt.Fprintln(out, "protected emulator startup or runtime failed")`, 1},
		{`fmt.Fprintln(errOut, "a different startup detail")`, 1},
	} {
		src := "package main\nimport (\"io\"; \"fmt\")\nfunc runInput(errOut, out io.Writer, detail string) {" +
			tc.statement + "}"
		got, err := checkSource("cmd/nexvox/main.go", []byte(src))
		if err != nil || len(got) != tc.want {
			t.Fatalf("guard returned %d diagnostics, want %d: %v", len(got), tc.want, err)
		}
	}
}
