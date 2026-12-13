package loggingguard

import "testing"

func TestGuardSyntaxCases(t *testing.T) {
	for _, tc := range []struct {
		name, path, source string
		want               int
	}{
		{"aliased-default-logger", "internal/app/app.go", `package p; import x "log"; var f = x.Printf`, 1},
		{"aliased-slog", "internal/app/app.go", `package p; import x "log/slog"; func f(){x.Info("raw")}`, 1},
		{"dot-import-and-builtin", "internal/app/app.go", `package p; import . "log"; func f(){println("raw")}`, 2},
		{"raw-fmt-and-stream", "internal/api/api.go", `package p; import f "fmt"; import o "os"; func g(){f.Print("raw"); f.Fprint(o.Stderr, "raw")}`, 2},
		{"protocol-writer-and-shadow", "internal/api/api.go", `package p; import f "fmt"; func g(w any){ f.Fprintf(w, "protocol"); f := struct{Print func()}{}; f.Print() }`, 0},
		{"fixed-bootstrap", "internal/platform/devhost/diagnostics.go", `package p; import f "fmt"; func Run(){f.Fprintln(stderr, errRuntime)}`, 0},
		{"raw-bootstrap", "internal/platform/devhost/diagnostics.go", `package p; import f "fmt"; func Run(){f.Fprintln(stderr, err)}`, 1},
		{"legacy-cli-streams", "cmd/nexvox-local/main.go", `package p; import ("os"; "github.com/lqepoch/nexvox/internal/platform/devhost")
			func main(){devhost.Run(ctx,args,os.Stdout,os.Stderr,os.LookupEnv)}`, 0},
		{"selected-mode-fixed-error", "cmd/nexvox/main.go", `package p; import ("fmt"; "os")
			func main(){run(ctx,args,os.Stdout,os.Stderr)}
			func runInput(errOut any){fmt.Fprintln(errOut,"runtime mode unavailable; currently supported: local, protected-emulator, receiver-gateway")}`, 0},
		{"selected-mode-unsafe-error", "cmd/nexvox/main.go", `package p; import "fmt"; func runInput(errOut any){fmt.Fprintln(errOut,raw)}`, 1},
		{"shared-host-handshake-and-discard", "internal/platform/devhost/main.go", `package p; import("fmt"; "net/http"; "io"; x "log")
			func run(){_=http.Server{ErrorLog:x.New(io.Discard,"",0)}; fmt.Fprintln(output,"http://"+address)}`, 0},
		{"raw-replacements", "internal/platform/devhost/main.go", `package p; import("fmt"; "os"; "net/http"; "log")
			func run(){_=http.Server{ErrorLog:log.New(os.Stderr,"",0)}; fmt.Fprintln(output,payload)}`, 3},
	} {
		t.Run(tc.name, func(t *testing.T) {
			problems, err := checkSource(tc.path, []byte(tc.source))
			if err != nil || len(problems) != tc.want {
				t.Fatalf("got %v, %v, want %d diagnostic(s)", problems, err, tc.want)
			}
		})
	}
}
