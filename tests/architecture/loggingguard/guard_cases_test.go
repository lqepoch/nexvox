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
		{"fixed-bootstrap", "cmd/nexvox-local/diagnostics.go", `package p; import f "fmt"; func runCommand(){f.Fprintln(stderr, errRuntime)}`, 0},
		{"raw-bootstrap", "cmd/nexvox-local/diagnostics.go", `package p; import f "fmt"; func runCommand(){f.Fprintln(stderr, err)}`, 1},
		{"actual-cli-and-discard", "cmd/nexvox-local/main.go", `package p; import("fmt"; "os"; "net/http"; "io"; x "log")
			func main(){runCommand(ctx,args,os.Stdout,os.Stderr,os.LookupEnv)}
			func run(){_=http.Server{ErrorLog:x.New(io.Discard,"",0)}; fmt.Fprintln(output,"http://"+address)}`, 0},
		{"raw-replacements", "cmd/nexvox-local/main.go", `package p; import("fmt"; "os"; "net/http"; "log")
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
