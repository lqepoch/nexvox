package main

import (
	"archive/tar"
	"bytes"
	"encoding/json"
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func syntheticBOM() (document, graph) {
	a, b := "github.com/example/alpha", "github.com/example/beta"
	const v = "v1.2.3"
	one := func(name string) component {
		return component{
			Ref: "pkg:golang/" + name + "@" + v + "?type=module", Name: name, PURL: "pkg:golang/" + name + "@" + v,
			Version: v, Type: "library", Scope: "required", Hashes: []digest{{"SHA-256", strings.Repeat("a", 64)}}, Refs: vcsRefs(name),
		}
	}
	ca, cb := one(a), one(b)
	root := component{Ref: "pkg:golang/" + nexvoxModule + "?type=module", Type: "application",
		Name: nexvoxModule, PURL: "pkg:golang/" + nexvoxModule, Refs: vcsRefs(nexvoxModule)}
	doc := document{
		Schema: "http://cyclonedx.org/schema/bom-1.6.schema.json", BOMFormat: "CycloneDX", SpecVersion: "1.6", Version: 1,
		Metadata: metadata{
			Root: root,
			Tools: []toolMetadata{{
				Vendor: "CycloneDX", Name: "cyclonedx-gomod", Version: toolVersion,
				Refs: []external{{"https://github.com/CycloneDX/cyclonedx-gomod", "vcs"}, {"https://cyclonedx.org", "website"}},
				Hashes: []digest{
					{"MD5", strings.Repeat("a", 32)}, {"SHA-1", strings.Repeat("a", 40)}, {"SHA-256", strings.Repeat("a", 64)},
					{"SHA-384", strings.Repeat("a", 96)}, {"SHA-512", strings.Repeat("a", 128)},
				},
			}},
		},
		Components: []component{ca, cb},
		Deps:       []dependency{{root.Ref, []string{ca.Ref}}, {ca.Ref, []string{cb.Ref}}, {cb.Ref, nil}},
	}
	modules := map[string]module{a: {Path: a, Version: v}, b: {Path: b, Version: v, Indirect: true}}
	g := graph{modules: modules, required: modules, direct: map[string]bool{a: true},
		edges: map[string]map[string]bool{nexvoxModule: {a: true}, a: {b: true}, b: {}}}
	return doc, g
}

func raw(t *testing.T, doc document) []byte {
	t.Helper()
	out, err := json.Marshal(doc)
	if err != nil {
		t.Fatal(err)
	}
	return out
}

func TestCycloneDXStrictValidation(t *testing.T) {
	doc, g := syntheticBOM()
	if err := validate(raw(t, doc), g); err != nil {
		t.Fatal(err)
	}
	params := []struct {
		name   string
		change func(*document)
	}{
		{"wrong format", func(d *document) { d.BOMFormat = "other" }},
		{"wrong version", func(d *document) { d.SpecVersion = "1.7" }},
		{"wrong count", func(d *document) { d.Components = d.Components[:1] }},
		{"same count wrong version", func(d *document) { d.Components[1].Version = "v2.0.0" }},
		{"duplicate component", func(d *document) { d.Components[1] = d.Components[0] }},
		{"wrong generator", func(d *document) { d.Metadata.Tools[0].Version = "v0.0.1" }},
		{"unexpected VCS", func(d *document) { d.Metadata.Root.Refs[0].URL = "https://user:token@example.test/" }},
		{"dangling ref", func(d *document) { d.Deps[0].Deps[0] = "not-present" }},
		{"wrong root edge", func(d *document) { d.Deps[0].Deps[0] = d.Components[1].Ref }},
		{"wrong transitive edge", func(d *document) { d.Deps[1].Deps[0] = d.Metadata.Root.Ref }},
		{"missing transitive edge", func(d *document) { d.Deps[1].Deps = nil }},
		{"duplicate graph node", func(d *document) { d.Deps[2] = d.Deps[0] }},
		{"missing checksums", func(d *document) { d.Components[0].Hashes = nil }},
	}
	for _, p := range params {
		t.Run(p.name, func(t *testing.T) {
			doc, g := syntheticBOM()
			p.change(&doc)
			if err := validate(raw(t, doc), g); err == nil {
				t.Fatal("accepted invalid inventory")
			}
		})
	}
	for _, field := range []string{
		`"serialNumber":"urn:uuid:00",`,
		`"bomFormat":"CycloneDX",`,
		`"unknown":"private checkout information",`,
	} {
		data := raw(t, doc)
		if err := validate(append([]byte("{"+field), data[1:]...), g); err == nil {
			t.Fatal("unexpected/duplicate field accepted")
		}
	}
}

func TestGoGraphFiltering(t *testing.T) {
	primary := `{"Path":"github.com/lqepoch/nexvox","Main":true}`
	one := `{"Path":"github.com/example/alpha","Version":"v1.2.3"}`
	mods, err := parseModules([]byte(primary + "\n" + one))
	if err != nil || len(mods) != 1 {
		t.Fatalf("modules=%v err=%v", mods, err)
	}
	for _, input := range []string{
		"garbage", one, primary + "\n" + primary, primary + "\n" + one + "\n" + one,
		primary + `{"Path":"github.com/example/private","Version":"v1.0.0","Replace":{"Path":"../private"}}`,
	} {
		if _, err := parseModules([]byte(input)); err == nil {
			t.Fatal("expected invalid graph rejection")
		}
	}
	chunk := []string{"github.com/example/alpha", "github.com/example/beta"}
	valid := "# github.com/example/alpha\r\ngithub.com/lqepoch/nexvox/internal/app\r\ngithub.com/example/alpha\r\n\r\n" +
		"# github.com/example/beta\r\n(main module does not need to vendor module github.com/example/beta)\r\n"
	if included, err := parseWhy([]byte(valid), chunk); err != nil || !included[chunk[0]] || included[chunk[1]] {
		t.Fatalf("include = %v, %v", included, err)
	}
	for _, input := range []string{"", "# github.com/example/alpha\ninvalid!", strings.Split(valid, "\r\n\r\n")[0]} {
		if _, err := parseWhy([]byte(input), chunk); err == nil {
			t.Fatal("accepted incomplete/invalid reachability")
		}
	}
	_, g := syntheticBOM()
	lines := []string{
		nexvoxModule + " github.com/example/alpha@v1.2.3",
		nexvoxModule + " github.com/example/beta@v1.2.3",
		"github.com/example/alpha@v0.0.1 github.com/example/alpha@v1.2.3",
		"github.com/example/alpha@v1.2.3 github.com/example/beta@v1.0.0",
	}
	edges, err := effectiveEdges([]byte(strings.Join(lines, "\n")), g)
	if err != nil || len(edges[nexvoxModule]) != 1 || !edges["github.com/example/alpha"]["github.com/example/beta"] {
		t.Fatalf("effective graph = %v, %v", edges, err)
	}
}

func TestArchiveSafety(t *testing.T) {
	makeTar := func(name string, fileType byte) []byte {
		t.Helper()
		var buf bytes.Buffer
		w := tar.NewWriter(&buf)
		header := &tar.Header{Name: name, Typeflag: fileType, Mode: 0600}
		if fileType == tar.TypeReg {
			header.Size = 1
		} else {
			header.Linkname = "../other"
		}
		if err := w.WriteHeader(header); err != nil {
			t.Fatal(err)
		}
		if header.Size == 1 {
			_, _ = io.WriteString(w, "x")
		}
		if err := w.Close(); err != nil {
			t.Fatal(err)
		}
		return buf.Bytes()
	}
	dir := t.TempDir()
	if err := unpack(dir, makeTar("safe/value", tar.TypeReg)); err != nil {
		t.Fatal(err)
	}
	if data, err := os.ReadFile(filepath.Join(dir, "safe", "value")); err != nil || string(data) != "x" {
		t.Fatalf("unpacked file = %q, %v", data, err)
	}
	for _, input := range []struct {
		name string
		kind byte
	}{
		{"../unsafe", tar.TypeReg}, {"/absolute", tar.TypeReg}, {"nested/.GIT/config", tar.TypeReg},
		{"link", tar.TypeSymlink}, {"unsafe\\escape", tar.TypeReg}, {"safe/value", tar.TypeReg},
	} {
		if err := unpack(dir, makeTar(input.name, input.kind)); err == nil {
			t.Fatalf("accepted unsafe archive member %q", input.name)
		}
	}
	if err := os.Mkdir(filepath.Join(dir, ".git"), 0700); err != nil {
		t.Fatal(err)
	}
	if err := requireNoVCS(filepath.Join(dir, "safe")); err == nil {
		t.Fatal("temporary workspace Git metadata not detected")
	}
}

func TestMissingToolWritesNoInventory(t *testing.T) {
	var out, stderr bytes.Buffer
	if status := run([]string{"-tool", "relative-unpinned-tool"}, &out, &stderr); status != 1 || out.Len() != 0 ||
		!strings.Contains(stderr.String(), "SBOM not produced") {
		t.Fatalf("status=%d stdout=%q stderr=%q", status, out.String(), stderr.String())
	}
	b := limitedBuffer{limit: 2}
	if _, err := b.Write([]byte("abc")); err == nil || b.buf.Len() != 0 {
		t.Fatal("accepted oversized subprocess output")
	}
}
