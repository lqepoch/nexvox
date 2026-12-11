package main

import (
	"bytes"
	"context"
	"encoding/hex"
	"encoding/json"
	jsonv2 "encoding/json/v2"
	"errors"
	"io"
	"regexp"
	"slices"
	"strings"
)

type module struct {
	Path     string
	Version  string
	Main     bool
	Indirect bool
	Replace  *module
	Error    *struct{ Err string }
}

type graph struct {
	modules  map[string]module
	required map[string]module
	direct   map[string]bool
	edges    map[string]map[string]bool
}

var (
	moduleName = regexp.MustCompile(`^[A-Za-z0-9.-]+\.[A-Za-z0-9.-]+(/[A-Za-z0-9._~-]+)*$`)
	version    = regexp.MustCompile(`^v[0-9]+\.[0-9]+\.[0-9]+([+-][A-Za-z0-9.+-]+)?$`)
	vcsMajor   = regexp.MustCompile(`/v[0-9]+$`)
	vcsGoPkgIn = regexp.MustCompile(`^gopkg\.in/([^/]+/)?([^.]+)\..*$`)
)

func collectGraph(ctx context.Context, env []string, dir string) (graph, error) {
	data, err := child(ctx, env, dir, commandLimit, "go", "list", "-mod=readonly", "-m", "-json", "all")
	if err != nil {
		return graph{}, errors.New("selected Go module graph unavailable; warm the public cache first")
	}
	modules, err := parseModules(data)
	if err != nil {
		return graph{}, err
	}
	g := graph{modules: modules, required: make(map[string]module), direct: make(map[string]bool)}
	names := make([]string, 0, len(modules))
	for name := range modules {
		names = append(names, name)
	}
	slices.Sort(names)
	for i := 0; i < len(names); i += 20 {
		chunk := names[i:min(i+20, len(names))]
		args := append([]string{"mod", "why", "-m", "-vendor"}, chunk...)
		why, err := child(ctx, env, dir, commandLimit, "go", args...)
		if err != nil {
			return graph{}, errors.New("cannot determine package reachability for selected Go modules")
		}
		included, err := parseWhy(why, chunk)
		if err != nil {
			return graph{}, err
		}
		for name, reachable := range included {
			if reachable {
				g.required[name] = modules[name]
				if !modules[name].Indirect {
					g.direct[name] = true
				}
			}
		}
	}
	if len(g.required) == 0 || len(g.direct) == 0 {
		return graph{}, errors.New("NexVox graph unexpectedly has no reachable direct dependencies")
	}
	rawGraph, err := child(ctx, env, dir, commandLimit, "go", "mod", "graph")
	if err != nil {
		return graph{}, errors.New("cannot read Go dependency edges")
	}
	g.edges, err = effectiveEdges(rawGraph, g)
	if err != nil {
		return graph{}, err
	}
	return g, nil
}

func effectiveEdges(data []byte, g graph) (map[string]map[string]bool, error) {
	edges := map[string]map[string]bool{nexvoxModule: {}}
	for name := range g.required {
		edges[name] = make(map[string]bool)
	}
	for line := range strings.SplitSeq(strings.TrimSpace(string(data)), "\n") {
		fields := strings.Fields(line)
		if len(fields) != 2 {
			return nil, errors.New("malformed Go dependency graph edge")
		}
		from, fromVer, _ := strings.Cut(fields[0], "@")
		to, _, _ := strings.Cut(fields[1], "@")
		// Keep effective source versions, and resolve dependency targets via MVS.
		// 保留生效的源版本，并通过最小版本选择解析依赖目标。
		if from != nexvoxModule && (g.required[from].Path == "" || g.required[from].Version != fromVer) {
			continue
		}
		if g.required[to].Path != "" && (from != nexvoxModule || g.direct[to]) {
			edges[from][to] = true
		}
	}
	if len(edges[nexvoxModule]) != len(g.direct) {
		return nil, errors.New("Go graph omits reachable direct dependencies")
	}
	return edges, nil
}

func parseModules(data []byte) (map[string]module, error) {
	modules := make(map[string]module)
	seenRoot := false
	d := json.NewDecoder(bytes.NewReader(data))
	for {
		var m module
		err := d.Decode(&m)
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil || m.Replace != nil || m.Error != nil || !moduleName.MatchString(m.Path) {
			return nil, errors.New("invalid Go graph or unsupported module replacement")
		}
		if m.Main {
			if seenRoot || m.Path != nexvoxModule || m.Version != "" {
				return nil, errors.New("unexpected main module in Go graph")
			}
			seenRoot = true
		} else {
			if m.Path == nexvoxModule || !version.MatchString(m.Version) || modules[m.Path].Path != "" {
				return nil, errors.New("unknown, duplicate, or unversioned module")
			}
			modules[m.Path] = m
		}
	}
	if !seenRoot {
		return nil, errors.New("NexVox root module missing")
	}
	return modules, nil
}

func parseWhy(data []byte, chunk []string) (map[string]bool, error) {
	valid := make(map[string]bool, len(chunk))
	for _, name := range chunk {
		valid[name] = true
	}
	result := make(map[string]bool, len(chunk))
	raw := strings.TrimSpace(strings.ReplaceAll(string(data), "\r\n", "\n"))
	for _, group := range strings.Split(raw, "\n\n") {
		head, body, ok := strings.Cut(group, "\n")
		name, header := strings.CutPrefix(head, "# ")
		if !ok || !header || !valid[name] || body == "" {
			return nil, errors.New("malformed Go module reachability report")
		}
		if _, exists := result[name]; exists {
			return nil, errors.New("duplicate Go module reachability record")
		}
		excluded := body == "(main module does not need to vendor module "+name+")"
		if !excluded {
			for _, line := range strings.Split(body, "\n") {
				if !moduleName.MatchString(line) {
					return nil, errors.New("invalid Go module reachability path")
				}
			}
		}
		result[name] = !excluded
	}
	if len(result) != len(chunk) {
		return nil, errors.New("incomplete Go module reachability report")
	}
	return result, nil
}

type document struct {
	Schema      string       `json:"$schema"`
	BOMFormat   string       `json:"bomFormat"`
	SpecVersion string       `json:"specVersion"`
	Version     int          `json:"version"`
	Metadata    metadata     `json:"metadata"`
	Components  []component  `json:"components"`
	Deps        []dependency `json:"dependencies"`
}

type metadata struct {
	Tools []toolMetadata `json:"tools"`
	Root  component      `json:"component"`
}

type component struct {
	Ref     string     `json:"bom-ref"`
	Type    string     `json:"type"`
	Name    string     `json:"name"`
	Version string     `json:"version"`
	Scope   string     `json:"scope"`
	PURL    string     `json:"purl"`
	Hashes  []digest   `json:"hashes"`
	Refs    []external `json:"externalReferences"`
}

type toolMetadata struct {
	Vendor  string     `json:"vendor"`
	Name    string     `json:"name"`
	Version string     `json:"version"`
	Hashes  []digest   `json:"hashes"`
	Refs    []external `json:"externalReferences"`
}

type digest struct {
	Algorithm string `json:"alg"`
	Content   string `json:"content"`
}

type external struct {
	URL  string `json:"url"`
	Type string `json:"type"`
}

type dependency struct {
	Ref  string   `json:"ref"`
	Deps []string `json:"dependsOn"`
}

// validate also rejects unexpected fields that could carry checkout metadata.
// validate 也拒绝可能携带本地工作区信息的非预期字段。
func validate(data []byte, g graph) error {
	var d document
	if err := jsonv2.Unmarshal(data, &d, jsonv2.RejectUnknownMembers(true)); err != nil ||
		d.BOMFormat != "CycloneDX" || d.SpecVersion != "1.6" || d.Version != 1 ||
		d.Schema != "http://cyclonedx.org/schema/bom-1.6.schema.json" {
		return errors.New("invalid or unexpected CycloneDX 1.6 JSON")
	}
	root := d.Metadata.Root
	if len(d.Metadata.Tools) != 1 || !validToolMetadata(d.Metadata.Tools[0]) ||
		!validComponent(root, nexvoxModule, "", true) {
		return errors.New("invalid CycloneDX root or generator metadata")
	}
	if len(d.Components) != len(g.required) {
		return errors.New("CycloneDX component count does not match the Go graph")
	}
	refs := map[string]string{root.Ref: root.Name}
	names := make(map[string]bool, len(d.Components))
	for _, c := range d.Components {
		expected, included := g.required[c.Name]
		if !included || names[c.Name] || !validComponent(c, expected.Path, expected.Version, false) {
			return errors.New("unexpected, duplicate, or invalid CycloneDX component")
		}
		names[c.Name], refs[c.Ref] = true, c.Name
	}
	if len(d.Deps) != len(refs) {
		return errors.New("CycloneDX dependency record count does not match components")
	}
	found := make(map[string]bool, len(d.Deps))
	for _, dep := range d.Deps {
		if refs[dep.Ref] == "" || found[dep.Ref] {
			return errors.New("duplicate or unknown CycloneDX dependency reference")
		}
		found[dep.Ref] = true
		targets := make(map[string]bool)
		for _, target := range dep.Deps {
			if name := refs[target]; name == "" || target == dep.Ref || targets[name] {
				return errors.New("invalid CycloneDX dependency edge")
			} else {
				targets[name] = true
			}
		}
		expected := g.edges[refs[dep.Ref]]
		if len(targets) != len(expected) {
			return errors.New("CycloneDX edges do not match the effective Go graph")
		}
		for name := range expected {
			if !targets[name] {
				return errors.New("CycloneDX omits an effective Go dependency")
			}
		}
	}
	return nil
}

func validComponent(c component, name, ver string, root bool) bool {
	purl := "pkg:golang/" + name
	if ver != "" {
		purl += "@" + ver
	}
	if c.Name != name || c.Version != ver || c.PURL != purl ||
		c.Ref != purl+"?type=module" || !validRefs(c.Refs, vcsRefs(name)) {
		return false
	}
	if root {
		return c.Type == "application" && c.Scope == "" && len(c.Hashes) == 0
	}
	return c.Type == "library" && (c.Scope == "required" || c.Scope == "optional") &&
		len(c.Hashes) == 1 && c.Hashes[0].Algorithm == "SHA-256" && validHex(c.Hashes[0].Content, 32)
}

func validToolMetadata(t toolMetadata) bool {
	if t.Vendor != "CycloneDX" || t.Name != "cyclonedx-gomod" || t.Version != toolVersion ||
		!validRefs(t.Refs, []external{{"https://github.com/CycloneDX/cyclonedx-gomod", "vcs"}, {"https://cyclonedx.org", "website"}}) {
		return false
	}
	expected := map[string]int{"MD5": 16, "SHA-1": 20, "SHA-256": 32, "SHA-384": 48, "SHA-512": 64}
	for _, h := range t.Hashes {
		size := expected[h.Algorithm]
		if size == 0 || !validHex(h.Content, size) {
			return false
		}
		delete(expected, h.Algorithm)
	}
	return len(expected) == 0
}

func validHex(raw string, n int) bool {
	if len(raw) != hex.EncodedLen(n) || strings.ToLower(raw) != raw {
		return false
	}
	_, err := hex.DecodeString(raw)
	return err == nil
}

func vcsRefs(name string) []external {
	if strings.HasPrefix(name, "github.com/") {
		return []external{{"https://" + vcsMajor.ReplaceAllString(name, ""), "vcs"}}
	}
	if found := vcsGoPkgIn.FindStringSubmatch(name); len(found) == 3 {
		owner := found[1]
		if owner == "" {
			owner = "go-"
		}
		return []external{{"https://github.com/" + owner + found[2], "vcs"}}
	}
	return nil
}

func validRefs(got, want []external) bool { return slices.Equal(got, want) }
