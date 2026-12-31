package main

import (
	"context"
	json "encoding/json/v2"
	"fmt"
	"go/ast"
	"go/parser"
	"go/token"
	"maps"
	"os"
	"path/filepath"
	"reflect"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"testing"

	"github.com/benemon/wherry/internal/catalog"
	busclient "github.com/benemon/wherry/internal/client"
	"github.com/benemon/wherry/internal/operator"
)

func docRead(t *testing.T, path string) string {
	t.Helper()
	b, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	return string(b)
}

func docSection(t *testing.T, doc, heading string) string {
	t.Helper()
	_, section, ok := strings.Cut(doc, "\n"+heading+"\n")
	if !ok {
		t.Fatalf("missing section %s", heading)
	}
	section, _, _ = strings.Cut(section, "\n## ")
	return section
}

func docNames(s string) []string {
	var names []string
	for _, m := range regexp.MustCompile("`([^`]+)`").FindAllStringSubmatch(s, -1) {
		names = append(names, m[1])
	}
	return names
}

func docTable(section string) [][]string {
	var rows [][]string
	for _, line := range strings.Split(section, "\n") {
		if strings.HasPrefix(line, "| `") {
			rows = append(rows, strings.Split(line, "|"))
		}
	}
	return rows
}

func docFirstTable(section string) [][]string {
	var rows [][]string
	started := false
	for _, line := range strings.Split(section, "\n") {
		if strings.HasPrefix(line, "| `") {
			started = true
			rows = append(rows, strings.Split(line, "|"))
		} else if started && !strings.HasPrefix(line, "|") {
			break
		}
	}
	return rows
}

func docEqual(t *testing.T, label string, got, want []string) {
	t.Helper()
	got = slices.Sorted(slices.Values(got))
	want = slices.Sorted(slices.Values(want))
	if !slices.Equal(got, want) {
		t.Errorf("%s: docs %v; code %v", label, got, want)
	}
}

func docAST(t *testing.T, path string) *ast.File {
	t.Helper()
	f, err := parser.ParseFile(token.NewFileSet(), path, nil, 0)
	if err != nil {
		t.Fatal(err)
	}
	return f
}

func docLiteral(e ast.Expr) string {
	if b, ok := e.(*ast.BasicLit); ok && b.Kind == token.STRING {
		s, _ := strconv.Unquote(b.Value)
		return s
	}
	return ""
}

func docTags(typ reflect.Type) []string {
	var names []string
	for i := 0; i < typ.NumField(); i++ {
		tag := strings.Split(typ.Field(i).Tag.Get("yaml"), ",")
		if slices.Contains(tag, "inline") {
			names = append(names, docTags(typ.Field(i).Type)...)
			continue
		}
		if name := tag[0]; name != "" && name != "-" {
			names = append(names, name)
		}
	}
	return names
}

func docTools(t *testing.T) map[string][]string {
	t.Helper()
	session := mcpSession(t, func() (*busclient.Host, error) { t.Fatal("listing tools must not connect to the bus"); return nil, nil }, nil)
	result, err := session.ListTools(context.Background(), nil)
	if err != nil {
		t.Fatal(err)
	}
	tools := map[string][]string{}
	for _, tool := range result.Tools {
		encoded, err := json.Marshal(tool.InputSchema)
		if err != nil {
			t.Fatal(err)
		}
		var schema struct {
			Properties map[string]any `json:"properties"`
		}
		if err := json.Unmarshal(encoded, &schema); err != nil {
			t.Fatal(err)
		}
		tools[tool.Name] = nil
		for name := range schema.Properties {
			tools[tool.Name] = append(tools[tool.Name], name)
		}
	}
	return tools
}

func TestMCPDocumentedNames(t *testing.T) {
	doc := docRead(t, "../../docs/mcp.md")
	rows := docTable(strings.Split(doc, "\n- ")[0])
	documented := map[string][]string{}
	for _, row := range rows {
		documented[docNames(row[1])[0]] = docNames(row[2])
	}
	var registered []string
	for name, fields := range docTools(t) {
		registered = append(registered, name)
		docEqual(t, name+" inputs", documented[name], fields)
	}
	var codes []string
	ast.Inspect(docAST(t, "mcp.go"), func(n ast.Node) bool {
		if kv, ok := n.(*ast.KeyValueExpr); ok {
			if key, ok := kv.Key.(*ast.Ident); ok && key.Name == "Code" {
				codes = append(codes, docLiteral(kv.Value))
			}
		}
		return true
	})
	var tools []string
	for name := range documented {
		tools = append(tools, name)
	}
	docEqual(t, "tools", tools, registered)
	var listed []string
	for _, row := range docTable(docSection(t, doc, "## Errors")) {
		listed = append(listed, docNames(row[1])...)
	}
	docEqual(t, "error codes", listed, slices.Compact(slices.Sorted(slices.Values(codes))))
}

func TestCodexMarketplace(t *testing.T) {
	var market struct {
		Name    string `json:"name"`
		Plugins []struct {
			Name   string `json:"name"`
			Source struct {
				Source string `json:"source"`
				Path   string `json:"path"`
			} `json:"source"`
		} `json:"plugins"`
	}
	if err := json.Unmarshal([]byte(docRead(t, "../../.agents/plugins/marketplace.json")), &market); err != nil {
		t.Fatal(err)
	}
	var plugin struct {
		Name string `json:"name"`
	}
	if err := json.Unmarshal([]byte(docRead(t, "../../plugins/wherry/plugin.json")), &plugin); err != nil {
		t.Fatal(err)
	}
	for _, entry := range market.Plugins {
		if entry.Name == plugin.Name && entry.Source.Source == "local" && entry.Source.Path == "./plugins/wherry" {
			want := "codex plugin add " + entry.Name + "@" + market.Name
			if !slices.Contains(strings.Split(docRead(t, "../../docs/operations-hosts.md"), "\n"), want) {
				t.Errorf("operations-hosts.md lacks %q", want)
			}
			return
		}
	}
	t.Fatalf("Codex marketplace does not list %q from ./plugins/wherry", plugin.Name)
}

func TestAgentDocumentedNames(t *testing.T) {
	_, list, ok := strings.Cut(docRead(t, "../../plugins/AGENTS.snippet.md"), "its tools do the\nsame: ")
	if !ok {
		t.Fatal("AGENTS.snippet.md lists no MCP tools")
	}
	list, _, _ = strings.Cut(list, ".")
	var tools []string
	for name := range docTools(t) {
		tools = append(tools, name)
	}
	docEqual(t, "AGENTS.snippet.md tools", docNames(list), tools)
}

func TestConfigurationDocumentedFields(t *testing.T) {
	for _, tc := range []struct {
		page, heading string
		value         any
	}{
		{"configuration-host.md", "## Client configuration", busclient.Config{}},
		{"configuration-host.md", "## Bundle", operator.Bundle{}},
		{"configuration-operator.md", "## Operator working directory", operatorConfig{}},
		{"configuration-operator.md", "## Pool terms", poolConfig{}},
		{"configuration-receiver.md", "## Receiver local configuration", receiverLocalConfig{}},
	} {
		var fields []string
		for _, row := range docFirstTable(docSection(t, docRead(t, "../../docs/"+tc.page), tc.heading)) {
			fields = append(fields, docNames(row[1])...)
		}
		docEqual(t, tc.heading, fields, docTags(reflect.TypeOf(tc.value)))
	}
	receiver := docSection(t, docRead(t, "../../docs/configuration-receiver.md"), "## Receiver configuration")
	for _, tc := range []struct {
		marker string
		value  any
	}{
		{"", receiverFile{}},
		{"Each plugin\nentry:", receiverPlugin{}},
		{"Each profile entry:", receiverProfile{}},
	} {
		section := receiver
		if tc.marker != "" {
			var ok bool
			_, section, ok = strings.Cut(section, tc.marker)
			if !ok {
				t.Fatalf("missing receiver configuration table after %q", tc.marker)
			}
		}
		var fields []string
		for _, row := range docFirstTable(section) {
			fields = append(fields, docNames(row[1])...)
		}
		docEqual(t, "receiver configuration after "+tc.marker, fields, docTags(reflect.TypeOf(tc.value)))
	}
	var variables []string
	for _, table := range []struct{ page, heading string }{
		{"configuration-host.md", "## Environment variables"},
		{"configuration-development.md", "## Which environment variables apply"},
	} {
		for _, row := range docTable(docSection(t, docRead(t, "../../docs/"+table.page), table.heading)) {
			variables = append(variables, docNames(row[1])...)
		}
	}
	variables = slices.Compact(slices.Sorted(slices.Values(variables)))
	var reads []string
	for _, path := range []string{"command.go", "dev.go", "../../internal/client/config.go"} {
		ast.Inspect(docAST(t, path), func(n ast.Node) bool {
			call, ok := n.(*ast.CallExpr)
			if !ok || len(call.Args) == 0 {
				return true
			}
			function := ""
			switch f := call.Fun.(type) {
			case *ast.Ident:
				function = f.Name
			case *ast.SelectorExpr:
				function = f.Sel.Name
			}
			if function == "Getenv" || function == "LookupEnv" || function == "xdgDir" {
				if name := docLiteral(call.Args[0]); name != "" {
					reads = append(reads, name)
				}
			}
			return true
		})
	}
	docEqual(t, "environment variables", variables, slices.Compact(slices.Sorted(slices.Values(reads))))
}

// No page outside upgrade.md describes a ca_file of wherry's own, a bundle ca or --prompt-file: trust is the machine's
// plus ca_cert, and a prompt is --prompt's text, @FILE or @-. The Nomad plugin's own tls.ca_file stays. No page gives
// ca_cert a path in place of the PEM, and none says SSL_CERT_FILE replaces the roots on Linux, where it replaces the
// default bundle files alone. No install page names renaming agent: claude or mkdir.
func TestDocsNameNoCA(t *testing.T) {
	pages, err := filepath.Glob("../../docs/*.md")
	if err != nil || len(pages) == 0 {
		t.Fatal("no docs", err)
	}
	removed := regexp.MustCompile("`ca_file`|`ca`|^\\s*ca_file:|^\\s*ca:|--ca-file|kafka-ca|--prompt-file|`prompt_file`|--super-user-password-file")
	caCertPath := regexp.MustCompile("ca_cert:\\s*[\"'@/~.]|ca_cert:\\s*\\S+\\.(pem|crt)|`ca_cert`[^.]*\\bpath\\b")
	linuxReplaces := regexp.MustCompile("(?i)SSL_CERT_FILE[^.]*replaces[^.]*Linux|Linux[^.]*SSL_CERT_FILE[^.]*replaces[^.]*roots")
	for _, page := range pages {
		name := filepath.Base(page)
		for i, line := range strings.Split(docRead(t, page), "\n") {
			if name != "upgrade.md" && !strings.Contains(line, "nomad-ca.pem") && removed.MatchString(line) {
				t.Errorf("%s:%d names a CA wherry no longer carries, --prompt-file or --super-user-password-file: %s", name, i+1, strings.TrimSpace(line))
			}
			if caCertPath.MatchString(line) {
				t.Errorf("%s:%d names ca_cert as a path: %s", name, i+1, strings.TrimSpace(line))
			}
			if linuxReplaces.MatchString(line) {
				t.Errorf("%s:%d says SSL_CERT_FILE replaces the roots on Linux: %s", name, i+1, strings.TrimSpace(line))
			}
			if strings.HasPrefix(name, "install") && (strings.Contains(line, "`agent: claude`") || strings.Contains(line, "mkdir")) {
				t.Errorf("%s:%d: %s", name, i+1, strings.TrimSpace(line))
			}
		}
	}
}

// installShortcut matches a host command without its host word: one dayToDay runs.
var installShortcut = regexp.MustCompile(`\bwherry (` + strings.Join(slices.Sorted(maps.Keys(dayToDay)), "|") + `)\b`)

var (
	installHostFirst   = regexp.MustCompile(`--host\b.*--tenant\b`)
	installOldApply    = regexp.MustCompile(`apply --(pool|receiver)[ =]([a-z0-9][a-z0-9-]*|<(name|pool|receiver)>)([^a-z0-9./-]|$)`)
	installUpperWord   = regexp.MustCompile(`\b(TENANT|HOST|POOL|RECEIVER|RUN_ID)\b`)
	installUpperValue  = regexp.MustCompile(`(--[a-z][a-z-]*[ =]|@)[A-Z][A-Z0-9_]+([^A-Za-z0-9_.=-]|$)`)
	installUpperAngle  = regexp.MustCompile(`<[A-Za-z][^<>]*[A-Z][^<>]*>`)
	installUpperToken  = regexp.MustCompile(`^[A-Z][A-Z0-9_]*[A-Z0-9]$`)
	installTableHeader = regexp.MustCompile(`^\s*[A-Z][A-Z_]*( +[A-Z][A-Z_]*)+$`)
	installCodeSpan    = regexp.MustCompile("`([^`]+)`")
	installNames       = []struct {
		kind    string
		pattern *regexp.Regexp
	}{
		{"tenant", regexp.MustCompile(`--tenant[ =]([a-z0-9][a-z0-9-]*)`)},
		{"host", regexp.MustCompile(`--host[ =]([a-z0-9][a-z0-9-]*)`)},
		{"working directory", regexp.MustCompile(`--dir[ =]([a-z0-9][a-z0-9-]*)`)},
		{"pool", regexp.MustCompile(`--pool[ =]([a-z0-9][a-z0-9-]*)(?:[^a-z0-9./-]|$)`)},
		{"receiver", regexp.MustCompile(`--receiver[ =]([a-z0-9][a-z0-9-]*)(?:[^a-z0-9./-]|$)`)},
		{"agent", regexp.MustCompile(`--agent[ =]([a-z0-9][a-z0-9-]*)`)},
		{"pool", regexp.MustCompile(`\bpools/([a-z0-9][a-z0-9-]*)(?:\.yaml|/)`)},
		{"receiver", regexp.MustCompile(`\breceivers/([a-z0-9][a-z0-9-]*)(?:\.yaml|\.config\.yaml|\.bundle|/)`)},
		{"tenant", regexp.MustCompile(`\bbundles/hosts/([a-z0-9][a-z0-9-]*)/`)},
		{"host", regexp.MustCompile(`\bbundles/hosts/[a-z0-9-]+/([a-z0-9][a-z0-9-]*)\.bundle`)},
		{"host", regexp.MustCompile(`\bhost init (?:--[a-z-]+ \S+ )*([a-z0-9][a-z0-9-]*)\.bundle`)},
		{"tenant", regexp.MustCompile("\\btenant(?:=| `)([a-z0-9][a-z0-9-]*)")},
		{"host", regexp.MustCompile("\\bhost(?:=| `)([a-z0-9][a-z0-9-]*)")},
		{"pool", regexp.MustCompile("\\bpool(?:=| `)([a-z0-9][a-z0-9-]*)")},
		{"receiver", regexp.MustCompile("\\breceiver(?:=| `)([a-z0-9][a-z0-9-]*)")},
		{"agent", regexp.MustCompile("\\bagent(?:=| `)([a-z0-9][a-z0-9-]*)")},
		{"pool", regexp.MustCompile(`\bpool ([a-z0-9][a-z0-9-]*) agent [a-z0-9-]+: (?:not )?ready`)},
		{"agent", regexp.MustCompile(`\bagent ([a-z0-9][a-z0-9-]*): (?:not )?ready`)},
		{"pool", regexp.MustCompile(`^\s*pool ([a-z0-9][a-z0-9-]*)\s*$`)},
		{"host", regexp.MustCompile(`^\s*host ([a-z0-9][a-z0-9-]*)\s*$`)},
		{"pool", regexp.MustCompile(`^\s*pool: ([a-z0-9][a-z0-9-]*)`)},
		{"agent", regexp.MustCompile(`^\s*(?:default_)?agent: ([a-z0-9][a-z0-9-]*)`)},
		{"pool or receiver", regexp.MustCompile(`^name: ([a-z0-9][a-z0-9-]*)`)},
	}
)

// installExampleNames reads install.md's table of example names, by kind.
func installExampleNames(t *testing.T) map[string][]string {
	t.Helper()
	names := map[string][]string{}
	for _, line := range strings.Split(docSection(t, docRead(t, "../../docs/install.md"), "## Example names"), "\n") {
		cells := strings.Split(line, "|")
		if len(cells) == 4 && strings.HasPrefix(cells[2], " `") {
			names[strings.TrimSpace(cells[1])] = docNames(cells[2])
		}
	}
	if len(names) == 0 {
		t.Fatal("install.md has no table of example names")
	}
	names["pool or receiver"] = slices.Concat(names["pool"], names["receiver"])
	return names
}

// installCommands are the commands a line gives: each line of a code block, and each code span that starts with wherry
// or with a verb of wherry operator or the host word.
func installCommands(line string, inBlock bool) []string {
	if inBlock {
		command, _, _ := strings.Cut(line, "#")
		return []string{command}
	}
	var commands []string
	for _, span := range installCodeSpan.FindAllStringSubmatch(line, -1) {
		first, _, _ := strings.Cut(span[1], " ")
		if first == "wherry" || first == "host" || operatorUsage[first] != "" && first != "" {
			commands = append(commands, span[1])
		}
	}
	return commands
}

// installProblems lists the lines of text, numbered from first, that use a shortcut host command, put --host before
// --tenant, write a placeholder in uppercase, use an example name allowed refuses, or, unless oldForms, give apply a
// pool or receiver name.
func installProblems(text string, first int, allowed func(kind, value string) bool, oldForms bool) []string {
	var problems []string
	lines := strings.Split(text, "\n")
	inBlock := false
	for i, line := range lines {
		if strings.HasPrefix(strings.TrimSpace(line), "```") {
			inBlock = !inBlock
			continue
		}
		var found []string
		if installShortcut.MatchString(line) {
			found = append(found, "a shortcut host command")
		}
		// A command continued with a backslash, or a code span wrapped onto the next line, is one command.
		joined := line
		if i+1 < len(lines) && (strings.HasSuffix(line, "\\") || strings.Count(line, "`")%2 == 1) {
			joined += " " + lines[i+1]
		}
		if installHostFirst.MatchString(joined) {
			found = append(found, "--host before --tenant")
		}
		if !oldForms && installOldApply.MatchString(line) {
			found = append(found, "apply given a name")
		}
		// A table's header row, which commands print, is no placeholder.
		header := inBlock && installTableHeader.MatchString(line)
		upper := !header && installUpperWord.MatchString(line) || installUpperValue.MatchString(line) || installUpperAngle.MatchString(line)
		for _, command := range installCommands(line, inBlock) {
			fields := strings.Fields(command)
			if len(fields) < 2 || inBlock && fields[0] != "wherry" {
				continue
			}
			for _, token := range fields[1:] {
				if token = strings.Trim(token, ",.;:()[]|"); !strings.Contains(token, "=") && installUpperToken.MatchString(token) {
					upper = true
				}
			}
		}
		if upper {
			found = append(found, "an uppercase placeholder")
		}
		for _, name := range installNames {
			for _, match := range name.pattern.FindAllStringSubmatchIndex(line, -1) {
				value := line[match[2]:match[3]]
				// Nomad's node pool belongs to the platform.
				if !allowed(name.kind, value) && !strings.HasSuffix(line[:match[0]], "node ") {
					found = append(found, name.kind+" "+value+" outside install.md's example names")
				}
			}
		}
		if len(found) > 0 {
			problems = append(problems, fmt.Sprintf("%d: %s: %s", first+i, strings.Join(found, "; "), strings.TrimSpace(line)))
		}
	}
	return problems
}

// The install pages, and with WHERRY_PLUGINS_DIR naming a wherry-plugins checkout the plugin install regions they
// include, give each host command in full, --tenant before --host, placeholders as lowercase <name>, the example names
// of install.md's table and apply a path. quickstart-development.md also names the objects wherry dev creates and its
// agents, the catalog's and mock; upgrade.md names the apply forms it replaces.
func TestInstallDocsConsistent(t *testing.T) {
	names := installExampleNames(t)
	pages, err := filepath.Glob("../../docs/install*.md")
	if err != nil || len(pages) == 0 {
		t.Fatal("no install pages", err)
	}
	pages = append(pages, "../../docs/quickstart-development.md", "../../docs/upgrade.md")
	c, err := catalog.Embedded()
	if err != nil {
		t.Fatal(err)
	}
	table := func(kind, value string) bool { return slices.Contains(names[kind], value) }
	dev := map[string]string{"tenant": devTenant, "host": devHost, "pool": devPool, "receiver": devReceiver}
	for _, page := range pages {
		allowed := table
		if filepath.Base(page) == "quickstart-development.md" {
			allowed = func(kind, value string) bool {
				if _, ok := c.Entry(value); kind == "agent" && (ok || value == "mock") {
					return true
				}
				return table(kind, value) || dev[kind] == value
			}
		}
		for _, problem := range installProblems(docRead(t, page), 1, allowed, filepath.Base(page) == "upgrade.md") {
			t.Errorf("%s:%s", filepath.Base(page), problem)
		}
	}
	// The command reference matches the CLI's usage text, which holds the placeholder rule; its examples name other objects.
	for _, page := range []string{"commands.md", "commands-dev.md"} {
		for _, problem := range installProblems(docRead(t, "../../docs/"+page), 1, func(string, string) bool { return true }, true) {
			if strings.Contains(problem, "an uppercase placeholder") {
				t.Errorf("%s:%s", page, problem)
			}
		}
	}
	plugins := os.Getenv("WHERRY_PLUGINS_DIR")
	if plugins == "" {
		t.Log("WHERRY_PLUGINS_DIR is unset, as in CI: the plugin install regions are not checked here; the wherry-plugins change that adopts these forms checks them")
		return
	}
	for _, plugin := range []string{"nomad", "kubernetes", "systemd"} {
		readme := docRead(t, filepath.Join(plugins, plugin, "README.md"))
		before, region, ok := strings.Cut(readme, "<!-- #region install -->\n")
		region, _, ended := strings.Cut(region, "<!-- #endregion install -->")
		if !ok || !ended {
			t.Errorf("%s/README.md has no install region", plugin)
			continue
		}
		for _, problem := range installProblems(region, strings.Count(before, "\n")+2, table, false) {
			t.Errorf("%s/README.md:%s", plugin, problem)
		}
	}
}
