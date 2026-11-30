package main

import (
	"bytes"
	"go/ast"
	"go/parser"
	"go/token"
	"path/filepath"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"testing"
)

// helpUpper matches an uppercase word; helpWords are the uppercase words the help text uses as words, not placeholders.
var (
	helpUpper = regexp.MustCompile(`(?:^|[^A-Za-z0-9_@-])([A-Z][A-Z0-9_]+)(?:[^A-Za-z0-9_-]|$)`)
	helpWords = []string{"PEM", "CA", "RFC", "URL", "SSH", "S3", "MCP", "JSON", "TLS", "HTTPS", "API", "PATH", "SCRAM"}
)

// helpTexts is what the CLI prints for --help at each group and command, and every usage line in its source.
func helpTexts(t *testing.T) map[string]string {
	t.Helper()
	t.Setenv("HOME", t.TempDir())
	t.Setenv("WHERRY_CONFIG", "")
	commands := [][]string{{}, {"operator"}, {"host"}, {"receiver"}, {"dev"}, {"version"}}
	for verb := range operatorUsage {
		if verb != "" {
			commands = append(commands, []string{"operator", verb})
		}
	}
	for _, verb := range []string{"init", "rotate", "receivers", "mcp", "submit", "result", "status", "events", "logs", "cancel"} {
		commands = append(commands, []string{"host", verb}, []string{verb})
	}
	for _, verb := range []string{"run", "rotate"} {
		commands = append(commands, []string{"receiver", verb})
	}
	for _, verb := range []string{"init", "up", "down"} {
		commands = append(commands, []string{"dev", verb})
	}
	texts := map[string]string{}
	for _, command := range commands {
		var out bytes.Buffer
		run(append(slices.Clone(command), "--help"), &out, &out)
		texts["wherry "+strings.Join(command, " ")+" --help"] = out.String()
	}
	files, err := filepath.Glob("*.go")
	if err != nil {
		t.Fatal(err)
	}
	fset := token.NewFileSet()
	for _, file := range files {
		if strings.HasSuffix(file, "_test.go") {
			continue
		}
		parsed, err := parser.ParseFile(fset, file, nil, 0)
		if err != nil {
			t.Fatal(err)
		}
		ast.Inspect(parsed, func(node ast.Node) bool {
			if lit, ok := node.(*ast.BasicLit); ok && lit.Kind == token.STRING {
				if text, err := strconv.Unquote(lit.Value); err == nil && strings.Contains(text, "usage:") {
					texts[fset.Position(lit.Pos()).String()] = text
				}
			}
			return true
		})
	}
	return texts
}

// The CLI's help and usage text write each placeholder as a lowercase <name>, as the docs do.
func TestHelpUsesLowercasePlaceholders(t *testing.T) {
	for where, text := range helpTexts(t) {
		for _, match := range helpUpper.FindAllStringSubmatch(text, -1) {
			if !slices.Contains(helpWords, match[1]) {
				t.Errorf("%s: uppercase placeholder %s in %q", where, match[1], text)
			}
		}
	}
}

// usageForms are the command lines one operator usage string allows: each form between " | ", and each alternative of a
// form's one word of alternatives, such as tenants|pools or <id>|--all.
func usageForms(usage string) []string {
	usage = strings.TrimPrefix(usage, "usage: ")
	fields := strings.Fields(usage)
	var forms []string
	for i, form := range strings.Split(usage, " | ") {
		if i > 0 {
			form = fields[0] + " " + fields[1] + " " + form
		}
		words := strings.Fields(form)
		expanded := false
		for j, word := range words {
			if strings.Contains(word, "|") && !strings.ContainsAny(word, "[]") {
				for _, alternative := range strings.Split(word, "|") {
					forms = append(forms, strings.Join(slices.Concat(words[:j], []string{alternative}, words[j+1:]), " "))
				}
				expanded = true
				break
			}
		}
		if !expanded {
			forms = append(forms, strings.ReplaceAll(form, " [-]", ""))
		}
	}
	return forms
}

// docs/commands.md gives every form of each operator command's usage as a line of its own, as the binary prints it.
func TestCommandReferenceMatchesOperatorUsage(t *testing.T) {
	var lines []string
	pending := ""
	for _, line := range strings.Split(docRead(t, "../../docs/commands.md"), "\n") {
		if line = pending + strings.TrimSpace(line); strings.HasSuffix(line, " \\") {
			pending = strings.TrimSuffix(line, "\\")
			continue
		}
		pending = ""
		lines = append(lines, line)
	}
	for verb, usage := range operatorUsage {
		if verb == "" {
			continue
		}
		for _, form := range usageForms(usage) {
			if !slices.Contains(lines, form) {
				t.Errorf("docs/commands.md has no line %q, a form of %q", form, usage)
			}
		}
	}
}
