package main

import (
	"bytes"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"regexp"
	"strconv"
	"strings"
	"text/tabwriter"

	"gopkg.in/yaml.v3"
)

// errFormat is a --format value other than json or yaml, a usage error.
var errFormat = &exitError{2, errors.New("--format takes json or yaml")}

// checkFormat refuses a --format value other than json or yaml.
func checkFormat(format string) error {
	if format == "" || format == "json" || format == "yaml" {
		return nil
	}
	return errFormat
}

// formatErr is an error of a command whose flags parsed, with the format its error prints in.
type formatErr struct {
	err    error
	format string
}

func (e formatErr) Error() string { return e.err.Error() }

func (e formatErr) Unwrap() error { return e.err }

// formatFlag registers --format, which -F names too once shortened.
func formatFlag(flags *flag.FlagSet) *string {
	return flags.String("format", "", "print the result as json or yaml")
}

// inFormat is err as it prints under format, json or yaml, once the flags parsed.
func inFormat(err error, format string) error {
	if err != nil && format != "" {
		return formatErr{err, format}
	}
	return err
}

// hint is a command that follows an action, error or warning: where it runs when not where the user is, operator,
// host or receiver.
type hint struct {
	Command string `json:"command"`
	Where   string `json:"where,omitempty"`
}

func (h hint) String() string {
	if h.Where != "" {
		return h.Command + " (on the " + h.Where + ")"
	}
	return h.Command
}

// hintedError is an error with the commands to run next.
type hintedError struct {
	err  error
	next []hint
}

func (e *hintedError) Error() string { return e.err.Error() }

func (e *hintedError) Unwrap() error { return e.err }

// errorObject is an error as --format prints it on stderr.
type errorObject struct {
	Error string `json:"error"`
	Next  []hint `json:"next,omitempty"`
}

// writeError prints err in format: as the error object, or as its line and its hints'.
func writeError(w io.Writer, format string, err error) error {
	object := errorObject{Error: err.Error()}
	if hinted := (*hintedError)(nil); errors.As(err, &hinted) {
		object.Next = hinted.next
	}
	if format != "" {
		return render(w, format, object, nil)
	}
	return writeNote(w, "Error: "+object.Error, object.Next, nil)
}

// writeWarning prints a Warning: line on stderr and its hints.
func writeWarning(w io.Writer, fact string, next []hint) error {
	return writeNote(w, "Warning: "+fact, next, nil)
}

func writeNote(w io.Writer, line string, next, alt []hint) error {
	var b strings.Builder
	b.WriteString(line + "\n")
	writeHints(&b, next, alt)
	_, err := io.WriteString(w, b.String())
	return err
}

func writeHints(b *strings.Builder, next, alt []hint) {
	for _, h := range next {
		b.WriteString("  next: " + h.String() + "\n")
	}
	for _, h := range alt {
		b.WriteString("  alt: " + h.String() + "\n")
	}
}

// render prints value in format, json or yaml, and as text prints it with text.
func render(w io.Writer, format string, value any, text func(io.Writer) error) error {
	switch format {
	case "json":
		return renderJSON(w, value)
	case "yaml":
		return renderYAML(w, value)
	}
	return text(w)
}

// renderJSON prints value as indented JSON, encoded as the MCP SDK encodes, with encoding/json.
func renderJSON(w io.Writer, value any) error {
	encoder := json.NewEncoder(w)
	encoder.SetEscapeHTML(false)
	encoder.SetIndent("", "  ")
	return encoder.Encode(value)
}

// renderYAML prints value's JSON as block YAML indented 4, each string plain unless YAML 1.1 would read its plain form
// as something else.
func renderYAML(w io.Writer, value any) error {
	var encoded bytes.Buffer
	if err := renderJSON(&encoded, value); err != nil {
		return err
	}
	var document yaml.Node
	if err := yaml.Unmarshal(encoded.Bytes(), &document); err != nil {
		return err
	}
	blockStyle(&document)
	encoder := yaml.NewEncoder(w)
	encoder.SetIndent(4)
	if err := encoder.Encode(&document); err != nil {
		return err
	}
	return encoder.Close()
}

func blockStyle(node *yaml.Node) {
	switch {
	case node.Kind == yaml.MappingNode || node.Kind == yaml.SequenceNode:
		node.Style = 0
	case node.Kind == yaml.ScalarNode && node.Tag == "!!str":
		node.Style = yaml.DoubleQuotedStyle
		if plainString(node.Value) {
			node.Style = 0
		}
	}
	for _, child := range node.Content {
		blockStyle(child)
	}
}

// yaml11Scalars are the plain forms YAML 1.1 reads as a bool, null, number or timestamp, matched case-insensitively:
// its booleans and nulls, the value and merge keys, its ints in any base, sexagesimals, .inf and .nan, and a leading date.
var yaml11Scalars = regexp.MustCompile(`(?i)^(?:y|n|yes|no|on|off|true|false|null|~|=|<<|` +
	`[-+]?0b[01_]+|[-+]?0x[0-9a-f_]+|[-+]?0o?[0-7_]+|[-+]?[0-9][0-9_]*(?::[0-5]?[0-9])+(?:\.[0-9_]*)?|` +
	`[-+]?\.inf|\.nan|[0-9]{4}-[0-9]{1,2}-[0-9]{1,2}.*)$`)

// plainString reports whether s, unquoted, reads back as the string s under YAML 1.1 and 1.2 alike.
func plainString(s string) bool {
	if s == "" || yaml11Scalars.MatchString(s) {
		return false
	}
	// ParseFloat's inf and nan are plain strings to YAML; its numbers, 1e6 among them, are not.
	if _, err := strconv.ParseFloat(strings.ReplaceAll(s, "_", ""), 64); err == nil && strings.ContainsAny(s, "0123456789") {
		return false
	}
	return true
}

// pair is a key and its value: an identity's key=value, a result line or a Key/Value row.
type pair struct {
	key, value string
}

// writeAction prints an action line, identity's key=value pairs then the verb, then its result lines and hints, each
// indented two spaces.
func writeAction(w io.Writer, identity []pair, verb string, results []pair, next []hint) error {
	var b strings.Builder
	for _, p := range identity {
		b.WriteString(p.key + "=" + p.value + " ")
	}
	b.WriteString(verb + "\n")
	for _, p := range results {
		b.WriteString("  " + p.key + ": " + p.value + "\n")
	}
	writeHints(&b, next, nil)
	_, err := io.WriteString(w, b.String())
	return err
}

// writeTable prints rows under uppercase headers in aligned columns, an empty cell as -, or with no rows nothing on
// stdout and No <kinds> on stderr.
func writeTable(stdout, stderr io.Writer, kinds string, headers []string, rows [][]string) error {
	if len(rows) == 0 {
		_, err := fmt.Fprintf(stderr, "No %s\n", kinds)
		return err
	}
	table := tabwriter.NewWriter(stdout, 0, 0, 2, ' ', 0)
	fmt.Fprintln(table, strings.ToUpper(strings.Join(headers, "\t")))
	for _, row := range rows {
		cells := make([]string, len(row))
		for i, cell := range row {
			cells[i] = cell
			if cell == "" {
				cells[i] = "-"
			}
		}
		fmt.Fprintln(table, strings.Join(cells, "\t"))
	}
	return table.Flush()
}

// cellList is a list in one table cell: comma-separated without spaces, so a row still splits on whitespace.
func cellList(values []string) string {
	return strings.Join(values, ",")
}

// writeKeyValue prints rows under Key and Value headers and their rule; a multi-line value belongs in the last row.
func writeKeyValue(w io.Writer, rows []pair) error {
	table := tabwriter.NewWriter(w, 0, 0, 2, ' ', 0)
	fmt.Fprintln(table, "Key\tValue")
	fmt.Fprintln(table, "---\t-----")
	for _, row := range rows {
		fmt.Fprintf(table, "%s\t%s\n", row.key, row.value)
	}
	return table.Flush()
}

// shortFlags are the one-letter aliases, each a second name of the long flag it maps to and meaning that flag wherever
// a command takes it.
var shortFlags = map[string]string{
	"F": "format", "a": "agent", "c": "config-file", "d": "dir", "f": "follow", "l": "selector", "m": "model", "p": "prompt", "w": "wait",
}

// shorten registers each of shorts as a second name of its long flag in flags, which must be registered, and makes
// the flags' help list each alias beside its long form.
func shorten(flags *flag.FlagSet, shorts ...string) {
	for _, short := range shorts {
		long := flags.Lookup(shortFlags[short])
		flags.Var(long.Value, short, long.Usage)
	}
	flags.Usage = func() {
		fmt.Fprintf(flags.Output(), "Usage of %s:\n", flags.Name())
		printFlags(flags)
	}
}

// printFlags lists flags as flag.PrintDefaults does, but as --name, a long flag with its alias as -c, --config-file.
func printFlags(flags *flag.FlagSet) {
	aliases := map[string]string{}
	flags.VisitAll(func(f *flag.Flag) {
		if long := flags.Lookup(shortFlags[f.Name]); long != nil && long.Value == f.Value {
			aliases[long.Name] = f.Name
		}
	})
	var b strings.Builder
	flags.VisitAll(func(f *flag.Flag) {
		if _, alias := shortFlags[f.Name]; alias && aliases[shortFlags[f.Name]] == f.Name {
			return
		}
		b.WriteString("  ")
		if short := aliases[f.Name]; short != "" {
			b.WriteString("-" + short + ", ")
		}
		b.WriteString("--" + f.Name)
		name, usage := flag.UnquoteUsage(f)
		if name != "" {
			b.WriteString(" " + name)
		}
		b.WriteString("\n    \t" + strings.ReplaceAll(usage, "\n", "\n    \t"))
		switch f.DefValue {
		case "", "false", "0", "0s":
		default:
			if name == "string" {
				fmt.Fprintf(&b, " (default %q)", f.DefValue)
			} else {
				fmt.Fprintf(&b, " (default %v)", f.DefValue)
			}
		}
		b.WriteString("\n")
	})
	io.WriteString(flags.Output(), b.String())
}
