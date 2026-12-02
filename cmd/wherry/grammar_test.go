package main

import (
	"bytes"
	"io"
	"maps"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"testing"
)

// Every verb's forms are walked: the form's resource flags parse; a resource flag beside them fits another form of
// the verb or is the verb's usage error, as is one repeated or empty, --host without --tenant and no resource flag
// where the verb takes one; and an option outside the form is refused by name.
func TestOperatorResourceFlagRules(t *testing.T) {
	options := []string{"file", "dry-run", "force", "storage", "timeout", "suspect-key", "broker", "super-user", "super-user-password", "super-user-mechanism", "ca-cert", "window", "port", "external-url"}
	given := func(name string) []string {
		if name == "dry-run" || name == "force" || name == "storage" {
			return []string{"--" + name}
		}
		return []string{"--" + name, "x"}
	}
	parse := func(args ...string) string {
		if _, _, err := operatorArgs(args); err != nil {
			return err.Error()
		}
		return ""
	}
	for verb, forms := range operatorForms {
		usage := operatorUsage[verb]
		if usage == "" {
			t.Fatalf("%s has forms and no usage", verb)
		}
		accepts := func(resources []string) bool {
			return slices.ContainsFunc(forms, func(form operatorForm) bool { return slices.Equal(form.resources, resources) })
		}
		if !accepts(nil) && parse(verb) != usage {
			t.Errorf("%s without a resource flag = %q; want its usage", verb, parse(verb))
		}
		for _, form := range forms {
			args := []string{verb}
			if verb == "list" {
				args = append(args, "hosts")
			}
			for _, resource := range form.resources {
				args = append(args, "--"+resource, resource+"-a")
			}
			if form.required != "" {
				if got := parse(args...); got != usage {
					t.Errorf("%q without --%s = %q; want its usage", args, form.required, got)
				}
				args = append(args, given(form.required)...)
			}
			if got := parse(args...); got != "" {
				t.Errorf("%q = %q; want it accepted", args, got)
			}
			if got := parse(append(slices.Clone(args), "--dir", "d")...); got != "" {
				t.Errorf("%q with --dir = %q; want it accepted", args, got)
			}
			for _, name := range options {
				if name == form.required {
					continue
				}
				got, want := parse(append(slices.Clone(args), given(name)...)...), ""
				if !slices.Contains(form.options, name) {
					want = "unknown option --" + name
				}
				if got != want {
					t.Errorf("%q with --%s = %q; want %q", args, name, got, want)
				}
			}
			for _, resource := range operatorResources {
				if slices.Contains(form.resources, resource) {
					continue
				}
				extra := append(slices.Clone(args), "--"+resource, "x")
				got, want := parse(extra...), usage
				if accepts(slices.Sorted(slices.Values(append(slices.Clone(form.resources), resource)))) {
					want = ""
				}
				if got != want {
					t.Errorf("%q = %q; want %q", extra, got, want)
				}
			}
			for _, resource := range form.resources {
				if got := parse(append(slices.Clone(args), "--"+resource, "again")...); got != usage {
					t.Errorf("%q with --%s repeated = %q; want its usage", args, resource, got)
				}
				empty := slices.Clone(args)
				empty[slices.Index(empty, resource+"-a")] = ""
				if got := parse(empty...); got != usage {
					t.Errorf("%q = %q; want its usage", empty, got)
				}
				last := []string{verb}
				if verb == "list" {
					last = append(last, "hosts")
				}
				if got := parse(append(last, "--"+resource)...); got != usage {
					t.Errorf("%q with no value = %q; want its usage", last, got)
				}
			}
		}
	}
	for _, verb := range []string{"add", "remove", "rotate"} {
		if got := parse(verb, "--host", "host-a"); got != operatorUsage[verb] {
			t.Errorf("%s --host alone = %q; want its usage", verb, got)
		}
	}
	for _, kind := range []string{"tenants", "pools", "receivers"} {
		if got := parse("list", kind, "--tenant", "tenant-a"); got != operatorUsage["list"] {
			t.Errorf("list %s --tenant = %q; want its usage", kind, got)
		}
	}
	if got := parse("list", "--tenant", "tenant-a"); got != operatorUsage["list"] {
		t.Errorf("list --tenant without a kind = %q; want its usage", got)
	}
}

// Exactly nine flags take a one-letter alias, each a second name of one long flag wherever a command lists it, and
// both spellings parse to one value; the operator's removed -f stays undefined, --wait is submit's alone, so the
// operator has no --wait, and --timeout belongs to the forms that wait.
func TestShortFlags(t *testing.T) {
	want := map[string]string{"F": "format", "c": "config-file", "d": "dir", "f": "follow", "w": "wait", "p": "prompt", "l": "selector", "a": "agent", "m": "model"}
	if !maps.Equal(shortFlags, want) {
		t.Fatalf("short flags = %v; want %v", shortFlags, want)
	}
	listed := map[string]bool{}
	oneLetter := regexp.MustCompile(`(?m)^  -{1,2}([A-Za-z])(?:[ ,]|$).*`)
	for where, text := range helpTexts(t) {
		for _, match := range oneLetter.FindAllStringSubmatch(text, -1) {
			short := match[1]
			if long, ok := shortFlags[short]; !ok || !strings.HasPrefix(match[0], "  -"+short+", --"+long) {
				t.Errorf("%s lists %q; want only the nine aliases, each as -x, --long", where, match[0])
			}
			listed[short] = true
		}
	}
	for short := range shortFlags {
		if !listed[short] && short != "d" && short != "F" {
			t.Errorf("no command's help lists -%s", short)
		}
	}
	for _, short := range []string{"d", "F"} {
		_, options, err := operatorArgs([]string{"check", "-" + short, "json"})
		if err != nil || options[shortFlags[short]] != "json" {
			t.Errorf("operator check -%s json = %v, %v; want --%s json", short, options, err, shortFlags[short])
		}
	}
	t.Setenv("HOME", t.TempDir())
	t.Setenv("WHERRY_CONFIG", "")
	absent := filepath.Join(t.TempDir(), "absent")
	for _, pair := range [][2][]string{
		{{"host", "status", "-c", absent}, {"host", "status", "--config-file", absent}},
		{{"receiver", "rotate", "--key", "-c", absent}, {"receiver", "rotate", "--key", "--config-file", absent}},
		{{"logs", "run-a", "-f", "-c", absent}, {"logs", "run-a", "--follow", "--config-file", absent}},
		{{"submit", "-p", "@" + absent}, {"submit", "--prompt", "@" + absent}},
		{{"submit", "-w", "--outputs-dir", absent, "-p", "@" + absent}, {"submit", "--wait", "--outputs-dir", absent, "--prompt", "@" + absent}},
		{{"submit", "-p", "x", "-l", "=v"}, {"submit", "--prompt", "x", "--selector", "=v"}},
		{{"submit", "-p", "x", "-a", "a", "-m", "m", "-c", absent}, {"submit", "--prompt", "x", "--agent", "a", "--model", "m", "--config-file", absent}},
	} {
		short, long := run(pair[0], io.Discard, io.Discard), run(pair[1], io.Discard, io.Discard)
		if short == nil || long == nil || short.Error() != long.Error() || strings.Contains(short.Error(), "flag") || strings.Contains(short.Error(), "requires") {
			t.Errorf("wherry %s = %v; wherry %s = %v; want one error past the flags", strings.Join(pair[0], " "), short, strings.Join(pair[1], " "), long)
		}
	}
	for _, test := range []struct {
		args []string
		want string
	}{
		{[]string{"operator", "apply", "--pool", "pool-a", "-f", "pool.yaml"}, "flag provided but not defined: -f"},
		{[]string{"operator", "apply", "--receiver", "receiver-a", "-f", "receiver.yaml"}, "flag provided but not defined: -f"},
		{[]string{"host", "events", "run-a", "-f"}, "flag provided but not defined: -f"},
		{[]string{"operator", "remove", "--receiver", "receiver-a", "--wait", "1s"}, "flag provided but not defined: -wait"},
		{[]string{"operator", "remove", "--host", "host-a", "--tenant", "tenant-a", "--wait", "1s"}, "flag provided but not defined: -wait"},
		{[]string{"operator", "remove", "--tenant", "tenant-a", "--timeout", "1s"}, "unknown option --timeout"},
		{[]string{"dev", "init", "-a", "mock"}, "flag provided but not defined: -a"},
	} {
		var stdout, stderr bytes.Buffer
		if err := run(test.args, &stdout, &stderr); err == nil || err.Error() != test.want {
			t.Errorf("wherry %s = %v; want %q", strings.Join(test.args, " "), err, test.want)
		}
	}
}
