package main

import (
	"errors"
	"flag"
	"fmt"
	"io"
	"runtime/debug"
)

// versionInfo is what version prints: its text lines stay version=, revision= and modified=, which guards read.
type versionInfo struct {
	Version  string `json:"version"`
	Revision string `json:"revision"`
	Modified bool   `json:"modified"`
}

func runVersion(args []string, stdout, stderr io.Writer) error {
	const versionUsage = "usage: wherry version [--format json|yaml]"
	flags := flag.NewFlagSet("version", flag.ContinueOnError)
	flags.SetOutput(stderr)
	format := flags.String("format", "", "print as json or yaml")
	shorten(flags, "F")
	flags.Usage = func() {
		fmt.Fprintln(stderr, versionUsage)
		printFlags(flags)
	}
	if err := flags.Parse(args); err != nil {
		return err
	}
	if flags.NArg() != 0 {
		return errors.New(versionUsage)
	}
	if err := checkFormat(*format); err != nil {
		return err
	}
	info := versionInfo{Version: "(devel)"}
	if build, ok := debug.ReadBuildInfo(); ok {
		info.Version = build.Main.Version
		for _, setting := range build.Settings {
			switch setting.Key {
			case "vcs.revision":
				info.Revision = setting.Value
			case "vcs.modified":
				info.Modified = setting.Value == "true"
			}
		}
	}
	return render(stdout, *format, info, func(w io.Writer) error {
		fmt.Fprintf(w, "version=%s\nrevision=%s\n", info.Version, info.Revision)
		if info.Modified {
			fmt.Fprintln(w, "modified=true")
		}
		return nil
	})
}
