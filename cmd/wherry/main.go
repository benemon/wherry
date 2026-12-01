package main

import (
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
)

// quietExit is an error that ends wherry with its value as the exit status and prints nothing.
type quietExit int

func (code quietExit) Error() string { return fmt.Sprintf("exit status %d", int(code)) }

func main() {
	if code := runMain(os.Args[1:], os.Stdout, os.Stderr); code != 0 {
		os.Exit(code)
	}
}

// runMain runs wherry and prints its error on stderr, in the format the command was given, returning the exit status.
func runMain(args []string, stdout, stderr io.Writer) int {
	err := run(args, stdout, stderr)
	var code quietExit
	switch {
	case err == nil:
		return 0
	case errors.As(err, &code):
		return int(code)
	// An explicit -h has printed its usage.
	case errors.Is(err, flag.ErrHelp):
		return 0
	}
	var formatted formatErr
	errors.As(err, &formatted)
	writeError(stderr, formatted.format, err)
	return exitCode(err)
}

// exitCode is the code wherry exits with for err: an *exitError's, else 1.
func exitCode(err error) int {
	if exit := (*exitError)(nil); errors.As(err, &exit) {
		return exit.code
	}
	return 1
}
