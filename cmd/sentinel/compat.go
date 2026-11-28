package main

import (
	"errors"
	"fmt"
	"io"
	"os"

	"github.com/twteed/ingest-sentinel/internal/contract"
)

func runCompat(args []string) error {
	fs := newFlagSet("compat")
	prevPath := fs.String("old", "", "currently deployed contract")
	nextPath := fs.String("new", "", "proposed contract")
	if err := fs.Parse(args); err != nil {
		return err
	}
	if *prevPath == "" || *nextPath == "" {
		return errors.New("compat: -old and -new are required")
	}
	prev, err := contract.Load(*prevPath)
	if err != nil {
		return err
	}
	next, err := contract.Load(*nextPath)
	if err != nil {
		return err
	}
	if prev.Name() != next.Name() {
		return fmt.Errorf("compat: contracts describe different datasets (%q vs %q)", prev.Name(), next.Name())
	}
	return printReport(os.Stdout, contract.CheckCompatibility(prev, next))
}

// printReport writes a human-readable report and returns an error when the
// change must not be released as declared.
func printReport(w io.Writer, r contract.Report) error {
	verdict := "backward-compatible"
	if !r.Compatible() {
		verdict = "NOT backward-compatible"
	}
	fmt.Fprintf(w, "%s -> %s: %s\n", r.From, r.To, verdict)
	for _, is := range r.Issues {
		fmt.Fprintf(w, "  - %s\n", is)
	}
	if !r.OK() {
		return errors.New("compat: " + r.VersionIssue)
	}
	return nil
}
