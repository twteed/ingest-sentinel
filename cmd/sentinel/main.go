// Command sentinel validates a Kafka topic against a data contract, routes
// events to clean, DLQ and drift topics, and builds drift baselines.
//
// Usage:
//
//	sentinel [run] [flags]      run the stream gate (default)
//	sentinel baseline [flags]   build a drift baseline from a JSONL sample
//	sentinel compat [flags]     check that a contract change is backward-compatible
//
// Every flag can also be set through an environment variable named
// SENTINEL_<FLAG>, with dashes replaced by underscores; flags win over the
// environment.
package main

import (
	"errors"
	"flag"
	"fmt"
	"os"
	"strings"

	"github.com/twteed/ingest-sentinel/internal/cli"
)

const envPrefix = "SENTINEL_"

func main() {
	if err := run(os.Args[1:]); err != nil {
		if !errors.Is(err, flag.ErrHelp) {
			fmt.Fprintln(os.Stderr, "sentinel:", err)
		}
		os.Exit(1)
	}
}

func run(args []string) error {
	cmd := "run"
	if len(args) > 0 && !strings.HasPrefix(args[0], "-") {
		cmd, args = args[0], args[1:]
	}
	switch cmd {
	case "run":
		return runGate(args)
	case "baseline":
		return runBaseline(args)
	case "compat":
		return runCompat(args)
	case "help":
		fmt.Fprintln(os.Stderr, "usage: sentinel [run|baseline|compat] [flags]; use -h on a subcommand for its flags")
		return nil
	default:
		return fmt.Errorf("unknown command %q (want run, baseline or compat)", cmd)
	}
}

// newFlagSet returns a flag set whose usage output lists each flag's
// environment variable.
func newFlagSet(name string) *flag.FlagSet {
	fs := flag.NewFlagSet(name, flag.ContinueOnError)
	fs.Usage = func() {
		fmt.Fprintf(fs.Output(), "usage: sentinel %s [flags]\n\nflags (environment variable in brackets):\n", name)
		fs.VisitAll(func(f *flag.Flag) {
			fmt.Fprintf(fs.Output(), "  -%s [%s]\n    \t%s (default %q)\n",
				f.Name, cli.EnvName(envPrefix, f.Name), f.Usage, f.DefValue)
		})
	}
	return fs
}
