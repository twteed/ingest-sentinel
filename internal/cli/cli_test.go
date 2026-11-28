package cli

import (
	"bytes"
	"flag"
	"slices"
	"strings"
	"testing"
	"time"
)

func TestApplyEnvPrecedence(t *testing.T) {
	t.Setenv("T_WINDOW", "250")
	t.Setenv("T_PSI_THRESHOLD", "0.3")
	t.Setenv("T_TOPIC", "from-env")

	fs := flag.NewFlagSet("t", flag.ContinueOnError)
	window := fs.Int("window", 5000, "")
	psi := fs.Float64("psi-threshold", 0.2, "")
	topic := fs.String("topic", "trips", "")
	drain := fs.Duration("drain", time.Second, "")
	if err := fs.Parse([]string{"-topic", "from-flag"}); err != nil {
		t.Fatal(err)
	}
	if err := ApplyEnv(fs, "T_"); err != nil {
		t.Fatal(err)
	}
	if *window != 250 || *psi != 0.3 {
		t.Errorf("env not applied: window %d psi %g", *window, *psi)
	}
	if *topic != "from-flag" {
		t.Errorf("topic = %q, command line must win over env", *topic)
	}
	if *drain != time.Second {
		t.Errorf("drain = %v, want default", *drain)
	}
}

func TestApplyEnvReportsBadValues(t *testing.T) {
	t.Setenv("T_WINDOW", "lots")
	fs := flag.NewFlagSet("t", flag.ContinueOnError)
	fs.Int("window", 1, "")
	if err := fs.Parse(nil); err != nil {
		t.Fatal(err)
	}
	err := ApplyEnv(fs, "T_")
	if err == nil || !strings.Contains(err.Error(), "T_WINDOW") {
		t.Fatalf("ApplyEnv error = %v, want one naming T_WINDOW", err)
	}
}

func TestSplitList(t *testing.T) {
	if got := SplitList(" a, b,,c ,"); !slices.Equal(got, []string{"a", "b", "c"}) {
		t.Errorf("SplitList = %q", got)
	}
	if got := SplitList(""); got != nil {
		t.Errorf("SplitList(\"\") = %q, want nil", got)
	}
}

func TestNewLogger(t *testing.T) {
	var buf bytes.Buffer
	log, err := NewLogger(&buf, "warn", "json")
	if err != nil {
		t.Fatal(err)
	}
	log.Info("hidden")
	log.Warn("shown", "k", 1)
	if out := buf.String(); strings.Contains(out, "hidden") || !strings.Contains(out, `"msg":"shown"`) {
		t.Errorf("unexpected log output %q", out)
	}
	if _, err := NewLogger(&buf, "loud", "json"); err == nil {
		t.Error("accepted bad level")
	}
	if _, err := NewLogger(&buf, "info", "xml"); err == nil {
		t.Error("accepted bad format")
	}
}
