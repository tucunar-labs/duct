package udf

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"

	"github.com/alonsoburon/duct/core/contract/v1/sandbox"
)

func needBwrap(t *testing.T) {
	t.Helper()
	if _, err := sandbox.Available(); err != nil {
		t.Skip("bubblewrap not usable here: ", err)
	}
}

// The Python tests of the types and table functions, with the workers inside bubblewrap.
func TestPythonSandboxedTypesAndTableFunctions(t *testing.T) {
	needBwrap(t)
	testSandbox = sandbox.Bwrap
	t.Cleanup(func() { testSandbox = "" })
	TestPythonTypesAndTableFunctions(t)
	TestPythonFunctions(t)
}

const sandboxProbeSrc = `
import os
import duct

def probe(path):
    try:
        if os.path.isdir(path):
            return "dir:" + ",".join(sorted(os.listdir(path)))
        with open(path, "rb") as f:
            return "file:" + str(len(f.read()))
    except Exception as e:
        return "ERR:" + type(e).__name__

@duct.function(returns="VARCHAR")
def peek(x: int):
    return "|".join([probe(".duct"), probe("lake"), probe("duct.toml"), probe(".env"), probe("functions"), probe("data.txt")])

@duct.function(returns="VARCHAR")
def scribble(x: int):
    out = []
    for p in ("functions/evil.py", "new.txt", ".duct/x"):
        try:
            open(p, "w").write("x")
            out.append("wrote " + p)
        except Exception as e:
            out.append("ERR")
    return ",".join(out)
`

// A sandboxed worker cannot see .duct/, the local lake, duct.toml or .env, sees functions/ and the project's files
// read-only, and cannot write anywhere in the project.
func TestPythonSandboxedWorkerIsolation(t *testing.T) {
	needBwrap(t)
	py := pythonCmd(t)
	root := t.TempDir()
	write(t, filepath.Join(root, "functions", "f.py"), sandboxProbeSrc)
	for f, c := range map[string]string{".duct/state.db": "hashes", "lake/a.parquet": "data", "duct.toml": "[x]\n", ".env": "K=V", "data.txt": "hello"} {
		write(t, filepath.Join(root, f), c)
	}
	eng, _ := attach(t, root, Options{Python: py, Workers: 1, Sandbox: sandbox.Bwrap, SandboxHide: []string{filepath.Join(root, "lake")}})
	f := eng.funcs["peek"]
	defer func() { _ = f.Close() }()
	res, err := f.Call(context.Background(), []arrow.Array{ints(1)})
	if err != nil {
		t.Fatal(err)
	}
	got := res.(*array.String).Value(0)
	parts := strings.Split(got, "|")
	if len(parts) != 6 {
		t.Fatalf("probe = %q", got)
	}
	// hidden directories exist but are empty (tmpfs), hidden files are empty or unreadable, everything else is real
	if parts[0] != "dir:" && parts[0] != "dir:venv" || parts[1] != "dir:" || strings.Contains(got, "hashes") || strings.Contains(got, "a.parquet") || (parts[2] != "file:0" && parts[2] != "ERR:PermissionError") || (parts[3] != "file:0" && parts[3] != "ERR:PermissionError") {
		t.Errorf("the sandbox exposes the project's secrets: %q", got)
	}
	if !strings.Contains(parts[4], "f.py") || parts[5] != "file:5" {
		t.Errorf("functions/ or the project's files are not visible: %q", got)
	}
	res, err = eng.funcs["scribble"].Call(context.Background(), []arrow.Array{ints(1)})
	if err != nil {
		t.Fatal(err)
	}
	if out := res.(*array.String).Value(0); strings.Contains(out, "wrote") {
		t.Errorf("a sandboxed worker wrote into the project: %q", out)
	}
	if _, err := os.Stat(filepath.Join(root, "functions", "evil.py")); err == nil {
		t.Error("evil.py exists on the host")
	}
}

// With "bwrap" a worker that cannot be wrapped fails closed; with auto it starts unisolated.
func TestPythonSandboxUvFailsClosed(t *testing.T) {
	needBwrap(t)
	root := t.TempDir()
	write(t, filepath.Join(root, "functions", "f.py"), "import duct\n")
	_, err := Discover(context.Background(), Options{Root: root, Python: []string{"uv", "run", "python"}, Sandbox: sandbox.Bwrap})
	if err == nil || !strings.Contains(err.Error(), "uv") {
		t.Fatalf("err = %v", err)
	}
}

// Executable UDFs (functions/*.toml) run inside bubblewrap when Sandbox is sandbox.Bwrap:
// .duct/, the local lake, duct.toml and .env are hidden, the project is read-only, relative
// commands under the project work, ExtraEnv is forwarded, and DUCT_*/AWS_* are stripped.
func TestExecSandboxedIsolation(t *testing.T) {
	needBwrap(t)
	t.Setenv("DUCT_TEST_SECRET", "must-not-leak")
	t.Setenv("AWS_SECRET_ACCESS_KEY", "must-not-leak")
	root := t.TempDir()
	for f, c := range map[string]string{
		".duct/state.db": "hashes",
		"lake/a.parquet": "data",
		"duct.toml":      "[x]\n",
		".env":           "K=V",
		"data.txt":       "hello",
	} {
		write(t, filepath.Join(root, f), c)
	}
	probeScript := `probe_file() {
  if c=$(cat -- "$1" 2>/dev/null); then
    printf '%s' "$c" | wc -c | tr -d ' '
  else
    echo ERR
  fi
}
while IFS= read -r _; do
  d=$(ls -A .duct 2>/dev/null | tr '\n' ',')
  l=$(ls -A lake 2>/dev/null | tr '\n' ',')
  t=$(probe_file duct.toml)
  e=$(probe_file .env)
  f=$(ls -A functions 2>/dev/null | sort | tr '\n' ',')
  x=$(probe_file data.txt)
  printf 'duct:%s|lake:%s|toml:%s|env:%s|funcs:%s|data:%s\n' "$d" "$l" "$t" "$e" "$f" "$x"
done`
	writeScript := `while IFS= read -r _; do
  out=""
  for p in functions/evil.toml new.txt .duct/x; do
    if (printf x > "$p") 2>/dev/null; then out="${out}wrote:$p,"; else out="${out}ERR,"; fi
  done
  printf '%s\n' "$out"
done`
	envScript := `while IFS= read -r _; do
  printf 'extra=%s|duct=%s|aws=%s\n' "$MY_UDF_FLAG" "$DUCT_TEST_SECRET" "$AWS_SECRET_ACCESS_KEY"
done`
	relScript := filepath.Join(root, "functions", "up_rel.sh")
	write(t, relScript, "#!/bin/sh\nexec tr a-z A-Z\n")
	if err := os.Chmod(relScript, 0o755); err != nil { //nolint:gosec // test helper script
		t.Fatal(err)
	}
	write(t, filepath.Join(root, "functions", "probe.toml"), "command = [\"sh\", \"-c\", '''"+probeScript+"''']\nargs = [\"BIGINT\"]\nreturns = \"VARCHAR\"\n")
	write(t, filepath.Join(root, "functions", "scribble.toml"), "command = [\"sh\", \"-c\", '''"+writeScript+"''']\nargs = [\"BIGINT\"]\nreturns = \"VARCHAR\"\n")
	write(t, filepath.Join(root, "functions", "envcheck.toml"), "command = [\"sh\", \"-c\", '''"+envScript+"''']\nargs = [\"BIGINT\"]\nreturns = \"VARCHAR\"\n")
	write(t, filepath.Join(root, "functions", "up_rel.toml"), "command = [\"functions/up_rel.sh\"]\nargs = [\"VARCHAR\"]\nreturns = \"VARCHAR\"\n")
	write(t, filepath.Join(root, "functions", "up_dot.toml"), "command = [\"./functions/up_rel.sh\"]\nargs = [\"VARCHAR\"]\nreturns = \"VARCHAR\"\n")

	eng, _ := attach(t, root, Options{
		Sandbox:     sandbox.Bwrap,
		SandboxHide: []string{filepath.Join(root, "lake")},
		ExtraEnv:    map[string]string{"MY_UDF_FLAG": "ok"},
	})
	ctx := context.Background()

	res, err := eng.funcs["probe"].Call(ctx, []arrow.Array{ints(1)})
	if err != nil {
		t.Fatal(err)
	}
	got := res.(*array.String).Value(0)
	parts := strings.Split(got, "|")
	if len(parts) != 6 {
		t.Fatalf("probe = %q", got)
	}
	if parts[0] != "duct:" || parts[1] != "lake:" || (parts[2] != "toml:0" && parts[2] != "toml:ERR") || (parts[3] != "env:0" && parts[3] != "env:ERR") {
		t.Errorf("the sandbox exposes the project's secrets: %q", got)
	}
	if !strings.Contains(parts[4], "probe.toml") || parts[5] != "data:5" {
		t.Errorf("functions/ or the project's files are not visible: %q", got)
	}

	res, err = eng.funcs["scribble"].Call(ctx, []arrow.Array{ints(1)})
	if err != nil {
		t.Fatal(err)
	}
	if out := res.(*array.String).Value(0); strings.Contains(out, "wrote:") {
		t.Errorf("a sandboxed exec UDF wrote into the project: %q", out)
	}
	if _, err := os.Stat(filepath.Join(root, "functions", "evil.toml")); err == nil {
		t.Error("evil.toml exists on the host")
	}

	res, err = eng.funcs["envcheck"].Call(ctx, []arrow.Array{ints(1)})
	if err != nil {
		t.Fatal(err)
	}
	if out := res.(*array.String).Value(0); out != "extra=ok|duct=|aws=" {
		t.Errorf("envcheck = %q, want %q", out, "extra=ok|duct=|aws=")
	}

	for _, name := range []string{"up_rel", "up_dot"} {
		res, err = eng.funcs[name].Call(ctx, []arrow.Array{strs("ab", "cd")})
		if err != nil {
			t.Fatalf("%s: %v", name, err)
		}
		if a := res.(*array.String); a.Value(0) != "AB" || a.Value(1) != "CD" {
			t.Errorf("%s = %v", name, a)
		}
	}
}

// TSV, JSON and timeouts work identically for executable UDFs inside bubblewrap, and a
// relative executable pointing outside the project root cannot escape the sandbox.
func TestExecSandboxedTSVJSONTimeoutAndEscape(t *testing.T) {
	needBwrap(t)
	parent := t.TempDir()
	outside := filepath.Join(parent, "host-only.sh")
	write(t, outside, "#!/bin/sh\necho escaped\n")
	if err := os.Chmod(outside, 0o755); err != nil { //nolint:gosec // test helper script
		t.Fatal(err)
	}
	root := filepath.Join(parent, "proj")
	write(t, filepath.Join(root, "functions", "upper.toml"), "command = [\"tr\", \"a-z\", \"A-Z\"]\nargs = [\"VARCHAR\"]\nreturns = \"VARCHAR\"\n")
	write(t, filepath.Join(root, "functions", "sum2.toml"), "command = [\"python3\", \"-c\", \"import sys, json\\nfor l in sys.stdin:\\n a = json.loads(l)\\n print(a[0] + a[1])\"]\nargs = [\"BIGINT\", \"BIGINT\"]\nreturns = \"BIGINT\"\nformat = \"json\"\n")
	write(t, filepath.Join(root, "functions", "slow.toml"), "command = [\"sleep\", \"5\"]\nargs = [\"VARCHAR\"]\nreturns = \"VARCHAR\"\ntimeout = \"200ms\"\n")
	write(t, filepath.Join(root, "functions", "escape.toml"), "command = [\"../host-only.sh\"]\nargs = [\"VARCHAR\"]\nreturns = \"VARCHAR\"\n")

	eng, _ := attach(t, root, Options{Sandbox: sandbox.Bwrap})
	ctx := context.Background()

	res, err := eng.funcs["upper"].Call(ctx, []arrow.Array{strs("ab", "cd")})
	if err != nil {
		t.Fatal(err)
	}
	if a := res.(*array.String); a.Value(0) != "AB" || a.Value(1) != "CD" {
		t.Fatalf("upper = %v", a)
	}
	res, err = eng.funcs["sum2"].Call(ctx, []arrow.Array{ints(1, 20), ints(2, 30)})
	if err != nil {
		t.Fatal(err)
	}
	if a := res.(*array.Int64); a.Value(0) != 3 || a.Value(1) != 50 {
		t.Fatalf("sum2 = %v", a)
	}
	if _, err := eng.funcs["slow"].Call(ctx, []arrow.Array{strs("a")}); err == nil || !strings.Contains(err.Error(), "killed") {
		t.Errorf("slow: err = %v, want killed", err)
	}
	if _, err := eng.funcs["escape"].Call(ctx, []arrow.Array{strs("a")}); err == nil {
		t.Error("escape: expected sandbox to block ../host-only.sh")
	}
}
