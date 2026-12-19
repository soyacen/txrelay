package integration

import (
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
)

// TestAdapterModuleBoundary builds an application outside the repository and
// verifies that the shared implementation remains private to persistence.
func TestAdapterModuleBoundary(t *testing.T) {
	root, err := filepath.Abs("../..")
	if err != nil {
		t.Fatal(err)
	}
	dir := t.TempDir()
	mod := "module example.com/consumer\n\ngo 1.27.0\n\nrequire (\n" +
		" github.com/soyacen/txrelay v0.0.2\n" +
		" github.com/soyacen/txrelay/persistence v0.0.0\n" +
		" github.com/soyacen/txrelay/persistence/mysql v0.0.0\n" +
		" github.com/soyacen/txrelay/persistence/postgressql v0.0.0\n)\n" +
		"replace github.com/soyacen/txrelay => " + strconv.Quote(filepath.ToSlash(root)) + "\n" +
		"replace github.com/soyacen/txrelay/persistence => " + strconv.Quote(filepath.ToSlash(filepath.Join(root, "persistence"))) + "\n" +
		"replace github.com/soyacen/txrelay/persistence/mysql => " + strconv.Quote(filepath.ToSlash(filepath.Join(root, "persistence/mysql"))) + "\n" +
		"replace github.com/soyacen/txrelay/persistence/postgressql => " + strconv.Quote(filepath.ToSlash(filepath.Join(root, "persistence/postgressql"))) + "\n"
	if err := os.WriteFile(filepath.Join(dir, "go.mod"), []byte(mod), 0600); err != nil {
		t.Fatal(err)
	}
	source := "package consumer\nimport (\n _ \"github.com/soyacen/txrelay/persistence/mysql\"\n _ \"github.com/soyacen/txrelay/persistence/postgressql\"\n)\n"
	path := filepath.Join(dir, "consumer.go")
	if err := os.WriteFile(path, []byte(source), 0600); err != nil {
		t.Fatal(err)
	}
	run := func() ([]byte, error) {
		cmd := exec.Command("go", "build", "-mod=mod", ".")
		cmd.Dir = dir
		cmd.Env = append(os.Environ(), "GOWORK=off", "GOPROXY=off", "GOSUMDB=off")
		return cmd.CombinedOutput()
	}
	if output, err := run(); err != nil {
		t.Fatalf("build adapters from external module: %v\n%s", err, output)
	}
	source += "import _ \"github.com/soyacen/txrelay/persistence/internal/queue\"\n"
	if err := os.WriteFile(path, []byte(source), 0600); err != nil {
		t.Fatal(err)
	}
	if output, err := run(); err == nil || !strings.Contains(string(output), "use of internal package") {
		t.Fatalf("external import should fail with internal visibility error: %v\n%s", err, output)
	}
}
