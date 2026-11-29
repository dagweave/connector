package contract

import (
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"runtime"
	"strings"
	"testing"

	dwstore "github.com/dagweave/dagweave/store"
)

// The path make pinned in go.work and passed down here. Nothing else names the
// tree: a relative path would build against whatever sits beside the checkout,
// which may not be the dagweave anyone chose.
const dagweaveDirEnv = "DAGWEAVE_UNDER_TEST"

// Refuses to run unless the dagweave linked into this binary is the one the
// caller named, and prints which tree that is. A pass that cannot say what it
// tested is worth nothing.
func TestMain(m *testing.M) {
	linked := linkedDagweaveSource()
	want := os.Getenv(dagweaveDirEnv)
	switch {
	case want == "":
		exitf("%s is unset. Run `make contract-test`, which pins a dagweave checkout in go.work and\n"+
			"names it here. This binary linked %s.", dagweaveDirEnv, linked)
	case !within(want, linked):
		exitf("%s says %s but this binary linked %s.\n"+
			"go.work and the caller disagree about the tree under test.", dagweaveDirEnv, want, linked)
	}
	fmt.Printf("contract: dagweave under test = %s\n", want)
	os.Exit(m.Run())
}

// Where the dagweave half of this binary was compiled from. The build records it
// whatever go.work or a leftover replace claims, so it is the reliable answer.
func linkedDagweaveSource() string {
	pc := reflect.ValueOf(dwstore.NewMemory).Pointer()
	file, _ := runtime.FuncForPC(pc).FileLine(pc)
	return file
}

func within(dir, path string) bool {
	return strings.HasPrefix(realPath(path), realPath(dir)+string(os.PathSeparator))
}

// Symlinks resolved, because a symlink is how one of those runs was made to
// resolve at all.
func realPath(p string) string {
	if resolved, err := filepath.EvalSymlinks(p); err == nil {
		return resolved
	}
	return filepath.Clean(p)
}

func exitf(format string, args ...any) {
	fmt.Fprintf(os.Stderr, "contract: "+format+"\n", args...)
	os.Exit(1)
}
