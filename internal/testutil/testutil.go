// Package testutil holds helpers shared by the tests of this module.
package testutil

import (
	"os"
	"path/filepath"
	"testing"
)

// Testdata returns the absolute path of the testdata directory at the root
// of the module. It searches upward from the working directory of the test.
func Testdata(tb testing.TB) string {
	tb.Helper()
	dir, err := os.Getwd()
	if err != nil {
		tb.Fatalf("testutil: working directory: %v", err)
	}
	for {
		if _, err := os.Stat(filepath.Join(dir, "go.mod")); err == nil {
			return filepath.Join(dir, "testdata")
		}
		parent := filepath.Dir(dir)
		if parent == dir {
			tb.Fatal("testutil: go.mod not found above the working directory")
		}
		dir = parent
	}
}
