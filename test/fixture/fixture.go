// Package fixture opens test fixture directories as an os.Root, so a name can't reach outside its directory, and
// measures the heap for memory specs.
package fixture

import (
	"os"
	"runtime"
	"testing"
)

// HeapAlloc returns the bytes of the heap in use; the second GC empties the sync.Pool victim caches.
func HeapAlloc() int64 {
	runtime.GC()
	runtime.GC()
	var s runtime.MemStats
	runtime.ReadMemStats(&s)
	return int64(s.HeapAlloc) //nolint:gosec // a heap in use fits in an int64
}

// Open opens dir as an os.Root that closes when the test ends. It fails the test if dir can't be opened.
func Open(tb testing.TB, dir string) *os.Root {
	tb.Helper()

	root, err := os.OpenRoot(dir)
	if err != nil {
		tb.Fatalf("open %s: %v", dir, err)
	}
	tb.Cleanup(func() {
		if err := root.Close(); err != nil {
			tb.Errorf("close %s: %v", dir, err)
		}
	})

	return root
}

// Read returns the file name inside dir. It fails the test if the file can't be read.
func Read(tb testing.TB, dir, name string) []byte {
	tb.Helper()

	data, err := Open(tb, dir).ReadFile(name)
	if err != nil {
		tb.Fatalf("read %s: %v", name, err)
	}

	return data
}

// Golden returns the file name inside dir. With UPDATE_GOLDEN set it first writes got there. It fails the test if the
// file can't be written or read.
func Golden(tb testing.TB, dir, name string, got []byte) []byte {
	tb.Helper()

	root := Open(tb, dir)
	if os.Getenv("UPDATE_GOLDEN") != "" {
		if err := root.WriteFile(name, got, 0o600); err != nil {
			tb.Fatalf("write %s: %v", name, err)
		}
	}
	want, err := root.ReadFile(name)
	if err != nil {
		tb.Fatalf("read %s: %v", name, err)
	}

	return want
}
