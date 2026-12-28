package serverlog

import (
	"crypto/sha256"
	"slices"
)

// headBytes is how much of a file's start identifies it after a restart.
const headBytes = 1024

// Positions is how far the files of a directory were sent.
type Positions struct {
	Directory string     `json:"directory"`
	Pattern   string     `json:"pattern"`
	Files     []Position `json:"files"`
}

// Position is how far one file was sent.
type Position struct {
	Name      string `json:"name"`      // when it was saved; it identifies the file in its directory while Offset is 0
	Head      []byte `json:"head"`      // the SHA-256 of the file's first HeadBytes; empty when Offset is 0
	HeadBytes int    `json:"headBytes"` // the lower of 1024 and Offset
	Offset    int64  `json:"offset"`
	Skipping  bool   `json:"skipping"` // Offset is inside a line that is too large
}

// Valid reports whether p can be the position of a file.
func (p Position) Valid() bool {
	return p.Offset >= 0 && int64(p.HeadBytes) == min(p.Offset, headBytes) && (p.Offset == 0 || len(p.Head) == sha256.Size)
}

// newPosition returns the position offset of the file name that begins with start.
func newPosition(name string, start []byte, offset int64, skipping bool) Position {
	p := Position{Name: name, Offset: offset, Skipping: skipping, HeadBytes: int(min(offset, headBytes))}
	if offset == 0 || len(start) < p.HeadBytes {
		return Position{Name: name} // nothing before the position identifies the file
	}
	sum := sha256.Sum256(start[:p.HeadBytes])
	p.Head = sum[:]
	return p
}

// find returns the index of the position saved for the file name that begins with start, -1 without one. A position
// without a hash is found by the name when sameDir says that it was saved in the file's directory.
func find(saved []Position, name string, start []byte, sameDir bool) int {
	if i := slices.IndexFunc(saved, func(p Position) bool { return p.matches(start) }); i >= 0 || !sameDir {
		return i
	}
	return slices.IndexFunc(saved, func(p Position) bool { return p.HeadBytes == 0 && p.Name == name })
}

// matches reports whether a file that begins with start has the hash of p.
func (p Position) matches(start []byte) bool {
	if p.HeadBytes == 0 || len(start) < p.HeadBytes {
		return false
	}
	sum := sha256.Sum256(start[:p.HeadBytes])
	return slices.Equal(sum[:], p.Head)
}
