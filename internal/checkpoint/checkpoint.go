package checkpoint

import (
	"errors"
	"os"
)

// doneExt is the suffix appended to a chunk file path to form its done-marker path.
const doneExt = ".done"

// IsDone reports whether the given chunk file has already been fully processed.
func IsDone(chunkPath string) bool {
	_, err := os.Stat(chunkPath + doneExt)
	return err == nil
}

// MarkDone creates a .done marker file next to the given chunk file.
// It syncs the file to disk before closing to survive hard crashes.
func MarkDone(chunkPath string) error {
	f, err := os.Create(chunkPath + doneExt)
	if err != nil {
		return err
	}
	if err := f.Sync(); err != nil {
		f.Close()
		return err
	}
	return f.Close()
}

// IsDoneFile reports whether path is itself a .done marker (not a chunk).
func IsDoneFile(path string) bool {
	if len(path) < len(doneExt) {
		return false
	}
	return path[len(path)-len(doneExt):] == doneExt
}

// RemoveDone removes the .done marker for the given chunk path, if it exists.
// Useful for forcing a re-run of a specific chunk.
func RemoveDone(chunkPath string) error {
	err := os.Remove(chunkPath + doneExt)
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	return err
}
