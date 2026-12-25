// Package atomicfile replaces files atomically.
package atomicfile

import (
	"os"
	"path/filepath"
)

// Write replaces the content of filename. Readers see either the old or the new content,
// and a crash cannot leave a partially written file behind under filename.
func Write(filename string, data []byte, perm os.FileMode) (err error) {
	// The temporary file must be in the same directory for the rename to be atomic. Its
	// .tmp suffix makes the stores ignore it when it is left behind by a crash.
	f, err := os.CreateTemp(filepath.Dir(filename), "."+filepath.Base(filename)+".*.tmp")
	if err != nil {
		return err
	}
	defer func() {
		if err != nil {
			_ = f.Close()
			_ = os.Remove(f.Name())
		}
	}()
	if _, err = f.Write(data); err != nil {
		return err
	}
	if err = f.Chmod(perm); err != nil {
		return err
	}
	// Without the sync, a crash after the rename could leave an empty file.
	if err = f.Sync(); err != nil {
		return err
	}
	if err = f.Close(); err != nil {
		return err
	}
	return os.Rename(f.Name(), filename)
}
