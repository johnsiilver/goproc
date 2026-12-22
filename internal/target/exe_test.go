package target

import (
	"bytes"
	"os"
	"path/filepath"
	"runtime"
	"testing"
	"time"

	"github.com/johnsiilver/goproc/errors"
)

// fakeContents is what a stand in for the executable holds.
var fakeContents = []byte("not really an executable")

// fakeExe writes a file to stand in for the executable, and returns it as Executable() returns the real one.
func fakeExe(t *testing.T) Exe {
	t.Helper()
	path := filepath.Join(t.TempDir(), "prog")
	if err := os.WriteFile(path, fakeContents, 0700); err != nil {
		t.Fatalf("%s: got err == %s, want err == nil", t.Name(), err)
	}
	id, err := statID(path)
	if err != nil {
		t.Fatalf("%s: got err == %s, want err == nil", t.Name(), err)
	}
	return Exe{Path: path, ID: id}
}

// rewrite overwrites the file at path in place, as rebuilding a program with some tools does.
func rewrite(t *testing.T, path string) {
	t.Helper()
	if err := os.WriteFile(path, []byte("another program"), 0700); err != nil {
		t.Fatalf("%s: got err == %s, want err == nil", t.Name(), err)
	}
	// Some file systems keep times in seconds, and the write may have been in the same one.
	later := time.Now().Add(time.Hour)
	if err := os.Chtimes(path, later, later); err != nil {
		t.Fatalf("%s: got err == %s, want err == nil", t.Name(), err)
	}
}

// replace puts another file at path, as go build does.
func replace(t *testing.T, path string) {
	t.Helper()
	if err := os.WriteFile(path+".new", []byte("another program"), 0700); err != nil {
		t.Fatalf("%s: got err == %s, want err == nil", t.Name(), err)
	}
	if err := os.Rename(path+".new", path); err != nil {
		t.Fatalf("%s: got err == %s, want err == nil", t.Name(), err)
	}
}

// checkCopy checks that got is a file with the contents of the stand in for the executable, and has the ID of that file.
func checkCopy(t *testing.T, name string, got Exe) {
	t.Helper()
	b, err := os.ReadFile(got.Path)
	if err != nil {
		t.Errorf("%s(%s): got err == %s, want err == nil", t.Name(), name, err)
		return
	}
	if !bytes.Equal(b, fakeContents) {
		t.Errorf("%s(%s): the copy has %q, want %q", t.Name(), name, b, fakeContents)
	}
	id, err := statID(got.Path)
	if err != nil {
		t.Errorf("%s(%s): got err == %s, want err == nil", t.Name(), name, err)
		return
	}
	if got.ID != id {
		t.Errorf("%s(%s): got ID %q, want %q, which is what a process started from the copy reports", t.Name(), name, got.ID, id)
	}
}

func TestPrivateCopy(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name    string
		change  func(t *testing.T, path string) // Changes the executable after it was identified.
		noDir   bool                            // The directory for the copy does not exist.
		wantErr bool
	}{
		{name: "Success: the executable is unchanged"},
		{name: "Error: the executable was overwritten in place since it was identified", change: rewrite, wantErr: true},
		{name: "Error: the executable was replaced by another file since it was identified", change: replace, wantErr: true},
		{name: "Error: the directory for the copy does not exist", noDir: true, wantErr: true},
	}

	for _, test := range tests {
		self := fakeExe(t)
		if test.change != nil {
			test.change(t, self.Path)
		}
		dir := t.TempDir()
		if test.noDir {
			dir = filepath.Join(dir, "missing")
		}

		got, err := privateCopy(dir, self)
		switch {
		case err == nil && test.wantErr:
			t.Errorf("TestPrivateCopy(%s): got err == nil, want err != nil", test.name)
			continue
		case err != nil && !test.wantErr:
			t.Errorf("TestPrivateCopy(%s): got err == %s, want err == nil", test.name, err)
			continue
		case err != nil:
			// spawner.New() makes ErrReplaced a permanent error, and anything else one that can be retried.
			if got, want := errors.Is(err, ErrReplaced), test.change != nil; got != want {
				t.Errorf("TestPrivateCopy(%s): got errors.Is(err, ErrReplaced) == %v, want %v; err == %s", test.name, got, want, err)
			}
			continue
		}
		if filepath.Dir(got.Path) != filepath.Join(dir, "exe") {
			t.Errorf("TestPrivateCopy(%s): got the copy at %s, want it in %s", test.name, got.Path, filepath.Join(dir, "exe"))
		}
		checkCopy(t, test.name, got)
	}
}

// TestCopiers tests each way of making the private copy, as privateCopy() only uses the first that works.
func TestCopiers(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name    string
		copier  copier
		onlyOn  string                          // The only GOOS that has this copier, if not all.
		change  func(t *testing.T, path string) // Changes the executable after it was identified.
		wantErr bool
	}{
		{name: "Success: clone", copier: cloneExe, onlyOn: "darwin"},
		{name: "Success: hard link", copier: linkExe},
		{name: "Success: copy", copier: copyExe},
		{name: "Error: clone of an executable that was overwritten", copier: cloneExe, onlyOn: "darwin", change: rewrite, wantErr: true},
		{name: "Error: clone of an executable that was replaced", copier: cloneExe, onlyOn: "darwin", change: replace, wantErr: true},
		{name: "Error: hard link to an executable that was overwritten", copier: linkExe, change: rewrite, wantErr: true},
		{name: "Error: hard link to an executable that was replaced", copier: linkExe, change: replace, wantErr: true},
		{name: "Error: copy of an executable that was overwritten", copier: copyExe, change: rewrite, wantErr: true},
		{name: "Error: copy of an executable that was replaced", copier: copyExe, change: replace, wantErr: true},
	}

	for _, test := range tests {
		if test.onlyOn != "" && test.onlyOn != runtime.GOOS {
			continue
		}
		self := fakeExe(t)
		if test.change != nil {
			test.change(t, self.Path)
		}

		got, err := test.copier(self, filepath.Join(t.TempDir(), "prog"))
		switch {
		case err == nil && test.wantErr:
			t.Errorf("TestCopiers(%s): got err == nil, want err != nil", test.name)
			continue
		case err != nil && !test.wantErr:
			t.Errorf("TestCopiers(%s): got err == %s, want err == nil", test.name, err)
			continue
		case err != nil:
			// privateCopy() stops trying other copiers on ErrReplaced.
			if !errors.Is(err, ErrReplaced) {
				t.Errorf("TestCopiers(%s): got err == %s, want it to wrap ErrReplaced", test.name, err)
			}
			continue
		}
		checkCopy(t, test.name, got)
	}
}
