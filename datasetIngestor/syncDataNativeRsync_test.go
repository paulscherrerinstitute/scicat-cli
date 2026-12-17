package datasetIngestor

import (
	"bytes"
	"context"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"runtime"
	"sort"
	"strings"
	"testing"
	"time"
)

func TestCleanFileListEntry(t *testing.T) {
	tests := []struct {
		line   string
		want   string
		wantOk bool
	}{
		{line: "a.txt", want: "a.txt", wantOk: true},
		{line: "sub/b.txt\r", want: "sub/b.txt", wantOk: true},
		{line: "./sub//c/", want: "sub/c", wantOk: true},
		{line: "/abs/d", want: "abs/d", wantOk: true},
		{line: "../../etc/passwd", want: "etc/passwd", wantOk: true},
		{line: "with space.txt", want: "with space.txt", wantOk: true},
		{line: "", wantOk: false},
		{line: "   ", wantOk: false},
		{line: "# comment", wantOk: false},
		{line: "; comment", wantOk: false},
		{line: ".", want: ".", wantOk: true},
		{line: "./", want: ".", wantOk: true},
		{line: "/", want: ".", wantOk: true},
	}
	for _, tt := range tests {
		got, ok := cleanFileListEntry(tt.line)
		if ok != tt.wantOk || got != tt.want {
			t.Errorf("cleanFileListEntry(%q) = (%q, %v), want (%q, %v)", tt.line, got, ok, tt.want, tt.wantOk)
		}
	}
}

func TestPlanRsyncTransfer(t *testing.T) {
	src := filepath.Join("data", "src")

	t.Run("whole folder", func(t *testing.T) {
		plan, err := planRsyncTransfer(src, "archive/x/data/src", "")
		if err != nil {
			t.Fatal(err)
		}
		want := rsyncPlan{batches: []rsyncBatch{{sources: []string{src + "/"}, dest: "archive/x/data/src/"}}}
		if !reflect.DeepEqual(plan, want) {
			t.Errorf("got %+v, want %+v", plan, want)
		}
	})

	t.Run("file listing", func(t *testing.T) {
		listing := filepath.Join(t.TempDir(), "list")
		content := "top.txt\na/b/c.txt\n\n# comment\na/b/d.txt\nother/\na/b/c.txt\n"
		if err := os.WriteFile(listing, []byte(content), 0o644); err != nil {
			t.Fatal(err)
		}
		plan, err := planRsyncTransfer(src, "archive/x/data/src/", listing)
		if err != nil {
			t.Fatal(err)
		}
		want := rsyncPlan{
			skeletonDirs: []string{"a", "a/b"},
			batches: []rsyncBatch{
				{sources: []string{filepath.Join(src, "top.txt"), filepath.Join(src, "other")}, dest: "archive/x/data/src/"},
				{sources: []string{filepath.Join(src, "a", "b", "c.txt"), filepath.Join(src, "a", "b", "d.txt")}, dest: "archive/x/data/src/a/b/"},
			},
		}
		if !reflect.DeepEqual(plan, want) {
			t.Errorf("got %+v,\nwant %+v", plan, want)
		}
	})

	t.Run("listing the source folder itself", func(t *testing.T) {
		listing := filepath.Join(t.TempDir(), "list")
		if err := os.WriteFile(listing, []byte("a/b/c.txt\n./\n"), 0o644); err != nil {
			t.Fatal(err)
		}
		plan, err := planRsyncTransfer(src, "archive/x/data/src", listing)
		if err != nil {
			t.Fatal(err)
		}
		want := rsyncPlan{batches: []rsyncBatch{{sources: []string{src + "/"}, dest: "archive/x/data/src/"}}}
		if !reflect.DeepEqual(plan, want) {
			t.Errorf("got %+v, want %+v", plan, want)
		}
	})

	t.Run("missing listing", func(t *testing.T) {
		if _, err := planRsyncTransfer(src, "dest", filepath.Join(t.TempDir(), "nope")); err == nil {
			t.Error("expected an error")
		}
	})
}

// gnuRsync returns a local GNU rsync to act as the "fileserver" side, or skips the test.
func gnuRsync(t *testing.T) string {
	t.Helper()
	p, err := exec.LookPath("rsync")
	if err != nil {
		t.Skip("no rsync available to act as server")
	}
	out, err := exec.Command(p, "--version").CombinedOutput()
	if err != nil || strings.Contains(strings.ToLower(string(out)), "openrsync") {
		t.Skip("no GNU rsync available to act as server")
	}
	return p
}

func writeTestFile(t *testing.T, path, content string, mtime time.Time) {
	t.Helper()
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, []byte(content), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.Chtimes(path, mtime, mtime); err != nil {
		t.Fatal(err)
	}
}

func listTree(t *testing.T, root string) []string {
	t.Helper()
	var files []string
	err := filepath.Walk(root, func(p string, info os.FileInfo, err error) error {
		if err != nil {
			return err
		}
		rel, _ := filepath.Rel(root, p)
		if info.IsDir() {
			rel += "/"
		}
		files = append(files, filepath.ToSlash(rel))
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	sort.Strings(files)
	return files
}

// End-to-end: the built-in client talks to a real GNU rsync server process. The remote dest
// paths are relative, like on the fileserver, so the server runs inside a temp "home" folder.
func TestSyncWithNativeRsync(t *testing.T) {
	rsyncPath := gnuRsync(t)

	src := t.TempDir()
	fileTime := time.Date(2020, 1, 2, 3, 4, 5, 0, time.UTC)
	dirTime := time.Date(2019, 6, 7, 8, 9, 10, 0, time.UTC)
	writeTestFile(t, filepath.Join(src, "top.txt"), "top", fileTime)
	writeTestFile(t, filepath.Join(src, "skip.txt"), "skip", fileTime)
	writeTestFile(t, filepath.Join(src, "a", "b", "c.txt"), "c", fileTime)
	writeTestFile(t, filepath.Join(src, "a", "b", "skip.txt"), "skip", fileTime)
	writeTestFile(t, filepath.Join(src, "a", "x y", "d.txt"), "d", fileTime)
	writeTestFile(t, filepath.Join(src, "dir", "sub", "e.txt"), "e", fileTime)
	for _, d := range []string{"a/b", "a"} {
		if err := os.Chtimes(filepath.Join(src, filepath.FromSlash(d)), dirTime, dirTime); err != nil {
			t.Fatal(err)
		}
	}

	// like before, the server's rsync only creates the last folder of the destination path
	newHome := func(t *testing.T) string {
		home := t.TempDir()
		if err := os.MkdirAll(filepath.Join(home, "archive", "1234"), 0o755); err != nil {
			t.Fatal(err)
		}
		return home
	}

	connectIn := func(home string) rsyncConnector {
		return func(ctx context.Context, remoteArgs []string) (io.ReadWriteCloser, error) {
			cmd := exec.CommandContext(ctx, rsyncPath, remoteArgs...)
			cmd.Dir = home
			return startCmdConn(cmd, io.Discard)
		}
	}

	t.Run("whole folder", func(t *testing.T) {
		home := newHome(t)
		var out bytes.Buffer
		if err := syncWithNativeRsync(context.Background(), connectIn(home), unixRsyncFlags, src, "archive/1234/data", "", &out); err != nil {
			t.Fatalf("sync failed: %v\n%s", err, out.String())
		}
		got := listTree(t, filepath.Join(home, "archive", "1234", "data"))
		want := listTree(t, src)
		if !reflect.DeepEqual(got, want) {
			t.Errorf("got %q, want %q", got, want)
		}
	})

	t.Run("file listing", func(t *testing.T) {
		home := newHome(t)
		listing := filepath.Join(t.TempDir(), "list")
		if err := os.WriteFile(listing, []byte("top.txt\na/b/c.txt\na/x y/d.txt\ndir\n"), 0o644); err != nil {
			t.Fatal(err)
		}
		var out bytes.Buffer
		if err := syncWithNativeRsync(context.Background(), connectIn(home), unixRsyncFlags, src, "archive/1234/data", listing, &out); err != nil {
			t.Fatalf("sync failed: %v\n%s", err, out.String())
		}
		dest := filepath.Join(home, "archive", "1234", "data")
		got := listTree(t, dest)
		want := []string{"./", "a/", "a/b/", "a/b/c.txt", "a/x y/", "a/x y/d.txt", "dir/", "dir/sub/", "dir/sub/e.txt", "top.txt"}
		if !reflect.DeepEqual(got, want) {
			t.Errorf("got %q, want %q", got, want)
		}

		content, err := os.ReadFile(filepath.Join(dest, "a", "b", "c.txt"))
		if err != nil || string(content) != "c" {
			t.Errorf("unexpected content %q (err %v)", content, err)
		}
		for path, wantTime := range map[string]time.Time{"a/b/c.txt": fileTime, "a/b": dirTime, "a": dirTime} {
			fi, err := os.Stat(filepath.Join(dest, filepath.FromSlash(path)))
			if err != nil {
				t.Fatal(err)
			}
			if !fi.ModTime().Equal(wantTime) {
				t.Errorf("%s: mtime %v, want %v", path, fi.ModTime(), wantTime)
			}
		}
	})
}

func TestCmdConnCloseDrainsOutput(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("needs a POSIX shell")
	}
	// the command writes more than a pipe buffer holds and nobody reads it, as when the rsync
	// client gave up: Close must still return
	conn, err := startCmdConn(exec.Command("sh", "-c", "head -c 1000000 /dev/zero"), io.Discard)
	if err != nil {
		t.Fatal(err)
	}
	done := make(chan error, 1)
	go func() { done <- conn.Close() }()
	select {
	case err := <-done:
		if err != nil {
			t.Errorf("Close() = %v, want nil", err)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("Close() did not return")
	}
}

// Retrieval: the built-in client receives from a real GNU rsync server (running in a temporary
// "home" with a retrieve/ folder, like the fileserver).
func TestReceiveAndListWithNativeRsync(t *testing.T) {
	rsyncPath := gnuRsync(t)

	home := t.TempDir()
	fileTime := time.Date(2022, 5, 6, 7, 8, 9, 0, time.UTC)
	ids := []string{"0ab9ba4a-9e70-4ff4-b5b2-e8f5f3e7a5c1", "1bc0cb5b-0f81-4005-a6c3-f9a6a4f8b6d2"}
	writeTestFile(t, filepath.Join(home, "retrieve", ids[0], "a.txt"), "first a", fileTime)
	writeTestFile(t, filepath.Join(home, "retrieve", ids[0], "sub dir", "b.txt"), "first b", fileTime)
	writeTestFile(t, filepath.Join(home, "retrieve", ids[1], "c.txt"), "second c", fileTime)

	connect := func(ctx context.Context, remoteArgs []string) (io.ReadWriteCloser, error) {
		cmd := exec.CommandContext(ctx, rsyncPath, remoteArgs...)
		cmd.Dir = home
		return startCmdConn(cmd, io.Discard)
	}

	t.Run("list", func(t *testing.T) {
		listing, err := listWithNativeRsync(context.Background(), connect, "retrieve/", io.Discard)
		if err != nil {
			t.Fatal(err)
		}
		for _, id := range ids {
			if !strings.Contains(string(listing), " "+id+"\n") {
				t.Errorf("listing lacks %s:\n%s", id, listing)
			}
		}
		if !strings.HasPrefix(string(listing), "d") {
			t.Errorf("unexpected listing format:\n%s", listing)
		}
		// only the top level: not the files inside the datasets
		if strings.Contains(string(listing), "a.txt") || strings.Contains(string(listing), "sub dir") {
			t.Errorf("listing is recursive:\n%s", listing)
		}
	})

	// two datasets into two folders: receiving must not confine the process to the first folder
	t.Run("receive", func(t *testing.T) {
		dests := []string{filepath.Join(t.TempDir(), "first", "deep"), filepath.Join(t.TempDir(), "second")}
		for i, id := range ids {
			var out bytes.Buffer
			if err := receiveWithNativeRsync(context.Background(), connect, retrieveRsyncFlags, "retrieve/"+id, dests[i], &out); err != nil {
				t.Fatalf("retrieving %s failed: %v\n%s", id, err, out.String())
			}
		}
		if got, want := listTree(t, dests[0]), []string{"./", "a.txt", "sub dir/", "sub dir/b.txt"}; !reflect.DeepEqual(got, want) {
			t.Errorf("first dataset: got %q, want %q", got, want)
		}
		if got, want := listTree(t, dests[1]), []string{"./", "c.txt"}; !reflect.DeepEqual(got, want) {
			t.Errorf("second dataset: got %q, want %q", got, want)
		}
		content, err := os.ReadFile(filepath.Join(dests[0], "sub dir", "b.txt"))
		if err != nil || string(content) != "first b" {
			t.Errorf("unexpected content %q (err %v)", content, err)
		}
		fi, err := os.Stat(filepath.Join(dests[1], "c.txt"))
		if err != nil || !fi.ModTime().Equal(fileTime) {
			t.Errorf("c.txt: modification time not kept (%v, err %v)", fi, err)
		}
	})

	t.Run("missing dataset", func(t *testing.T) {
		err := receiveWithNativeRsync(context.Background(), connect, retrieveRsyncFlags, "retrieve/does-not-exist", t.TempDir(), io.Discard)
		if err == nil {
			t.Error("retrieving a missing dataset succeeded")
		}
	})
}

func TestWithServerOption(t *testing.T) {
	args := []string{"--server", "--sender", "-r", ".", "retrieve/"}
	got := withServerOption(args, "--dirs")
	want := []string{"--server", "--sender", "-r", "--dirs", ".", "retrieve/"}
	if !reflect.DeepEqual(got, want) {
		t.Errorf("got %q, want %q", got, want)
	}
	if args[3] != "." {
		t.Errorf("input modified: %q", args)
	}
	defer func() {
		if recover() == nil {
			t.Error("no panic for arguments without \".\"")
		}
	}()
	withServerOption([]string{"--server", "--sender", "retrieve/"}, "--dirs")
}

func TestRemoteSymlinks(t *testing.T) {
	rsyncPath := gnuRsync(t)

	home := t.TempDir()
	dataset := filepath.Join(home, "retrieve", "1234")
	fileTime := time.Date(2022, 5, 6, 7, 8, 9, 0, time.UTC)
	writeTestFile(t, filepath.Join(dataset, "run3", "data.h5"), "data", fileTime)
	writeTestFile(t, filepath.Join(dataset, "with space.txt"), "text", fileTime)
	for link, target := range map[string]string{"latest": "run3/data.h5", "run3/link dir": ".."} {
		if err := os.Symlink(target, filepath.Join(dataset, filepath.FromSlash(link))); err != nil {
			t.Fatal(err)
		}
	}

	connect := func(ctx context.Context, remoteArgs []string) (io.ReadWriteCloser, error) {
		cmd := exec.CommandContext(ctx, rsyncPath, remoteArgs...)
		cmd.Dir = home
		return startCmdConn(cmd, io.Discard)
	}
	links, err := remoteSymlinks(context.Background(), connect, "retrieve/1234/", io.Discard)
	if err != nil {
		t.Fatal(err)
	}
	sort.Strings(links)
	if want := []string{"latest", "run3/link dir"}; !reflect.DeepEqual(links, want) {
		t.Errorf("got %q, want %q", links, want)
	}
}
