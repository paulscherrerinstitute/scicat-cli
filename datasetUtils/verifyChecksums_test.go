package datasetUtils

import (
	"bytes"
	"crypto/sha1"
	"encoding/hex"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func writeChecksumTestFile(t *testing.T, folder, name, content string) string {
	t.Helper()
	p := filepath.Join(folder, filepath.FromSlash(name))
	if err := os.MkdirAll(filepath.Dir(p), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(p, []byte(content), 0o644); err != nil {
		t.Fatal(err)
	}
	sum := sha1.Sum([]byte(content))
	return hex.EncodeToString(sum[:])
}

func TestVerifyChecksumFiles(t *testing.T) {
	setup := func(t *testing.T) (string, string) {
		folder := t.TempDir()
		sumA := writeChecksumTestFile(t, folder, "a.txt", "content a")
		sumB := writeChecksumTestFile(t, folder, "sub dir/b.txt", "content b")
		list := "# checksums of the dataset\n" +
			"sub dir    is_directory\n" +
			"a.txt    " + sumA + "\n" +
			"sub dir/b.txt    " + strings.ToUpper(sumB) + "\r\n"
		return folder, list
	}

	t.Run("all files match", func(t *testing.T) {
		folder, list := setup(t)
		writeChecksumTestFile(t, folder, "__checksum_filename_1__", list)
		var out bytes.Buffer
		if err := VerifyChecksumFiles(folder, nil, &out); err != nil {
			t.Fatalf("unexpected error: %v\n%s", err, out.String())
		}
		if got := out.String(); got != "a.txt: OK\nsub dir/b.txt: OK\n" {
			t.Errorf("unexpected output %q", got)
		}
	})

	t.Run("several checksum files", func(t *testing.T) {
		folder := t.TempDir()
		sumA := writeChecksumTestFile(t, folder, "a.txt", "content a")
		sumB := writeChecksumTestFile(t, folder, "b.txt", "content b")
		writeChecksumTestFile(t, folder, "__checksum_filename_1__", "a.txt    "+sumA+"\n")
		writeChecksumTestFile(t, folder, "__checksum_filename_2__", "b.txt    "+sumB+"\n")
		var out bytes.Buffer
		if err := VerifyChecksumFiles(folder, nil, &out); err != nil {
			t.Fatalf("unexpected error: %v\n%s", err, out.String())
		}
		if got := out.String(); got != "a.txt: OK\nb.txt: OK\n" {
			t.Errorf("unexpected output %q", got)
		}
	})

	t.Run("changed file", func(t *testing.T) {
		folder, list := setup(t)
		writeChecksumTestFile(t, folder, "__checksum_filename_1__", list)
		writeChecksumTestFile(t, folder, "a.txt", "changed")
		var out bytes.Buffer
		err := VerifyChecksumFiles(folder, nil, &out)
		if err == nil || !strings.Contains(err.Error(), "1 of 2 files") {
			t.Errorf("expected one failure, got %v", err)
		}
		if !strings.Contains(out.String(), "a.txt: FAILED\n") {
			t.Errorf("unexpected output %q", out.String())
		}
	})

	t.Run("missing file", func(t *testing.T) {
		folder, list := setup(t)
		writeChecksumTestFile(t, folder, "__checksum_filename_1__", list)
		os.Remove(filepath.Join(folder, "a.txt"))
		var out bytes.Buffer
		if err := VerifyChecksumFiles(folder, nil, &out); err == nil {
			t.Error("missing file not reported")
		}
		if !strings.Contains(out.String(), "a.txt: FAILED open or read") {
			t.Errorf("unexpected output %q", out.String())
		}
	})

	t.Run("skipped file", func(t *testing.T) {
		// e.g. a symlink, which is not retrieved on Windows
		folder, list := setup(t)
		writeChecksumTestFile(t, folder, "__checksum_filename_1__", list)
		os.Remove(filepath.Join(folder, "sub dir", "b.txt"))
		var out bytes.Buffer
		if err := VerifyChecksumFiles(folder, []string{"./sub dir//b.txt"}, &out); err != nil {
			t.Errorf("unexpected error: %v", err)
		}
		if got := out.String(); got != "a.txt: OK\nsub dir/b.txt: SKIPPED (not retrieved)\n" {
			t.Errorf("unexpected output %q", got)
		}
	})

	t.Run("only skipped files", func(t *testing.T) {
		folder := t.TempDir()
		writeChecksumTestFile(t, folder, "__checksum_filename_1__", "./latest    0123\n")
		if err := VerifyChecksumFiles(folder, []string{"latest"}, &bytes.Buffer{}); err != nil {
			t.Errorf("unexpected error: %v", err)
		}
	})

	t.Run("no checksum file", func(t *testing.T) {
		folder, _ := setup(t)
		if err := VerifyChecksumFiles(folder, nil, &bytes.Buffer{}); err == nil || !strings.Contains(err.Error(), "no __checksum_filename_*__") {
			t.Errorf("expected a missing-checksum-file error, got %v", err)
		}
	})

	t.Run("malformed line", func(t *testing.T) {
		folder, _ := setup(t)
		writeChecksumTestFile(t, folder, "__checksum_filename_1__", "a.txt only-one-space\n")
		if err := VerifyChecksumFiles(folder, nil, &bytes.Buffer{}); err == nil || !strings.Contains(err.Error(), "unexpected line") {
			t.Errorf("expected a parse error, got %v", err)
		}
	})
}
