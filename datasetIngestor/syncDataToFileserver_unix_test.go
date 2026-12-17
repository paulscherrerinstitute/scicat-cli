//go:build aix || darwin || dragonfly || freebsd || (js && wasm) || linux || nacl || netbsd || openbsd || solaris

package datasetIngestor

import (
	"bytes"
	"context"
	"errors"
	"io"
	"log"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
)

// The ssh connector must hand the remote rsync command to ssh as one shell-quoted command line.
func TestSshRsyncConnector(t *testing.T) {
	dir := t.TempDir()
	argsFile := filepath.Join(dir, "args")
	fakeSsh := filepath.Join(dir, "ssh")
	script := "#!/bin/sh\nfor a in \"$@\"; do printf '%s\\n' \"$a\"; done > " + argsFile + "\n"
	if err := os.WriteFile(fakeSsh, []byte(script), 0o755); err != nil {
		t.Fatal(err)
	}
	t.Setenv("PATH", dir+string(os.PathListSeparator)+os.Getenv("PATH"))

	connect := sshRsyncConnector("user@server", io.Discard)
	conn, err := connect(context.Background(), []string{"--server", "-vlogDtpr", ".", "archive/1234/my data/"})
	if err != nil {
		t.Fatal(err)
	}
	if err := conn.Close(); err != nil {
		t.Fatal(err)
	}
	if err := conn.Close(); err != nil {
		t.Errorf("second Close() returned %v", err)
	}

	got, err := os.ReadFile(argsFile)
	if err != nil {
		t.Fatal(err)
	}
	want := "user@server\nrsync --server -vlogDtpr . 'archive/1234/my data/'\n"
	if string(got) != want {
		t.Errorf("ssh called with\n%q\nwant\n%q", got, want)
	}
}

func TestSyncLocalDataToFileserverKerberosHint(t *testing.T) {
	tests := []struct {
		name         string
		sshExit      string
		wantHint     bool
		wantExitCode int
	}{
		{name: "ssh failed to connect or log in", sshExit: "255", wantHint: true, wantExitCode: 255},
		{name: "remote rsync failed", sshExit: "12", wantExitCode: 12},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			dir := t.TempDir()
			script := "#!/bin/sh\necho 'user@server: Permission denied (gssapi-with-mic).' >&2\nexit " + tt.sshExit + "\n"
			if err := os.WriteFile(filepath.Join(dir, "ssh"), []byte(script), 0o755); err != nil {
				t.Fatal(err)
			}
			t.Setenv("PATH", dir)

			var logs bytes.Buffer
			log.SetOutput(&logs)
			defer log.SetOutput(os.Stderr)

			err := SyncLocalDataToFileserver("20.500.11935/abcd", map[string]string{"username": "jdoe"}, "server", t.TempDir(), "", io.Discard)
			var exitErr *exec.ExitError
			if !errors.As(err, &exitErr) || exitErr.ExitCode() != tt.wantExitCode {
				t.Fatalf("expected error wrapping exit status %d, got %v", tt.wantExitCode, err)
			}
			gotHint := strings.Contains(logs.String(), "kinit jdoe")
			if gotHint != tt.wantHint {
				t.Errorf("Kerberos hint logged = %v, want %v (log: %q)", gotHint, tt.wantHint, logs.String())
			}
		})
	}
}

func TestSyncLocalDataToFileserverSshMissing(t *testing.T) {
	src := t.TempDir()
	t.Setenv("PATH", t.TempDir())
	err := SyncLocalDataToFileserver("20.500.11935/abcd", map[string]string{"username": "u"}, "server", src, "", io.Discard)
	if err == nil || !strings.Contains(err.Error(), "could not start rsync") {
		t.Errorf("expected error about starting rsync, got %v", err)
	}
}
