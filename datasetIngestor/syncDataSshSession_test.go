package datasetIngestor

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"encoding/binary"
	"errors"
	"io"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"runtime"
	"strings"
	"testing"
	"time"

	"github.com/kballard/go-shellquote"
	"golang.org/x/crypto/ssh"
)

// startTestSshServer runs an in-process ssh server accepting the given password. Each "exec"
// request must be an rsync command, which is run with the given local rsync binary inside home.
func startTestSshServer(t *testing.T, password, rsyncPath, home string) string {
	t.Helper()
	_, hostKey, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	signer, err := ssh.NewSignerFromKey(hostKey)
	if err != nil {
		t.Fatal(err)
	}
	config := &ssh.ServerConfig{
		PasswordCallback: func(_ ssh.ConnMetadata, p []byte) (*ssh.Permissions, error) {
			if string(p) != password {
				return nil, errors.New("wrong password")
			}
			return nil, nil
		},
	}
	config.AddHostKey(signer)

	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { listener.Close() })

	go func() {
		for {
			nConn, err := listener.Accept()
			if err != nil {
				return
			}
			go serveTestSshConn(nConn, config, rsyncPath, home)
		}
	}()
	return listener.Addr().String()
}

func serveTestSshConn(nConn net.Conn, config *ssh.ServerConfig, rsyncPath, home string) {
	_, chans, reqs, err := ssh.NewServerConn(nConn, config)
	if err != nil {
		return
	}
	go ssh.DiscardRequests(reqs)
	for newChan := range chans {
		if newChan.ChannelType() != "session" {
			newChan.Reject(ssh.UnknownChannelType, "only sessions")
			continue
		}
		channel, requests, err := newChan.Accept()
		if err != nil {
			continue
		}
		go func() {
			defer channel.Close()
			for req := range requests {
				if req.Type != "exec" || len(req.Payload) < 4 {
					req.Reply(false, nil)
					continue
				}
				command := string(req.Payload[4:])
				args, err := shellquote.Split(command)
				if err != nil || len(args) == 0 || args[0] != "rsync" {
					req.Reply(false, nil)
					return
				}
				req.Reply(true, nil)
				cmd := exec.Command(rsyncPath, args[1:]...)
				cmd.Dir = home
				cmd.Stdin = channel
				cmd.Stdout = channel
				cmd.Stderr = channel.Stderr()
				status := uint32(0)
				if err := cmd.Run(); err != nil {
					status = 1
					var exitErr *exec.ExitError
					if errors.As(err, &exitErr) {
						status = uint32(exitErr.ExitCode())
					}
				}
				payload := make([]byte, 4)
				binary.BigEndian.PutUint32(payload, status)
				channel.SendRequest("exit-status", false, payload)
				return
			}
		}()
	}
}

// End-to-end test of the Windows transfer path: the pure-Go ssh client (as created by
// NewDumbClient, with password login) runs every rsync batch in its own session of one connection.
func TestSyncOverSshSession(t *testing.T) {
	rsyncPath := gnuRsync(t)
	if runtime.GOOS == "windows" {
		t.Skip("the in-process test server needs a POSIX rsync")
	}

	home := t.TempDir()
	if err := os.MkdirAll(filepath.Join(home, "archive", "1234"), 0o755); err != nil {
		t.Fatal(err)
	}
	addr := startTestSshServer(t, "secret", rsyncPath, home)

	src := t.TempDir()
	fileTime := time.Date(2021, 3, 4, 5, 6, 7, 0, time.UTC)
	writeTestFile(t, filepath.Join(src, "top.txt"), "top", fileTime)
	writeTestFile(t, filepath.Join(src, "skip.txt"), "skip", fileTime)
	writeTestFile(t, filepath.Join(src, "a", "b", "c.txt"), "c", fileTime)
	writeTestFile(t, filepath.Join(src, "dir", "e.txt"), "e", fileTime)
	// like files on Windows: permission bits are meaningless, typically world-writable
	if err := os.Chmod(filepath.Join(src, "top.txt"), 0o666); err != nil {
		t.Fatal(err)
	}
	listing := filepath.Join(t.TempDir(), "list")
	if err := os.WriteFile(listing, []byte("top.txt\na/b/c.txt\ndir\n"), 0o644); err != nil {
		t.Fatal(err)
	}

	c, err := NewDumbClient("user", "secret", addr)
	if err != nil {
		t.Fatalf("ssh login failed: %v", err)
	}
	defer c.SshClient.Close()

	var out bytes.Buffer
	connect := sshSessionConnector(c.SshClient, &out)
	if err := syncWithNativeRsync(context.Background(), connect, windowsRsyncFlags, src, "archive/1234/data", listing, &out); err != nil {
		t.Fatalf("sync failed: %v\n%s", err, out.String())
	}

	dest := filepath.Join(home, "archive", "1234", "data")
	got := listTree(t, dest)
	want := []string{"./", "a/", "a/b/", "a/b/c.txt", "dir/", "dir/e.txt", "top.txt"}
	if !reflect.DeepEqual(got, want) {
		t.Errorf("got %q, want %q", got, want)
	}
	fi, err := os.Stat(filepath.Join(dest, "top.txt"))
	if err != nil {
		t.Fatal(err)
	}
	if !fi.ModTime().Equal(fileTime) {
		t.Errorf("mtime %v, want %v", fi.ModTime(), fileTime)
	}
	if fi.Mode().Perm()&0o002 != 0 {
		t.Errorf("file arrived world-writable (%v): permissions must not be copied from Windows", fi.Mode().Perm())
	}
}

// A failing remote rsync must surface its exit status.
func TestSshSessionConnectorExitStatus(t *testing.T) {
	rsyncPath := gnuRsync(t)
	if runtime.GOOS == "windows" {
		t.Skip("the in-process test server needs a POSIX rsync")
	}
	addr := startTestSshServer(t, "secret", rsyncPath, t.TempDir())
	c, err := NewDumbClient("user", "secret", addr)
	if err != nil {
		t.Fatal(err)
	}
	defer c.SshClient.Close()

	conn, err := sshSessionConnector(c.SshClient, &bytes.Buffer{})(context.Background(), []string{"--no-such-option"})
	if err != nil {
		t.Fatal(err)
	}
	closeErr := conn.Close()
	var exitErr *ssh.ExitError
	if !errors.As(closeErr, &exitErr) || exitErr.ExitStatus() == 0 {
		t.Errorf("expected a non-zero ssh exit status, got %v", closeErr)
	}
	if err := conn.Close(); err != closeErr {
		t.Errorf("second Close() = %v, want %v", err, closeErr)
	}
}

// Close must return even if the remote command is still sending output nobody reads (as when the
// rsync client gave up): more than the ssh channel window, which the server then blocks on.
func TestSessionConnCloseDrainsOutput(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("the in-process test server needs a POSIX shell")
	}
	// the test server runs "rsync <args>" as "sh <args>"
	addr := startTestSshServer(t, "secret", "sh", t.TempDir())
	c, err := NewDumbClient("user", "secret", addr)
	if err != nil {
		t.Fatal(err)
	}
	defer c.SshClient.Close()

	conn, err := sshSessionConnector(c.SshClient, io.Discard)(context.Background(), []string{"-c", "head -c 8000000 /dev/zero"})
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

// End-to-end test of the Windows retrieve path: listing and downloading over sessions of the
// pure-Go ssh client, with the Windows rsync flags.
func TestRetrieveOverSshSession(t *testing.T) {
	rsyncPath := gnuRsync(t)
	if runtime.GOOS == "windows" {
		t.Skip("the in-process test server needs a POSIX rsync")
	}

	home := t.TempDir()
	id := "0ab9ba4a-9e70-4ff4-b5b2-e8f5f3e7a5c1"
	fileTime := time.Date(2023, 1, 2, 3, 4, 5, 0, time.UTC)
	writeTestFile(t, filepath.Join(home, "retrieve", id, "a.txt"), "content a", fileTime)
	writeTestFile(t, filepath.Join(home, "retrieve", id, "sub dir", "b.txt"), "content b", fileTime)
	// symlinks need special rights on Windows: they are not retrieved there
	if err := os.Symlink("a.txt", filepath.Join(home, "retrieve", id, "link.txt")); err != nil {
		t.Fatal(err)
	}
	addr := startTestSshServer(t, "secret", rsyncPath, home)

	c, err := NewDumbClient("user", "secret", addr)
	if err != nil {
		t.Fatalf("ssh login failed: %v", err)
	}
	defer c.SshClient.Close()
	connect := sshSessionConnector(c.SshClient, io.Discard)

	listing, err := listWithNativeRsync(context.Background(), connect, "retrieve/", io.Discard)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(listing), " "+id+"\n") {
		t.Errorf("listing lacks %s:\n%s", id, listing)
	}

	dest := filepath.Join(t.TempDir(), "retrieved", "data")
	var out bytes.Buffer
	if err := receiveWithNativeRsync(context.Background(), connect, windowsRetrieveRsyncFlags, "retrieve/"+id, dest, &out); err != nil {
		t.Fatalf("retrieve failed: %v\n%s", err, out.String())
	}
	if got, want := listTree(t, dest), []string{"./", "a.txt", "sub dir/", "sub dir/b.txt"}; !reflect.DeepEqual(got, want) {
		t.Errorf("got %q, want %q", got, want)
	}
	fi, err := os.Stat(filepath.Join(dest, "sub dir", "b.txt"))
	if err != nil || !fi.ModTime().Equal(fileTime) {
		t.Errorf("b.txt: modification time not kept (%v, err %v)", fi, err)
	}
}
