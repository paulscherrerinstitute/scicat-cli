//go:build aix || darwin || dragonfly || freebsd || (js && wasm) || linux || nacl || netbsd || openbsd || solaris

// very important: there must be an empty line after the build flag line .
package datasetIngestor

import (
	"context"
	"errors"
	"io"
	"log"
	"os/exec"
	"strings"
)

// functionality needed for "de-central" data
// copies data from a local machine to a fileserver using the rsync protocol. The rsync client is
// compiled into this binary (no local rsync needed, so it also works with the incompatible
// openrsync shipped by recent macOS versions); the connection uses the system's ssh binary, so
// the user's existing ssh setup (Kerberos, ssh-agent, ~/.ssh/config, ...) applies.
func SyncLocalDataToFileserver(datasetId string, user map[string]string, RSYNCServer string, sourceFolder string, absFileListing string, cmdOutput io.Writer) (err error) {
	username := user["username"]
	shortDatasetId := strings.Split(datasetId, "/")[1]
	destFolder := "archive/" + shortDatasetId + sourceFolder
	connect := sshRsyncConnector(username+"@"+RSYNCServer, cmdOutput)
	err = syncWithNativeRsync(context.Background(), connect, unixRsyncFlags, sourceFolder, destFolder, absFileListing, cmdOutput)
	if isSshConnectionFailure(err) {
		log.Printf("ssh could not connect or log in to %s (see ssh's message above). If you use Kerberos, make sure you have a valid ticket: kinit %s", RSYNCServer, username)
	}
	return err
}

// isSshConnectionFailure reports whether ssh itself failed (exit status 255: connection or
// authentication problem), as opposed to the remote rsync.
func isSshConnectionFailure(err error) bool {
	var exitErr *exec.ExitError
	return errors.As(err, &exitErr) && exitErr.ExitCode() == 255
}

// sshRsyncConnector starts the remote rsync through the system's ssh binary.
func sshRsyncConnector(target string, stderr io.Writer) rsyncConnector {
	return func(ctx context.Context, remoteArgs []string) (io.ReadWriteCloser, error) {
		return startCmdConn(exec.CommandContext(ctx, "ssh", target, remoteRsyncCommand(remoteArgs)), stderr)
	}
}
