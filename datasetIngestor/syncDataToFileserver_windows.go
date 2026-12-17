// functionality needed for "de-central" data
package datasetIngestor

import (
	"context"
	"io"
)

// copies data from a local machine to a fileserver using the rsync protocol. The rsync client is
// compiled into this binary and runs over the pure-Go ssh client (Kerberos via SSPI, or password),
// as no ssh or rsync binary can be assumed on Windows.
func SyncLocalDataToFileserver(datasetId string, user map[string]string, RSYNCServer string, sourceFolder string, absFileListing string, commandOutput io.Writer) (err error) {
	localSource, destFolder := windowsSyncPaths(datasetId, sourceFolder)

	c, err := NewDumbClient(user["username"], user["password"], RSYNCServer)
	if err != nil {
		return err
	}
	defer c.SshClient.Close()

	connect := sshSessionConnector(c.SshClient, commandOutput)
	return syncWithNativeRsync(context.Background(), connect, windowsRsyncFlags, localSource, destFolder, absFileListing, commandOutput)
}
