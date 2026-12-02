// functionality needed for "de-central" data
package datasetIngestor

import (
	"context"
	"errors"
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

// RetrieveFromFileserver is not available on Windows yet.
func RetrieveFromFileserver(datasetId string, user map[string]string, RSYNCServer string, destFolder string, commandOutput io.Writer) error {
	return errors.New("retrieving datasets is not supported on Windows yet")
}

// ListRetrieveFolder is not available on Windows yet.
func ListRetrieveFolder(username string, RSYNCServer string) ([]byte, error) {
	return nil, errors.New("listing retrievable datasets is not supported on Windows yet")
}
