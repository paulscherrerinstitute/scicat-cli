// functionality needed for "de-central" data
package datasetIngestor

import (
	"context"
	"fmt"
	"io"
	"os"
	"strings"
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

// RetrieveFromFileserver copies a retrieved dataset (retrieve/<dataset id>/ on the fileserver) into
// destFolder, with the rsync client compiled into this binary over the pure-Go ssh client.
func RetrieveFromFileserver(datasetId string, user map[string]string, RSYNCServer string, destFolder string, commandOutput io.Writer) error {
	shortDatasetId := strings.Split(datasetId, "/")[1]
	c, err := NewDumbClient(user["username"], user["password"], RSYNCServer)
	if err != nil {
		return err
	}
	defer c.SshClient.Close()

	connect := sshSessionConnector(c.SshClient, commandOutput)
	return receiveWithNativeRsync(context.Background(), connect, windowsRetrieveRsyncFlags, "retrieve/"+shortDatasetId+"/", destFolder, commandOutput)
}

// ListRetrieveFolder lists retrieve/ on the fileserver in the format of `rsync --list-only`, with
// the rsync client compiled into this binary over the pure-Go ssh client.
func ListRetrieveFolder(user map[string]string, RSYNCServer string) ([]byte, error) {
	c, err := NewDumbClient(user["username"], user["password"], RSYNCServer)
	if err != nil {
		return nil, err
	}
	defer c.SshClient.Close()

	return listWithNativeRsync(context.Background(), sshSessionConnector(c.SshClient, os.Stderr), "retrieve/", os.Stderr)
}

// RetrieveSkippedPaths returns the paths of a retrieved dataset that RetrieveFromFileserver does not
// copy on Windows: its symlinks (relative to the dataset folder, slash separated).
func RetrieveSkippedPaths(datasetId string, user map[string]string, RSYNCServer string, commandOutput io.Writer) ([]string, error) {
	shortDatasetId := strings.Split(datasetId, "/")[1]
	c, err := NewDumbClient(user["username"], user["password"], RSYNCServer)
	if err != nil {
		return nil, err
	}
	defer c.SshClient.Close()

	remoteFolder := "retrieve/" + shortDatasetId + "/"
	links, err := remoteSymlinks(context.Background(), sshSessionConnector(c.SshClient, commandOutput), remoteFolder, commandOutput)
	if err != nil {
		return nil, fmt.Errorf("could not list the symlinks of %s: %w", remoteFolder, err)
	}
	return links, nil
}
