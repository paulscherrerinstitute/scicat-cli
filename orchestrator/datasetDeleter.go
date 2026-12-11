package orchestrator

import (
	"log"
	"net/http"

	"github.com/paulscherrerinstitute/scicat-cli/v3/datasetUtils"
)

// The dependency is assigned to a module level var so it can be swapped by a mock in tests
var deleteDatasetFunc = datasetUtils.DeleteDataset

/*
DeleteDataset submits a delete job for pid. The deletion code is validated first (the command
checks it before connecting; this check guards other callers), then the caller is checked to be
allowed to delete datasets. The job is not waited for: the archive system
performs the deletion and sets the dataset's lifecycle.
*/
func DeleteDataset(client *http.Client, APIServer string, user map[string]string, pid string, nonInteractive bool, deletionCode string, deletionMessage string) error {
	if err := datasetUtils.ValidateDeletionCode(deletionCode); err != nil {
		return err
	}
	if err := datasetUtils.RequireArchiveManager(user, "delete datasets"); err != nil {
		return err
	}

	jobID, err := deleteDatasetFunc(client, APIServer, pid, user, nonInteractive, deletionCode, deletionMessage)
	if err != nil {
		return err
	}
	log.Printf("Delete job %s submitted for dataset %s", jobID, pid)
	return nil
}
