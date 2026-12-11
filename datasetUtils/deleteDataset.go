package datasetUtils

import (
	"fmt"
	"log"
	"net/http"
	"strings"
	"time"

	"github.com/fatih/color"
)

// DeletionCodes are the reasons accepted by the backend's delete job configuration.
var DeletionCodes = []string{"OBSOLETED", "EXPIRED", "REMOVED"}

// ValidateDeletionCode returns an error unless code is one of DeletionCodes.
func ValidateDeletionCode(code string) error {
	if code == "" {
		return fmt.Errorf("a deletion code is required: one of %s", strings.Join(DeletionCodes, ", "))
	}
	for _, c := range DeletionCodes {
		if code == c {
			return nil
		}
	}
	return fmt.Errorf("invalid deletion code %q: must be one of %s", code, strings.Join(DeletionCodes, ", "))
}

// DeleteDataset submits a delete job for pid and returns the job id. Unless nonInteractive is
// set, the user must confirm first.
func DeleteDataset(client *http.Client, APIServer string, pid string, user map[string]string, nonInteractive bool, deletionCode string, deletionMessage string) (string, error) {
	if !nonInteractive {
		color.Set(color.FgYellow)
		log.Printf("Delete job for dataset %s (code %s). Are you sure? This action cannot be undone! Type 'y' to continue:", pid, deletionCode)
		color.Unset()
		var input string
		fmt.Scanln(&input)
		if input != "y" {
			return "", fmt.Errorf("delete operation cancelled by user")
		}
	} else {
		log.Println("Non-interactive mode: proceeding automatically.")
	}

	jobID, err := submitJob(client, APIServer, user, buildDeleteJobMap(pid, user, deletionCode, deletionMessage))
	if err != nil {
		return "", fmt.Errorf("delete job submission failed: %w", err)
	}
	return jobID, nil
}

func buildDeleteJobMap(pid string, user map[string]string, deletionCode string, deletionMessage string) map[string]interface{} {
	jobParams := map[string]interface{}{
		"username":     user["username"],
		"deletionCode": deletionCode,
	}
	if deletionMessage != "" {
		jobParams["deletionMessage"] = deletionMessage
	}
	return map[string]interface{}{
		"emailJobInitiator": user["mail"],
		"type":              "delete",
		"creationTime":      time.Now().Format(time.RFC3339),
		"jobStatusMessage":  "jobSubmitted",
		"jobParams":         jobParams,
		"datasetList": []datasetStruct{
			{Pid: pid, Files: []string{}},
		},
	}
}
