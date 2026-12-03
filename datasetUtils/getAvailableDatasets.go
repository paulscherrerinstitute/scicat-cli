package datasetUtils

import (
	"fmt"
	"strings"
)

const DatasetIdPrefix = "20.500.11935"

/*
GetAvailableDatasets retrieves a list of available datasets from a remote RSYNC server.

Parameters:
- username: The username to use when connecting to the RSYNC server.
- RSYNCServer: The address of the RSYNC server to connect to.
- listRetrieveFolder: Lists retrieve/ on the RSYNC server (see RetrieveFolderLister).
- singleDatasetId: An optional parameter. If provided, the function will return a list containing only this dataset ID. If the ID does not start with "20.500.11935", this prefix will be added. If this parameter is an empty string, the function will retrieve a list of all available datasets from the RSYNC server.

The function first checks if a singleDatasetId is provided. If so, it adds it to the dataset list, with the necessary prefix if needed. If not, it connects to the RSYNC server and retrieves a list of all available datasets. It then parses the listing, adding each dataset ID to the list.

Returns:
- A slice of strings, where each string is a dataset ID.
*/
func GetAvailableDatasets(username string, RSYNCServer string, singleDatasetId string, listRetrieveFolder RetrieveFolderLister) ([]string, error) {
	datasetList := make([]string, 0)
	if singleDatasetId != "" {
		datasetList = append(datasetList, formatDatasetId(singleDatasetId))
	} else {
		printMessage(RSYNCServer)
		datasets, err := fetchDatasetsFromServer(username, RSYNCServer, listRetrieveFolder)
		if err != nil {
			return nil, err
		}
		datasetList = append(datasetList, datasets...)
	}
	return datasetList, nil
}

func formatDatasetId(datasetId string) string {
	if strings.HasPrefix(datasetId, DatasetIdPrefix) {
		return datasetId
	}
	return DatasetIdPrefix + "/" + datasetId
}

// RetrieveFolderLister lists retrieve/ on the fileserver in the format of `rsync --list-only`.
type RetrieveFolderLister func(username string, RSYNCServer string) ([]byte, error)

func fetchDatasetsFromServer(username string, RSYNCServer string, listRetrieveFolder RetrieveFolderLister) ([]string, error) {
	out, err := listRetrieveFolder(username, RSYNCServer)
	if err != nil {
		return nil, fmt.Errorf("could not list the datasets on %s: %w", RSYNCServer, err)
	}
	return parseRsyncOutput(out), nil
}

func parseRsyncOutput(output []byte) []string {
	remoteListing := strings.Split(string(output), "\n")
	datasets := make([]string, 0)
	for _, fileLine := range remoteListing {
		columns := strings.Fields(fileLine)
		if len(columns) == 5 && strings.HasPrefix(columns[0], "d") && len(columns[4]) == 36 {
			datasets = append(datasets, DatasetIdPrefix+"/"+columns[4])
		}
	}
	return datasets
}

func printMessage(RSYNCServer string) {
	var message strings.Builder
	message.WriteString("\n\n\n====== Checking for available datasets on archive cache server ")
	message.WriteString(RSYNCServer)
	message.WriteString(":\n====== (only datasets highlighted in green will be retrieved)\n\n")
	message.WriteString("====== If you can not find the dataset in this listing: may be you forgot\n")
	message.WriteString("====== to start the necessary retrieve job from the the data catalog first?\n\n")
	fmt.Print(message.String())
}
