package datasetUtils

import (
	"bytes"
	"io"
	"os"
	"reflect"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
)

func TestGetAvailableDatasets(t *testing.T) {
	// Test single dataset ID
	datasetID := "12345"
	expected := []string{DatasetIdPrefix + "/" + datasetID}
	result, _ := GetAvailableDatasets("username", "rsyncserver", datasetID, nil)
	assert.Equal(t, expected, result, "The two slices should be the same.")
}

// The listing of the built-in rsync client (one line per entry: mode, size, date, time, name).
func TestFetchDatasetsFromServer(t *testing.T) {
	var gotUser, gotServer string
	list := func(username, RSYNCServer string) ([]byte, error) {
		gotUser, gotServer = username, RSYNCServer
		return []byte("drwxr-xr-x        4096 2026/11/30 10:00:00 .\n" +
			"drwxr-xr-x        4096 2026/11/30 10:00:00 0ab9ba4a-9e70-4ff4-b5b2-e8f5f3e7a5c1\n" +
			"-rw-r--r--          12 2026/11/30 10:00:00 notes.txt\n" +
			"drwxr-xr-x        4096 2026/11/30 10:00:00 not-a-dataset\n"), nil
	}

	got, err := fetchDatasetsFromServer("jdoe", "pb-retrieve.psi.ch", list)
	if err != nil {
		t.Fatal(err)
	}
	assert.Equal(t, []string{DatasetIdPrefix + "/0ab9ba4a-9e70-4ff4-b5b2-e8f5f3e7a5c1"}, got)
	assert.Equal(t, "jdoe", gotUser)
	assert.Equal(t, "pb-retrieve.psi.ch", gotServer)
}

func TestParseRsyncOutput(t *testing.T) {
	// The drwxr-xr-x string is a representation of file permissions in a Unix-like operating system
	output := []byte(`
	drwxr-xr-x          4,096 2022/01/01 01:01:01 123456789012345678901234567890123456
	drwxr-xr-x          4,096 2022/01/01 01:01:01 987654321098765432109876543210987654
	`)
	expected := []string{
		DatasetIdPrefix + "/123456789012345678901234567890123456",
		DatasetIdPrefix + "/987654321098765432109876543210987654",
	}
	actual := parseRsyncOutput(output)

	if !reflect.DeepEqual(expected, actual) {
		t.Errorf("Expected %v, but got %v", expected, actual)
	}
}

func TestFormatDatasetId(t *testing.T) {
	datasetId := DatasetIdPrefix + "/testId"
	expected := DatasetIdPrefix + "/testId"
	actual := formatDatasetId(datasetId)

	if expected != actual {
		t.Errorf("Expected %s, but got %s", expected, actual)
	}

	datasetId = "testId"
	expected = DatasetIdPrefix + "/testId"
	actual = formatDatasetId(datasetId)

	if expected != actual {
		t.Errorf("Expected %s, but got %s", expected, actual)
	}
}

func TestPrintMessage(t *testing.T) {
	RSYNCServer := "testServer"

	expected := "\n\n\n====== Checking for available datasets on archive cache server testServer:\n"
	expected += "====== (only datasets highlighted in green will be retrieved)\n\n"
	expected += "====== If you can not find the dataset in this listing: may be you forgot\n"
	expected += "====== to start the necessary retrieve job from the the data catalog first?\n\n"

	// Redirect standard output to a buffer
	old := os.Stdout
	r, w, _ := os.Pipe()
	os.Stdout = w

	printMessage(RSYNCServer)

	// Restore standard output
	w.Close()
	os.Stdout = old

	var buf bytes.Buffer
	io.Copy(&buf, r)
	actual := buf.String()

	if !strings.EqualFold(expected, actual) {
		t.Errorf("Expected %s, but got %s", expected, actual)
	}
}
