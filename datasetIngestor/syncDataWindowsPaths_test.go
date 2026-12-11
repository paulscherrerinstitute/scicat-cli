package datasetIngestor

import (
	"testing"
)

func TestWindowsSyncPaths(t *testing.T) {
	tests := []struct {
		name            string
		datasetId       string
		sourceFolder    string
		wantLocalSource string
		wantDestFolder  string
	}{
		{
			name:            "backslash path with drive letter",
			datasetId:       "prefix/abc123",
			sourceFolder:    `C:\data\experiment\run1`,
			wantLocalSource: `C:\data\experiment\run1`,
			wantDestFolder:  "archive/abc123/data/experiment/run1",
		},
		{
			name:            "forward slash path without drive letter",
			datasetId:       "prefix/def456",
			sourceFolder:    "/data/experiment/run2",
			wantLocalSource: "/data/experiment/run2",
			wantDestFolder:  "archive/def456/data/experiment/run2",
		},
		{
			name:            "forward slash path with drive letter",
			datasetId:       "prefix/ghi789",
			sourceFolder:    "D:/projects/sample",
			wantLocalSource: "D:/projects/sample",
			wantDestFolder:  "archive/ghi789/projects/sample",
		},
		{
			name:            "unix style drive folder",
			datasetId:       "prefix/jkl012",
			sourceFolder:    "/C/data/file.txt",
			wantLocalSource: "C:/data/file.txt",
			wantDestFolder:  "archive/jkl012/C/data/file.txt",
		},
		{
			name:            "lowercase unix style drive folder is not converted",
			datasetId:       "prefix/mno345",
			sourceFolder:    "/c/data",
			wantLocalSource: "/c/data",
			wantDestFolder:  "archive/mno345/c/data",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			localSource, destFolder := windowsSyncPaths(tt.datasetId, tt.sourceFolder)
			if localSource != tt.wantLocalSource {
				t.Errorf("localSource = %q, want %q", localSource, tt.wantLocalSource)
			}
			if destFolder != tt.wantDestFolder {
				t.Errorf("destFolder = %q, want %q", destFolder, tt.wantDestFolder)
			}
		})
	}
}

func TestWindowsRetrieveFolder(t *testing.T) {
	tests := []struct {
		destination  string
		sourceFolder string
		want         string
	}{
		{`C:\Users\jdoe\retrieved`, "/sls/data/run1", "C:/Users/jdoe/retrieved/sls/data/run1"},
		{`C:\Users\jdoe\retrieved\`, `C:\data\run1`, "C:/Users/jdoe/retrieved/data/run1"},
		{`D:/retrieved`, "d:/data/run2", "D:/retrieved/data/run2"},
		{`D:/retrieved`, "/C/data/run3", "D:/retrieved/C/data/run3"},
		{`relative\folder`, "/data/with space", "relative/folder/data/with space"},
		{`\\fileserver\share\out`, `C:\data\run1`, "//fileserver/share/out/data/run1"},
		{`//fileserver/share/`, "/data/run1", "//fileserver/share/data/run1"},
	}
	for _, tt := range tests {
		if got := WindowsRetrieveFolder(tt.destination, tt.sourceFolder); got != tt.want {
			t.Errorf("WindowsRetrieveFolder(%q, %q) = %q, want %q", tt.destination, tt.sourceFolder, got, tt.want)
		}
	}
}
