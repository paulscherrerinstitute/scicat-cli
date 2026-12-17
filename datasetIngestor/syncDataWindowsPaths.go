package datasetIngestor

import (
	"path"
	"regexp"
	"strings"
)

var windowsDriveFolder = regexp.MustCompile(`^\/([A-Z])\/`)

/*
windowsSyncPaths returns the local folder to read from and the destination folder on the
fileserver for a Windows sourceFolder, which may be given as `C:\data\run1`, `C:/data/run1` or
`/C/data/run1`.

The local folder turns a leading "/C/" into "C:/". The destination keeps the mapping used by the
previous scp based transfer: a drive letter written as "C:" is dropped, separators become "/".
*/
func windowsSyncPaths(datasetId string, sourceFolder string) (localSource string, destFolder string) {
	localSource = windowsDriveFolder.ReplaceAllString(sourceFolder, "$1:/")

	shortDatasetId := strings.Split(datasetId, "/")[1]
	ss := strings.Split(sourceFolder, ":")
	destFull := ss[len(ss)-1]
	separator := "/"
	if !strings.Contains(destFull, "/") {
		separator = "\\"
	}
	destFolder = "archive/" + shortDatasetId + strings.Join(strings.Split(destFull, separator), "/")
	return localSource, destFolder
}

var windowsDriveLetter = regexp.MustCompile(`^[A-Za-z]:`)

/*
WindowsRetrieveFolder returns the local folder a dataset is retrieved to on Windows: its
sourceFolder below destinationPath, without a drive letter (`C:\data\run1` → <dest>/data/run1).
Plain concatenation, as on other systems, would give an invalid path for datasets archived from
Windows. The result uses "/", which Windows accepts, also in a UNC path (`\\server\share` →
//server/share).
*/
func WindowsRetrieveFolder(destinationPath string, sourceFolder string) string {
	sourceFolder = windowsDriveLetter.ReplaceAllString(sourceFolder, "")
	destinationPath = strings.ReplaceAll(destinationPath, `\`, "/")
	folder := path.Join(destinationPath, strings.ReplaceAll(sourceFolder, `\`, "/"))
	if strings.HasPrefix(destinationPath, "//") {
		// path.Join collapses the leading "//" of a UNC path
		folder = "/" + folder
	}
	return folder
}
