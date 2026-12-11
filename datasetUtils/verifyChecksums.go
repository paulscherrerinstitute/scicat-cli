package datasetUtils

import (
	"bufio"
	"crypto/sha1"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"os"
	"path"
	"path/filepath"
	"strings"
)

/*
VerifyChecksumFiles checks the files of a retrieved dataset in folder against the
__checksum_filename_*__ lists the archive system puts there. It replaces the shell pipeline

	sed '/is_directory$/d' __checksum_filename_*__ | awk -v FS='    ' '/^[^#]/{print $2,$1}' | sha1sum -c

which needs sed, awk and a GNU-compatible sha1sum (missing on Windows; macOS's sha1sum does not
read the list from stdin). Each line of a list is "<path>    <sha1>" (four spaces), with paths
relative to folder; folders are marked "is_directory" and lines starting with '#' are comments.
Listed files that were deliberately not retrieved (skipped: paths relative to folder, slash
separated, such as symlinks on Windows) are reported as skipped instead of failing.
One line per file is written to out.
*/
func VerifyChecksumFiles(folder string, skipped []string, out io.Writer) error {
	skip := make(map[string]bool, len(skipped))
	for _, name := range skipped {
		skip[cleanListPath(name)] = true
	}

	lists, err := filepath.Glob(filepath.Join(folder, "__checksum_filename_*__"))
	if err != nil {
		return err
	}
	if len(lists) == 0 {
		return fmt.Errorf("no __checksum_filename_*__ file found in %s", folder)
	}

	checked, failed, skippedCount := 0, 0, 0
	for _, list := range lists {
		f, err := os.Open(list)
		if err != nil {
			return err
		}
		scanner := bufio.NewScanner(f)
		for scanner.Scan() {
			line := strings.TrimRight(scanner.Text(), "\r")
			if line == "" || strings.HasPrefix(line, "#") || strings.HasSuffix(line, "is_directory") {
				continue
			}
			fields := strings.Split(line, "    ")
			if len(fields) < 2 {
				f.Close()
				return fmt.Errorf("%s: unexpected line %q", list, line)
			}
			name, want := fields[0], strings.TrimSpace(fields[1])
			if skip[cleanListPath(name)] {
				skippedCount++
				fmt.Fprintf(out, "%s: SKIPPED (not retrieved)\n", name)
				continue
			}
			checked++
			got, err := sha1File(filepath.Join(folder, filepath.FromSlash(name)))
			switch {
			case err != nil:
				failed++
				fmt.Fprintf(out, "%s: FAILED open or read (%v)\n", name, err)
			case !strings.EqualFold(got, want):
				failed++
				fmt.Fprintf(out, "%s: FAILED\n", name)
			default:
				fmt.Fprintf(out, "%s: OK\n", name)
			}
		}
		err = scanner.Err()
		f.Close()
		if err != nil {
			return fmt.Errorf("reading %s: %w", list, err)
		}
	}
	if failed > 0 {
		return fmt.Errorf("%d of %d files in %s failed the checksum verification", failed, checked, folder)
	}
	if checked == 0 && skippedCount == 0 {
		return errors.New("the checksum files list no files")
	}
	return nil
}

// cleanListPath normalises a path relative to the dataset folder ("./a//b" → "a/b").
func cleanListPath(name string) string {
	return path.Clean(filepath.ToSlash(name))
}

func sha1File(path string) (string, error) {
	f, err := os.Open(path)
	if err != nil {
		return "", err
	}
	defer f.Close()
	h := sha1.New()
	if _, err := io.Copy(h, f); err != nil {
		return "", err
	}
	return hex.EncodeToString(h.Sum(nil)), nil
}
