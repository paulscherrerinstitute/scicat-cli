package datasetIngestor

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path"
	"path/filepath"
	"regexp"
	"sort"
	"strings"
	"sync"

	"github.com/gokrazy/rsync/rsyncclient"
	"github.com/kballard/go-shellquote"
	"golang.org/x/crypto/ssh"
)

// rsyncConnector starts `rsync <remoteArgs...>` on the fileserver and returns a bidirectional
// stream to its stdin/stdout. Closing the stream must wait for the remote side to finish and
// report its exit status.
type rsyncConnector func(ctx context.Context, remoteArgs []string) (io.ReadWriteCloser, error)

// remoteRsyncCommand renders the remote rsync invocation as a single shell command line, as ssh
// passes it to the remote user's shell.
func remoteRsyncCommand(remoteArgs []string) string {
	return "rsync " + shellquote.Join(remoteArgs...)
}

// rsyncBatch is one rsync run: all sources are copied (recursively) into dest.
type rsyncBatch struct {
	sources []string // local paths
	dest    string   // remote path, with trailing slash
}

// rsyncPlan describes how a (possibly file-list restricted) folder is copied to the fileserver.
type rsyncPlan struct {
	// skeletonDirs are the folders (relative to the source folder, slash separated) that must
	// exist on the fileserver before the batches can run. Empty when copying a whole folder.
	skeletonDirs []string
	batches      []rsyncBatch
}

/*
planRsyncTransfer works out how to copy sourceFolder to destFolder on the fileserver.

The pure-Go rsync client does not support --files-from or --relative, and it ignores
include/exclude filters when sending. A file listing is therefore emulated: entries are grouped
by their parent folder, every group is copied into the matching remote folder in one rsync run,
and the parent folders themselves are created beforehand (see skeletonDirs).
*/
func planRsyncTransfer(sourceFolder, destFolder, absFileListing string) (rsyncPlan, error) {
	destFolder = strings.TrimSuffix(destFolder, "/")
	wholeFolder := rsyncPlan{batches: []rsyncBatch{{
		sources: []string{contentsOf(sourceFolder)},
		dest:    destFolder + "/",
	}}}
	if absFileListing == "" {
		return wholeFolder, nil
	}

	lines, err := readLines(absFileListing)
	if err != nil {
		return rsyncPlan{}, fmt.Errorf("could not read filelist %s: %w", absFileListing, err)
	}

	var parents []string
	byParent := map[string][]string{}
	seenEntry := map[string]bool{}
	skeleton := map[string]bool{}
	for _, line := range lines {
		entry, ok := cleanFileListEntry(line)
		if entry == "." {
			// the source folder itself (".", "./", "/"): as with --files-from, copy everything
			return wholeFolder, nil
		}
		if !ok || seenEntry[entry] {
			continue
		}
		seenEntry[entry] = true
		parent := path.Dir(entry)
		if _, exists := byParent[parent]; !exists {
			parents = append(parents, parent)
		}
		byParent[parent] = append(byParent[parent], entry)
		for dir := parent; dir != "."; dir = path.Dir(dir) {
			skeleton[dir] = true
		}
	}

	plan := rsyncPlan{}
	for dir := range skeleton {
		plan.skeletonDirs = append(plan.skeletonDirs, dir)
	}
	sort.Strings(plan.skeletonDirs)

	for _, parent := range parents {
		batch := rsyncBatch{dest: destFolder + "/"}
		if parent != "." {
			batch.dest = destFolder + "/" + parent + "/"
		}
		for _, entry := range byParent[parent] {
			// no trailing slash: a listed folder is copied as a folder (recursively)
			batch.sources = append(batch.sources, filepath.Join(sourceFolder, filepath.FromSlash(entry)))
		}
		plan.batches = append(plan.batches, batch)
	}
	return plan, nil
}

// cleanFileListEntry normalises one line of a file listing to a clean, slash separated path
// relative to the source folder. Like rsync's --files-from, blank lines and lines starting with
// '#' or ';' are ignored, and leading slashes are dropped. The source folder itself is ".".
func cleanFileListEntry(line string) (entry string, ok bool) {
	line = strings.TrimRight(line, "\r")
	if strings.TrimSpace(line) == "" || strings.HasPrefix(line, "#") || strings.HasPrefix(line, ";") {
		return "", false
	}
	entry = path.Clean("/" + filepath.ToSlash(line))[1:] // also resolves (and confines) ".."
	if entry == "" {
		entry = "."
	}
	return entry, true
}

// contentsOf appends the trailing slash that makes rsync copy the *contents* of a folder rather
// than the folder itself. The rsync client only recognises '/', also on Windows.
func contentsOf(folder string) string {
	return strings.TrimRight(folder, `/\`) + "/"
}

// rsync options for the transfer. On Windows, permissions and owners are not meaningful (all
// files would arrive world-writable), so the fileserver's defaults apply instead, as with scp.
var (
	// unlike the previous `rsync -avx`, without --one-file-system: the client does not support it,
	// so mount points inside the source folder are copied too
	unixRsyncFlags    = []string{"--archive", "--verbose", "--progress"}
	windowsRsyncFlags = []string{"--recursive", "--links", "--times", "--verbose", "--progress"}
)

/*
syncWithNativeRsync copies sourceFolder (or only the entries listed in absFileListing) to
destFolder on the fileserver, using the rsync protocol implementation compiled into this binary.
No local rsync installation is required; the fileserver runs its own rsync.
*/
func syncWithNativeRsync(ctx context.Context, connect rsyncConnector, rsyncFlags []string, sourceFolder, destFolder, absFileListing string, out io.Writer) error {
	plan, err := planRsyncTransfer(sourceFolder, destFolder, absFileListing)
	if err != nil {
		return err
	}

	client, err := rsyncclient.New(
		rsyncFlags,
		rsyncclient.WithSender(),
		rsyncclient.WithStderr(nopWriteCloser{out}),
	)
	if err != nil {
		return fmt.Errorf("could not set up rsync client: %w", err)
	}

	runBatch := func(b rsyncBatch) error {
		remoteArgs := client.ServerCommandOptions(b.dest)
		fmt.Fprintf(out, "Copying %s to %s\n", strings.Join(b.sources, ", "), b.dest)
		conn, err := connect(ctx, remoteArgs)
		if err != nil {
			return fmt.Errorf("could not start rsync on the fileserver: %w", err)
		}
		_, runErr := client.Run(ctx, conn, append([]string(nil), b.sources...))
		return rsyncRunError(b.dest, runErr, conn.Close())
	}

	var skeleton *rsyncBatch
	if len(plan.skeletonDirs) > 0 {
		tmp, err := os.MkdirTemp("", "scicat-dirs-")
		if err != nil {
			return err
		}
		defer os.RemoveAll(tmp)
		if err := buildSkeleton(tmp, sourceFolder, plan.skeletonDirs); err != nil {
			return err
		}
		skeleton = &rsyncBatch{sources: []string{contentsOf(tmp)}, dest: strings.TrimSuffix(destFolder, "/") + "/"}
		// create the parent folders of the listed entries on the fileserver
		if err := runBatch(*skeleton); err != nil {
			return err
		}
	}

	for _, b := range plan.batches {
		if err := runBatch(b); err != nil {
			return err
		}
	}

	if skeleton != nil {
		// copying the entries changed the modification times of their parent folders on the
		// fileserver: sync the (file-less) folder tree once more to restore them
		if err := runBatch(*skeleton); err != nil {
			return err
		}
	}
	return nil
}

// rsyncRunError combines the errors of one rsync run. Both are kept: closeErr carries e.g. ssh's
// exit status, which is often the actual cause of a failed run.
func rsyncRunError(remotePath string, runErr, closeErr error) error {
	if runErr != nil {
		if closeErr != nil {
			return fmt.Errorf("rsync transfer of %s failed: %w (remote: %w)", remotePath, runErr, closeErr)
		}
		return fmt.Errorf("rsync transfer of %s failed: %w", remotePath, runErr)
	}
	if closeErr != nil {
		return fmt.Errorf("rsync on the fileserver failed: %w", closeErr)
	}
	return nil
}

// rsync options for retrieving data: as the previous `rsync -av`, and on Windows without
// permissions, owners and symlinks (creating symlinks needs special rights there).
var (
	retrieveRsyncFlags        = []string{"--archive", "--verbose"}
	windowsRetrieveRsyncFlags = []string{"--recursive", "--times", "--verbose"}
)

/*
receiveWithNativeRsync copies the contents of remoteFolder on the fileserver into the local
destFolder (created if missing), using the rsync client compiled into this binary.
*/
func receiveWithNativeRsync(ctx context.Context, connect rsyncConnector, rsyncFlags []string, remoteFolder, destFolder string, out io.Writer) error {
	client, err := rsyncclient.New(
		rsyncFlags,
		rsyncclient.WithStderr(nopWriteCloser{out}),
		// receiving would otherwise confine this whole process (Landlock on Linux) to destFolder,
		// breaking anything the CLI does afterwards, such as retrieving the next dataset
		rsyncclient.DontRestrict(),
	)
	if err != nil {
		return fmt.Errorf("could not set up rsync client: %w", err)
	}
	if err := os.MkdirAll(destFolder, 0o755); err != nil {
		return err
	}
	remoteFolder = strings.TrimSuffix(remoteFolder, "/") + "/" // the contents, not the folder itself
	fmt.Fprintf(out, "Copying %s to %s\n", remoteFolder, destFolder)
	conn, err := connect(ctx, client.ServerCommandOptions(remoteFolder))
	if err != nil {
		return fmt.Errorf("could not start rsync on the fileserver: %w", err)
	}
	_, runErr := client.Run(ctx, conn, []string{destFolder})
	return rsyncRunError(remoteFolder, runErr, conn.Close())
}

/*
listWithNativeRsync returns the listing of remoteFolder on the fileserver in the format of
`rsync --list-only` (mode, size, date, time, name per line).

Only the top level is listed, as by `rsync --list-only host:folder/`: the rsync client does not pass
--dirs on to the server (without it, or --recursive, the server lists nothing), so it is added to
the server's arguments here.
*/
func listWithNativeRsync(ctx context.Context, connect rsyncConnector, remoteFolder string, out io.Writer) ([]byte, error) {
	return listRemote(ctx, connect, []string{"--list-only", "--dirs"}, []string{"--dirs"}, remoteFolder, out)
}

/*
remoteSymlinks returns the symlinks below remoteFolder on the fileserver, as paths relative to it
(slash separated). Retrieving on Windows does not copy them.
*/
func remoteSymlinks(ctx context.Context, connect rsyncConnector, remoteFolder string, out io.Writer) ([]string, error) {
	listing, err := listRemote(ctx, connect, []string{"--list-only", "--recursive", "--links"}, nil, remoteFolder, out)
	if err != nil {
		return nil, err
	}
	var links []string
	for _, line := range strings.Split(string(listing), "\n") {
		// mode, size, date, time, name: the rsync client prints a symlink's mode as Go does ("L...")
		m := listingLine.FindStringSubmatch(line)
		if m != nil && (m[1][0] == 'L' || m[1][0] == 'l') {
			links = append(links, m[2])
		}
	}
	return links, nil
}

var listingLine = regexp.MustCompile(`^(\S+)\s+\S+\s+\S+\s+\S+ (.+)$`)

// listRemote lists remoteFolder on the fileserver with the given rsync client flags, adding
// serverOptions to the server's arguments.
func listRemote(ctx context.Context, connect rsyncConnector, clientFlags, serverOptions []string, remoteFolder string, out io.Writer) ([]byte, error) {
	// the rsync client prints the listing to the os.Stdout it sees when it is created, and has no
	// option to change that: hand it a pipe for that moment
	r, w, err := os.Pipe()
	if err != nil {
		return nil, err
	}
	defer r.Close()
	stdout := os.Stdout
	os.Stdout = w
	client, err := rsyncclient.New(
		clientFlags,
		rsyncclient.WithStderr(nopWriteCloser{out}),
		rsyncclient.DontRestrict(),
	)
	os.Stdout = stdout
	if err != nil {
		w.Close()
		return nil, fmt.Errorf("could not set up rsync client: %w", err)
	}

	var listing bytes.Buffer
	copied := make(chan struct{})
	go func() {
		io.Copy(&listing, r)
		close(copied)
	}()

	remoteFolder = strings.TrimSuffix(remoteFolder, "/") + "/"
	serverArgs := client.ServerCommandOptions(remoteFolder)
	for _, option := range serverOptions {
		serverArgs = withServerOption(serverArgs, option)
	}
	conn, err := connect(ctx, serverArgs)
	if err != nil {
		w.Close()
		return nil, fmt.Errorf("could not start rsync on the fileserver: %w", err)
	}
	_, runErr := client.Run(ctx, conn, []string{""}) // no destination: list only
	closeErr := conn.Close()
	w.Close()
	<-copied
	if err := rsyncRunError(remoteFolder, runErr, closeErr); err != nil {
		return nil, err
	}
	return listing.Bytes(), nil
}

// withServerOption adds option to the server arguments of the rsync client, before the "." that
// separates the options from the paths. The rsync client always emits that "."; panics if it is
// missing, rather than run the server without the option (e.g. an empty listing without --dirs).
func withServerOption(serverArgs []string, option string) []string {
	for i, arg := range serverArgs {
		if arg == "." {
			return append(append(append([]string(nil), serverArgs[:i]...), option), serverArgs[i:]...)
		}
	}
	panic(fmt.Sprintf("rsync server arguments without \".\" separator: %q", serverArgs))
}

// buildSkeleton creates the given folders (relative, slash separated) below root, copying the
// permissions and modification times of the corresponding folders in sourceFolder.
func buildSkeleton(root, sourceFolder string, dirs []string) error {
	for _, dir := range dirs {
		if err := os.MkdirAll(filepath.Join(root, filepath.FromSlash(dir)), 0o700); err != nil {
			return err
		}
	}
	// set attributes only once all folders exist (creating a subfolder changes a folder's mtime);
	// root itself stands in for sourceFolder
	for _, dir := range append([]string{"."}, dirs...) {
		fi, err := os.Stat(filepath.Join(sourceFolder, filepath.FromSlash(dir)))
		if err != nil {
			return fmt.Errorf("filelist entry's parent folder is not accessible: %w", err)
		}
		if !fi.IsDir() {
			return fmt.Errorf("filelist entry's parent %s is not a folder", fi.Name())
		}
		target := filepath.Join(root, filepath.FromSlash(dir))
		if err := os.Chmod(target, fi.Mode().Perm()|0o700); err != nil {
			return err
		}
		if err := os.Chtimes(target, fi.ModTime(), fi.ModTime()); err != nil {
			return err
		}
	}
	return nil
}

type nopWriteCloser struct{ io.Writer }

func (nopWriteCloser) Close() error { return nil }

// cmdConn exposes a running command's stdin/stdout as a connection.
type cmdConn struct {
	io.Reader
	stdin     io.WriteCloser
	cmd       *exec.Cmd
	closeOnce sync.Once
	closeErr  error
}

func startCmdConn(cmd *exec.Cmd, stderr io.Writer) (*cmdConn, error) {
	stdin, err := cmd.StdinPipe()
	if err != nil {
		return nil, err
	}
	stdout, err := cmd.StdoutPipe()
	if err != nil {
		return nil, err
	}
	cmd.Stderr = stderr
	if err := cmd.Start(); err != nil {
		return nil, fmt.Errorf("could not run %s: %w", cmd.Path, err)
	}
	return &cmdConn{Reader: stdout, stdin: stdin, cmd: cmd}, nil
}

func (c *cmdConn) Write(p []byte) (int, error) { return c.stdin.Write(p) }

// Close closes stdin and waits for the command to exit. Safe to call more than once.
func (c *cmdConn) Close() error {
	c.closeOnce.Do(func() {
		c.stdin.Close()
		// after a failed run the remote rsync may still be sending: read its output until it exits,
		// or it blocks on the full pipe and Wait never returns
		io.Copy(io.Discard, c.Reader)
		c.closeErr = c.cmd.Wait()
	})
	return c.closeErr
}

// sshSessionConnector starts the remote rsync in a session of an established pure-Go ssh
// connection (used on Windows, where no ssh binary can be assumed).
func sshSessionConnector(client *ssh.Client, stderr io.Writer) rsyncConnector {
	return func(ctx context.Context, remoteArgs []string) (io.ReadWriteCloser, error) {
		session, err := client.NewSession()
		if err != nil {
			return nil, fmt.Errorf("could not open ssh session: %w", err)
		}
		stdin, err := session.StdinPipe()
		if err != nil {
			session.Close()
			return nil, err
		}
		stdout, err := session.StdoutPipe()
		if err != nil {
			session.Close()
			return nil, err
		}
		session.Stderr = stderr
		if err := session.Start(remoteRsyncCommand(remoteArgs)); err != nil {
			session.Close()
			return nil, fmt.Errorf("could not run rsync on the fileserver: %w", err)
		}
		return &sessionConn{Reader: stdout, stdin: stdin, session: session}, nil
	}
}

// sessionConn exposes a running ssh session's stdin/stdout as a connection.
type sessionConn struct {
	io.Reader
	stdin     io.WriteCloser
	session   *ssh.Session
	closeOnce sync.Once
	closeErr  error
}

func (c *sessionConn) Write(p []byte) (int, error) { return c.stdin.Write(p) }

// Close closes stdin and waits for the remote command to exit. Safe to call more than once.
func (c *sessionConn) Close() error {
	c.closeOnce.Do(func() {
		c.stdin.Close()
		// after a failed run the remote rsync may still be sending: read its output until it exits,
		// or it blocks on the full channel window and Wait never returns
		io.Copy(io.Discard, c.Reader)
		c.closeErr = c.session.Wait()
		c.session.Close()
	})
	return c.closeErr
}
