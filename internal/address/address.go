// Package address reads NIGHTWATCH_INGEST_URI, which names either a TCP
// host and port or a Unix domain socket.
package address

import (
	"errors"
	"fmt"
	"io/fs"
	"net"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
	"time"
)

// Parse returns the network ("tcp" or "unix") and address of an ingest URI.
//
// A URI starting with unix: names a socket: unix:///run/nightwatch.sock or
// unix:/run/nightwatch.sock for an absolute path, and
// unix:storage/nightwatch.sock for a path relative to base (the working
// directory when base is empty). Anything else is a TCP host and port, with
// or without a tcp:// prefix.
func Parse(uri, base string) (network, addr string, err error) {
	uri = strings.TrimSpace(uri)
	path, isUnix := strings.CutPrefix(uri, "unix:")
	if !isUnix {
		return "tcp", strings.TrimPrefix(uri, "tcp://"), nil
	}
	if rest, ok := strings.CutPrefix(path, "//"); ok {
		path = rest
	}
	if path == "" {
		return "", "", fmt.Errorf("the ingest URI %q names no socket path", uri)
	}
	if !filepath.IsAbs(path) && base != "" {
		path = filepath.Join(base, path)
	}

	return "unix", path, nil
}

// ParseMode reads a socket's permissions written in octal, such as 660,
// 0660 or 0o660, as SERVER_SOCKET_MODE is.
func ParseMode(value string) (fs.FileMode, error) {
	digits := strings.TrimPrefix(strings.TrimPrefix(strings.TrimSpace(value), "0o"), "0O")
	mode, err := strconv.ParseUint(digits, 8, 32)
	if err != nil || mode > 0o777 {
		return 0, errors.New("is not a file mode in octal, such as 660")
	}

	return fs.FileMode(mode), nil
}

// Listen listens on network and addr. For a socket it first removes a
// socket file left behind by an agent that stopped without cleaning up,
// refuses to replace anything else, and sets the file's permissions when
// mode isn't zero. The socket file is removed when the listener closes.
func Listen(network, addr string, mode fs.FileMode) (net.Listener, error) {
	if network != "unix" {
		return net.Listen(network, addr)
	}
	if err := removeStale(addr); err != nil {
		return nil, err
	}
	ln, err := net.Listen("unix", addr)
	if err != nil {
		return nil, err
	}
	if mode != 0 {
		if err := os.Chmod(addr, mode); err != nil {
			ln.Close()

			return nil, fmt.Errorf("setting the permissions of %s: %w", addr, err)
		}
	}

	return ln, nil
}

// removeStale removes the socket at path when nothing answers on it.
func removeStale(path string) error {
	info, err := os.Lstat(path)
	if errors.Is(err, fs.ErrNotExist) {
		return nil
	}
	if err != nil {
		return err
	}
	if info.Mode().Type() != fs.ModeSocket {
		return fmt.Errorf("%s already exists and isn't a socket", path)
	}
	conn, err := net.DialTimeout("unix", path, time.Second)
	switch {
	case err == nil:
		conn.Close()

		return fmt.Errorf("another agent is already listening on %s", path)
	case errors.Is(err, fs.ErrNotExist):
		return nil
	case !errors.Is(err, syscall.ECONNREFUSED):
		return fmt.Errorf("checking whether an agent is listening on %s: %w", path, err)
	}
	if err := os.Remove(path); err != nil && !errors.Is(err, fs.ErrNotExist) {
		return err
	}

	return nil
}
