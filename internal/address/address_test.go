package address

import (
	"errors"
	"io/fs"
	"net"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
)

// socketDir returns a short temporary directory, since socket paths are
// limited to about 100 bytes and t.TempDir's can be longer.
func socketDir(t *testing.T) string {
	t.Helper()
	dir, err := os.MkdirTemp("/tmp", "nw")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { os.RemoveAll(dir) })

	return dir
}

func TestParse(t *testing.T) {
	tests := []struct {
		uri, base, network, addr string
	}{
		{"127.0.0.1:2407", "/app", "tcp", "127.0.0.1:2407"},
		{"tcp://127.0.0.1:2407", "/app", "tcp", "127.0.0.1:2407"},
		{" localhost:9000 ", "", "tcp", "localhost:9000"},
		{"unix:///run/nightwatch.sock", "/app", "unix", "/run/nightwatch.sock"},
		{"unix:/run/nightwatch.sock", "/app", "unix", "/run/nightwatch.sock"},
		{"unix:storage/nightwatch.sock", "/app", "unix", "/app/storage/nightwatch.sock"},
		{"unix://storage/nightwatch.sock", "/app", "unix", "/app/storage/nightwatch.sock"},
		{"unix:nightwatch.sock", "", "unix", "nightwatch.sock"},
	}
	for _, tt := range tests {
		network, addr, err := Parse(tt.uri, tt.base)
		if err != nil || network != tt.network || addr != tt.addr {
			t.Errorf("Parse(%q, %q) = %q, %q, %v, want %q, %q", tt.uri, tt.base, network, addr, err, tt.network, tt.addr)
		}
	}
	for _, uri := range []string{"unix:", "unix://"} {
		if _, _, err := Parse(uri, "/app"); err == nil {
			t.Errorf("Parse(%q) didn't fail", uri)
		}
	}
}

func TestParseMode(t *testing.T) {
	for value, want := range map[string]fs.FileMode{"660": 0o660, "0660": 0o660, "0o600": 0o600, " 777 ": 0o777} {
		if got, err := ParseMode(value); err != nil || got != want {
			t.Errorf("ParseMode(%q) = %v, %v, want %v", value, got, err, want)
		}
	}
	for _, value := range []string{"", "rw-rw----", "1777", "8"} {
		if _, err := ParseMode(value); err == nil {
			t.Errorf("ParseMode(%q) didn't fail", value)
		}
	}
}

func TestListenOnASocket(t *testing.T) {
	path := filepath.Join(socketDir(t), "agent.sock")
	ln, err := Listen("unix", path, 0o600)
	if err != nil {
		t.Fatal(err)
	}
	info, err := os.Stat(path)
	if err != nil {
		t.Fatal(err)
	}
	if runtime.GOOS != "windows" && info.Mode().Perm() != 0o600 {
		t.Errorf("mode = %v, want 0600", info.Mode().Perm())
	}

	if _, err := Listen("unix", path, 0); err == nil || !strings.Contains(err.Error(), "already listening") {
		t.Errorf("listening twice: %v", err)
	}

	ln.Close()
	if _, err := os.Lstat(path); !errors.Is(err, fs.ErrNotExist) {
		t.Errorf("the socket file is left after closing: %v", err)
	}
}

func TestListenReplacesAStaleSocket(t *testing.T) {
	path := filepath.Join(socketDir(t), "agent.sock")
	stale, err := net.Listen("unix", path)
	if err != nil {
		t.Fatal(err)
	}
	// Leave the file behind, as an agent that was killed does.
	stale.(*net.UnixListener).SetUnlinkOnClose(false)
	stale.Close()

	ln, err := Listen("unix", path, 0)
	if err != nil {
		t.Fatalf("a stale socket blocked listening: %v", err)
	}
	ln.Close()
}

func TestListenRefusesToReplaceAFile(t *testing.T) {
	path := filepath.Join(socketDir(t), "agent.sock")
	if err := os.WriteFile(path, []byte("keep me"), 0o644); err != nil {
		t.Fatal(err)
	}
	if _, err := Listen("unix", path, 0); err == nil || !strings.Contains(err.Error(), "isn't a socket") {
		t.Errorf("err = %v", err)
	}
	if data, _ := os.ReadFile(path); string(data) != "keep me" {
		t.Errorf("the file was changed: %q", data)
	}
}

func TestListenOnTCP(t *testing.T) {
	ln, err := Listen("tcp", "127.0.0.1:0", 0o600)
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()
	if ln.Addr().Network() != "tcp" {
		t.Errorf("network = %s", ln.Addr().Network())
	}
}
