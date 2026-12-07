package nightwatch

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"time"

	"github.com/reusserdesign/laravel-go-nightwatch/internal/wire"
)

// transport sends records to the local agent over TCP or a Unix domain
// socket, one connection per payload, and waits for its 2:OK, as
// laravel/nightwatch's Ingest does.
type transport struct {
	network           string
	address           string
	connectionTimeout time.Duration
	timeout           time.Duration
	tokenHash         string
}

// send sends records as a JSON array.
func (t *transport) send(records []any) error {
	body, err := encode(records)
	if err != nil {
		return err
	}

	return t.transmit(body)
}

// ping sends PING, which the agent acknowledges without ingesting.
func (t *transport) ping() error {
	return t.transmit(wire.Ping)
}

func (t *transport) transmit(body string) error {
	conn, err := net.DialTimeout(t.network, t.address, t.connectionTimeout)
	if err != nil {
		return fmt.Errorf("Failed connecting to the agent: %w", err)
	}
	defer conn.Close()
	if err := conn.SetDeadline(time.Now().Add(t.timeout)); err != nil {
		return err
	}
	if _, err := conn.Write(wire.Frame(t.tokenHash, body)); err != nil {
		return fmt.Errorf("Unable to write to stream: %w", err)
	}
	answer := make([]byte, len(wire.Ack))
	n, err := io.ReadFull(conn, answer)
	if string(answer[:n]) != wire.Ack {
		if err != nil && n == 0 {
			return fmt.Errorf("Unexpected response from agent []: %w", err)
		}

		return fmt.Errorf("Unexpected response from agent [%s]", answer[:n])
	}

	return nil
}

// encode encodes value as PHP's json_encode does with the flags Nightwatch
// passes: slashes and Unicode unescaped, invalid UTF-8 replaced.
func encode(value any) (string, error) {
	var buf bytes.Buffer
	encoder := json.NewEncoder(&buf)
	encoder.SetEscapeHTML(false)
	if err := encoder.Encode(value); err != nil {
		return "", err
	}

	return string(bytes.TrimSuffix(buf.Bytes(), []byte("\n"))), nil
}
