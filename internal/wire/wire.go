// Package wire is the framing the application and the Nightwatch agent speak
// over their local TCP connection, as laravel/nightwatch's Payload classes do:
//
//	<length>:v1:<token hash>:<body>
//
// where length counts every byte after the first colon. The agent answers a
// complete payload with 2:OK and closes the connection.
package wire

import (
	"strconv"
	"strings"
)

// Version is the payload version the agent accepts. An agent that receives
// another version stops, so a deploy that changes it restarts the agent.
const Version = "v1"

// Ack is the agent's answer to a complete payload.
const Ack = "2:OK"

// Ping is the body nightwatch:status sends to check that the agent is up.
const Ping = "PING"

// Frame returns body framed for the agent, for the token hash.
func Frame(tokenHash, body string) []byte {
	length := len(Version) + 1 + len(tokenHash) + 1 + len(body)

	return []byte(strconv.Itoa(length) + ":" + Version + ":" + tokenHash + ":" + body)
}

// Payload is a payload the agent reads in chunks, as the agent's Payload does.
type Payload struct {
	// Value is the body once the header has been read, or the bytes read so
	// far before it.
	Value string
	// Version and TokenHash are the header's fields.
	Version   string
	TokenHash string
	// Length is the header's length, or -1 before the header is read.
	Length int
	// Complete reports whether every byte the header announced has arrived.
	Complete bool

	parsed bool
}

// Append adds a chunk read from the connection.
func (p *Payload) Append(chunk []byte) {
	p.Value += string(chunk)
	if !p.parsed {
		p.Length = -1
		bits := strings.SplitN(p.Value, ":", 4)
		if len(bits) != 4 {
			return
		}
		length, err := strconv.Atoi(bits[0])
		if err != nil {
			length = 0
		}
		p.parsed = true
		p.Length, p.Version, p.TokenHash, p.Value = length, bits[1], bits[2], bits[3]
	}
	p.Complete = p.Length == len(p.Version)+1+len(p.TokenHash)+1+len(p.Value)
}

// VersionIsValid reports whether the payload has the version the agent
// accepts.
func (p *Payload) VersionIsValid() bool {
	return p.Version == Version
}
