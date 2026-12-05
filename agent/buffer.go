package agent

// streamBuffer joins the JSON arrays the application sends into one
// {"records":[...]} document, as the agent's StreamBuffer does.
type streamBuffer struct {
	threshold int
	buffer    []byte
	// paused drops every payload while the account is over its quota, as
	// the agent's NullBuffer does.
	paused bool
}

func (b *streamBuffer) write(payload string) {
	if b.paused || len(payload) < 2 {
		return
	}
	input := payload[1 : len(payload)-1]
	if input == "" {
		return
	}
	if len(b.buffer) > 0 {
		b.buffer = append(b.buffer, ',')
	}
	b.buffer = append(b.buffer, input...)
}

func (b *streamBuffer) reachedThreshold() bool {
	return !b.paused && len(b.buffer) >= b.threshold
}

// willExceedThresholdWith reports whether payload, without its brackets,
// would take the buffer past its threshold.
func (b *streamBuffer) willExceedThresholdWith(payload string) bool {
	return !b.paused && len(b.buffer)+len(payload)-2 > b.threshold
}

func (b *streamBuffer) pull() []byte {
	payload := make([]byte, 0, len(b.buffer)+14)
	payload = append(payload, `{"records":[`...)
	payload = append(payload, b.buffer...)
	payload = append(payload, "]}"...)
	b.buffer = b.buffer[:0]

	return payload
}

func (b *streamBuffer) isNotEmpty() bool {
	return !b.paused && len(b.buffer) > 0
}

func (b *streamBuffer) flush() {
	b.buffer = b.buffer[:0]
}
