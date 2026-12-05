package wire

import "testing"

func TestFrameCountsEverythingAfterTheLength(t *testing.T) {
	if got := string(Frame("abc1234", "PING")); got != "15:v1:abc1234:PING" {
		t.Fatalf("Frame = %q", got)
	}
}

func TestPayloadReadsChunks(t *testing.T) {
	framed := Frame("abc1234", `[{"t":"query"}]`)
	var p Payload
	for _, b := range framed {
		if p.Complete {
			t.Fatal("complete before the last byte")
		}
		p.Append([]byte{b})
	}
	if !p.Complete || p.Value != `[{"t":"query"}]` || p.TokenHash != "abc1234" || !p.VersionIsValid() {
		t.Fatalf("payload = %+v", p)
	}
}

func TestPayloadWithoutAHeaderIsIncomplete(t *testing.T) {
	var p Payload
	p.Append([]byte("12:v1"))
	if p.Complete || p.Length != -1 {
		t.Fatalf("payload = %+v", p)
	}
}

func TestPayloadWithAnotherVersion(t *testing.T) {
	var p Payload
	p.Append([]byte("11:v2:abc:PING"))
	if !p.Complete || p.VersionIsValid() {
		t.Fatalf("payload = %+v", p)
	}
}
