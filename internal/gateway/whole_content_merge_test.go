package gateway

import (
	"encoding/json"
	"strings"
	"testing"
)

// ID repair must compose with signature and number repair without retaining
// ordinary text until the entire non-streaming reply has arrived.
func TestWholeContentRepairsIDsWithoutHoldingText(t *testing.T) {
	s := &wholeContent{signatures: true, numbers: true, toolIDs: &toolUseIDs{seen: map[string]bool{"call_1": true}}}
	first := `{"content":[{"type":"text","text":"` + strings.Repeat("x", 1<<20)
	out := s.write([]byte(first))
	if len(out) != len(first) {
		t.Fatalf("ordinary text held: emitted %d of %d bytes", len(out), len(first))
	}
	rest := `"},{"type":"tool_use","id":"call_1","name":"f","input":{"n":2500.0}},{"type":"thinking","thinking":"why"}]}`
	for i := 0; i < len(rest); i += 7 {
		out = append(out, s.write([]byte(rest[i:min(i+7, len(rest))]))...)
	}
	out = append(out, s.flush()...)
	var reply struct {
		Content []struct {
			Type, ID, Signature string
			Input               map[string]json.RawMessage
		}
	}
	if err := json.Unmarshal(out, &reply); err != nil {
		t.Fatal(err)
	}
	id, ok := unsaltCallID(reply.Content[1].ID)
	if !ok || id != "call_1" || string(reply.Content[1].Input["n"]) != "2500" || !strings.Contains(string(out), `"signature":""`) {
		t.Fatalf("repairs missing: %s", out[len(first):])
	}
}
