package engine

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strconv"
	"sync/atomic"
	"testing"
	"time"

	"github.com/apex-fusion/nexus/types"
	"github.com/hashicorp/go-hclog"
)

func TestPayloadTimestamp(t *testing.T) {
	t.Parallel()

	const head = uint64(1795159896)

	tests := []struct {
		name string
		now  int64
		want uint64
	}{
		{"clock after the head payload", int64(head) + 2, head + 2},
		{"clock in the second of the head payload", int64(head), head + 1},
		{"clock behind the head payload", int64(head) - 2, head + 1},
	}

	for _, tt := range tests {
		tt := tt

		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			if got := PayloadTimestamp(head, time.Unix(tt.now, 0)); got != tt.want {
				t.Fatalf("PayloadTimestamp(%d, %d) = %d, want %d", head, tt.now, got, tt.want)
			}
		})
	}
}

// executionClient answers forkchoice updates as geth does: payload attributes
// whose timestamp is not greater than the timestamp of the head payload get
// the error -38003
type executionClient struct {
	headTimestamp uint64
	refused       int64
}

func (e *executionClient) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	var request struct {
		Method string            `json:"method"`
		Params []json.RawMessage `json:"params"`
	}

	if err := json.NewDecoder(r.Body).Decode(&request); err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)

		return
	}

	if request.Method != ForkchoiceUpdatedV3Method {
		_, _ = w.Write([]byte(`{"jsonrpc":"2.0","id":0,"result":[]}`))

		return
	}

	var attributes ForkchoicePayloadAttributes
	if err := json.Unmarshal(request.Params[1], &attributes); err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)

		return
	}

	timestamp, err := strconv.ParseUint(attributes.Timestamp, 0, 64)
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)

		return
	}

	if timestamp <= e.headTimestamp {
		atomic.AddInt64(&e.refused, 1)

		_, _ = w.Write([]byte(`{"jsonrpc":"2.0","id":0,"error":{"code":-38003,"message":"Invalid payload attributes"}}`))

		return
	}

	_, _ = w.Write([]byte(
		`{"jsonrpc":"2.0","id":0,"result":{"payloadStatus":{"status":"VALID"},"payloadId":"0x0123456789abcdef"}}`,
	))
}

// The head payload can have a timestamp that the local clock did not reach:
// the clock of this node froze or stepped back, or the clock of the proposer
// is ahead. The node must then get a payload ID, not send a refused forkchoice
// update again and again
func TestInitWithHeadPayloadAheadOfClock(t *testing.T) {
	t.Parallel()

	execution := &executionClient{headTimestamp: uint64(time.Now().Add(3 * time.Second).Unix())}

	server := httptest.NewServer(execution)
	t.Cleanup(server.Close)

	client, err := NewClient(hclog.NewNullLogger(), server.URL, make([]byte, 32), "", types.ZeroAddress.String())
	if err != nil {
		t.Fatal(err)
	}

	type result struct {
		payloadID string
		err       error
	}

	done := make(chan result, 1)

	go func() {
		payloadID, err := client.Init(types.ZeroHash, execution.headTimestamp, types.ZeroHash.String())
		done <- result{payloadID, err}
	}()

	select {
	case res := <-done:
		if res.err != nil {
			t.Fatal(res.err)
		}

		if res.payloadID != "0x0123456789abcdef" {
			t.Fatalf("payload ID = %q", res.payloadID)
		}

		if refused := atomic.LoadInt64(&execution.refused); refused != 0 {
			t.Fatalf("the execution client refused %d forkchoice updates", refused)
		}
	case <-time.After(5 * time.Second):
		t.Fatalf(
			"no payload ID: the execution client refused %d forkchoice updates",
			atomic.LoadInt64(&execution.refused),
		)
	}
}
