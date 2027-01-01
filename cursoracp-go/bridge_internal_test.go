package cursoracp

import (
	"bufio"
	"context"
	"encoding/json"
	"io"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestPermissionBridgeInternal(t *testing.T) {
	clientReader, serverWriter := io.Pipe()
	serverReader, clientWriter := io.Pipe()
	defer clientReader.Close()
	defer serverWriter.Close()
	defer serverReader.Close()
	defer clientWriter.Close()

	transport := newJSONRPCTransport(clientWriter, clientReader)

	promptIDCh := make(chan int64, 1)
	go func() {
		defer serverWriter.Close()
		scanner := bufio.NewScanner(serverReader)
		for scanner.Scan() {
			var msg jsonrpcMessage
			require.NoError(t, json.Unmarshal(scanner.Bytes(), &msg))
			switch msg.Method {
			case "initialize", "authenticate":
				resp, _ := json.Marshal(map[string]interface{}{
					"jsonrpc": "2.0", "id": *msg.ID, "result": map[string]interface{}{},
				})
				_, _ = serverWriter.Write(append(resp, '\n'))
			case "session/new":
				resp, _ := json.Marshal(map[string]interface{}{
					"jsonrpc": "2.0", "id": *msg.ID,
					"result": map[string]interface{}{"sessionId": "sess-test-1"},
				})
				_, _ = serverWriter.Write(append(resp, '\n'))
			case "session/prompt":
				promptIDCh <- *msg.ID
				perm, _ := json.Marshal(map[string]interface{}{
					"jsonrpc": "2.0", "id": int64(99),
					"method": "session/request_permission",
					"params": map[string]interface{}{
						"toolCall": map[string]interface{}{
							"toolCallId": "tc-1",
							"title":      "Shell",
							"rawInput":   map[string]string{"command": "ls"},
						},
					},
				})
				_, _ = serverWriter.Write(append(perm, '\n'))
			}
		}
	}()

	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()

	sess := &Session{
		events: make(chan UpdateEvent, 8),
		done:   make(chan struct{}),
		stdin:  clientWriter,
		cancel: cancel,
	}

	gotPermission := make(chan PermissionRequest, 1)
	handlers := LaunchHandlers{
		OnPermission: func(req PermissionRequest) (PermissionOutcome, error) {
			gotPermission <- req
			return PermissionAllowOnce, nil
		},
	}
	go sess.readLoop(ctx, transport, handlers)

	err := sess.handshake(ctx, transport, SessionConfig{WorkingDir: t.TempDir()})
	require.NoError(t, err)
	assert.Equal(t, "sess-test-1", sess.ID)

	// Start prompt in background; we only assert permission bridging here
	go func() {
		_, _ = transport.call(ctx, "session/prompt", map[string]interface{}{
			"sessionId": sess.ID,
			"prompt":    []map[string]interface{}{{"type": "text", "text": "hello"}},
		})
	}()

	select {
	case req := <-gotPermission:
		assert.Equal(t, "tc-1", req.ToolCallID)
		assert.Equal(t, "Shell", req.ToolName)
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for permission request")
	}

	select {
	case id := <-promptIDCh:
		assert.Greater(t, id, int64(0))
	case <-time.After(time.Second):
		t.Fatal("prompt was not received by agent")
	}
}
