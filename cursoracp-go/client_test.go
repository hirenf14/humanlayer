package cursoracp

import (
	"encoding/json"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestMCPServersToMaps(t *testing.T) {
	servers := []MCPServer{
		{Name: "local", Command: "npx", Args: []string{"foo"}, Env: map[string]string{"A": "1"}},
		{Name: "http", Type: "http", URL: "https://example.com", Headers: map[string]string{"X": "y"}},
	}
	maps := mcpServersToMaps(servers)
	require.Len(t, maps, 2)
	assert.Equal(t, "local", maps[0]["name"])
	assert.Equal(t, "npx", maps[0]["command"])
	assert.Equal(t, "http", maps[1]["type"])
	assert.Equal(t, "https://example.com", maps[1]["url"])
}

func TestFirstNonEmpty(t *testing.T) {
	assert.Equal(t, "b", firstNonEmpty("", "b", "c"))
	assert.Equal(t, "", firstNonEmpty("", "  "))
}

func TestPermissionRequestParsing(t *testing.T) {
	raw := []byte(`{
		"toolCall": {
			"toolCallId": "tc-1",
			"title": "Shell",
			"kind": "execute",
			"rawInput": {"command": "ls"}
		}
	}`)
	var parsed struct {
		ToolCall struct {
			ToolCallID string          `json:"toolCallId"`
			Title      string          `json:"title"`
			Kind       string          `json:"kind"`
			RawInput   json.RawMessage `json:"rawInput"`
		} `json:"toolCall"`
	}
	require.NoError(t, json.Unmarshal(raw, &parsed))
	assert.Equal(t, "tc-1", parsed.ToolCall.ToolCallID)
	assert.Equal(t, "Shell", parsed.ToolCall.Title)
}
