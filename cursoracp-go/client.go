package cursoracp

import (
	"bufio"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
)

// Client talks to the Cursor CLI in ACP mode (`agent acp`).
type Client struct {
	agentPath string
}

// NewClient locates the Cursor agent binary.
func NewClient() (*Client, error) {
	path, err := findAgentBinary()
	if err != nil {
		return nil, err
	}
	return &Client{agentPath: path}, nil
}

// NewClientWithPath creates a client with an explicit agent binary path.
func NewClientWithPath(agentPath string) *Client {
	return &Client{agentPath: agentPath}
}

// GetPath returns the agent binary path.
func (c *Client) GetPath() string {
	return c.agentPath
}

func findAgentBinary() (string, error) {
	if path, err := exec.LookPath("agent"); err == nil {
		return path, nil
	}
	// Windows: LookPath may miss .cmd shims depending on PATHEXT
	if path, err := exec.LookPath("agent.cmd"); err == nil {
		return path, nil
	}

	home, _ := os.UserHomeDir()
	candidates := []string{
		filepath.Join(home, ".local", "bin", "agent"),
		filepath.Join(home, ".cursor", "bin", "agent"),
		"/usr/local/bin/agent",
		"/opt/homebrew/bin/agent",
	}
	// Windows install locations
	if localAppData := os.Getenv("LOCALAPPDATA"); localAppData != "" {
		candidates = append(candidates,
			filepath.Join(localAppData, "cursor-agent", "agent.cmd"),
			filepath.Join(localAppData, "cursor-agent", "agent.exe"),
			filepath.Join(localAppData, "cursor-agent", "cursor-agent.cmd"),
			filepath.Join(localAppData, "Programs", "cursor", "resources", "app", "bin", "agent.exe"),
		)
	}

	for _, candidate := range candidates {
		if info, err := os.Stat(candidate); err == nil && !info.IsDir() {
			return candidate, nil
		}
	}
	return "", fmt.Errorf("cursor agent binary not found in PATH or common locations")
}

// LaunchHandlers holds callbacks for blocking ACP requests.
type LaunchHandlers struct {
	OnPermission  PermissionHandler
	OnAskQuestion AskQuestionHandler
	OnCreatePlan  CreatePlanHandler
}

// Launch starts agent acp, creates/loads a session, and sends the prompt.
func (c *Client) Launch(ctx context.Context, config SessionConfig, handlers LaunchHandlers) (*Session, error) {
	if c.agentPath == "" {
		return nil, fmt.Errorf("agent path not set")
	}
	if config.Query == "" {
		return nil, fmt.Errorf("query is required")
	}
	if config.WorkingDir == "" {
		cwd, err := os.Getwd()
		if err != nil {
			return nil, fmt.Errorf("working dir required: %w", err)
		}
		config.WorkingDir = cwd
	}
	if config.Mode == "" {
		config.Mode = ModeAgent
	}

	var cmd *exec.Cmd
	if strings.HasSuffix(strings.ToLower(c.agentPath), ".cmd") || strings.HasSuffix(strings.ToLower(c.agentPath), ".bat") {
		// Windows batch shims need cmd.exe
		args := append([]string{"/c", c.agentPath, "acp"}, []string{}...)
		cmd = exec.CommandContext(ctx, "cmd", args...)
	} else {
		cmd = exec.CommandContext(ctx, c.agentPath, "acp")
	}
	cmd.Dir = config.WorkingDir
	cmd.Env = os.Environ()
	for k, v := range config.Env {
		cmd.Env = append(cmd.Env, k+"="+v)
	}
	cmd.Stderr = os.Stderr

	stdin, err := cmd.StdinPipe()
	if err != nil {
		return nil, fmt.Errorf("stdin pipe: %w", err)
	}
	stdout, err := cmd.StdoutPipe()
	if err != nil {
		return nil, fmt.Errorf("stdout pipe: %w", err)
	}

	if err := cmd.Start(); err != nil {
		return nil, fmt.Errorf("failed to start agent acp: %w", err)
	}

	sessionCtx, cancel := context.WithCancel(ctx)
	sess := &Session{
		cmd:    cmd,
		events: make(chan UpdateEvent, 256),
		done:   make(chan struct{}),
		stdin:  stdin,
		cancel: cancel,
	}

	transport := newJSONRPCTransport(stdin, stdout)

	// Wire handlers before reading loop processes permission requests
	go sess.readLoop(sessionCtx, transport, handlers)

	if err := sess.handshake(sessionCtx, transport, config); err != nil {
		cancel()
		_ = cmd.Process.Kill()
		close(sess.done)
		return nil, err
	}

	// Send prompt asynchronously; session completes when prompt returns or process exits
	go sess.runPrompt(sessionCtx, transport, config.Query)

	return sess, nil
}

func (s *Session) handshake(ctx context.Context, t *jsonrpcTransport, config SessionConfig) error {
	_, err := t.call(ctx, "initialize", map[string]interface{}{
		"protocolVersion": 1,
		"clientCapabilities": map[string]interface{}{
			"fs": map[string]bool{
				"readTextFile":  false,
				"writeTextFile": false,
			},
			"terminal": false,
		},
		"clientInfo": map[string]string{
			"name":    "humanlayer-cursoracp",
			"version": "0.1.0",
		},
	})
	if err != nil {
		return fmt.Errorf("initialize: %w", err)
	}

	_, err = t.call(ctx, "authenticate", map[string]interface{}{
		"methodId": "cursor_login",
	})
	if err != nil {
		return fmt.Errorf("authenticate: %w", err)
	}

	var sessionParams map[string]interface{}
	var method string
	if config.ResumeSessionID != "" {
		method = "session/load"
		sessionParams = map[string]interface{}{
			"sessionId":  config.ResumeSessionID,
			"cwd":        config.WorkingDir,
			"mcpServers": mcpServersToMaps(config.MCPServers),
		}
	} else {
		method = "session/new"
		sessionParams = map[string]interface{}{
			"cwd":        config.WorkingDir,
			"mcpServers": mcpServersToMaps(config.MCPServers),
		}
	}

	result, err := t.call(ctx, method, sessionParams)
	if err != nil {
		return fmt.Errorf("%s: %w", method, err)
	}

	var parsed struct {
		SessionID string `json:"sessionId"`
	}
	if err := json.Unmarshal(result, &parsed); err != nil {
		return fmt.Errorf("parse session response: %w", err)
	}
	if parsed.SessionID == "" {
		return fmt.Errorf("%s returned empty sessionId", method)
	}
	s.ID = parsed.SessionID

	// Best-effort mode set if supported
	if config.Mode != "" && config.Mode != ModeAgent {
		_, _ = t.call(ctx, "session/set_mode", map[string]interface{}{
			"sessionId": s.ID,
			"mode":      string(config.Mode),
		})
	}

	return nil
}

func (s *Session) runPrompt(ctx context.Context, t *jsonrpcTransport, query string) {
	defer func() {
		s.mu.Lock()
		if s.result == nil {
			s.result = &Result{StopReason: "end_turn"}
		}
		s.mu.Unlock()
		close(s.done)
		_ = s.stdin.Close()
		if s.cmd != nil {
			_ = s.cmd.Wait()
		}
		close(s.events)
	}()

	result, err := t.call(ctx, "session/prompt", map[string]interface{}{
		"sessionId": s.ID,
		"prompt": []map[string]interface{}{
			{"type": "text", "text": query},
		},
	})
	if err != nil {
		if ctx.Err() != nil {
			s.mu.Lock()
			s.result = &Result{StopReason: "cancelled"}
			s.mu.Unlock()
			return
		}
		s.mu.Lock()
		s.err = err
		s.result = &Result{StopReason: "error", Error: err.Error()}
		s.mu.Unlock()
		return
	}

	var parsed struct {
		StopReason string `json:"stopReason"`
	}
	_ = json.Unmarshal(result, &parsed)
	s.mu.Lock()
	s.result = &Result{StopReason: parsed.StopReason}
	if s.result.StopReason == "" {
		s.result.StopReason = "end_turn"
	}
	s.mu.Unlock()
}

func (s *Session) readLoop(ctx context.Context, t *jsonrpcTransport, handlers LaunchHandlers) {
	for {
		msg, err := t.read()
		if err != nil {
			if err != io.EOF && ctx.Err() == nil {
				slog.Debug("cursor acp read ended", "error", err)
			}
			return
		}

		// Response to a pending call
		if msg.ID != nil && (msg.Result != nil || msg.Error != nil) {
			t.deliverResponse(msg)
			continue
		}

		// Server-initiated request or notification
		if msg.Method == "" {
			continue
		}

		switch msg.Method {
		case "session/update":
			s.handleUpdate(msg.Params)
		case "session/request_permission":
			s.handlePermission(ctx, t, msg, handlers.OnPermission)
		case "cursor/ask_question":
			s.handleAskQuestion(ctx, t, msg, handlers.OnAskQuestion)
		case "cursor/create_plan":
			s.handleCreatePlan(ctx, t, msg, handlers.OnCreatePlan)
		case "cursor/update_todos", "cursor/task", "cursor/generate_image":
			// Notifications — emit as update events
			s.handleUpdate(msg.Params)
		default:
			slog.Debug("cursor acp unhandled method", "method", msg.Method)
			if msg.ID != nil {
				// Respond empty to unknown blocking methods so agent doesn't hang
				_ = t.respond(*msg.ID, map[string]interface{}{})
			}
		}
	}
}

func (s *Session) handleUpdate(params json.RawMessage) {
	var envelope struct {
		SessionID string `json:"sessionId"`
		Update    struct {
			SessionUpdate string `json:"sessionUpdate"`
			Content       *struct {
				Type string `json:"type"`
				Text string `json:"text"`
			} `json:"content"`
			ToolCallID string `json:"toolCallId"`
			Title      string `json:"title"`
			Status     string `json:"status"`
			Kind       string `json:"kind"`
		} `json:"update"`
	}
	_ = json.Unmarshal(params, &envelope)

	ev := UpdateEvent{
		Type:       envelope.Update.SessionUpdate,
		SessionID:  envelope.SessionID,
		ToolCallID: envelope.Update.ToolCallID,
		ToolName:   envelope.Update.Title,
		Status:     envelope.Update.Status,
		Raw:        params,
	}
	if envelope.Update.Content != nil {
		ev.Text = envelope.Update.Content.Text
	}
	if ev.Type == "" {
		ev.Type = "update"
	}

	select {
	case s.events <- ev:
	default:
		slog.Warn("cursor acp event channel full, dropping update")
	}
}

func (s *Session) handlePermission(ctx context.Context, t *jsonrpcTransport, msg jsonrpcMessage, handler PermissionHandler) {
	if msg.ID == nil {
		return
	}
	outcome := PermissionAllowOnce
	if handler != nil {
		req := PermissionRequest{
			SessionID: s.ID,
			RawParams: msg.Params,
		}
		var parsed struct {
			ToolCall struct {
				ToolCallID string          `json:"toolCallId"`
				Title      string          `json:"title"`
				Kind       string          `json:"kind"`
				RawInput   json.RawMessage `json:"rawInput"`
			} `json:"toolCall"`
			// Alternate shapes observed in ACP
			ToolCallID string          `json:"toolCallId"`
			ToolName   string          `json:"toolName"`
			Input      json.RawMessage `json:"input"`
		}
		_ = json.Unmarshal(msg.Params, &parsed)
		req.ToolCallID = firstNonEmpty(parsed.ToolCall.ToolCallID, parsed.ToolCallID)
		req.ToolName = firstNonEmpty(parsed.ToolCall.Title, parsed.ToolCall.Kind, parsed.ToolName, "unknown_tool")
		if len(parsed.ToolCall.RawInput) > 0 {
			req.Input = parsed.ToolCall.RawInput
		} else if len(parsed.Input) > 0 {
			req.Input = parsed.Input
		} else {
			req.Input = msg.Params
		}

		decided, err := handler(req)
		if err != nil {
			slog.Error("permission handler failed", "error", err)
			outcome = PermissionRejectOnce
		} else {
			outcome = decided
		}
	}

	_ = t.respond(*msg.ID, map[string]interface{}{
		"outcome": map[string]interface{}{
			"outcome":  "selected",
			"optionId": string(outcome),
		},
	})
}

func (s *Session) handleAskQuestion(ctx context.Context, t *jsonrpcTransport, msg jsonrpcMessage, handler AskQuestionHandler) {
	if msg.ID == nil {
		return
	}
	resp := AskQuestionResponse{Outcome: "cancelled"}
	if handler != nil {
		var parsed struct {
			ToolCallID string          `json:"toolCallId"`
			Title      string          `json:"title"`
			Questions  json.RawMessage `json:"questions"`
		}
		_ = json.Unmarshal(msg.Params, &parsed)
		result, err := handler(AskQuestionRequest{
			SessionID:  s.ID,
			ToolCallID: parsed.ToolCallID,
			Title:      parsed.Title,
			Questions:  parsed.Questions,
			RawParams:  msg.Params,
		})
		if err != nil {
			slog.Error("ask_question handler failed", "error", err)
			resp = AskQuestionResponse{Outcome: "cancelled"}
		} else {
			resp = result
		}
	}

	out := map[string]interface{}{
		"outcome": map[string]interface{}{
			"outcome": resp.Outcome,
		},
	}
	if resp.Outcome == "answered" && len(resp.Answers) > 0 {
		var answers interface{}
		_ = json.Unmarshal(resp.Answers, &answers)
		out["outcome"].(map[string]interface{})["answers"] = answers
	}
	if resp.Reason != "" {
		out["outcome"].(map[string]interface{})["reason"] = resp.Reason
	}
	_ = t.respond(*msg.ID, out)
}

func (s *Session) handleCreatePlan(ctx context.Context, t *jsonrpcTransport, msg jsonrpcMessage, handler CreatePlanHandler) {
	if msg.ID == nil {
		return
	}
	resp := CreatePlanResponse{Outcome: "cancelled"}
	if handler != nil {
		var parsed struct {
			ToolCallID string          `json:"toolCallId"`
			Name       string          `json:"name"`
			Overview   string          `json:"overview"`
			Plan       string          `json:"plan"`
			Todos      json.RawMessage `json:"todos"`
		}
		_ = json.Unmarshal(msg.Params, &parsed)
		result, err := handler(CreatePlanRequest{
			SessionID:  s.ID,
			ToolCallID: parsed.ToolCallID,
			Name:       parsed.Name,
			Overview:   parsed.Overview,
			Plan:       parsed.Plan,
			Todos:      parsed.Todos,
			RawParams:  msg.Params,
		})
		if err != nil {
			slog.Error("create_plan handler failed", "error", err)
			resp = CreatePlanResponse{Outcome: "cancelled"}
		} else {
			resp = result
		}
	}

	out := map[string]interface{}{
		"outcome": map[string]interface{}{
			"outcome": resp.Outcome,
		},
	}
	if resp.Reason != "" {
		out["outcome"].(map[string]interface{})["reason"] = resp.Reason
	}
	if resp.PlanURI != "" {
		out["outcome"].(map[string]interface{})["planUri"] = resp.PlanURI
	}
	_ = t.respond(*msg.ID, out)
}

func mcpServersToMaps(servers []MCPServer) []map[string]interface{} {
	out := make([]map[string]interface{}, 0, len(servers))
	for _, s := range servers {
		m := map[string]interface{}{
			"name": s.Name,
		}
		if s.Type == "http" {
			m["type"] = "http"
			m["url"] = s.URL
			if len(s.Headers) > 0 {
				m["headers"] = s.Headers
			}
		} else {
			m["command"] = s.Command
			if len(s.Args) > 0 {
				m["args"] = s.Args
			}
			if len(s.Env) > 0 {
				m["env"] = s.Env
			}
		}
		out = append(out, m)
	}
	return out
}

func firstNonEmpty(vals ...string) string {
	for _, v := range vals {
		if strings.TrimSpace(v) != "" {
			return v
		}
	}
	return ""
}

// --- JSON-RPC transport ---

type jsonrpcMessage struct {
	JSONRPC string          `json:"jsonrpc"`
	ID      *int64          `json:"id,omitempty"`
	Method  string          `json:"method,omitempty"`
	Params  json.RawMessage `json:"params,omitempty"`
	Result  json.RawMessage `json:"result,omitempty"`
	Error   *jsonrpcError   `json:"error,omitempty"`
}

type jsonrpcError struct {
	Code    int    `json:"code"`
	Message string `json:"message"`
}

func (e *jsonrpcError) Error() string {
	return fmt.Sprintf("jsonrpc error %d: %s", e.Code, e.Message)
}

type pendingCall struct {
	result chan jsonrpcMessage
}

type jsonrpcTransport struct {
	w       io.Writer
	r       *bufio.Reader
	mu      sync.Mutex
	nextID  atomic.Int64
	pending sync.Map // int64 -> *pendingCall
	readCh  chan jsonrpcMessage
	readErr error
	once    sync.Once
}

func newJSONRPCTransport(w io.Writer, r io.Reader) *jsonrpcTransport {
	t := &jsonrpcTransport{
		w:      w,
		r:      bufio.NewReader(r),
		readCh: make(chan jsonrpcMessage, 64),
	}
	return t
}

func (t *jsonrpcTransport) call(ctx context.Context, method string, params interface{}) (json.RawMessage, error) {
	id := t.nextID.Add(1)
	payload := map[string]interface{}{
		"jsonrpc": "2.0",
		"id":      id,
		"method":  method,
		"params":  params,
	}
	data, err := json.Marshal(payload)
	if err != nil {
		return nil, err
	}

	waiter := &pendingCall{result: make(chan jsonrpcMessage, 1)}
	t.pending.Store(id, waiter)

	t.mu.Lock()
	_, err = t.w.Write(append(data, '\n'))
	t.mu.Unlock()
	if err != nil {
		t.pending.Delete(id)
		return nil, err
	}

	select {
	case <-ctx.Done():
		t.pending.Delete(id)
		return nil, ctx.Err()
	case msg := <-waiter.result:
		t.pending.Delete(id)
		if msg.Error != nil {
			return nil, msg.Error
		}
		return msg.Result, nil
	}
}

func (t *jsonrpcTransport) respond(id int64, result interface{}) error {
	payload := map[string]interface{}{
		"jsonrpc": "2.0",
		"id":      id,
		"result":  result,
	}
	data, err := json.Marshal(payload)
	if err != nil {
		return err
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	_, err = t.w.Write(append(data, '\n'))
	return err
}

func (t *jsonrpcTransport) deliverResponse(msg jsonrpcMessage) {
	if msg.ID == nil {
		return
	}
	if waiter, ok := t.pending.Load(*msg.ID); ok {
		waiter.(*pendingCall).result <- msg
	}
}

func (t *jsonrpcTransport) read() (jsonrpcMessage, error) {
	line, err := t.r.ReadBytes('\n')
	if err != nil {
		return jsonrpcMessage{}, err
	}
	line = []byte(strings.TrimSpace(string(line)))
	if len(line) == 0 {
		return t.read()
	}
	var msg jsonrpcMessage
	if err := json.Unmarshal(line, &msg); err != nil {
		return jsonrpcMessage{}, fmt.Errorf("invalid jsonrpc line: %w", err)
	}
	return msg, nil
}
