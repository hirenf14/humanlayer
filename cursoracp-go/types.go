package cursoracp

import (
	"encoding/json"
	"os/exec"
	"sync"
)

// PermissionOutcome is the decision returned for session/request_permission.
type PermissionOutcome string

const (
	PermissionAllowOnce  PermissionOutcome = "allow-once"
	PermissionAllowAlways PermissionOutcome = "allow-always"
	PermissionRejectOnce PermissionOutcome = "reject-once"
)

// SessionMode matches Cursor ACP session modes.
type SessionMode string

const (
	ModeAgent SessionMode = "agent"
	ModePlan  SessionMode = "plan"
	ModeAsk   SessionMode = "ask"
)

// MCPServer is an MCP server definition passed to session/new.
type MCPServer struct {
	Name    string            `json:"name"`
	Command string            `json:"command,omitempty"`
	Args    []string          `json:"args,omitempty"`
	Env     map[string]string `json:"env,omitempty"`
	Type    string            `json:"type,omitempty"`
	URL     string            `json:"url,omitempty"`
	Headers map[string]string `json:"headers,omitempty"`
}

// SessionConfig configures a Cursor ACP session launch.
type SessionConfig struct {
	Query      string
	WorkingDir string
	Mode       SessionMode
	Model      string
	MCPServers []MCPServer
	Env        map[string]string
	// ResumeSessionID if set, loads an existing ACP session instead of creating new.
	ResumeSessionID string
}

// PermissionRequest is the payload from session/request_permission.
type PermissionRequest struct {
	SessionID   string
	ToolCallID  string
	ToolName    string
	Input       json.RawMessage
	RawParams   json.RawMessage
}

// AskQuestionRequest is the payload from cursor/ask_question.
type AskQuestionRequest struct {
	SessionID  string
	ToolCallID string
	Title      string
	Questions  json.RawMessage
	RawParams  json.RawMessage
}

// AskQuestionResponse is returned to cursor/ask_question.
type AskQuestionResponse struct {
	Outcome string          `json:"outcome"` // answered | skipped | cancelled
	Answers json.RawMessage `json:"answers,omitempty"`
	Reason  string          `json:"reason,omitempty"`
}

// CreatePlanRequest is the payload from cursor/create_plan.
type CreatePlanRequest struct {
	SessionID  string
	ToolCallID string
	Name       string
	Overview   string
	Plan       string
	Todos      json.RawMessage
	RawParams  json.RawMessage
}

// CreatePlanResponse is returned to cursor/create_plan.
type CreatePlanResponse struct {
	Outcome string `json:"outcome"` // accepted | rejected | cancelled
	Reason  string `json:"reason,omitempty"`
	PlanURI string `json:"planUri,omitempty"`
}

// PermissionHandler decides allow/deny for tool permission requests.
// It blocks until a decision is available.
type PermissionHandler func(req PermissionRequest) (PermissionOutcome, error)

// AskQuestionHandler handles cursor/ask_question blocking requests.
type AskQuestionHandler func(req AskQuestionRequest) (AskQuestionResponse, error)

// CreatePlanHandler handles cursor/create_plan blocking requests.
type CreatePlanHandler func(req CreatePlanRequest) (CreatePlanResponse, error)

// UpdateEvent is a normalized session/update notification.
type UpdateEvent struct {
	Type      string          // agent_message_chunk, tool_call, etc.
	SessionID string
	Text      string
	ToolCallID string
	ToolName  string
	Status    string
	Raw       json.RawMessage
}

// Result is the terminal result of a session prompt.
type Result struct {
	StopReason string
	Error      string
}

// Session is a running Cursor ACP session.
type Session struct {
	ID     string
	cmd    *exec.Cmd
	events chan UpdateEvent
	done   chan struct{}
	result *Result
	mu     sync.Mutex
	err    error

	stdin  writeCloser
	cancel func()
}

type writeCloser interface {
	Write([]byte) (int, error)
	Close() error
}

// GetID returns the ACP session ID.
func (s *Session) GetID() string {
	return s.ID
}

// GetEvents returns the update event channel.
func (s *Session) GetEvents() <-chan UpdateEvent {
	return s.events
}

// Wait blocks until the session finishes.
func (s *Session) Wait() (*Result, error) {
	<-s.done
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.err != nil {
		return s.result, s.err
	}
	return s.result, nil
}

// Interrupt cancels the current prompt.
func (s *Session) Interrupt() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.cancel != nil {
		s.cancel()
	}
	return nil
}

// Kill forcefully terminates the agent process.
func (s *Session) Kill() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.cmd != nil && s.cmd.Process != nil {
		return s.cmd.Process.Kill()
	}
	return nil
}
