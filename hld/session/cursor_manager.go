package session

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/google/uuid"
	cursoracp "github.com/humanlayer/humanlayer/cursoracp-go"
	"github.com/humanlayer/humanlayer/hld/approval"
	"github.com/humanlayer/humanlayer/hld/bus"
	"github.com/humanlayer/humanlayer/hld/store"
)

const (
	RuntimeClaude = "claude"
	RuntimeCursor = "cursor"

	ToolCursorAskQuestion = "cursor_ask_question"
	ToolCursorCreatePlan  = "cursor_create_plan"
)

// SetApprovalManager injects the approval manager used by Cursor ACP permission bridging.
func (m *Manager) SetApprovalManager(mgr approval.Manager) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.approvalManager = mgr
}

func (m *Manager) getApprovalManager() approval.Manager {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return m.approvalManager
}

func (m *Manager) getCursorClient() (*cursoracp.Client, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.cursorClient != nil {
		return m.cursorClient, nil
	}
	client, err := cursoracp.NewClient()
	if err != nil {
		m.cursorClientErr = err
		return nil, err
	}
	m.cursorClient = client
	m.cursorClientErr = nil
	return client, nil
}

// launchCursorSession starts a Cursor CLI ACP session with HumanLayer approvals.
func (m *Manager) launchCursorSession(ctx context.Context, config LaunchSessionConfig, isDraft bool) (*Session, error) {
	client, err := m.getCursorClient()
	if err != nil {
		return nil, fmt.Errorf("cannot launch cursor session: %w", err)
	}

	sessionID := uuid.New().String()
	runID := uuid.New().String()
	query := config.Query
	workingDir := config.WorkingDir
	if workingDir == "" {
		cwd, err := os.Getwd()
		if err != nil {
			slog.Warn("failed to get cwd for cursor session", "error", err)
		} else {
			workingDir = cwd
		}
	}

	if workingDir != "" && !isDraft {
		if strings.HasPrefix(workingDir, "~") {
			home, err := os.UserHomeDir()
			if err != nil {
				return nil, fmt.Errorf("failed to get home directory: %w", err)
			}
			workingDir = filepath.Join(home, strings.TrimPrefix(workingDir, "~"))
		}
		info, err := os.Stat(workingDir)
		if err != nil {
			if os.IsNotExist(err) {
				if config.CreateDirectoryIfNotExists {
					if err := os.MkdirAll(workingDir, 0755); err != nil {
						return nil, fmt.Errorf("failed to create working directory %s: %w", workingDir, err)
					}
				} else {
					return nil, &DirectoryNotFoundError{
						Path:    workingDir,
						Message: fmt.Sprintf("working directory does not exist: %s", workingDir),
					}
				}
			} else {
				return nil, fmt.Errorf("error accessing working directory %s: %w", workingDir, err)
			}
		} else if !info.IsDir() {
			return nil, fmt.Errorf("working directory path exists but is not a directory: %s", workingDir)
		}
	}

	startTime := time.Now()
	dbSession := &store.Session{
		ID:         sessionID,
		RunID:      runID,
		Query:      query,
		Summary:    CalculateSummary(query),
		Title:      config.Title,
		Model:      string(config.Model),
		WorkingDir: workingDir,
		Status:     store.SessionStatusStarting,
		CreatedAt:  startTime,
		LastActivityAt: startTime,
		Runtime:    RuntimeCursor,
		AutoAcceptEdits: config.AutoAcceptEdits,
		DangerouslySkipPermissions: config.DangerouslySkipPermissions,
	}
	if isDraft {
		dbSession.Status = store.SessionStatusDraft
	}
	if config.DangerouslySkipPermissions && config.DangerouslySkipPermissionsTimeout != nil && *config.DangerouslySkipPermissionsTimeout > 0 {
		expiresAt := time.Now().Add(time.Duration(*config.DangerouslySkipPermissionsTimeout) * time.Millisecond)
		dbSession.DangerouslySkipPermissionsExpiresAt = &expiresAt
		dbSession.DangerouslySkipPermissionsTimeoutMs = config.DangerouslySkipPermissionsTimeout
	}

	if err := m.store.CreateSession(ctx, dbSession); err != nil {
		return nil, fmt.Errorf("failed to store cursor session: %w", err)
	}

	if isDraft {
		return &Session{
			ID:        sessionID,
			RunID:     runID,
			Status:    StatusDraft,
			StartTime: startTime,
			Config:    config.SessionConfig,
		}, nil
	}

	handlers := cursoracp.LaunchHandlers{
		OnPermission:  m.cursorPermissionHandler(sessionID, runID),
		OnAskQuestion: m.cursorAskQuestionHandler(sessionID, runID),
		OnCreatePlan:  m.cursorCreatePlanHandler(sessionID, runID),
	}

	acpConfig := cursoracp.SessionConfig{
		Query:      query,
		WorkingDir: workingDir,
		Mode:       cursoracp.ModeAgent,
		Model:      string(config.Model),
		Env:        config.Env,
	}

	slog.Info("launching Cursor ACP session",
		"session_id", sessionID,
		"run_id", runID,
		"working_dir", workingDir)

	cursorSession, err := client.Launch(ctx, acpConfig, handlers)
	if err != nil {
		m.updateSessionStatus(ctx, sessionID, StatusFailed, err.Error())
		return nil, fmt.Errorf("failed to launch Cursor session: %w", err)
	}

	externalID := cursorSession.GetID()
	m.mu.Lock()
	m.activeCursorProcesses[sessionID] = cursorSession
	m.mu.Unlock()

	statusRunning := string(StatusRunning)
	now := time.Now()
	update := store.SessionUpdate{
		Status:              &statusRunning,
		LastActivityAt:      &now,
		ClaudeSessionID:     &externalID,
		ExternalSessionID:   &externalID,
	}
	if err := m.store.UpdateSession(ctx, sessionID, update); err != nil {
		slog.Error("failed to update cursor session to running", "error", err)
	}

	if m.eventBus != nil {
		m.eventBus.Publish(bus.Event{
			Type: bus.EventSessionStatusChanged,
			Data: map[string]interface{}{
				"session_id": sessionID,
				"old_status": string(StatusStarting),
				"new_status": string(StatusRunning),
			},
		})
	}

	go m.monitorCursorSession(ctx, sessionID, runID, cursorSession, startTime, query)

	return &Session{
		ID:        sessionID,
		RunID:     runID,
		Status:    StatusRunning,
		StartTime: startTime,
		Config:    config.SessionConfig,
	}, nil
}

func (m *Manager) monitorCursorSession(ctx context.Context, sessionID, runID string, cursorSession *cursoracp.Session, startTime time.Time, query string) {
	defer func() {
		m.mu.Lock()
		delete(m.activeCursorProcesses, sessionID)
		m.mu.Unlock()
	}()

	externalID := cursorSession.GetID()
	_ = m.injectQueryAsFirstEvent(ctx, sessionID, externalID, query)

	for event := range cursorSession.GetEvents() {
		if err := m.processCursorUpdateEvent(ctx, sessionID, externalID, event); err != nil {
			slog.Debug("cursor event processing error", "error", err, "session_id", sessionID)
		}
	}

	result, err := cursorSession.Wait()
	completedAt := time.Now()
	durationMS := int(completedAt.Sub(startTime).Milliseconds())
	status := string(StatusCompleted)
	errorMessage := ""
	if err != nil {
		status = string(StatusFailed)
		errorMessage = err.Error()
	} else if result != nil && result.Error != "" {
		status = string(StatusFailed)
		errorMessage = result.Error
	} else if result != nil && result.StopReason == "cancelled" {
		status = string(StatusInterrupted)
	}

	update := store.SessionUpdate{
		Status:         &status,
		CompletedAt:    &completedAt,
		DurationMS:     &durationMS,
		LastActivityAt: &completedAt,
	}
	if errorMessage != "" {
		update.ErrorMessage = &errorMessage
	}
	if err := m.store.UpdateSession(ctx, sessionID, update); err != nil {
		slog.Error("failed to finalize cursor session", "error", err)
	}

	if m.eventBus != nil {
		m.eventBus.Publish(bus.Event{
			Type: bus.EventSessionStatusChanged,
			Data: map[string]interface{}{
				"session_id": sessionID,
				"new_status": status,
			},
		})
	}
}

func (m *Manager) processCursorUpdateEvent(ctx context.Context, sessionID, externalSessionID string, event cursoracp.UpdateEvent) error {
	now := time.Now()
	_ = m.store.UpdateSession(ctx, sessionID, store.SessionUpdate{LastActivityAt: &now})

	switch event.Type {
	case "agent_message_chunk":
		if event.Text == "" {
			return nil
		}
		return m.store.AddConversationEvent(ctx, &store.ConversationEvent{
			SessionID:       sessionID,
			ClaudeSessionID: externalSessionID,
			EventType:       "message",
			Role:            "assistant",
			Content:         event.Text,
			CreatedAt:       now,
		})
	case "tool_call", "tool_call_update":
		if event.ToolCallID == "" {
			return nil
		}
		return m.store.AddConversationEvent(ctx, &store.ConversationEvent{
			SessionID:       sessionID,
			ClaudeSessionID: externalSessionID,
			EventType:       "tool_call",
			ToolID:          event.ToolCallID,
			ToolName:        event.ToolName,
			IsCompleted:     event.Status == "completed" || event.Status == "failed",
			CreatedAt:       now,
		})
	default:
		// Store raw for debugging
		if len(event.Raw) > 0 {
			_ = m.store.StoreRawEvent(ctx, sessionID, string(event.Raw))
		}
		return nil
	}
}

func (m *Manager) cursorPermissionHandler(sessionID, runID string) cursoracp.PermissionHandler {
	return func(req cursoracp.PermissionRequest) (cursoracp.PermissionOutcome, error) {
		mgr := m.getApprovalManager()
		if mgr == nil {
			return cursoracp.PermissionRejectOnce, fmt.Errorf("approval manager not configured")
		}

		input := req.Input
		if len(input) == 0 {
			input = json.RawMessage(`{}`)
		}
		toolName := req.ToolName
		if toolName == "" {
			toolName = "unknown_tool"
		}

		// Record pending tool call for correlation (approval_status left empty for linker)
		_ = m.store.AddConversationEvent(context.Background(), &store.ConversationEvent{
			SessionID:       sessionID,
			ClaudeSessionID: req.SessionID,
			EventType:       "tool_call",
			ToolID:          req.ToolCallID,
			ToolName:        toolName,
			ToolInputJSON:   string(input),
			CreatedAt:       time.Now(),
		})

		var approvalID string
		var err error
		if req.ToolCallID != "" {
			approval, err2 := mgr.CreateApprovalWithToolUseID(context.Background(), sessionID, toolName, input, req.ToolCallID)
			if err2 != nil {
				err = err2
			} else if approval != nil {
				if approval.Status == store.ApprovalStatusLocalApproved {
					return cursoracp.PermissionAllowOnce, nil
				}
				approvalID = approval.ID
			}
		} else {
			approvalID, err = mgr.CreateApproval(context.Background(), runID, toolName, input)
		}
		if err != nil {
			return cursoracp.PermissionRejectOnce, err
		}

		approved, comment, err := m.waitForApprovalDecision(approvalID)
		if err != nil {
			return cursoracp.PermissionRejectOnce, err
		}
		if !approved {
			slog.Info("cursor permission denied", "approval_id", approvalID, "comment", comment)
			return cursoracp.PermissionRejectOnce, nil
		}
		return cursoracp.PermissionAllowOnce, nil
	}
}

func (m *Manager) cursorAskQuestionHandler(sessionID, runID string) cursoracp.AskQuestionHandler {
	return func(req cursoracp.AskQuestionRequest) (cursoracp.AskQuestionResponse, error) {
		_ = sessionID
		mgr := m.getApprovalManager()
		if mgr == nil {
			return cursoracp.AskQuestionResponse{Outcome: "cancelled"}, fmt.Errorf("approval manager not configured")
		}
		input := req.RawParams
		if len(input) == 0 {
			input = json.RawMessage(`{}`)
		}
		approvalID, err := mgr.CreateApproval(context.Background(), runID, ToolCursorAskQuestion, input)
		if err != nil {
			return cursoracp.AskQuestionResponse{Outcome: "cancelled"}, err
		}
		approved, comment, err := m.waitForApprovalDecision(approvalID)
		if err != nil {
			return cursoracp.AskQuestionResponse{Outcome: "cancelled"}, err
		}
		if !approved {
			return cursoracp.AskQuestionResponse{Outcome: "cancelled", Reason: comment}, nil
		}
		// Approved: treat comment as optional free-text; mark skipped if no structured answers
		if comment != "" {
			answers, _ := json.Marshal([]map[string]interface{}{
				{"questionId": "comment", "selectedOptionIds": []string{comment}},
			})
			return cursoracp.AskQuestionResponse{Outcome: "answered", Answers: answers}, nil
		}
		return cursoracp.AskQuestionResponse{Outcome: "skipped", Reason: "approved without answers"}, nil
	}
}

func (m *Manager) cursorCreatePlanHandler(sessionID, runID string) cursoracp.CreatePlanHandler {
	return func(req cursoracp.CreatePlanRequest) (cursoracp.CreatePlanResponse, error) {
		_ = sessionID
		mgr := m.getApprovalManager()
		if mgr == nil {
			return cursoracp.CreatePlanResponse{Outcome: "cancelled"}, fmt.Errorf("approval manager not configured")
		}
		payload, _ := json.Marshal(map[string]interface{}{
			"name":     req.Name,
			"overview": req.Overview,
			"plan":     req.Plan,
			"todos":    json.RawMessage(req.Todos),
		})
		approvalID, err := mgr.CreateApproval(context.Background(), runID, ToolCursorCreatePlan, payload)
		if err != nil {
			return cursoracp.CreatePlanResponse{Outcome: "cancelled"}, err
		}
		approved, comment, err := m.waitForApprovalDecision(approvalID)
		if err != nil {
			return cursoracp.CreatePlanResponse{Outcome: "cancelled"}, err
		}
		if !approved {
			return cursoracp.CreatePlanResponse{Outcome: "rejected", Reason: comment}, nil
		}
		return cursoracp.CreatePlanResponse{Outcome: "accepted"}, nil
	}
}

func (m *Manager) waitForApprovalDecision(approvalID string) (approved bool, comment string, err error) {
	mgr := m.getApprovalManager()
	if mgr == nil {
		return false, "", fmt.Errorf("approval manager not configured")
	}
	ticker := time.NewTicker(500 * time.Millisecond)
	defer ticker.Stop()
	timeout := time.After(24 * time.Hour)

	for {
		select {
		case <-timeout:
			return false, "", fmt.Errorf("approval timed out: %s", approvalID)
		case <-ticker.C:
			approval, err := mgr.GetApproval(context.Background(), approvalID)
			if err != nil {
				return false, "", err
			}
			switch approval.Status {
			case store.ApprovalStatusLocalPending:
				continue
			case store.ApprovalStatusLocalApproved:
				return true, approval.Comment, nil
			case store.ApprovalStatusLocalDenied:
				return false, approval.Comment, nil
			default:
				// Treat unknown non-pending as deny
				return approval.Status == store.ApprovalStatusApproved || approval.Status == store.ApprovalStatusLocalApproved, approval.Comment, nil
			}
		}
	}
}

// interruptCursorSession interrupts an active Cursor ACP session.
func (m *Manager) interruptCursorSession(ctx context.Context, sessionID string) error {
	m.mu.Lock()
	cursorSession, exists := m.activeCursorProcesses[sessionID]
	m.mu.Unlock()
	if !exists {
		return fmt.Errorf("cursor session not found or not active")
	}
	if err := cursorSession.Interrupt(); err != nil {
		return fmt.Errorf("failed to interrupt cursor session: %w", err)
	}
	status := string(StatusInterrupting)
	now := time.Now()
	_ = m.store.UpdateSession(ctx, sessionID, store.SessionUpdate{
		Status:         &status,
		LastActivityAt: &now,
	})
	if m.eventBus != nil {
		m.eventBus.Publish(bus.Event{
			Type: bus.EventSessionStatusChanged,
			Data: map[string]interface{}{
				"session_id": sessionID,
				"old_status": string(StatusRunning),
				"new_status": string(StatusInterrupting),
			},
		})
	}
	return nil
}
