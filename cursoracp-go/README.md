# cursoracp-go

Go client for Cursor CLI in ACP mode (`agent acp`), used by the HumanLayer daemon to launch Cursor agent sessions with HumanLayer approvals.

## Features

- Locates the `agent` binary (PATH + common install locations)
- Speaks ACP JSON-RPC over stdio
- Bridges `session/request_permission` to a caller-supplied permission handler
- Bridges blocking Cursor extensions:
  - `cursor/ask_question`
  - `cursor/create_plan`
- Streams `session/update` events for conversation storage

## Usage

```go
client, err := cursoracp.NewClient()
sess, err := client.Launch(ctx, cursoracp.SessionConfig{
    Query:      "refactor auth",
    WorkingDir: "/path/to/repo",
}, cursoracp.LaunchHandlers{
    OnPermission: func(req cursoracp.PermissionRequest) (cursoracp.PermissionOutcome, error) {
        return cursoracp.PermissionAllowOnce, nil
    },
})
```

Requires Cursor CLI installed and authenticated (`agent login` or `CURSOR_API_KEY`).
