package cursoracp_test

import (
	"testing"

	cursoracp "github.com/humanlayer/humanlayer/cursoracp-go"
	"github.com/stretchr/testify/assert"
)

func TestPermissionOutcomeConstants(t *testing.T) {
	assert.Equal(t, "allow-once", string(cursoracp.PermissionAllowOnce))
	assert.Equal(t, "reject-once", string(cursoracp.PermissionRejectOnce))
}
