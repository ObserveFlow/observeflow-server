package memory

import (
	"testing"

	"github.com/ObserveFlow/observeflow-server/internal/storage/control"
	"github.com/ObserveFlow/observeflow-server/internal/storage/control/controltest"
)

func TestContract(t *testing.T) {
	controltest.Run(t, func(*testing.T) control.Store { return New() })
}
