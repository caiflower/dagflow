package taskx

import (
	"os"
	"testing"

	"github.com/caiflower/common-tools/pkg/logger"
)

// TestMain initializes the global logger once, before any test starts background goroutines that log.
func TestMain(m *testing.M) {
	logger.InitLogger(&logger.Config{Level: logger.DebugLevel})
	os.Exit(m.Run())
}
