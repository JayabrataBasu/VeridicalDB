package engine

import (
	"os"
	"testing"

	"github.com/JayabrataBasu/VeridicalDB/pkg/auth"
)

func TestMain(m *testing.M) {
	auth.HashCost = 4 // the lowest: a real one takes seconds with the race detector
	os.Exit(m.Run())
}
