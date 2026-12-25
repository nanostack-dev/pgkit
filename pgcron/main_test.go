package pgcron_test

import (
	"os"
	"testing"

	"github.com/nanostack-dev/pgkit/internal/testdb"
)

func TestMain(m *testing.M) {
	os.Exit(testdb.Main(m))
}
