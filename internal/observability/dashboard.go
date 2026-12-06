package observability

import (
	_ "embed"
	"log/slog"
	"os"
	"strings"
)

// DashboardHTML is the single-page monitoring UI served at "/" on every
// node's HTTP port. It polls /api/overview, which fans out to all members.
//
//go:embed dashboard.html
var DashboardHTML []byte

// NewLogger builds a slog logger from level ("debug|info|warn|error") and
// format ("text|json").
func NewLogger(level, format string) *slog.Logger {
	var lv slog.Level
	switch strings.ToLower(level) {
	case "debug":
		lv = slog.LevelDebug
	case "warn":
		lv = slog.LevelWarn
	case "error":
		lv = slog.LevelError
	default:
		lv = slog.LevelInfo
	}
	opts := &slog.HandlerOptions{Level: lv}
	if strings.ToLower(format) == "json" {
		return slog.New(slog.NewJSONHandler(os.Stderr, opts))
	}
	return slog.New(slog.NewTextHandler(os.Stderr, opts))
}
