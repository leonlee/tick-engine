package observability

import (
	"context"
	"log/slog"
)

// ctxKey is the unexported context key type for storing the logger.
type ctxKey struct{}

// WithLogger stores a logger in the context.
func WithLogger(ctx context.Context, logger *slog.Logger) context.Context {
	return context.WithValue(ctx, ctxKey{}, logger)
}

// LogFromContext retrieves the logger from the context. Falls back to
// slog.Default() if no logger is stored.
func LogFromContext(ctx context.Context) *slog.Logger {
	if l, ok := ctx.Value(ctxKey{}).(*slog.Logger); ok {
		return l
	}
	return slog.Default()
}

// WithCorrelation enriches the context's logger with additional structured
// fields. It retrieves the current logger via LogFromContext, adds the given
// attributes, and stores the enriched logger back in the context.
func WithCorrelation(ctx context.Context, attrs ...slog.Attr) context.Context {
	logger := LogFromContext(ctx)
	// Convert []slog.Attr to []any for slog.Logger.With.
	args := make([]any, len(attrs))
	for i, a := range attrs {
		args[i] = a
	}
	enriched := logger.With(args...)
	return WithLogger(ctx, enriched)
}
