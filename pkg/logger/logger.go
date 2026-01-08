package logger

import (
	"context"
	"io"
	"os"
	"time"

	"github.com/rs/zerolog"
)

// ContextKey for correlation ID
type contextKey string

const (
	CorrelationIDKey contextKey = "correlation_id"
)

// Logger wraps zerolog with correlation ID support
type Logger struct {
	zlog zerolog.Logger
}

// New creates a new logger instance
// If isDevelopment is true, uses pretty console output; otherwise uses JSON
func New(isDevelopment bool) *Logger {
	var output io.Writer = os.Stdout

	if isDevelopment {
		output = zerolog.ConsoleWriter{
			Out:        os.Stdout,
			TimeFormat: time.RFC3339,
		}
	}

	zlog := zerolog.New(output).
		With().
		Timestamp().
		Logger()

	return &Logger{zlog: zlog}
}

// WithCorrelationID adds correlation ID to the logger context
func (l *Logger) WithCorrelationID(correlationID string) *Logger {
	return &Logger{
		zlog: l.zlog.With().Str("correlation_id", correlationID).Logger(),
	}
}

// WithField adds a custom field to the logger
func (l *Logger) WithField(key string, value interface{}) *Logger {
	return &Logger{
		zlog: l.zlog.With().Interface(key, value).Logger(),
	}
}

// WithFields adds multiple custom fields to the logger
func (l *Logger) WithFields(fields map[string]interface{}) *Logger {
	logCtx := l.zlog.With()
	for k, v := range fields {
		logCtx = logCtx.Interface(k, v)
	}
	return &Logger{zlog: logCtx.Logger()}
}

// FromContext retrieves correlation ID from context and returns a logger with it
func (l *Logger) FromContext(ctx context.Context) *Logger {
	if correlationID, ok := ctx.Value(CorrelationIDKey).(string); ok {
		return l.WithCorrelationID(correlationID)
	}
	return l
}

// Info logs an info message
func (l *Logger) Info(msg string) {
	l.zlog.Info().Msg(msg)
}

// Infof logs an info message with formatting
func (l *Logger) Infof(format string, args ...interface{}) {
	l.zlog.Info().Msgf(format, args...)
}

// Error logs an error message
func (l *Logger) Error(msg string, err error) {
	l.zlog.Error().Err(err).Msg(msg)
}

// Errorf logs an error message with formatting
func (l *Logger) Errorf(format string, err error, args ...interface{}) {
	l.zlog.Error().Err(err).Msgf(format, args...)
}

// Debug logs a debug message
func (l *Logger) Debug(msg string) {
	l.zlog.Debug().Msg(msg)
}

// Debugf logs a debug message with formatting
func (l *Logger) Debugf(format string, args ...interface{}) {
	l.zlog.Debug().Msgf(format, args...)
}

// Warn logs a warning message
func (l *Logger) Warn(msg string) {
	l.zlog.Warn().Msg(msg)
}

// Warnf logs a warning message with formatting
func (l *Logger) Warnf(format string, args ...interface{}) {
	l.zlog.Warn().Msgf(format, args...)
}

// Fatal logs a fatal message and exits
func (l *Logger) Fatal(msg string, err error) {
	l.zlog.Fatal().Err(err).Msg(msg)
}

// GetZerolog returns the underlying zerolog.Logger for advanced usage
func (l *Logger) GetZerolog() *zerolog.Logger {
	return &l.zlog
}
