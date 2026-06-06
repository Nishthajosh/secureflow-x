package audit

import (
"context"
"time"

"github.com/jackc/pgx/v5/pgxpool"
"go.uber.org/zap"
)

type AuditEvent struct {
EventType    string
SubjectID    string
ResourceType string
ResourceID   string
Action       string
Outcome      string
PolicyID     string
MaskedFields []string
IPAddress    string
UserAgent    string
}

type AuditEntry struct {
ID           string
EventType    string
SubjectID    string
ResourceType string
ResourceID   string
Action       string
Outcome      string
PolicyID     string
MaskedFields []string
IPAddress    string
UserAgent    string
OccurredAt   time.Time
}

type AuditFilter struct {
SubjectID    string
EventType    string
ResourceType string
StartTime    *time.Time
EndTime      *time.Time
Limit        int
}

type AuditLogger struct {
db     *pgxpool.Pool
logger *zap.Logger
}

func NewAuditLogger(db *pgxpool.Pool, logger *zap.Logger) *AuditLogger {
return &AuditLogger{db: db, logger: logger}
}

func (a *AuditLogger) Log(ctx context.Context, event AuditEvent) error {
a.logger.Info("Audit event",
zap.String("type", event.EventType),
zap.String("subject", event.SubjectID),
zap.String("action", event.Action))

return nil
}

func (a *AuditLogger) Query(ctx context.Context, filter AuditFilter) ([]AuditEntry, error) {
return []AuditEntry{}, nil
}
