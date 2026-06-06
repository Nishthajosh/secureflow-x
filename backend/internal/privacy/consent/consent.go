package consent

import (
"fmt"
"sync"
"time"

"github.com/jackc/pgx/v5/pgxpool"
"go.uber.org/zap"
)

type ConsentRecord struct {
SubjectID    string
DataCategory string
Granted      bool
GrantedAt    *time.Time
ExpiresAt    *time.Time
}

type ConsentEngine struct {
db     *pgxpool.Pool
cache  map[string]bool
mu     sync.RWMutex
logger *zap.Logger
}

func NewConsentEngine(db *pgxpool.Pool, logger *zap.Logger) *ConsentEngine {
return &ConsentEngine{
db:     db,
cache:  make(map[string]bool),
logger: logger,
}
}

func (c *ConsentEngine) GrantConsent(subjectID, dataCategory string, expiresAt *time.Time) error {
c.mu.Lock()
defer c.mu.Unlock()

key := fmt.Sprintf("%s:%s", subjectID, dataCategory)
c.cache[key] = true

c.logger.Info("Granted consent", 
zap.String("subject", subjectID),
zap.String("category", dataCategory))

return nil
}

func (c *ConsentEngine) RevokeConsent(subjectID, dataCategory string) error {
c.mu.Lock()
defer c.mu.Unlock()

key := fmt.Sprintf("%s:%s", subjectID, dataCategory)
c.cache[key] = false

c.logger.Info("Revoked consent",
zap.String("subject", subjectID),
zap.String("category", dataCategory))

return nil
}

func (c *ConsentEngine) CheckConsent(subjectID, dataCategory string) (bool, error) {
c.mu.RLock()
defer c.mu.RUnlock()

key := fmt.Sprintf("%s:%s", subjectID, dataCategory)
granted, exists := c.cache[key]
if !exists {
return false, nil
}

return granted, nil
}

func (c *ConsentEngine) GetSubjectConsents(subjectID string) ([]ConsentRecord, error) {
c.mu.RLock()
defer c.mu.RUnlock()

var records []ConsentRecord
for _, granted := range c.cache {
records = append(records, ConsentRecord{
SubjectID:    subjectID,
DataCategory: "general",
Granted:      granted,
})
}

return records, nil
}
