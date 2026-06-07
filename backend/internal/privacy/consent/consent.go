package consent

import (
	"fmt"
	"strings"
	"sync"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"go.uber.org/zap"
)

type ConsentRecord struct {
	SubjectID    string     `json:"subject_id"`
	DataCategory string     `json:"data_category"`
	Granted      bool       `json:"granted"`
	GrantedAt    *time.Time `json:"granted_at,omitempty"`
	ExpiresAt    *time.Time `json:"expires_at,omitempty"`
}

type ConsentEngine struct {
	db     *pgxpool.Pool
	cache  map[string]ConsentRecord
	mu     sync.RWMutex
	logger *zap.Logger
}

func NewConsentEngine(db *pgxpool.Pool, logger *zap.Logger) *ConsentEngine {
	return &ConsentEngine{
		db:     db,
		cache:  make(map[string]ConsentRecord),
		logger: logger,
	}
}

func (c *ConsentEngine) GrantConsent(subjectID, dataCategory string, expiresAt *time.Time) error {
	c.mu.Lock()
	defer c.mu.Unlock()

	now := time.Now().UTC()
	key := fmt.Sprintf("%s:%s", subjectID, dataCategory)
	c.cache[key] = ConsentRecord{
		SubjectID:    subjectID,
		DataCategory: dataCategory,
		Granted:      true,
		GrantedAt:    &now,
		ExpiresAt:    expiresAt,
	}

	c.logger.Info("Granted consent",
		zap.String("subject", subjectID),
		zap.String("category", dataCategory))
	return nil
}

func (c *ConsentEngine) RevokeConsent(subjectID, dataCategory string) error {
	c.mu.Lock()
	defer c.mu.Unlock()

	key := fmt.Sprintf("%s:%s", subjectID, dataCategory)
	record := c.cache[key]
	record.SubjectID = subjectID
	record.DataCategory = dataCategory
	record.Granted = false
	record.ExpiresAt = nil
	c.cache[key] = record

	c.logger.Info("Revoked consent",
		zap.String("subject", subjectID),
		zap.String("category", dataCategory))
	return nil
}

func (c *ConsentEngine) CheckConsent(subjectID, dataCategory string) (bool, error) {
	c.mu.RLock()
	defer c.mu.RUnlock()

	key := fmt.Sprintf("%s:%s", subjectID, dataCategory)
	record, exists := c.cache[key]
	if !exists {
		return false, nil
	}
	if !record.Granted {
		return false, nil
	}
	if record.ExpiresAt != nil && time.Now().After(*record.ExpiresAt) {
		return false, nil
	}
	return true, nil
}

func (c *ConsentEngine) GetSubjectConsents(subjectID string) ([]ConsentRecord, error) {
	c.mu.RLock()
	defer c.mu.RUnlock()

	records := make([]ConsentRecord, 0)
	prefix := subjectID + ":"
	for key, record := range c.cache {
		if strings.HasPrefix(key, prefix) {
			records = append(records, record)
		}
	}
	return records, nil
}
