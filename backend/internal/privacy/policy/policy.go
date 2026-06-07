package policy

import (
	"sync"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/secureflow-x/secureflow/internal/privacy/masking"
)

type DataClassification string

const (
	PUBLIC       DataClassification = "PUBLIC"
	INTERNAL     DataClassification = "INTERNAL"
	CONFIDENTIAL DataClassification = "CONFIDENTIAL"
	RESTRICTED   DataClassification = "RESTRICTED"
)

type PrivacyPolicy struct {
	ID              string                  `json:"id"`
	Name            string                  `json:"name"`
	Classification  DataClassification      `json:"classification"`
	RetentionTTL    time.Duration           `json:"retention_ttl"`
	RequiresConsent bool                    `json:"requires_consent"`
	MaskingStrategy masking.MaskingStrategy `json:"masking_strategy"`
	PIIFields       []string                `json:"pii_fields"`
}

type PolicyEngine struct {
	policies map[string]*PrivacyPolicy
	db       *pgxpool.Pool
	mu       sync.RWMutex
}

func NewPolicyEngine(db *pgxpool.Pool) *PolicyEngine {
	return &PolicyEngine{policies: make(map[string]*PrivacyPolicy), db: db}
}

func (p *PolicyEngine) CreatePolicy(policy *PrivacyPolicy) error {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.policies[policy.ID] = policy
	return nil
}

func (p *PolicyEngine) GetPolicy(id string) (*PrivacyPolicy, error) {
	p.mu.RLock()
	defer p.mu.RUnlock()
	return p.policies[id], nil
}

func (p *PolicyEngine) ListPolicies() []*PrivacyPolicy {
	p.mu.RLock()
	defer p.mu.RUnlock()
	list := make([]*PrivacyPolicy, 0, len(p.policies))
	for _, policy := range p.policies {
		list = append(list, policy)
	}
	return list
}
