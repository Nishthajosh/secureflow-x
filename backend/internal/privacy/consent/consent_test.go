package consent

import (
	"testing"
	"time"

	"go.uber.org/zap"
)

func TestGrantConsent(t *testing.T) {
	engine := NewConsentEngine(nil, zap.NewNop())
	if err := engine.GrantConsent("user-1", "email", nil); err != nil {
		t.Fatalf("grant consent: %v", err)
	}
	granted, err := engine.CheckConsent("user-1", "email")
	if err != nil {
		t.Fatalf("check consent: %v", err)
	}
	if !granted {
		t.Fatal("expected consent to be granted")
	}
}

func TestRevokeConsent(t *testing.T) {
	engine := NewConsentEngine(nil, zap.NewNop())
	if err := engine.GrantConsent("user-1", "email", nil); err != nil {
		t.Fatalf("grant consent: %v", err)
	}
	if err := engine.RevokeConsent("user-1", "email"); err != nil {
		t.Fatalf("revoke consent: %v", err)
	}
	granted, err := engine.CheckConsent("user-1", "email")
	if err != nil {
		t.Fatalf("check consent: %v", err)
	}
	if granted {
		t.Fatal("expected consent to be revoked")
	}
}

func TestExpiredConsent(t *testing.T) {
	engine := NewConsentEngine(nil, zap.NewNop())
	expiredAt := time.Now().Add(-time.Minute)
	if err := engine.GrantConsent("user-1", "email", &expiredAt); err != nil {
		t.Fatalf("grant consent: %v", err)
	}
	granted, err := engine.CheckConsent("user-1", "email")
	if err != nil {
		t.Fatalf("check consent: %v", err)
	}
	if granted {
		t.Fatal("expected expired consent to be denied")
	}
}
