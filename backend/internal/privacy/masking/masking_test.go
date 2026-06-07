package masking

import (
	"crypto/sha256"
	"encoding/hex"
	"testing"
)

func TestRedactMasking(t *testing.T) {
	masked, err := NewMasker().Mask("secret", REDACT)
	if err != nil {
		t.Fatalf("mask: %v", err)
	}
	if masked != "***REDACTED***" {
		t.Fatalf("unexpected redacted value: %q", masked)
	}
}

func TestHashMasking(t *testing.T) {
	masked, err := NewMasker().Mask("secret", HASH)
	if err != nil {
		t.Fatalf("mask: %v", err)
	}
	sum := sha256.Sum256([]byte("secret"))
	if masked != hex.EncodeToString(sum[:]) {
		t.Fatalf("unexpected hash value: %q", masked)
	}
}

func TestPartialMasking(t *testing.T) {
	masked, err := NewMasker().Mask("sensitive", PARTIAL)
	if err != nil {
		t.Fatalf("mask: %v", err)
	}
	if masked != "sen***e" {
		t.Fatalf("unexpected partial value: %q", masked)
	}
}

func TestTokenizeMasking(t *testing.T) {
	m := NewMasker()
	token, err := m.Mask("secret", TOKENIZE)
	if err != nil {
		t.Fatalf("mask: %v", err)
	}
	value, ok := m.Unmask(token)
	if !ok || value != "secret" {
		t.Fatalf("expected token to resolve to original value, got ok=%v value=%q", ok, value)
	}
}
