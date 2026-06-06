package detection_test

import (
	"testing"

	"github.com/secureflow-x/secureflow/internal/privacy/detection"
)

func containsType(matches []detection.PIIMatch, fieldType string) bool {
	for _, m := range matches {
		if m.FieldType == fieldType {
			return true
		}
	}
	return false
}

func TestDetectEmail(t *testing.T) {
	d := detection.NewPIIDetector()

	cases := []struct {
		payload  string
		expected bool
	}{
		{"user@example.com", true},
		{"contact john.doe@company.org for info", true},
		{"no email here", false},
		{"support@sub.domain.co.uk", true},
	}

	for _, c := range cases {
		matches := d.Scan([]byte(c.payload))
		found := containsType(matches, "email")
		if found != c.expected {
			t.Errorf("email scan %q: got found=%v, want %v", c.payload, found, c.expected)
		}
	}
}

func TestDetectPhone(t *testing.T) {
	d := detection.NewPIIDetector()

	cases := []struct {
		payload string
		hasHit  bool
	}{
		{"Call me at 555-123-4567", true},
		{"555.123.4567 is my number", true},
		{"no phone number in this text", false},
	}

	for _, c := range cases {
		matches := d.Scan([]byte(c.payload))
		found := containsType(matches, "phone")
		if found != c.hasHit {
			t.Errorf("phone scan %q: got found=%v, want %v", c.payload, found, c.hasHit)
		}
	}
}

func TestDetectSSN(t *testing.T) {
	d := detection.NewPIIDetector()

	cases := []struct {
		payload string
		hasHit  bool
	}{
		{"SSN: 123-45-6789", true},
		{"SSN 987-65-4321 found", true},
		{"no ssn here at all", false},
		{"12345 is not an ssn", false},
	}

	for _, c := range cases {
		matches := d.Scan([]byte(c.payload))
		found := containsType(matches, "ssn")
		if found != c.hasHit {
			t.Errorf("SSN scan %q: got found=%v, want %v", c.payload, found, c.hasHit)
		}
	}
}

func TestDetectCreditCard(t *testing.T) {
	d := detection.NewPIIDetector()

	cases := []struct {
		payload string
		hasHit  bool
	}{
		{"card 4111111111111111 declined", true},   // Visa
		{"MasterCard: 5500005555555559", true},
		{"Amex: 378282246310005", true},
		{"no card here", false},
	}

	for _, c := range cases {
		matches := d.Scan([]byte(c.payload))
		found := containsType(matches, "credit_card")
		if found != c.hasHit {
			t.Errorf("credit card scan %q: got found=%v, want %v", c.payload, found, c.hasHit)
		}
	}
}

func TestCleanPayload(t *testing.T) {
	d := detection.NewPIIDetector()

	clean := "the quick brown fox jumped over the lazy dog"
	matches := d.Scan([]byte(clean))

	// Only truly non-PII content; email/phone/ssn/cc patterns should not appear
	for _, m := range matches {
		switch m.FieldType {
		case "email", "ssn", "credit_card":
			t.Errorf("unexpected %s match in clean payload: %q", m.FieldType, m.Value)
		}
	}
}

func TestMatchPositions(t *testing.T) {
	d := detection.NewPIIDetector()
	payload := "email: test@example.com end"
	matches := d.Scan([]byte(payload))

	var emailMatch *detection.PIIMatch
	for i := range matches {
		if matches[i].FieldType == "email" {
			emailMatch = &matches[i]
			break
		}
	}
	if emailMatch == nil {
		t.Fatal("expected email match, got none")
	}

	extracted := payload[emailMatch.StartPos:emailMatch.EndPos]
	if extracted != "test@example.com" {
		t.Errorf("match positions incorrect: extracted %q, want %q", extracted, "test@example.com")
	}
}

func TestMultiplePIITypesInPayload(t *testing.T) {
	d := detection.NewPIIDetector()
	payload := "user@test.com SSN: 111-22-3333 card 4111111111111111"

	matches := d.Scan([]byte(payload))
	types := make(map[string]bool)
	for _, m := range matches {
		types[m.FieldType] = true
	}

	for _, expected := range []string{"email", "ssn", "credit_card"} {
		if !types[expected] {
			t.Errorf("expected to detect %s, but not found", expected)
		}
	}
}
