package detection

import "regexp"

var (
	EmailPattern = regexp.MustCompile(`[a-zA-Z0-9._%+-]+@[a-zA-Z0-9.-]+\.[a-zA-Z]{2,}`)
	PhonePattern = regexp.MustCompile(`(\+?[1-9]\d{1,14}|\d{3}[-.]?\d{3}[-.]?\d{4})`)
	SSNPattern   = regexp.MustCompile(`\d{3}-\d{2}-\d{4}`)
	CCPattern    = regexp.MustCompile(`\b(?:4[0-9]{12}(?:[0-9]{3})?|5[1-5][0-9]{14}|3[47][0-9]{13})\b`)
	IPPattern    = regexp.MustCompile(`\b(?:\d{1,3}\.){3}\d{1,3}\b`)
)

type PIIMatch struct {
	FieldType string `json:"field_type"`
	Value     string `json:"value"`
	StartPos  int    `json:"start_pos"`
	EndPos    int    `json:"end_pos"`
}

type PIIDetector struct{}

func NewPIIDetector() *PIIDetector { return &PIIDetector{} }

func (d *PIIDetector) Scan(data []byte) []PIIMatch {
	text := string(data)
	matches := make([]PIIMatch, 0)

	for _, match := range EmailPattern.FindAllStringIndex(text, -1) {
		matches = append(matches, PIIMatch{FieldType: "email", Value: text[match[0]:match[1]], StartPos: match[0], EndPos: match[1]})
	}
	for _, match := range PhonePattern.FindAllStringIndex(text, -1) {
		matches = append(matches, PIIMatch{FieldType: "phone", Value: text[match[0]:match[1]], StartPos: match[0], EndPos: match[1]})
	}
	for _, match := range SSNPattern.FindAllStringIndex(text, -1) {
		matches = append(matches, PIIMatch{FieldType: "ssn", Value: text[match[0]:match[1]], StartPos: match[0], EndPos: match[1]})
	}
	for _, match := range CCPattern.FindAllStringIndex(text, -1) {
		matches = append(matches, PIIMatch{FieldType: "credit_card", Value: text[match[0]:match[1]], StartPos: match[0], EndPos: match[1]})
	}
	for _, match := range IPPattern.FindAllStringIndex(text, -1) {
		matches = append(matches, PIIMatch{FieldType: "ip", Value: text[match[0]:match[1]], StartPos: match[0], EndPos: match[1]})
	}

	return matches
}

func (d *PIIDetector) ScanJSON(data map[string]interface{}) map[string][]PIIMatch {
	result := make(map[string][]PIIMatch)
	for key, value := range data {
		if str, ok := value.(string); ok {
			matches := d.Scan([]byte(str))
			if len(matches) > 0 {
				result[key] = matches
			}
		}
	}
	return result
}
