package masking

import (
"crypto/sha256"
"encoding/hex"
"sync"

"github.com/google/uuid"
)

type MaskingStrategy string

const (
REDACT   MaskingStrategy = "REDACT"
HASH     MaskingStrategy = "HASH"
TOKENIZE MaskingStrategy = "TOKENIZE"
PARTIAL  MaskingStrategy = "PARTIAL"
)

type Masker struct {
vault map[string]string
mu    sync.RWMutex
}

func NewMasker() *Masker {
return &Masker{vault: make(map[string]string)}
}

func (m *Masker) Mask(value string, strategy MaskingStrategy) (string, error) {
switch strategy {
case REDACT:
return "***REDACTED***", nil
case HASH:
hash := sha256.Sum256([]byte(value))
return hex.EncodeToString(hash[:]), nil
case TOKENIZE:
token := uuid.New().String()
m.mu.Lock()
m.vault[token] = value
m.mu.Unlock()
return token, nil
case PARTIAL:
if len(value) <= 4 {
return "***", nil
}
return value[:3] + "***" + value[len(value)-1:], nil
}
return value, nil
}

func (m *Masker) Unmask(token string) (string, bool) {
m.mu.RLock()
defer m.mu.RUnlock()
value, exists := m.vault[token]
return value, exists
}

func (m *Masker) MaskPayload(data map[string]interface{}, fields []string, strategy MaskingStrategy) (map[string]interface{}, []string, error) {
result := make(map[string]interface{})
var masked []string

for key, value := range data {
shouldMask := false
for _, field := range fields {
if key == field {
shouldMask = true
break
}
}

if shouldMask {
if str, ok := value.(string); ok {
maskedValue, err := m.Mask(str, strategy)
if err != nil {
return nil, nil, err
}
result[key] = maskedValue
masked = append(masked, key)
} else {
result[key] = value
}
} else {
result[key] = value
}
}

return result, masked, nil
}
