package bloom_test

import (
	"fmt"
	"testing"

	"github.com/secureflow-x/secureflow/internal/storage/bloom"
)

func TestNewFilter(t *testing.T) {
	f := bloom.NewBloomFilter(1000, 0.01)
	if f == nil {
		t.Fatal("expected non-nil bloom filter")
	}
}

func TestAddAndContains(t *testing.T) {
	f := bloom.NewBloomFilter(1000, 0.01)
	keys := [][]byte{
		[]byte("hello"),
		[]byte("world"),
		[]byte("secureflow"),
		[]byte("distributed"),
		[]byte("system"),
	}

	for _, k := range keys {
		f.Add(k)
	}

	for _, k := range keys {
		if !f.MayContain(k) {
			t.Errorf("expected MayContain(%q) = true, got false", k)
		}
	}
}

func TestFalsePositiveRate(t *testing.T) {
	const items = 10000
	const fpr = 0.01
	f := bloom.NewBloomFilter(items, fpr)

	for i := 0; i < items; i++ {
		f.Add([]byte(fmt.Sprintf("key-%d", i)))
	}

	falsePositives := 0
	const checks = 10000
	for i := items; i < items+checks; i++ {
		if f.MayContain([]byte(fmt.Sprintf("key-%d", i))) {
			falsePositives++
		}
	}

	actualFPR := float64(falsePositives) / float64(checks)
	if actualFPR > fpr*5 {
		t.Errorf("false positive rate too high: got %.4f, expected < %.4f", actualFPR, fpr*5)
	}
}

func TestSerializeDeserialize(t *testing.T) {
	f := bloom.NewBloomFilter(1000, 0.01)
	keys := [][]byte{
		[]byte("alpha"),
		[]byte("beta"),
		[]byte("gamma"),
		[]byte("delta"),
	}

	for _, k := range keys {
		f.Add(k)
	}

	data := f.Serialize()
	if len(data) == 0 {
		t.Fatal("Serialize returned empty data")
	}

	f2 := bloom.DeserializeBloom(data)
	if f2 == nil {
		t.Fatal("DeserializeBloom returned nil")
	}

	for _, k := range keys {
		if !f2.MayContain(k) {
			t.Errorf("deserialized filter: expected MayContain(%q) = true, got false", k)
		}
	}
}

func TestDeserializeInvalidData(t *testing.T) {
	f := bloom.DeserializeBloom([]byte{1, 2, 3})
	if f != nil {
		t.Errorf("expected nil for short data, got non-nil")
	}
}

func TestNotAddedReturnsFalse(t *testing.T) {
	f := bloom.NewBloomFilter(1000, 0.001)
	f.Add([]byte("present"))

	if f.MayContain([]byte("definitely-not-added-key-xyz-abc-123")) {
		// This could be a false positive, but with fpr=0.001 it's very unlikely.
		// We allow this test to be informational rather than fatal.
		t.Log("unexpected false positive for 'definitely-not-added-key-xyz-abc-123'")
	}
	if !f.MayContain([]byte("present")) {
		t.Error("expected 'present' to be found")
	}
}
