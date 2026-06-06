package bloom

import (
	"encoding/binary"
	"math"

	"github.com/spaolacci/murmur3"
)

type BloomFilter struct {
	bits []uint64
	k    uint
	m    uint
	n    uint
}

func NewBloomFilter(expectedItems uint, falsePositiveRate float64) *BloomFilter {
	m := uint(math.Ceil(-float64(expectedItems) * math.Log(falsePositiveRate) / (math.Log(2) * math.Log(2))))
	k := uint(math.Ceil((float64(m) / float64(expectedItems)) * math.Log(2)))
	
	numWords := (m + 63) / 64
	return &BloomFilter{
		bits: make([]uint64, numWords),
		k:    k,
		m:    m,
		n:    0,
	}
}

func (b *BloomFilter) Add(key []byte) {
	hash1 := murmur3.Sum64(key)
	hash2 := murmur3.Sum64WithSeed(key, uint32(hash1))
	
	for i := uint(0); i < b.k; i++ {
		hash := (hash1 + uint64(i)*hash2) % uint64(b.m)
		wordIdx := hash / 64
		bitIdx := hash % 64
		b.bits[wordIdx] |= (1 << bitIdx)
	}
	b.n++
}

func (b *BloomFilter) MayContain(key []byte) bool {
	hash1 := murmur3.Sum64(key)
	hash2 := murmur3.Sum64WithSeed(key, uint32(hash1))
	
	for i := uint(0); i < b.k; i++ {
		hash := (hash1 + uint64(i)*hash2) % uint64(b.m)
		wordIdx := hash / 64
		bitIdx := hash % 64
		if (b.bits[wordIdx] & (1 << bitIdx)) == 0 {
			return false
		}
	}
	return true
}

func (b *BloomFilter) Serialize() []byte {
	buf := make([]byte, 16+len(b.bits)*8)
	binary.LittleEndian.PutUint32(buf[0:4], uint32(b.k))
	binary.LittleEndian.PutUint32(buf[4:8], uint32(b.m))
	binary.LittleEndian.PutUint32(buf[8:12], uint32(b.n))
	binary.LittleEndian.PutUint32(buf[12:16], uint32(len(b.bits)))
	
	for i, word := range b.bits {
		binary.LittleEndian.PutUint64(buf[16+i*8:16+(i+1)*8], word)
	}
	return buf
}

func DeserializeBloom(data []byte) *BloomFilter {
	if len(data) < 16 {
		return nil
	}
	
	k := uint(binary.LittleEndian.Uint32(data[0:4]))
	m := uint(binary.LittleEndian.Uint32(data[4:8]))
	n := uint(binary.LittleEndian.Uint32(data[8:12]))
	numWords := int(binary.LittleEndian.Uint32(data[12:16]))
	
	bits := make([]uint64, numWords)
	for i := 0; i < numWords; i++ {
		bits[i] = binary.LittleEndian.Uint64(data[16+i*8 : 16+(i+1)*8])
	}
	
	return &BloomFilter{
		bits: bits,
		k:    k,
		m:    m,
		n:    n,
	}
}
