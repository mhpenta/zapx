package zap

import (
	"bytes"
	"hash/maphash"
	"math/rand"
	"runtime"
	"sync/atomic"
	"testing"

	"github.com/golang/snappy"
)

// Exercise independent clients sharing a working set or streaming new keys.
func BenchmarkDecodedCacheWorkload(b *testing.B) {
	raw := make([]byte, 112<<10)
	rng := rand.New(rand.NewSource(9))
	for i := 0; i < len(raw); i += 64 {
		rng.Read(raw[i : i+40])
		copy(raw[i+40:i+64], raw[i:i+24])
	}
	src := snappy.Encode(nil, raw)
	for _, tc := range []struct {
		name string
		keys uint64
	}{
		{"Warm1", 1}, {"Warm64", 64}, {"Churn4096", 4096},
	} {
		b.Run(tc.name, func(b *testing.B) {
			c := &docValueChunkCache{seed: maphash.MakeSeed()}
			owner := &SegmentBase{}
			for k := uint64(0); k < min(tc.keys, 128); k++ {
				if data, err := c.get(owner, 1, k, src, true); err != nil || !bytes.Equal(data, raw) {
					b.Fatal("bad warmup")
				}
			}
			b.ReportAllocs()
			b.ResetTimer()
			var workers atomic.Uint64
			b.RunParallel(func(pb *testing.PB) {
				worker := workers.Add(1)
				k := worker * 499
				var namespace uint64
				if tc.keys > 128 {
					namespace = worker << 32
				}
				for pb.Next() {
					k++
					data, err := c.get(owner, 1, namespace|(k%tc.keys), src, true)
					if err != nil || len(data) != len(raw) {
						b.Errorf("decode length %d, error %v", len(data), err)
						return
					}
				}
			})
			runtime.KeepAlive(owner)
		})
	}
}
