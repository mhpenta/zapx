//  Copyright (c) 2017 Couchbase, Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// 		http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package zap

import (
	"hash/maphash"
	"sync"
	"sync/atomic"
	"weak"

	"github.com/golang/snappy"
)

// Each slot holds at most one immutable chunk. The cache can retain up to
// 16 MiB of decoded data across all indexes, independent of segment count.
const (
	maxCachedDocValueBytes = 128 << 10
	docValueCacheSlots     = 128
	docValueCacheWays      = 8
)

var decodedDocValues = docValueChunkCache{seed: maphash.MakeSeed()}

type docValueChunkKey struct {
	segment weak.Pointer[SegmentBase]
	field   uint64 // start offset of the field's doc values within the segment
	chunk   uint64
}

type decodedDocValueChunk struct {
	key  docValueChunkKey
	data []byte
}

type docValueChunkCache struct {
	seed maphash.Seed
	sets [docValueCacheSlots / docValueCacheWays]docValueChunkSet
}

// Readers only load immutable entries. The lock protects publication and eviction.
type docValueChunkSet struct {
	slots [docValueCacheWays]atomic.Pointer[decodedDocValueChunk]
	mu    sync.Mutex
	next  int // next slot to replace when the set is full
}

func (s *docValueChunkSet) lookup(key docValueChunkKey) []byte {
	for i := range s.slots {
		if entry := s.slots[i].Load(); entry != nil && entry.key == key {
			return entry.data
		}
	}
	return nil
}

// get returns an immutable decoded chunk, or nil when the reader should use
// its private buffer. With fillOnMiss disabled, only already-cached chunks are returned.
func (c *docValueChunkCache) get(sb *SegmentBase, field, chunk uint64, src []byte, fillOnMiss bool) ([]byte, error) {
	key := docValueChunkKey{weak.Make(sb), field, chunk}
	set := &c.sets[maphash.Comparable(c.seed, key)%uint64(len(c.sets))]
	if data := set.lookup(key); data != nil || !fillOnMiss {
		return data, nil
	}

	n, err := snappy.DecodedLen(src)
	if err != nil || n == 0 || n > maxCachedDocValueBytes {
		return nil, err
	}

	// Decode outside the lock so independent misses in this set can proceed
	// concurrently. If a peer published the same chunk, use its entry.
	data, err := snappy.Decode(nil, src)
	if err != nil {
		return nil, err
	}
	set.mu.Lock()
	defer set.mu.Unlock()
	if data := set.lookup(key); data != nil {
		return data, nil
	}
	slot := set.next
	for i := range set.slots {
		if set.slots[i].Load() == nil {
			slot = i
			break
		}
	}
	set.slots[slot].Store(&decodedDocValueChunk{key: key, data: data})
	set.next = (slot + 1) % len(set.slots)
	return data, nil
}

func (c *docValueChunkCache) release(sb *SegmentBase) {
	owner := weak.Make(sb)
	for j := range c.sets {
		set := &c.sets[j]
		for i := range set.slots {
			slot := &set.slots[i]
			if entry := slot.Load(); entry != nil && entry.key.segment == owner {
				slot.CompareAndSwap(entry, nil)
			}
		}
	}
}

func (c *docValueChunkCache) size(sb *SegmentBase) int {
	owner := weak.Make(sb)
	size := 0
	for j := range c.sets {
		set := &c.sets[j]
		for i := range set.slots {
			if entry := set.slots[i].Load(); entry != nil && entry.key.segment == owner {
				size += len(entry.data)
			}
		}
	}
	return size
}
