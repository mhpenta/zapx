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
	"slices"
	"sync"
	"sync/atomic"
	"weak"

	"github.com/golang/snappy"
)

// Each slot holds at most one immutable decoded chunk and its parsed header.
// The cache retains up to 1024 chunks (~160 MiB worst case) across all indexes,
// independent of segment count, and releases entries when segments close.
const (
	maxCachedDocValueBytes = 128 << 10
	maxCachedDocValueEntry = 160 << 10
	docValueCacheSlots     = 1024
	docValueCacheWays      = 8
)

var decodedDocValues = docValueChunkCache{seed: maphash.MakeSeed()}

type docValueChunkKey struct {
	segment weak.Pointer[SegmentBase]
	field   uint64 // start offset of the field's doc values within the segment
	chunk   uint64
}

type decodedDocValueChunk struct {
	key       docValueChunkKey
	header    []MetaData
	data      []byte
	bytesRead uint64
	used      atomic.Bool
}

type docValueChunkCache struct {
	seed maphash.Seed
	sets [docValueCacheSlots / docValueCacheWays]docValueChunkSet
}

// Readers only load immutable entries. The lock protects publication and eviction.
type docValueChunkSet struct {
	slots [docValueCacheWays]atomic.Pointer[decodedDocValueChunk]
	mu    sync.Mutex
	next  int // clock hand for second-chance eviction
}

func (s *docValueChunkSet) lookup(key docValueChunkKey) *decodedDocValueChunk {
	for i := range s.slots {
		if entry := s.slots[i].Load(); entry != nil && entry.key == key {
			if !entry.used.Load() {
				entry.used.Store(true)
			}
			return entry
		}
	}
	return nil
}

func (c *docValueChunkCache) setFor(key docValueChunkKey) *docValueChunkSet {
	return &c.sets[maphash.Comparable(c.seed, key)%uint64(len(c.sets))]
}

func (c *docValueChunkCache) lookup(sb *SegmentBase, field, chunk uint64) *decodedDocValueChunk {
	key := docValueChunkKey{weak.Make(sb), field, chunk}
	return c.setFor(key).lookup(key)
}

func (c *docValueChunkCache) store(set *docValueChunkSet, key docValueChunkKey, header []MetaData, data []byte, bytesRead uint64) *decodedDocValueChunk {
	set.mu.Lock()
	defer set.mu.Unlock()
	if existing := set.lookup(key); existing != nil {
		return existing
	}
	slot := -1
	for i := range set.slots {
		if set.slots[i].Load() == nil {
			slot = i
			break
		}
	}
	if slot < 0 {
		for range len(set.slots) * 2 {
			idx := set.next
			set.next = (idx + 1) % len(set.slots)
			entry := set.slots[idx].Load()
			if entry == nil || !entry.used.Swap(false) {
				slot = idx
				break
			}
		}
		if slot < 0 {
			slot = set.next
			set.next = (slot + 1) % len(set.slots)
		}
	} else {
		set.next = (slot + 1) % len(set.slots)
	}
	var clonedHeader []MetaData
	if len(header) > 0 {
		clonedHeader = slices.Clone(header)
	}
	entry := &decodedDocValueChunk{
		key:       key,
		header:    clonedHeader,
		data:      data,
		bytesRead: bytesRead,
	}
	set.slots[slot].Store(entry)
	return entry
}

// get returns an immutable decoded chunk, or nil when the reader should use
// its private buffer. With fillOnMiss disabled, only already-cached chunks are returned.
func (c *docValueChunkCache) get(sb *SegmentBase, field, chunk uint64, src []byte, fillOnMiss bool) ([]byte, error) {
	entry, _, err := c.getChunk(sb, field, chunk, nil, src, 0, fillOnMiss)
	if err != nil || entry == nil {
		return nil, err
	}
	return entry.data, nil
}

func (c *docValueChunkCache) getChunk(sb *SegmentBase, field, chunk uint64, header []MetaData, src []byte, bytesRead uint64, fillOnMiss bool) (*decodedDocValueChunk, bool, error) {
	key := docValueChunkKey{weak.Make(sb), field, chunk}
	set := c.setFor(key)
	if entry := set.lookup(key); entry != nil || !fillOnMiss {
		return entry, false, nil
	}

	n, err := snappy.DecodedLen(src)
	headerBytes := len(header) * reflectStaticSizeMetaData
	if err != nil || n == 0 || n > maxCachedDocValueBytes || n+headerBytes > maxCachedDocValueEntry {
		return nil, false, err
	}

	// Decode outside the lock so independent misses in this set can proceed
	// concurrently. If a peer published the same chunk, use its entry.
	data, err := snappy.Decode(nil, src)
	if err != nil {
		return nil, false, err
	}
	return c.store(set, key, header, data, bytesRead), true, nil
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
				size += len(entry.data) + len(entry.header)*reflectStaticSizeMetaData
			}
		}
	}
	return size
}
