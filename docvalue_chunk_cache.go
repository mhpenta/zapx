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
	"sync/atomic"
	"weak"

	"github.com/golang/snappy"
)

// Each slot holds at most one immutable chunk. The cache can retain up to
// 16 MiB of decoded data across all indexes, independent of segment count.
const maxCachedDocValueBytes = 128 << 10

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
	seed  maphash.Seed
	slots [128]atomic.Pointer[decodedDocValueChunk]
}

// get returns an immutable decoded chunk, or nil when the reader should use
// its private buffer. Single-document and custom-processed data bypass this cache.
func (c *docValueChunkCache) get(sb *SegmentBase, field, chunk uint64, src []byte) ([]byte, error) {
	key := docValueChunkKey{weak.Make(sb), field, chunk}
	slot := &c.slots[maphash.Comparable(c.seed, key)%uint64(len(c.slots))]
	if entry := slot.Load(); entry != nil && entry.key == key {
		return entry.data, nil
	}

	n, err := snappy.DecodedLen(src)
	if err != nil || n == 0 || n > maxCachedDocValueBytes {
		return nil, err
	}
	data, err := snappy.Decode(nil, src)
	if err != nil {
		return nil, err
	}
	slot.Store(&decodedDocValueChunk{key: key, data: data})
	return data, nil
}

func (c *docValueChunkCache) release(sb *SegmentBase) {
	owner := weak.Make(sb)
	for i := range c.slots {
		slot := &c.slots[i]
		if entry := slot.Load(); entry != nil && entry.key.segment == owner {
			slot.CompareAndSwap(entry, nil)
		}
	}
}

func (c *docValueChunkCache) size(sb *SegmentBase) int {
	owner := weak.Make(sb)
	size := 0
	for i := range c.slots {
		if entry := c.slots[i].Load(); entry != nil && entry.key.segment == owner {
			size += len(entry.data)
		}
	}
	return size
}
