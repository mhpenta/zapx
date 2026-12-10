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
	"bytes"
	"hash/maphash"
	"sync"
	"testing"
	"weak"

	"github.com/golang/snappy"
)

func TestDocValueChunkCache(t *testing.T) {
	c := &docValueChunkCache{seed: maphash.MakeSeed()}
	a, b := &SegmentBase{}, &SegmentBase{}
	get := func(s *SegmentBase, field, chunk uint64, value string) []byte {
		t.Helper()
		got, err := c.get(s, field, chunk, snappy.Encode(nil, []byte(value)), true)
		if err != nil || string(got) != value {
			t.Fatalf("get = %q, %v, want %q", got, err, value)
		}
		return got
	}

	first := get(a, 1, 2, "first")
	if &get(a, 1, 2, "first")[0] != &first[0] || c.size(a) != len(first) {
		t.Fatal("repeated read did not reuse the decoded chunk")
	}
	get(b, 1, 2, "other segment")
	get(a, 2, 2, "other field")
	get(a, 1, 3, "other chunk")
	before := c.size(b)
	c.release(a)
	if c.size(a) != 0 || c.size(b) != before {
		t.Fatal("release did not isolate segment ownership")
	}
	for _, bad := range [][]byte{{0xff}, {5, 0xff}} {
		if _, err := c.get(a, 1, 2, bad, true); err == nil || c.size(a) != 0 {
			t.Fatal("invalid input should fail without populating the cache")
		}
	}
	big := bytes.Repeat([]byte("x"), maxCachedDocValueBytes+1)
	if got, err := c.get(a, 1, 2, snappy.Encode(nil, big), true); err != nil || got != nil || c.size(a) != 0 {
		t.Fatal("oversized chunk should use the reader's buffer")
	}

	for n := range docValueCacheSlots * 2 {
		get(a, 10, uint64(n), "value")
	}
	if size := c.size(a); size > docValueCacheSlots*len("value") {
		t.Fatalf("cache budget exceeded: %d", size)
	}
}

func TestDocValueChunkCacheCollisions(t *testing.T) {
	c := &docValueChunkCache{seed: maphash.MakeSeed()}
	seg := &SegmentBase{}
	var chunks []uint64
	for chunk := uint64(0); len(chunks) < docValueCacheWays+1; chunk++ {
		key := docValueChunkKey{weak.Make(seg), 1, chunk}
		if maphash.Comparable(c.seed, key)%uint64(len(c.sets)) == 0 {
			chunks = append(chunks, chunk)
		}
	}
	src := snappy.Encode(nil, []byte("immutable"))
	get := func(chunk uint64) *byte {
		t.Helper()
		data, err := c.get(seg, 1, chunk, src, true)
		if err != nil || string(data) != "immutable" {
			t.Fatalf("chunk %d: data %q, error %v", chunk, data, err)
		}
		return &data[0]
	}
	var cached [docValueCacheWays]*byte
	for i := range cached {
		cached[i] = get(chunks[i])
	}
	// Touch chunk 0 again so clock eviction gives it a second chance over cold entries.
	if get(chunks[0]) != cached[0] {
		t.Fatal("premature eviction of hot chunk 0")
	}
	get(chunks[len(cached)])
	if get(chunks[0]) != cached[0] {
		t.Fatal("clock eviction evicted hot chunk 0")
	}
	for i := 2; i < len(cached); i++ {
		if get(chunks[i]) != cached[i] {
			t.Fatalf("evicted unexpected chunk %d", chunks[i])
		}
	}
	if get(chunks[1]) == cached[1] {
		t.Fatal("oldest unreferenced chunk 1 should have been evicted")
	}
}

func TestDocValueChunkCacheConcurrentMiss(t *testing.T) {
	c := &docValueChunkCache{seed: maphash.MakeSeed()}
	seg := &SegmentBase{}
	src := snappy.Encode(nil, bytes.Repeat([]byte("x"), maxCachedDocValueBytes))
	start := make(chan struct{})
	var results [16][]byte
	var wg sync.WaitGroup
	for i := range results {
		wg.Go(func() {
			<-start
			data, err := c.get(seg, 1, 0, src, true)
			if err != nil {
				t.Error(err)
			}
			results[i] = data
		})
	}
	close(start)
	wg.Wait()
	for _, data := range results {
		if len(data) != maxCachedDocValueBytes || len(results[0]) == 0 || &data[0] != &results[0][0] {
			t.Fatal("concurrent readers should share the decoded chunk")
		}
	}
}

func TestDocValueChunkCacheConcurrentVisitors(t *testing.T) {
	s, _, err := buildTestSegmentWithDefaultFieldMapping(1)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	var wg sync.WaitGroup
	for range 8 {
		wg.Go(func() {
			for range 100 {
				var terms []string
				_, err := s.VisitDocValues(0, []string{"desc"}, func(_ string, term []byte) {
					terms = append(terms, string(term))
					term[0] = 'x'
				}, nil)
				if err != nil || len(terms) != 2 || terms[0] != "some" || terms[1] != "thing" {
					t.Errorf("visitor got %q, %v", terms, err)
					return
				}
			}
		})
	}
	wg.Wait()
	if decodedDocValues.size(s) == 0 {
		t.Fatal("visitors did not populate the shared cache")
	}
}

func TestDocValueChunkCacheScan(t *testing.T) {
	s, _, err := buildTestSegmentWithDefaultFieldMapping(1)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	r := &docValueReader{
		field:          "name",
		curChunkHeader: []MetaData{{DocNum: 0, DocDvOffset: 4}, {DocNum: 1, DocDvOffset: 8}},
		curChunkData:   snappy.Encode(nil, []byte("one\xfftwo\xff")),
	}
	var retained []byte
	visit := func(doc uint64, want string) {
		t.Helper()
		var term []byte
		err := r.visitDocValues(s, doc, func(_ string, value []byte) { term = value })
		if err != nil || string(term) != want {
			t.Fatalf("doc %d returned %q, %v, want %q", doc, term, err, want)
		}
		if retained == nil {
			retained = term
			term[0] = 'O'
		}
	}

	visit(0, "one")
	if r.sharedChunk == nil || len(r.uncompressed) != 0 {
		t.Fatal("first visit should copy just one document from the shared chunk")
	}
	visit(1, "two")
	if r.sharedChunk != nil || len(r.uncompressed) != 8 || string(retained) != "One" {
		t.Fatal("second visit should promote to a reader-owned buffer")
	}
	private := &r.uncompressed[0]
	r.coldFills = maxColdCacheFillsPerReader
	r.curChunkNum++
	r.uncompressed = r.uncompressed[:0]
	r.curChunkData = snappy.Encode(nil, []byte("six\xfften\xff"))
	visit(0, "six")
	if r.sharedChunk != nil || &r.uncompressed[0] != private {
		t.Fatal("cold scan past fill cap should reuse its private buffer on the next chunk")
	}
}
