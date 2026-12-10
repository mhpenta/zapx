package zap

import (
	"bytes"
	"math/rand"
	"testing"

	"github.com/golang/snappy"
)

// Match the 117-byte document values observed in the filing index.
const sparseTestChunkDocs = 1024

func sparseTestReader(t testing.TB, chunks int) (*SegmentBase, *docValueReader) {
	t.Helper()
	var buf bytes.Buffer
	numDocs := chunks * sparseTestChunkDocs
	coder := newChunkedContentCoder(sparseTestChunkDocs, uint64(numDocs-1), &buf, false, false)
	value := bytes.Repeat([]byte{'x'}, 117)
	value[len(value)-1] = 0xff
	rng := rand.New(rand.NewSource(9))
	for i := range numDocs {
		for j := range 72 {
			value[j] = byte(32 + rng.Intn(95))
		}
		copy(value[72:116], value[:44])
		value[0] = byte('a' + i/sparseTestChunkDocs)
		if err := coder.Add(uint64(i), value); err != nil {
			t.Fatal(err)
		}
	}
	if err := coder.Close(); err != nil {
		t.Fatal(err)
	}
	if _, err := coder.Write(); err != nil {
		t.Fatal(err)
	}
	seg := &SegmentBase{mem: buf.Bytes(), fileReader: &FileReader{}}
	t.Cleanup(func() { decodedDocValues.release(seg) })
	reader, err := seg.loadFieldDocValueReader("value", 0, uint64(buf.Len()))
	if err != nil {
		t.Fatal(err)
	}
	return seg, reader
}

func TestSparseDocValueCopies(t *testing.T) {
	s, template := sparseTestReader(t, 4)
	r := template.cloneInto(nil)
	visit := func(chunk, doc int) []byte {
		t.Helper()
		if r.curChunkNum != uint64(chunk) {
			if err := r.loadDvChunk(uint64(chunk), s); err != nil {
				t.Fatal(err)
			}
		}
		var value []byte
		err := r.visitDocValues(s, uint64(chunk*sparseTestChunkDocs+doc), func(_ string, term []byte) { value = term })
		if err != nil || len(value) != 116 || value[0] != byte('a'+chunk) {
			t.Fatalf("chunk %d doc %d: unexpected value %q, error %v", chunk, doc, value, err)
		}
		return value
	}
	first := visit(0, 0)
	first[0] = '!'
	second := visit(0, 0)
	if r.sharedChunk == nil || &first[0] == &second[0] {
		t.Fatal("sparse rereads should have independent document copies")
	}
	// A second chunk in a multi-chunk query also populates the cache (including its parsed header)
	// until the reader reaches its cold-fill cap.
	visit(2, 0)
	if r.sharedChunk == nil || r.sharedHeader == nil {
		t.Fatal("second chunk should populate shared chunk and header cache")
	}
	// Reloading chunk 2 on a fresh reader hits the cached header and data directly in loadDvChunk
	// while preserving BytesRead accounting.
	fresh := template.cloneInto(nil)
	if err := fresh.loadDvChunk(2, s); err != nil {
		t.Fatal(err)
	}
	if fresh.sharedChunk == nil || fresh.sharedHeader == nil || fresh.getBytesRead() == 0 {
		t.Fatal("warm loadDvChunk should serve cached header and data with bytesRead")
	}
	// Once a reader reaches the cold-fill cap, subsequent cold chunks use a private buffer
	// without populating the shared cache, while warm chunks still hit the cache.
	r.coldFills = maxColdCacheFillsPerReader
	cachedBytes := decodedDocValues.size(s)
	visit(3, 0)
	if r.sharedChunk != nil || len(r.uncompressed) == 0 || decodedDocValues.size(s) != cachedBytes {
		t.Fatal("cold scan past cap should switch to a reusable buffer")
	}
	visit(2, 0)
	if r.sharedChunk == nil || r.sharedHeader == nil {
		t.Fatal("warm chunk should still hit cache even after private buffer allocation")
	}
	r = template.cloneInto(nil)
	for i := 0; i < 40; i++ {
		visit(i%4, 0)
		if r.sharedChunk == nil {
			t.Fatal("one visit per chunk should stay shared")
		}
	}
	// A warm next chunk can continue to serve sparse reads. A recycled
	// reader should also be allowed to populate a cold first chunk.
	visit(3, 1)
	visit(1, 0)
	if r.sharedChunk == nil {
		t.Fatal("should use the cached next chunk")
	}
	r = template.cloneInto(r)
	decodedDocValues.release(s)
	visit(1, 0)
	visit(1, 1)
	if r.sharedChunk == nil {
		t.Fatal("recycled reader promoted too early")
	}
	for i := 2; i < 40; i++ {
		visit(1, i)
	}
	if r.sharedChunk != nil || len(r.uncompressed) == 0 || first[0] != '!' {
		t.Fatal("a scan should promote without modifying earlier visitor slices")
	}
	private := &r.uncompressed[0]
	r.coldFills = maxColdCacheFillsPerReader
	visit(2, 0)
	if r.sharedChunk != nil || &r.uncompressed[0] != private {
		t.Fatal("a cold scan past cap should reuse the private buffer for subsequent chunks")
	}
}

func TestLargeDocValueRereads(t *testing.T) {
	const valueBytes = 40 << 10
	s := &SegmentBase{fileReader: &FileReader{}}
	t.Cleanup(func() { decodedDocValues.release(s) })
	value := bytes.Repeat([]byte{'v'}, valueBytes)
	value[valueBytes-1] = 0xff
	r := &docValueReader{
		curChunkHeader: []MetaData{{DocNum: 0, DocDvOffset: valueBytes}, {DocNum: 1, DocDvOffset: 2 * valueBytes}},
		curChunkData:   snappy.Encode(nil, bytes.Repeat(value, 2)),
	}
	// Two rereads of half of the chunk should exhaust its byte budget.
	for i := 0; i < 3; i++ {
		var term []byte
		err := r.visitDocValues(s, uint64(i%2), func(_ string, v []byte) { term = v })
		if err != nil || !bytes.Equal(term, value[:valueBytes-1]) {
			t.Fatalf("visit %d: wrong value or error %v", i, err)
		}
		if (r.sharedChunk != nil) != (i < 2) {
			t.Fatalf("unexpected storage on visit %d", i)
		}
	}
}

func BenchmarkSparseDocValueVisits(b *testing.B) {
	s, template := sparseTestReader(b, 64)
	for _, tc := range []struct {
		name         string
		chunks, docs int
		cold         bool
	}{
		{"OneHit", 1, 1, false}, {"TwoHits", 1, 2, false}, {"EightHits", 1, 8, false},
		{"SparseScan", 64, 2, false}, {"ColdSparseScan", 64, 2, true},
		{"DenseScan", 4, sparseTestChunkDocs, false},
	} {
		b.Run(tc.name, func(b *testing.B) {
			visited := 0
			visitor := func(_ string, _ []byte) { visited++ }
			b.ReportAllocs()
			for b.Loop() {
				r := template.cloneInto(nil)
				seg := s
				if tc.cold {
					// A new segment identity gives the reader cold cache keys.
					seg = &SegmentBase{mem: s.mem, fileReader: s.fileReader}
				}
				for chunk := 0; chunk < tc.chunks; chunk++ {
					if err := r.loadDvChunk(uint64(chunk), seg); err != nil {
						b.Fatal(err)
					}
					for doc := 0; doc < tc.docs; doc++ {
						if err := r.visitDocValues(seg, uint64(chunk*sparseTestChunkDocs+doc), visitor); err != nil {
							b.Fatal(err)
						}
					}
				}
			}
			if visited != b.N*tc.chunks*tc.docs {
				b.Fatal("missed document value")
			}
		})
	}
}
