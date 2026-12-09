package zap

import (
	"strconv"
	"strings"
	"testing"

	"github.com/RoaringBitmap/roaring/v2"
	index "github.com/blevesearch/bleve_index_api"
	segment "github.com/blevesearch/scorch_segment_api/v2"
)

func BenchmarkMaskedAdvance(b *testing.B) {
	const count = 1 << 14
	docs := make([]index.Document, count)
	mask := roaring.New()
	for i := range docs {
		key := strconv.Itoa(i)
		docs[i] = newStubDocument(key, []*stubField{
			newStubFieldSplitString("_id", nil, key, true, false, false),
			newStubFieldSplitString("text", nil, strings.Repeat("other ", i%4)+"target", false, false, true),
		}, "_all")
		if i%19 == 0 {
			mask.Add(uint32(i))
		}
	}
	seg, _, err := zapPlugin.newWithChunkMode(docs, 64, nil)
	if err != nil {
		b.Fatal(err)
	}
	defer seg.Close()
	dict, err := seg.Dictionary("text")
	if err != nil {
		b.Fatal(err)
	}
	pl, err := dict.PostingsList([]byte("target"), mask, nil)
	if err != nil {
		b.Fatal(err)
	}
	for _, tc := range []struct {
		name    string
		step    uint64
		payload bool
	}{
		{"SequentialPositions", 1, true}, {"ShortSeekPositions", 7, true},
		{"LongSeekPositions", 1024, true}, {"LongSeekIDs", 1024, false},
	} {
		b.Run(tc.name, func(b *testing.B) {
			b.ReportAllocs()
			for i := 0; i < b.N; i++ {
				iter := pl.Iterator(tc.payload, tc.payload, tc.payload, nil)
				cursor := uint64(i % 17)
				if tc.step == 1 {
					cursor = 0
				}
				for {
					var hit segment.Posting
					if tc.step == 1 {
						hit, err = iter.Next()
					} else {
						hit, err = iter.Advance(cursor)
					}
					if err != nil {
						b.Fatal(err)
					}
					if hit == nil {
						break
					}
					cursor = hit.Number() + tc.step
				}
			}
		})
	}
}
