package zap

import (
	"fmt"
	"strconv"
	"strings"
	"testing"

	"github.com/RoaringBitmap/roaring/v2"
	index "github.com/blevesearch/bleve_index_api"
	segment "github.com/blevesearch/scorch_segment_api/v2"
)

// Compare every returned payload with the clean list, whose implementation the
// experiment leaves unchanged. Include holes inside and across chunk boundaries.
func TestMaskedAdvancePayloadAlignment(t *testing.T) {
	const count = 2049
	docs := make([]index.Document, count)
	mask := roaring.New()
	for i := range docs {
		key := strconv.Itoa(i)
		text := strings.Repeat("skip ", i%5) + strings.Repeat("target ", 1+i%3) + "end"
		docs[i] = newStubDocument(key, []*stubField{
			newStubFieldSplitString("_id", nil, key, true, false, false),
			newStubFieldSplitString("text", []uint64{uint64(i % 9)}, text, false, false, true),
		}, "_all")
		if i%7 < 4 || i >= 200 && i < 600 {
			mask.Add(uint32(i))
		}
	}
	seg, _, err := zapPlugin.newWithChunkMode(docs, 64, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer seg.Close()
	dict, err := seg.Dictionary("text")
	if err != nil {
		t.Fatal(err)
	}
	render := func(p segment.Posting) string {
		out := fmt.Sprintf("%d/%d/%g", p.Number(), p.Frequency(), p.Norm())
		for _, l := range p.Locations() {
			out += fmt.Sprintf("/%s:%d:%d:%d:%v", l.Field(), l.Pos(), l.Start(), l.End(), l.ArrayPositions())
		}
		return out
	}
	for _, options := range [][3]bool{{}, {true, false, false}, {false, true, false}, {true, true, true}} {
		all, err := dict.PostingsList([]byte("target"), nil, nil)
		if err != nil {
			t.Fatal(err)
		}
		seq := all.Iterator(options[0], options[1], options[2], nil)
		want := make(map[uint64]string)
		for {
			p, err := seq.Next()
			if err != nil {
				t.Fatal(err)
			}
			if p == nil {
				break
			}
			if !mask.Contains(uint32(p.Number())) {
				want[p.Number()] = render(p)
			}
		}
		if len(want) < 100 {
			t.Fatal("fixture too small")
		}
		masked, err := dict.PostingsList([]byte("target"), mask, nil)
		if err != nil {
			t.Fatal(err)
		}
		for _, stride := range []uint64{1, 13, 64, 211} {
			it := masked.Iterator(options[0], options[1], options[2], nil)
			var minimum uint64
			for step := 0; ; step++ {
				var p segment.Posting
				if step%3 == 1 {
					p, err = it.Next()
				} else {
					minimum += stride - 1
					p, err = it.Advance(minimum)
				}
				if err != nil {
					t.Fatal(err)
				}
				for minimum < count && want[minimum] == "" {
					minimum++
				}
				if minimum >= count {
					if p != nil {
						t.Fatal("unexpected extra posting")
					}
					break
				}
				if p == nil || render(p) != want[minimum] {
					t.Fatalf("flags=%v stride=%d want document %d and its payload", options, stride, minimum)
				}
				minimum++
			}
		}
	}
}
