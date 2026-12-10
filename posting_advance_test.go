package zap

import (
	"fmt"
	"math/rand"
	"strconv"
	"strings"
	"testing"

	"github.com/RoaringBitmap/roaring/v2"
	index "github.com/blevesearch/bleve_index_api"
	segment "github.com/blevesearch/scorch_segment_api/v2"
)

func TestLazyDocNumAdvanceAndDecodeParity(t *testing.T) {
	const count = 2600
	docs := make([]index.Document, count)
	for i := range docs {
		id := strconv.Itoa(i)
		text := strings.Repeat("filler ", 1+i%4)
		if i%3 != 0 {
			text += strings.Repeat("common ", 1+i%5)
		}
		docs[i] = newStubDocument(id, []*stubField{
			newStubFieldSplitString("_id", nil, id, true, false, false),
			newStubFieldSplitString("body", []uint64{uint64(i % 7)}, text, false, false, true),
		}, "_all")
	}
	seg, _, err := zapPlugin.newWithChunkMode(docs, 64, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = seg.Close() }()

	dict, err := seg.Dictionary("body")
	if err != nil {
		t.Fatal(err)
	}

	formatPosting := func(p segment.Posting) string {
		if p == nil {
			return "<nil>"
		}
		out := fmt.Sprintf("%d/%d/%v", p.Number(), p.Frequency(), p.Norm())
		for _, loc := range p.Locations() {
			out += fmt.Sprintf("@%s:%d:%d-%d", loc.Field(), loc.Pos(), loc.Start(), loc.End())
		}
		return out
	}

	except := roaring.NewBitmap()
	for d := uint32(0); d < 2600; d += 5 {
		except.Add(d)
	}
	subset := roaring.NewBitmap()
	for d := uint32(1); d < 2600; d += 7 {
		if !except.Contains(d) {
			subset.Add(d)
		}
	}

	for _, mode := range []string{"clean", "except", "replace_actual"} {
		for _, flags := range [][3]bool{
			{false, false, false},
			{true, true, false},
			{true, true, true},
		} {
			var exc *roaring.Bitmap
			if mode != "clean" {
				exc = except
			}
			pl, err := dict.PostingsList([]byte("common"), exc, nil)
			if err != nil {
				t.Fatal(err)
			}

			// Reference map of all postings in this mode.
			ref := map[uint64]string{}
			var ordered []uint64
			refIt := pl.Iterator(flags[0], flags[1], flags[2], nil).(*PostingsIterator)
			if mode == "replace_actual" {
				refIt.ReplaceActual(roaring.And(refIt.ActualBM, subset))
			}
			for {
				p, err := refIt.Next()
				if err != nil {
					t.Fatal(err)
				}
				if p == nil {
					break
				}
				ref[p.Number()] = formatPosting(p)
				ordered = append(ordered, p.Number())
			}
			if len(ordered) == 0 {
				t.Fatalf("mode=%s had 0 postings", mode)
			}

			// Test lazy AdvanceDocNum / NextDocNum with selective DecodeCurrent (decoding ~1 in 4).
			rng := rand.New(rand.NewSource(42))
			lazyIt := pl.Iterator(flags[0], flags[1], flags[2], nil).(*PostingsIterator)
			if mode == "replace_actual" {
				lazyIt.ReplaceActual(roaring.And(lazyIt.ActualBM, subset))
			}

			idx := 0
			for idx < len(ordered) {
				var docNum uint64
				var ok bool
				if rng.Intn(3) == 0 {
					// NextDocNum
					docNum, ok, err = lazyIt.NextDocNum()
					if err != nil {
						t.Fatal(err)
					}
					if !ok || docNum != ordered[idx] {
						t.Fatalf("mode=%s flags=%v NextDocNum got (%d,%v) want %d", mode, flags, docNum, ok, ordered[idx])
					}
				} else {
					// AdvanceDocNum by 1..300 docs (both intra-chunk and cross-chunk)
					jump := rng.Intn(300)
					target := ordered[idx] + uint64(jump)
					for idx < len(ordered) && ordered[idx] < target {
						idx++
					}
					docNum, ok, err = lazyIt.AdvanceDocNum(target)
					if err != nil {
						t.Fatal(err)
					}
					if idx >= len(ordered) {
						if ok {
							t.Fatalf("mode=%s flags=%v expected EOF after %d, got %d", mode, flags, target, docNum)
						}
						break
					}
					if !ok || docNum != ordered[idx] {
						t.Fatalf("mode=%s flags=%v AdvanceDocNum(%d) got (%d,%v) want %d", mode, flags, target, docNum, ok, ordered[idx])
					}
				}
				// Decode only ~30% of landings to exercise skipping undecoded pendingDocs.
				if rng.Intn(10) < 3 {
					p, err := lazyIt.DecodeCurrent()
					if err != nil {
						t.Fatalf("mode=%s flags=%v DecodeCurrent(%d): %v", mode, flags, docNum, err)
					}
					if got, want := formatPosting(p), ref[docNum]; got != want {
						t.Fatalf("mode=%s flags=%v doc %d payload mismatch:\ngot:  %s\nwant: %s", mode, flags, docNum, got, want)
					}
				}
				idx++
			}
		}
	}
}
