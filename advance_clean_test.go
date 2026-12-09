package zap

import (
	"fmt"
	"math"
	"strconv"
	"strings"
	"testing"

	index "github.com/blevesearch/bleve_index_api"
	segment "github.com/blevesearch/scorch_segment_api/v2"
)

func TestCleanAdvancePayloads(t *testing.T) {
	const count = 2049
	docs := make([]index.Document, count)
	for i := range docs {
		id := strconv.Itoa(i)
		text := strings.Repeat("other ", 1+i%5)
		if i%7 != 2 && (i < 220 || i >= 720) {
			text += strings.Repeat("target ", 1+i%3)
		}
		docs[i] = newStubDocument(id, []*stubField{
			newStubFieldSplitString("_id", nil, id, true, false, false),
			newStubFieldSplitString("text", []uint64{uint64(i % 9)}, text, false, false, true),
		}, "_all")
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
	list, err := dict.PostingsList([]byte("target"), nil, nil)
	if err != nil {
		t.Fatal(err)
	}

	snapshot := func(p segment.Posting) string {
		if p == nil {
			return ""
		}
		value := fmt.Sprintf("%d/%d/%g", p.Number(), p.Frequency(), p.Norm())
		for _, loc := range p.Locations() {
			value += fmt.Sprintf("/%s:%d:%d:%d:%v", loc.Field(), loc.Pos(), loc.Start(), loc.End(), loc.ArrayPositions())
		}
		return value
	}

	for _, flags := range [][3]bool{{}, {true, false, false}, {false, true, false}, {false, false, true}, {true, true, true}} {
		targets := [][]uint64{
			{0, 63, 64, 65, 130, 199, 214, 219, 220, 800, 1024, 2048, 2049},
			{128, 193, 300, 725, 728, 945, 947, 1500},
			{1, 64, 192, 768}, {219, 720}, {math.MaxUint32},
		}
		if flags != [3]bool{} {
			targets = append(targets, []uint64{math.MaxUint32 + 1})
		}
		for _, steps := range targets {
			seq := list.Iterator(flags[0], flags[1], flags[2], nil)
			seek := list.Iterator(flags[0], flags[1], flags[2], nil)
			for _, target := range steps {
				var want segment.Posting
				for {
					want, err = seq.Next()
					if err != nil {
						t.Fatal(err)
					}
					if want == nil || want.Number() >= target {
						break
					}
				}
				got, err := seek.Advance(target)
				if err != nil {
					t.Fatal(err)
				}
				if snapshot(want) != snapshot(got) {
					t.Fatalf("flags %v, advance to %d: want %q, got %q", flags, target, snapshot(want), snapshot(got))
				}
				want, err = seq.Next()
				if err != nil {
					t.Fatal(err)
				}
				got, err = seek.Next()
				if err != nil {
					t.Fatal(err)
				}
				if snapshot(want) != snapshot(got) {
					t.Fatalf("flags %v, next after %d: want %q, got %q", flags, target, snapshot(want), snapshot(got))
				}
			}
		}
	}
}
