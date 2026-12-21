package main

import (
	"fmt"
	"testing"
)

func TestBatch(t *testing.T) {
	for _, kind := range []string{"supabase", "electric"} {
		p := progress{rev: 5}
		for id := 96; id >= 1; id-- {
			raw := fmt.Sprintf(`{"headers":{"operation":"update"},"value":{"id":"%d","status":"-6"}}`, id)
			if kind == "supabase" {
				raw = fmt.Sprintf(`{"event":"postgres_changes","payload":{"data":{"type":"UPDATE","record":{"id":%d,"priority":%d,"status":-6}}}}`, id, id)
			}
			if p.process(kind, []byte(raw)) != (id == 1) {
				t.Fatal("wrong completion", kind, id)
			}
		}
	}
}
func TestDuplicateAndWrongValue(t *testing.T) {
	p := progress{}
	e := workload(6)
	r := record{ID: "1", Status: "-6"}
	if !p.accept(e, r) || p.accept(e, r) || p.accept(e, record{ID: "2", Status: "-7"}) {
		t.Fatal("invalid status accepted")
	}
}
func TestMove(t *testing.T) {
	p := progress{rev: 4}
	if !p.process("delta", []byte(`{"base":4,"cursor":{"rev":5},"changes":[{"set":{"100000":{"priority":-5}},"edit":{"ops":[[0,99999,1],[0,0,99999]]}}]}`)) {
		t.Fatal("move")
	}
}

func TestRanksAndWorkload(t *testing.T) {
	for n, want := range map[int]int{100: 94, 1000: 949, 2000: 1899} {
		if p95Index(n) != want {
			t.Fatal("bad percentile for", n)
		}
	}
	counts := map[string]int{}
	changed := 0
	for rev := 2; rev <= rounds+1; rev++ {
		e := workload(rev)
		counts[e.name]++
		changed += e.width
	}
	if counts["status"] != 20 || counts["move"] != 5 || counts["batch"] != 5 || changed != 505 {
		t.Fatal(counts, changed)
	}
}
