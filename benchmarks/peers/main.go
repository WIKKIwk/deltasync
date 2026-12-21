// A single closed-loop SQL writer and independent, persistent readers.
package main

import (
	"database/sql"
	"encoding/json"
	"fmt"
	"log"
	"os"
	"reflect"
	"sort"
	"strconv"
	"time"

	_ "github.com/lib/pq"
)

const rows = 100000
const rounds = 30

type edit struct {
	name, field         string
	first, width, value int
}

func workload(rev int) edit {
	switch rev % 6 {
	case 0:
		return edit{"batch", "status", 1, 96, -rev}
	case 5:
		return edit{"move", "priority", rows - rev/6, 1, -rev}
	default:
		return edit{"status", "status", 100 + rev*7919%90000, 1, rev}
	}
}

type progress struct {
	rev, received, bytes int
	seen                 [96]bool
	epoch                [4]uint32
}

func (p *progress) accept(e edit, r record) bool {
	id, err := strconv.Atoi(r.ID.String())
	i := id - e.first
	value := r.Status
	if e.field == "priority" {
		value = r.Priority
	}
	if err != nil || i < 0 || i >= e.width || p.seen[i] || value.String() != strconv.Itoa(e.value) {
		return false
	}
	p.seen[i] = true
	p.received++
	return true
}

func (p *progress) process(kind string, b []byte) bool {
	rev := p.rev + 1
	e := workload(rev)
	if kind == "delta" {
		var f frame
		decode(b, &f)
		require(f.Base != nil && *f.Base == p.rev && f.Cursor.Rev == rev && f.Cursor.Epoch == p.epoch && len(f.Changes) == 1, "wrong delta cursor")
		c := f.Changes[0]
		if e.name == "move" {
			require(reflect.DeepEqual(c.Edit.Ops, [][]int{{0, rows - 1, 1}, {0, 0, rows - 1}}), "wrong delta order")
		}
		if c.Group != nil {
			for _, id := range c.Group.IDs {
				r := c.Group.Fields
				r.ID = json.Number(id)
				require(p.accept(e, r), "wrong set_many")
			}
		}
		for id, r := range c.Set {
			r.ID = json.Number(id)
			require(p.accept(e, r), "wrong set")
		}
		require(p.received == e.width, "incomplete delta")
	} else {
		var m event
		decode(b, &m)
		if kind == "electric" {
			if m.Headers.Control == "up-to-date" {
				return false
			}
			if m.Headers.Operation != "update" || !p.accept(e, m.Value) {
				log.Fatalf("electric rev %d: %.300s", rev, b)
			}
		} else {
			if m.Event == "phx_reply" && m.Payload.Status == "ok" {
				return false
			}
			if m.Event != "postgres_changes" || m.Payload.Data.Type != "UPDATE" || !p.accept(e, m.Payload.Data.Record) {
				log.Fatalf("supabase rev %d: %.300s", rev, b)
			}
		}
	}
	p.bytes += len(b)
	return p.received == e.width
}

type delivery struct {
	id, rev, size int
	at            time.Time
}

func p95Index(n int) int { return (95*n+99)/100 - 1 }

func main() {
	clients, err := strconv.Atoi(os.Args[2])
	check(err)
	require(clients == 100 || clients == 1000 || clients == 2000, "unsupported load")
	kind := os.Args[1]
	db, err := sql.Open("postgres", os.Getenv("URL"))
	check(err)
	defer db.Close()
	db.SetMaxOpenConns(1)
	_, err = db.Exec("SET search_path TO public,extensions")
	check(err)
	var count int
	check(db.QueryRow("SELECT count(*) FROM bench_orders WHERE status=0 AND priority=id").Scan(&count))
	require(count == rows, "initial SQL state")
	base := baseline(kind)
	var cur struct{ Epoch [4]uint32 }
	if kind == "delta" {
		decode([]byte(base), &cur)
	}
	done := make(chan delivery, clients)
	ready := make(chan struct{}, clients)
	limit := make(chan struct{}, 48)
	start := time.Now()
	for i := 0; i < clients; i++ {
		limit <- struct{}{}
		go func() {
			p := progress{epoch: cur.Epoch}
			subscribe(kind, base, func() { ready <- struct{}{}; <-limit }, func(b []byte, at time.Time) {
				if p.process(kind, b) {
					done <- delivery{i, p.rev + 1, p.bytes, at}
					p = progress{rev: p.rev + 1, epoch: p.epoch}
				}
			})
		}()
	}
	for range clients {
		<-ready
	}
	join := time.Since(start)
	log.Printf("%s ready: %d clients in %d ms", kind, clients, join.Milliseconds())
	fmt.Println("READY", clients, join.Microseconds())
	expected := make([][2]int, rows+1)
	for id := 1; id <= rows; id++ {
		expected[id][0] = id
	}
	for rev := 1; rev <= rounds+1; rev++ {
		e := workload(rev)
		query := fmt.Sprintf("UPDATE bench_orders SET %s=$1 WHERE id BETWEEN $2 AND $3", e.field)
		j := 1
		if e.field == "priority" {
			j = 0
		}
		for k := e.first; k < e.first+e.width; k++ {
			expected[k][j] = e.value
		}
		if rev == 2 {
			_, err = db.Exec("SELECT pg_stat_statements_reset()")
			check(err)
			fmt.Println("BEGIN_MEASURE")
			time.Sleep(250 * time.Millisecond)
		}
		t := time.Now()
		r, err := db.Exec(query, e.value, e.first, e.first+e.width-1)
		check(err)
		write := time.Since(t).Microseconds()
		n, err := r.RowsAffected()
		check(err)
		require(n == int64(e.width), "unexpected SQL width")
		deadline := time.After(30 * time.Second)
		seen := make([]bool, clients)
		delays := make([]int64, 0, clients)
		size := 0
		for range clients {
			select {
			case msg := <-done:
				require(!seen[msg.id] && msg.rev == rev && !msg.at.Before(t), "duplicate or stale delivery")
				seen[msg.id] = true
				delays = append(delays, msg.at.Sub(t).Microseconds())
				size += msg.size
			case <-deadline:
				log.Fatalf("rev %d received %d of %d", rev, len(delays), clients)
			}
		}
		sort.Slice(delays, func(i, j int) bool { return delays[i] < delays[j] })
		log.Printf("%s rev %d %s p95=%dus last=%dus", kind, rev, e.name, delays[p95Index(clients)], delays[clients-1])
		if rev > 1 {
			fmt.Printf("ROUND %d %s %d %d %v\n", rev, e.name, write, size, delays)
		}
		time.Sleep(500*time.Millisecond - time.Since(t))
	}
	fmt.Println("END_MEASURE")
	var calls, affected int64
	check(db.QueryRow("SELECT sum(calls),sum(rows) FROM pg_stat_statements WHERE dbid=(SELECT oid FROM pg_database WHERE datname=current_database()) AND toplevel AND query NOT LIKE '%pg_stat_statements%'").Scan(&calls, &affected))
	fmt.Printf("SQL %d %d\n", calls, affected)
	result, err := db.Query("SELECT id,priority,status FROM bench_orders ORDER BY id")
	check(err)
	defer result.Close()
	id := 0
	for result.Next() {
		var n, a, b int
		check(result.Scan(&n, &a, &b))
		id++
		require(n == id && expected[id] == [2]int{a, b}, "wrong final SQL state")
	}
	check(result.Err())
	require(id == rows, "missing SQL rows")
	fmt.Println("VERIFIED", id)
}
