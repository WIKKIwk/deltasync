package main

import (
	"bufio"
	"bytes"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"io"
	"log"
	"net/http"
	"net/url"
	"os"
	"strconv"
	"strings"
	"time"

	"github.com/gorilla/websocket"
)

const shape = "http://127.0.0.1:3000/v1/shape?table=bench_orders"
const orders = "ws://127.0.0.1:18099/orders"
const realtime = "ws://127.0.0.1:4000/socket/websocket?vsn=1.0.0"

var client = &http.Client{Transport: &http.Transport{DisableCompression: true, ResponseHeaderTimeout: 25 * time.Second}}

func check(err error) {
	if err != nil {
		log.Fatal(err)
	}
}
func require(ok bool, msg string) {
	if !ok {
		log.Fatal(msg)
	}
}
func decode(b []byte, v any) {
	if err := json.Unmarshal(b, v); err != nil {
		log.Fatalf("%v: %.240s", err, b)
	}
}
func read(ws *websocket.Conn) []byte { _, b, e := ws.ReadMessage(); check(e); return b }

func token() string {
	encode := base64.RawURLEncoding.EncodeToString
	body := encode([]byte(`{"alg":"HS256","typ":"JWT"}`)) + "." + encode([]byte(fmt.Sprintf(`{"role":"anon","exp":%d}`, time.Now().Unix()+1800)))
	mac := hmac.New(sha256.New, []byte(os.Getenv("JWT_SECRET")))
	mac.Write([]byte(body))
	return body + "." + encode(mac.Sum(nil))
}

type record struct{ ID, Priority, Status json.Number }
type event struct {
	Event   string
	Payload struct {
		Status, Extension, Message string
		Data                       struct {
			Record record
			Type   string
		}
	}
	Headers struct{ Operation, Control string }
	Value   record
}
type change struct {
	Set   map[string]record
	Group *struct {
		IDs    []string
		Fields record
	} `json:"set_many"`
	Edit struct{ Ops [][]int }
}
type frame struct {
	Cursor struct {
		Rev   int
		Epoch [4]uint32
	}
	Base    *int
	Changes []change
}

func baseline(kind string) string {
	switch kind {
	case "supabase":
		return token()
	case "delta":
		ws, _, e := websocket.DefaultDialer.Dial(orders, nil)
		check(e)
		defer ws.Close()
		check(ws.WriteJSON(map[string]int{"v": 1}))
		var snapshot struct {
			Cursor json.RawMessage
			Rows   []record
		}
		decode(read(ws), &snapshot)
		require(len(snapshot.Rows) == rows, "snapshot count")
		for i, r := range snapshot.Rows {
			require(r.ID.String() == strconv.Itoa(i+1) && r.Priority == r.ID && r.Status == "0", "snapshot mismatch")
		}
		return string(snapshot.Cursor)
	case "electric":
		suffix := "&offset=-1"
		seen := make([]bool, rows+1)
		count := 0
		for {
			resp, e := client.Get(shape + suffix)
			check(e)
			b, e := io.ReadAll(resp.Body)
			resp.Body.Close()
			check(e)
			if resp.StatusCode != 200 {
				log.Fatalf("shape %s %.300s", resp.Status, b)
			}
			var messages []event
			decode(b, &messages)
			for _, m := range messages {
				if m.Headers.Control == "up-to-date" {
					require(count == rows, "shape count")
					return shape + next(resp) + "&live=true&live_sse=true"
				}
				if m.Headers.Operation == "insert" {
					id, err := strconv.Atoi(m.Value.ID.String())
					check(err)
					require(id > 0 && id <= rows && !seen[id] && m.Value.Priority == m.Value.ID && m.Value.Status == "0", "shape mismatch")
					seen[id] = true
					count++
				}
			}
			suffix = next(resp)
			if resp.Header.Get("electric-up-to-date") != "" {
				require(count == rows, "shape size")
				return shape + suffix + "&live=true&live_sse=true"
			}
		}
	}
	panic("unknown feed")
}

func next(resp *http.Response) string {
	h, o := resp.Header.Get("electric-handle"), resp.Header.Get("electric-offset")
	require(h != "" && o != "", "missing shape cursor")
	return "&handle=" + url.QueryEscape(h) + "&offset=" + url.QueryEscape(o)
}

func subscribe(kind, base string, ready func(), consume func([]byte, time.Time)) {
	if kind == "electric" {
		resp, e := client.Get(base)
		check(e)
		defer resp.Body.Close()
		if resp.StatusCode != 200 || !strings.Contains(resp.Header.Get("Content-Type"), "text/event-stream") {
			log.Fatalf("SSE: %s %v", resp.Status, resp.Header)
		}
		ready()
		scanner := bufio.NewScanner(resp.Body)
		for scanner.Scan() {
			line := scanner.Bytes()
			if bytes.HasPrefix(line, []byte("data:")) {
				consume(bytes.TrimSpace(line[5:]), time.Now())
			}
		}
		check(scanner.Err())
		log.Fatal("SSE ended before completion")
	}
	endpoint := orders
	var header http.Header
	if kind == "supabase" {
		endpoint = realtime + "&apikey=" + url.QueryEscape(base)
		header = http.Header{"Host": {"realtime-dev.localhost"}}
	}
	ws, resp, e := websocket.DefaultDialer.Dial(endpoint, header)
	if e != nil && resp != nil {
		log.Fatalf("upgrade: %s", resp.Status)
	}
	check(e)
	defer ws.Close()
	if kind == "delta" {
		check(ws.WriteJSON(map[string]any{"v": 1, "cursor": json.RawMessage(base), "set_many": true}))
		var ack frame
		decode(read(ws), &ack)
		require(ack.Base != nil && *ack.Base == 0 && ack.Cursor.Rev == 0 && len(ack.Changes) == 0, "resume failed")
	} else {
		join := fmt.Sprintf(`{"topic":"realtime:bench","event":"phx_join","ref":"1","payload":{"access_token":"%s","config":{"broadcast":{"ack":false,"self":false},"presence":{"enabled":false,"key":""},"postgres_changes":[{"event":"UPDATE","schema":"public","table":"bench_orders"}]}}}`, base)
		check(ws.WriteMessage(websocket.TextMessage, []byte(join)))
		for {
			b := read(ws)
			var m event
			decode(b, &m)
			if m.Payload.Status != "ok" {
				log.Fatalf("join: %.400s", b)
			}
			if m.Event == "system" && m.Payload.Extension == "postgres_changes" {
				break
			}
		}
		go func() {
			for range time.Tick(15 * time.Second) {
				check(ws.WriteMessage(websocket.TextMessage, []byte(`{"topic":"phoenix","event":"heartbeat","payload":{},"ref":"2"}`)))
			}
		}()
	}
	ready()
	for {
		consume(read(ws), time.Now())
	}
}
