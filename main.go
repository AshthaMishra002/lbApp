package main

import (
	_ "embed"
	"encoding/json"
	"fmt"
	"log"
	"net"
	"net/http"
	"net/http/httputil"
	"net/url"
	"os"
	"slices"
	"sync"
	"time"
)

const maxRecent = 20 // how many requests the log keeps

//go:embed index.html
var indexHTML []byte

// Server is one backend. ID and URL never change after startup;
// Healthy and Count must only be accessed while holding Queue.mu.
type Server struct {
	ID      string
	URL     *url.URL
	Healthy bool
	Count   int // requests assigned to this server
}

// RequestLog is one line in the recent-requests table.
type RequestLog struct {
	Time     time.Time `json:"time"`
	Path     string    `json:"path"`
	ServerID string    `json:"serverId"` // empty if no server was available
	Status   int       `json:"status"`
}

// ServerView and State are the copies sent to the browser as JSON.
type ServerView struct {
	ID      string `json:"id"`
	URL     string `json:"url"`
	Healthy bool   `json:"healthy"`
	Count   int    `json:"count"`
}

type State struct {
	Servers  []ServerView `json:"servers"`
	Requests []RequestLog `json:"requests"` // newest first
}

// Queue holds the healthy servers in round-robin order, plus the state shown
// in the browser. Its one mutex guards every field.
type Queue struct {
	mu       sync.Mutex
	all      []*Server // every server in display order; never changes
	servers  []*Server // healthy servers only, next one first
	recent   []RequestLog
	watchers map[chan struct{}]bool // one per open browser tab
}

// NewQueue starts with every server healthy and in the queue.
func NewQueue(servers []*Server) *Queue {
	for _, s := range servers {
		s.Healthy = true
	}
	return &Queue{
		all:      servers,
		servers:  slices.Clone(servers),
		watchers: map[chan struct{}]bool{},
	}
}

// Next takes the first server, moves it to the back and returns it.
// It returns nil if the queue is empty.
func (q *Queue) Next() *Server {
	q.mu.Lock()
	defer q.mu.Unlock()
	if len(q.servers) == 0 {
		return nil
	}
	s := q.servers[0]
	copy(q.servers, q.servers[1:])
	q.servers[len(q.servers)-1] = s
	s.Count++
	q.notify()
	return s
}

// Toggle takes a healthy server out of the queue, or puts a down one at the
// back. It returns false if the ID is unknown.
func (q *Queue) Toggle(id string) (ServerView, bool) {
	q.mu.Lock()
	defer q.mu.Unlock()
	for _, s := range q.all {
		if s.ID != id {
			continue
		}
		if s.Healthy {
			q.servers = slices.DeleteFunc(q.servers, func(x *Server) bool { return x == s })
		} else {
			q.servers = append(q.servers, s)
		}
		s.Healthy = !s.Healthy
		q.notify()
		return s.view(), true
	}
	return ServerView{}, false
}

// Record adds a finished request to the log, keeping only the newest ones.
func (q *Queue) Record(entry RequestLog) {
	q.mu.Lock()
	defer q.mu.Unlock()
	q.recent = slices.Insert(q.recent, 0, entry)
	if len(q.recent) > maxRecent {
		q.recent = q.recent[:maxRecent]
	}
	q.notify()
}

// Snapshot returns a copy of the state, safe to use without the lock.
func (q *Queue) Snapshot() State {
	q.mu.Lock()
	defer q.mu.Unlock()
	st := State{
		Servers:  []ServerView{},
		Requests: append([]RequestLog{}, q.recent...),
	}
	for _, s := range q.all {
		st.Servers = append(st.Servers, s.view())
	}
	return st
}

// view copies a server for display. The caller must hold Queue.mu.
func (s *Server) view() ServerView {
	return ServerView{ID: s.ID, URL: s.URL.String(), Healthy: s.Healthy, Count: s.Count}
}

// notify tells each tab that something changed. The caller must hold q.mu.
// A tab with a signal already waiting is skipped, so a slow one never blocks us.
func (q *Queue) notify() {
	for ch := range q.watchers {
		select {
		case ch <- struct{}{}:
		default:
		}
	}
}

// Watch registers a browser tab for change signals.
func (q *Queue) Watch() chan struct{} {
	ch := make(chan struct{}, 1)
	q.mu.Lock()
	defer q.mu.Unlock()
	q.watchers[ch] = true
	return ch
}

// Unwatch removes a tab when it disconnects.
func (q *Queue) Unwatch(ch chan struct{}) {
	q.mu.Lock()
	defer q.mu.Unlock()
	delete(q.watchers, ch)
}

// statusRecorder remembers the status code sent to the client.
type statusRecorder struct {
	http.ResponseWriter
	status int
}

func (r *statusRecorder) WriteHeader(code int) {
	r.status = code
	r.ResponseWriter.WriteHeader(code)
}

// Unwrap lets ReverseProxy still flush streamed responses.
func (r *statusRecorder) Unwrap() http.ResponseWriter { return r.ResponseWriter }

// proxyHandler forwards each request to the next server in the queue.
func proxyHandler(q *Queue) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		// StripPrefix removed /proxy, so put it back for the log.
		entry := RequestLog{Time: time.Now(), Path: "/proxy" + r.URL.Path}
		rec := &statusRecorder{ResponseWriter: w, status: http.StatusOK}
		w = rec
		defer func() { // runs even if the proxy aborts mid-response
			entry.Status = rec.status
			q.Record(entry)
		}()

		s := q.Next() // the lock is already released when Next returns
		if s == nil {
			http.Error(w, "no healthy servers", http.StatusServiceUnavailable)
			return
		}
		entry.ServerID = s.ID
		proxy := &httputil.ReverseProxy{
			Rewrite: func(pr *httputil.ProxyRequest) {
				pr.SetURL(s.URL)
				pr.SetXForwarded()
			},
		}
		proxy.ServeHTTP(w, r)
	})
}

// toggleHandler flips one server between up and down.
func toggleHandler(q *Queue) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		server, ok := q.Toggle(r.PathValue("id"))
		if !ok {
			http.Error(w, "unknown server", http.StatusNotFound)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		json.NewEncoder(w).Encode(server)
	}
}

// eventsHandler streams the full state as Server-Sent Events, on connect and
// after changes. Each tab has its own goroutine, so a slow one only delays
// itself; changes made meanwhile are merged into its next update.
func eventsHandler(q *Queue) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		w.Header().Set("Cache-Control", "no-cache")

		ch := q.Watch() // before the first snapshot, so no change is missed
		defer q.Unwatch(ch)
		heartbeat := time.NewTicker(15 * time.Second)
		defer heartbeat.Stop()

		rc := http.NewResponseController(w)
		send := func(msg string) error {
			// Drop a tab that stops reading instead of waiting forever.
			if err := rc.SetWriteDeadline(time.Now().Add(10 * time.Second)); err != nil {
				return err
			}
			if _, err := fmt.Fprint(w, msg); err != nil {
				return err
			}
			return rc.Flush()
		}
		sendState := func() error {
			data, err := json.Marshal(q.Snapshot())
			if err != nil {
				return err
			}
			return send(fmt.Sprintf("data: %s\n\n", data))
		}

		err := sendState()
		for err == nil {
			select {
			case <-ch:
				err = sendState()
			case <-heartbeat.C: // keeps idle connections open
				err = send(": ping\n\n")
			case <-r.Context().Done(): // the tab was closed
				return
			}
		}
	}
}

// newMux wires up the public routes.
func newMux(q *Queue) *http.ServeMux {
	mux := http.NewServeMux()
	mux.Handle("/proxy/", http.StripPrefix("/proxy", proxyHandler(q)))
	mux.HandleFunc("POST /api/v1/servers/{id}/toggle", toggleHandler(q))
	mux.HandleFunc("GET /api/v1/events", eventsHandler(q))
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, r *http.Request) {
		fmt.Fprintln(w, "ok")
	})
	mux.HandleFunc("GET /{$}", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/html; charset=utf-8")
		w.Write(indexHTML)
	})
	return mux
}

// startBackend runs a simulated server on 127.0.0.1 that replies with its ID.
// The port is open by the time it returns.
func startBackend(id string) (*Server, error) {
	ln, err := net.Listen("tcp", "127.0.0.1:0") // 0 = let the OS pick a free port
	return &Server{ID: id, URL: &url.URL{Scheme: "http", Host: ln.Addr().String()}}, nil
	if err != nil {
		return nil, err
	}
	return &Server{ID: id, URL: &url.URL{Scheme: "http", Host: ln.Addr().String()}}, nil
	handler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		fmt.Fprintln(w, id)
	})
	go func() {
		log.Fatalf("backend %s stopped: %v", id, http.Serve(ln, handler))
	}()
	return &Server{ID: id, URL: &url.URL{Scheme: "http", Host: ln.Addr().String()}}, nil
}

func main() {
	var servers []*Server
	for i := 1; i <= 3; i++ {
		s, err := startBackend(fmt.Sprintf("server-%d", i))
		if err != nil {
			log.Fatal(err)
		}
		servers = append(servers, s)
	}

	port := os.Getenv("PORT")
	if port == "" {
		port = "8080"
	}
	ln, err := net.Listen("tcp", ":"+port)
	if err != nil {
		log.Fatal(err)
	}
	log.Println("listening on http://localhost:" + port)
	log.Fatal(http.Serve(ln, newMux(NewQueue(servers))))
}
