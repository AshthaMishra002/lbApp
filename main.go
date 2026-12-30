package main

import (
	_ "embed"
	"fmt"
	"log"
	"net"
	"net/http"
	"net/http/httputil"
	"net/url"
	"os"
	"sync"
)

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

// Queue holds the healthy servers in round-robin order.
type Queue struct {
	mu      sync.Mutex
	servers []*Server
}

// Add puts a server at the back of the queue and marks it healthy.
func (q *Queue) Add(s *Server) {
	q.mu.Lock()
	defer q.mu.Unlock()
	s.Healthy = true
	q.servers = append(q.servers, s)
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
	return s
}

// proxyHandler forwards each request to the next server in the queue.
func proxyHandler(q *Queue) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		s := q.Next() // the lock is already released when Next returns
		if s == nil {
			http.Error(w, "no healthy servers", http.StatusServiceUnavailable)
			return
		}
		proxy := &httputil.ReverseProxy{
			Rewrite: func(pr *httputil.ProxyRequest) {
				pr.SetURL(s.URL)
				pr.SetXForwarded()
			},
		}
		proxy.ServeHTTP(w, r)
	})
}

// newMux wires up the public routes.
func newMux(q *Queue) *http.ServeMux {
	mux := http.NewServeMux()
	mux.Handle("/proxy/", http.StripPrefix("/proxy", proxyHandler(q)))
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
func startBackend(id string, port int) (*Server, error) {
	addr := fmt.Sprintf("127.0.0.1:%d", port)
	ln, err := net.Listen("tcp", addr)
	if err != nil {
		return nil, err
	}
	handler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		fmt.Fprintln(w, id)
	})
	go func() {
		log.Fatalf("backend %s stopped: %v", id, http.Serve(ln, handler))
	}()
	return &Server{ID: id, URL: &url.URL{Scheme: "http", Host: addr}}, nil
}

func main() {
	q := &Queue{}
	for i := 1; i <= 3; i++ {
		s, err := startBackend(fmt.Sprintf("server-%d", i), 9000+i)
		if err != nil {
			log.Fatal(err)
		}
		q.Add(s)
	}

	port := os.Getenv("PORT")
	if port == "" {
		port = "8080"
	}
	log.Fatal(http.ListenAndServe(":"+port, newMux(q)))
}
