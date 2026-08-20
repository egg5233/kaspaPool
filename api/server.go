package api

import (
	"context"
	"net"
	"net/http"
	"time"

	"github.com/egg5233/kaspool/bans"
	"github.com/egg5233/kaspool/config"

	"github.com/gorilla/mux"
	logging "github.com/ipfs/go-log/v2"
)

var log = logging.Logger("api")

// Server is the operator-facing HTTP API: unbanning IPs, resetting miner
// connections, and health checks. Mutating endpoints only answer loopback
// callers, but the listener itself should still be bound to a private
// address.
type Server struct {
	*mux.Router

	apiConf        *config.APIOptions
	BanningManager *bans.BanningManager
	httpServer     *http.Server
}

func NewAPIServer(options *config.Options, bm *bans.BanningManager) *Server {
	s := &Server{
		Router: mux.NewRouter(),

		apiConf:        options.API,
		BanningManager: bm,
	}

	s.RegisterFunc("/unban/{ip}", s.unban)

	s.Use(mux.CORSMethodMiddleware(s.Router))

	return s
}

func (s *Server) RegisterFunc(path string, fn func(http.ResponseWriter, *http.Request)) {
	s.HandleFunc(path, fn)
}

func (s *Server) Serve() {
	addr := s.apiConf.Addr()
	log.Warn("API server listening on ", addr)
	// Serve the router directly: registering on Go's global mux would also
	// expose every handler other imports attach to it (net/http/pprof in
	// particular).
	s.httpServer = &http.Server{
		Addr:              addr,
		Handler:           s.Router,
		ReadHeaderTimeout: 10 * time.Second,
	}
	go func() {
		if err := s.httpServer.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			log.Error("api server: ", err)
		}
	}()
}

// Shutdown gracefully stops the HTTP server, waiting for in-flight
// requests up to the context deadline.
func (s *Server) Shutdown(ctx context.Context) {
	if s.httpServer == nil {
		return
	}
	if err := s.httpServer.Shutdown(ctx); err != nil {
		log.Warn("api server shutdown: ", err)
	}
}

func (s *Server) unban(w http.ResponseWriter, r *http.Request) {
	if !IsLoopbackRequest(r) {
		http.Error(w, "forbidden", http.StatusForbidden)
		return
	}
	vars := mux.Vars(r)
	s.BanningManager.RemoveBan(vars["ip"])
}

// IsLoopbackRequest reports whether the request arrived over a loopback
// TCP connection. It deliberately ignores X-Forwarded-For and similar
// headers: any client can set those.
func IsLoopbackRequest(r *http.Request) bool {
	host, _, err := net.SplitHostPort(r.RemoteAddr)
	if err != nil {
		return false
	}
	ip := net.ParseIP(host)
	return ip != nil && ip.IsLoopback()
}
