package pool

import (
	"context"
	"encoding/json"
	"fmt"
	"math/rand"
	"net/http"
	"strconv"
	"time"

	"github.com/gorilla/mux"
	logging "github.com/ipfs/go-log/v2"

	"github.com/egg5233/kaspool/api"
	"github.com/egg5233/kaspool/bans"
	"github.com/egg5233/kaspool/config"
	"github.com/egg5233/kaspool/daemons"
	"github.com/egg5233/kaspool/jobs"
	"github.com/egg5233/kaspool/storage"
	"github.com/egg5233/kaspool/stratum"
)

var log = logging.Logger("pool")

type Pool struct {
	DaemonManagers []*daemons.KaspaApi
	JobManager     *jobs.JobManager

	StratumServer *stratum.Server

	Options       *config.Options
	Magnitude     uint64
	CoinPrecision int
	APIServer     *api.Server
	Storage       *storage.DB

	// cancel stops the background loops (network stats, job-manager Redis
	// polling) during shutdown.
	cancel context.CancelFunc
}

func NewPool(options *config.Options) (*Pool, error) {
	ctx, cancel := context.WithCancel(context.Background())
	dms := newDaemonManagers(options.Daemons)

	var magnitude int64 = 100000000 //sat

	db, err := storage.NewStorage(options.Coin.Name, options.Storage, options.TemplateAddresses[0], options.ServerID)
	if err != nil {
		cancel()
		return nil, fmt.Errorf("storage: %w", err)
	}
	go db.StartNetworkStatsLoop(ctx, dms)

	jm := jobs.NewJobManager(options, dms, db)
	go jm.FetchDB(ctx)
	bm := bans.NewBanningManager(options.Banning, options.Storage)
	ss := stratum.NewStratumServer(options, jm, bm, options.Nonces, dms)
	s := api.NewAPIServer(options, bm)

	s.RegisterFunc("/resetKaspaPool", func(w http.ResponseWriter, r *http.Request) {
		if api.IsLoopbackRequest(r) {
			ss.Reset()
		} else {
			http.Error(w, "forbidden", http.StatusForbidden)
		}
	})

	s.RegisterFunc("/reset/{target}", func(w http.ResponseWriter, r *http.Request) {
		if api.IsLoopbackRequest(r) {
			vars := mux.Vars(r)
			target := vars["target"]
			ss.ResetTarget(target)
		} else {
			http.Error(w, "forbidden", http.StatusForbidden)
		}
	})

	// Health check: healthy only when work can be produced (a connected,
	// synced daemon) AND accounting can be trusted (Redis reachable, share
	// queue not saturated). A pool that accepts shares it cannot credit
	// must fall out of the load balancer just like one that cannot hand
	// out jobs.
	s.RegisterFunc("/hb", func(w http.ResponseWriter, r *http.Request) {
		if !anyDaemonReady(dms) {
			http.Error(w, "no synced daemon", http.StatusServiceUnavailable)
			return
		}
		if health := db.Health(r.Context()); !health.Healthy() {
			reason := "share accounting unhealthy"
			if !health.RedisOK {
				reason = "redis unreachable: " + health.RedisError
			}
			http.Error(w, reason, http.StatusServiceUnavailable)
			return
		}
		w.WriteHeader(http.StatusOK)
	})

	// Detailed health for operators/monitoring: daemon states plus the
	// storage pipeline counters (queue depth, dropped shares, failed
	// writes).
	s.RegisterFunc("/health", func(w http.ResponseWriter, r *http.Request) {
		type daemonStatus struct {
			Index     int  `json:"index"`
			Connected bool `json:"connected"`
			Synced    bool `json:"synced"`
		}
		status := struct {
			Daemons []daemonStatus       `json:"daemons"`
			Storage storage.HealthStatus `json:"storage"`
			Healthy bool                 `json:"healthy"`
		}{}
		for i, dm := range dms {
			status.Daemons = append(status.Daemons, daemonStatus{
				Index:     i,
				Connected: dm.IsConnected.Load(),
				Synced:    dm.IsSynced.Load(),
			})
		}
		status.Storage = db.Health(r.Context())
		status.Healthy = anyDaemonReady(dms) && status.Storage.Healthy()

		w.Header().Set("Content-Type", "application/json")
		if !status.Healthy {
			w.WriteHeader(http.StatusServiceUnavailable)
		}
		json.NewEncoder(w).Encode(status)
	})

	rand.Shuffle(len(options.Nonces), func(i, j int) { options.Nonces[i], options.Nonces[j] = options.Nonces[j], options.Nonces[i] })
	log.Info("nonces:", len(options.Nonces))

	return &Pool{
		Options:        options,
		DaemonManagers: dms,
		JobManager:     jm,
		APIServer:      s,
		Storage:        db,

		StratumServer: ss,
		Magnitude:     uint64(magnitude),
		CoinPrecision: len(strconv.FormatUint(uint64(magnitude), 10)) - 1,
		cancel:        cancel,
	}, nil
}

func anyDaemonReady(dms []*daemons.KaspaApi) bool {
	for _, dm := range dms {
		if dm.IsConnected.Load() && dm.IsSynced.Load() {
			return true
		}
	}
	return false
}

// newDaemonManagers connects to every configured node. A manager that fails
// to connect still occupies its slot so daemon indexes stay stable, keeps
// retrying in the background, and — unlike before — gets the same
// disconnect/error handlers installed once its connection comes up, so a
// daemon that was down at startup recovers into the normal lifecycle.
func newDaemonManagers(daemonOptions []*config.DaemonOptions) []*daemons.KaspaApi {
	dms := make([]*daemons.KaspaApi, 0, len(daemonOptions))
	for i, opt := range daemonOptions {
		name := fmt.Sprintf("daemon %d", i)
		dm, err := daemons.NewKaspaAPI(opt.Addr(), "1000", i)
		if err != nil {
			log.Error(name, " error: ", err)
		}
		// Handlers are registered before the sync loop starts; the manager
		// stores them and installs them on whichever connection it holds
		// now or establishes later.
		dm.SetDisconnectHandler(func() {
			log.Info(name, " disconnected, trying to reconnect")
			dm.IsConnected.Store(false)
			dm.IsSynced.Store(false)
			dm.IsRegistered.Store(false)
			dm.Reconnect()
		})
		dm.SetErrorHandler(func(err error) {
			log.Info(name, " error: ", err)
		})
		go dm.CheckForSync()
		dms = append(dms, dm)
	}
	return dms
}

// Init gives the daemon connections a moment to establish, then starts the
// stratum listeners and the HTTP API.
func (p *Pool) Init() {
	time.Sleep(2 * time.Second)
	p.StratumServer.Init()
	p.APIServer.Serve()
}

// Shutdown stops accepting connections, disconnects miners, stops the
// background loops, and drains the storage queue — waiting for in-flight
// Redis writes, not just an empty channel.
func (p *Pool) Shutdown() {
	p.StratumServer.Shutdown()
	p.cancel()

	shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	p.APIServer.Shutdown(shutdownCtx)

	p.Storage.Shutdown(10 * time.Second)
}
