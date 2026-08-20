package stratum

import (
	"crypto/tls"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"strconv"
	"sync"
	"time"

	logging "github.com/ipfs/go-log/v2"
	"github.com/kaspanet/kaspad/app/appmessage"

	"github.com/egg5233/kaspool/bans"
	"github.com/egg5233/kaspool/config"
	"github.com/egg5233/kaspool/daemons"
	"github.com/egg5233/kaspool/jobs"
	"github.com/egg5233/kaspool/utils"
)

var log = logging.Logger("stratum")

type Server struct {
	Options *config.Options

	JobManager *jobs.JobManager

	jobBroker    *Broker[daemons.JsonRpc]
	bigJobBroker *Broker[daemons.JsonRpc]
	resetBroker  *Broker[string]

	BanningManager *bans.BanningManager

	nonceManager   *NonceManager
	DaemonManagers []*daemons.KaspaApi
	lastNotify     time.Time

	listenersLock sync.Mutex
	listeners     []*net.TCPListener
}

func NewStratumServer(options *config.Options, jm *jobs.JobManager, bm *bans.BanningManager, nonces []string, dms []*daemons.KaspaApi) *Server {
	return &Server{
		Options:        options,
		BanningManager: bm,
		lastNotify:     time.Now(),
		JobManager:     jm,
		jobBroker:      NewBroker[daemons.JsonRpc](),
		bigJobBroker:   NewBroker[daemons.JsonRpc](),
		resetBroker:    NewBroker[string](),
		nonceManager:   newNonceManager(nonces),
		DaemonManagers: dms,
	}
}

func (ss *Server) Init() (portStarted []int) {
	go ss.SetupBlockPolling()
	if ss.Options.Banning != nil {
		ss.BanningManager.Init()
	}

	for port, options := range ss.Options.Ports {
		// Load the TLS certificate once per port instead of on every
		// connection; config.Validate() has already checked it loads.
		var tlsConfig *tls.Config
		if options.TLS != nil {
			var err error
			tlsConfig, err = options.TLS.ToTLSConfig()
			if err != nil {
				log.Error("port ", port, ": ", err)
				continue
			}
		}

		addr, err := net.ResolveTCPAddr("tcp", ":"+strconv.Itoa(port))
		if err != nil {
			log.Error("port ", port, ": ", err)
			continue
		}
		tcpServer, err := net.ListenTCP("tcp", addr)
		if err != nil {
			log.Error(err)
			continue
		}
		ss.listenersLock.Lock()
		ss.listeners = append(ss.listeners, tcpServer)
		ss.listenersLock.Unlock()

		go ss.acceptLoop(tcpServer, options, tlsConfig)

		portStarted = append(portStarted, port)
	}

	if len(portStarted) == 0 {
		log.Panic("No port listened")
	}
	go ss.jobBroker.Start()
	go ss.bigJobBroker.Start()
	go ss.resetBroker.Start()
	return portStarted
}

func (ss *Server) acceptLoop(tcpServer *net.TCPListener, options *config.PortOptions, tlsConfig *tls.Config) {
	for {
		conn, err := tcpServer.AcceptTCP()
		if err != nil {
			if errors.Is(err, net.ErrClosed) {
				return
			}
			// Transient accept failure; back off instead of spinning.
			time.Sleep(50 * time.Millisecond)
			continue
		}
		go ss.HandleNewClient(conn, options, tlsConfig)
	}
}

// Shutdown stops accepting new connections and asks every connected miner
// to disconnect.
func (ss *Server) Shutdown() {
	ss.listenersLock.Lock()
	for _, l := range ss.listeners {
		l.Close()
	}
	ss.listeners = nil
	ss.listenersLock.Unlock()
	ss.resetBroker.Publish("all")
}

// HandleNewClient converts the conn to an underlying client instance and
// starts serving it.
func (ss *Server) HandleNewClient(socket *net.TCPConn, options *config.PortOptions, tlsConfig *tls.Config) {
	dropConn := func() {
		socket.SetLinger(0)
		socket.Close()
	}

	if host, _, err := net.SplitHostPort(socket.RemoteAddr().String()); err == nil {
		if ss.BanningManager.CheckBan(host) {
			dropConn()
			return
		}
	}

	listener := &SplitListener{
		config:        tlsConfig,
		proxyProtocol: options.ProxyProtocol,
	}
	c, clientOriginalAddr, err := listener.ConvertConn(socket)
	if err != nil {
		dropConn()
		return
	}
	nonce, ok := ss.nonceManager.popNonce()
	if !ok {
		log.Warn("extranonce pool exhausted, rejecting ", socket.RemoteAddr())
		dropConn()
		return
	}
	remoteAddr := c.RemoteAddr()
	if clientOriginalAddr != nil {
		remoteAddr = clientOriginalAddr
		// The check at accept time only saw the load balancer's socket
		// address; now that the PROXY header named the real client, enforce
		// bans against that address too.
		if host, _, err := net.SplitHostPort(remoteAddr.String()); err == nil {
			if ss.BanningManager.CheckBan(host) {
				ss.nonceManager.pushNonceFirst(nonce)
				dropConn()
				return
			}
		}
	}
	client := NewStratumClient(remoteAddr, c, ss.Options, ss.JobManager, ss.BanningManager, nonce, ss.jobBroker, ss.bigJobBroker, ss.resetBroker, ss.nonceManager)
	client.Init(ss.Options)
}

// BroadcastCurrentMiningJob publishes a new job to both broker flavors:
// the compact header form for GPU miners and the big-job form for ASICs.
func (ss *Server) BroadcastCurrentMiningJob(inputJob jobs.Job) {
	go func() {
		asicJob := jobs.GenerateAsicJobParams(inputJob.Header, uint64(inputJob.GetBlockTemplate.Block.Header.Timestamp))
		asicParams := make([]json.RawMessage, 2)
		asicParams[0] = utils.Jsonify(fmt.Sprintf("%08x", inputJob.JobId))
		asicParams[1] = utils.Jsonify(asicJob)

		ss.bigJobBroker.Publish(&daemons.JsonRpcRequest{
			Id:      nil,
			Version: "2.0",
			Method:  "mining.notify",
			Params:  asicParams,
		})
	}()

	go func() {
		antJob := jobs.GenerateAntJobHeader(inputJob.Header)
		antparams := make([]json.RawMessage, 3)
		antparams[0] = utils.Jsonify(fmt.Sprintf("%08x", inputJob.JobId))
		antparams[1] = utils.Jsonify(antJob)
		antparams[2] = utils.Jsonify(inputJob.GetBlockTemplate.Block.Header.Timestamp)

		ss.jobBroker.Publish(&daemons.JsonRpcRequest{
			Id:     nil,
			Method: "mining.notify",
			Params: antparams,
		})
	}()
}

func (ss *Server) ResetTarget(target string) {
	go ss.resetBroker.Publish(target)
}

// Reset disconnects every miner and exits; the process supervisor is
// expected to restart the pool with a clean state.
func (ss *Server) Reset() {
	ss.bigJobBroker.Stop()
	ss.jobBroker.Stop()
	ss.resetBroker.Publish("all")
	time.Sleep(1 * time.Second)
	log.Fatal("reset requested, exiting for supervisor restart")
}

// SetupBlockPolling keeps miners supplied with fresh work. It subscribes
// to new-block-template notifications from a primary daemon (plus a backup
// that only counts while the primary is fully down) and also polls on a
// timer in case notifications stop arriving.
func (ss *Server) SetupBlockPolling() {
	primary, backup := ss.pickNotificationDaemons()

	// Each notification carries the index of the daemon it came from.
	templateReady := make(chan int)
	ss.subscribeTemplateNotifications(primary, templateReady)
	if backup != primary {
		ss.subscribeTemplateNotifications(backup, templateReady)
	}

	pollingInterval := time.Duration(ss.Options.BlockRefreshInterval) * time.Millisecond
	ticker := time.NewTicker(pollingInterval)
	defer ticker.Stop()

	for {
		select {
		case dmIndex := <-templateReady:
			switch {
			case dmIndex == primary:
				ss.pullBlock(primary, "notify")
			case ss.daemonDown(primary):
				ss.pullBlock(backup, "backup")
			default:
				continue // ignore the backup while the primary is alive
			}
			ticker.Reset(pollingInterval)
		case <-ticker.C: // no notifications for a while: poll manually
			ss.pullBlock(ss.refreshSource(primary, backup), "refresh")
		}
	}
}

// pickNotificationDaemons chooses the first two connected daemons as the
// notification sources. The pool pauses before starting the stratum
// server, so connections are normally established by now; with fewer than
// two connected the choice degrades gracefully (both roles on one daemon,
// or config order if none are up yet).
func (ss *Server) pickNotificationDaemons() (primary, backup int) {
	connected := make([]int, 0, len(ss.DaemonManagers))
	for i, dm := range ss.DaemonManagers {
		if dm.IsConnected.Load() {
			connected = append(connected, i)
		}
	}
	switch len(connected) {
	case 0:
		return 0, 0
	case 1:
		return connected[0], connected[0]
	default:
		return connected[0], connected[1]
	}
}

// subscribeTemplateNotifications registers for template pushes from one
// daemon and re-registers whenever it reconnects.
func (ss *Server) subscribeTemplateNotifications(dmIndex int, templateReady chan<- int) {
	dm := ss.DaemonManagers[dmIndex]
	register := func() {
		client := dm.Client()
		if client == nil {
			return
		}
		client.RegisterForNewBlockTemplateNotifications(func(_ *appmessage.NewBlockTemplateNotificationMessage) {
			templateReady <- dmIndex
		})
		dm.IsRegistered.Store(true)
	}
	register()
	dm.SetReconnectedHandler(register)
}

// daemonDown reports whether a daemon is completely unusable: no
// connection, not synced, and its notification registration lost.
func (ss *Server) daemonDown(dmIndex int) bool {
	dm := ss.DaemonManagers[dmIndex]
	return !dm.IsConnected.Load() && !dm.IsSynced.Load() && !dm.IsRegistered.Load()
}

// refreshSource picks the daemon a timer-driven poll should start from:
// the primary when synced, else the backup, else daemon 0 so pullBlock
// walks the whole list.
func (ss *Server) refreshSource(primary, backup int) int {
	if ss.DaemonManagers[primary].IsSynced.Load() {
		return primary
	}
	if ss.DaemonManagers[backup].IsSynced.Load() {
		return backup
	}
	return 0
}

// pullBlock requests a fresh block template, starting at startDMIndex and
// walking the remaining daemons until a synced one answers. Rate-limited
// to one pull per second; only called from the SetupBlockPolling
// goroutine.
func (ss *Server) pullBlock(startDMIndex int, reason string) {
	if time.Since(ss.lastNotify) < time.Second {
		return
	}
	ss.lastNotify = time.Now()

	templateAddress := ss.templateAddress()
	for dmIndex := startDMIndex; dmIndex < len(ss.DaemonManagers); dmIndex++ {
		template, err := ss.DaemonManagers[dmIndex].GetBlockTemplate(templateAddress, ss.Options.ServerID)
		if err != nil || template == nil || !template.IsSynced {
			log.Warn("dm", dmIndex, " error or nil")
			continue
		}
		job := ss.JobManager.ProcessTemplate(*template, dmIndex, reason)
		if job.JobId != 0 {
			go ss.BroadcastCurrentMiningJob(job)
		}
		return
	}
}

// templateAddress returns the payout address to request templates with.
// When jobs have stagnated past SwitchJobInterval, the alternate address
// is used, which forces the daemon to build a genuinely new template.
func (ss *Server) templateAddress() string {
	addresses := ss.Options.TemplateAddresses
	if len(addresses) > 1 && time.Since(ss.JobManager.LastJobTime).Seconds() > ss.JobManager.GetSwitchJobInterval() {
		if ss.JobManager.ProcessTemplateLog.Load() {
			log.Warn("jobs stagnant, switching to alternate template address")
		}
		return addresses[1]
	}
	return addresses[0]
}
