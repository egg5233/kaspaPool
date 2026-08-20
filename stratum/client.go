package stratum

import (
	"bufio"
	"context"
	"encoding/json"
	"math/big"
	"net"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/egg5233/kaspool/bans"
	"github.com/egg5233/kaspool/config"
	"github.com/egg5233/kaspool/daemons"
	"github.com/egg5233/kaspool/jobs"
	"github.com/egg5233/kaspool/vardiff"
)

// maxLineBytes bounds a single stratum request line. The read buffer is
// sized to it, so a client streaming bytes without a newline hits
// bufio.ErrBufferFull instead of growing an allocation without limit.
const maxLineBytes = 10240

// readIdleTimeout is the per-read socket deadline. It is longer than the
// inactivity timeout enforced by processChannel, so it only fires for
// connections that are effectively dead.
const readIdleTimeout = 15 * time.Minute

// writeTimeout is the per-message socket write deadline. Without it a peer
// that stops reading would block the send loop forever while it holds the
// write lock, which in turn would wedge the disconnect path.
const writeTimeout = 30 * time.Second

type Client struct {
	//Shared
	BanningManager *bans.BanningManager
	JobManager     *jobs.JobManager
	nonceManager   *NonceManager
	Options        *config.Options
	VarDiff        *vardiff.VarDiff

	//Basic info
	IsAuthorized       atomic.Bool
	ExtraNonce1        string
	ExtraNonce1_1      string
	ExtraNonce1_2      string
	ExtraNonce1_3      string
	PendingDifficulty  float64
	CurrentDifficulty  *daemons.KaspaDiff
	PreviousDifficulty *daemons.KaspaDiff
	DisableCommonLog   atomic.Bool
	EnableSpecialLog   atomic.Bool

	// miner info. workerName and software are read from other goroutines
	// (reset matching, close logging), so access goes through the infoLock
	// accessors. The remaining flags are only touched by the socket
	// goroutine during the handshake.
	infoLock            sync.RWMutex
	workerName          string
	software            string
	SOLO                bool
	UsingBigJob         bool
	IsAsic              bool
	IsWindminer         bool
	IsAntMiner          bool
	IsAntMinerKeepAlive bool
	IsIbelink           bool
	IsGoldShell         bool
	FourExNonces        bool
	convertAddress      bool

	//Ip info
	RemoteAddress net.Addr
	ConnectTo     int
	Socket        net.Conn
	SocketBufIO   *bufio.ReadWriter

	//Counters
	Shares  *Shares
	Submits []string

	//Status
	disconnecting   atomic.Bool
	ConnectedTime   time.Time
	lastActivity    atomic.Int64 // unix seconds
	AsicLastJobTime time.Time
	LastDuplicate   time.Time

	//Event
	WriteLock       sync.Mutex
	ShareLock       sync.RWMutex
	onceDissconnect sync.Once

	//Broker source
	jobBroker    *Broker[daemons.JsonRpc]
	bigJobBroker *Broker[daemons.JsonRpc]
	resetBroker  *Broker[string]

	//Joined broker. joinedJobBroker/subscribedJobBroker are set under
	//WriteLock when the client authorizes and read under the same lock on
	//disconnect.
	joinedJobBroker     chan daemons.JsonRpc
	subscribedJobBroker *Broker[daemons.JsonRpc]
	joinedResetBroker   chan string

	jsonCh chan daemons.JsonRpc
	ctx    context.Context
	cancel context.CancelFunc
}

var maxTarget = big.NewFloat(0xFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFF)

func NewStratumClient(remoteAddress net.Addr, socket net.Conn, options *config.Options, jm *jobs.JobManager, bm *bans.BanningManager, ExtraNonce1 string,
	jobBroker *Broker[daemons.JsonRpc],
	bigJobBroker *Broker[daemons.JsonRpc],
	resetBroker *Broker[string],
	nonceManager *NonceManager) *Client {
	port := socket.LocalAddr().(*net.TCPAddr).Port
	portOptions := options.Ports[port]
	if portOptions == nil {
		portOptions = &config.PortOptions{}
	}
	c := &Client{
		ConnectedTime:      time.Now(),
		PendingDifficulty:  0,
		CurrentDifficulty:  daemons.NewKaspaDiff(),
		PreviousDifficulty: daemons.NewKaspaDiff(),
		Options:            options,
		RemoteAddress:      remoteAddress,
		ConnectTo:          port,
		Socket:             socket,
		SocketBufIO:        bufio.NewReadWriter(bufio.NewReaderSize(socket, maxLineBytes), bufio.NewWriter(socket)),
		LastDuplicate:      time.Now(),
		Shares:             &Shares{},
		ExtraNonce1:        ExtraNonce1,
		VarDiff:            vardiff.NewVarDiff(portOptions.VarDiff),
		JobManager:         jm,
		BanningManager:     bm,
		SOLO:               portOptions.SOLO,
		IsAsic:             portOptions.IsAsic,
		Submits:            make([]string, 0),
		jobBroker:          jobBroker,
		bigJobBroker:       bigJobBroker,
		resetBroker:        resetBroker,
		nonceManager:       nonceManager,
		jsonCh:             make(chan daemons.JsonRpc),
	}
	c.touchActivity()
	return c
}

func (sc *Client) Init(options *config.Options) {
	sc.ctx, sc.cancel = context.WithCancel(context.Background())
	// Subscribe before the goroutines start so joinedResetBroker is never
	// written concurrently with a disconnect.
	sc.joinedResetBroker = sc.resetBroker.Subscribe()
	go sc.SetupSocket()
	go sc.sendCh()
	go sc.processChannel()
	go sc.mustAuth()
}

// WorkerName returns the authorized worker name ("wallet.rig").
func (sc *Client) WorkerName() string {
	sc.infoLock.RLock()
	defer sc.infoLock.RUnlock()
	return sc.workerName
}

func (sc *Client) setWorkerName(name string) {
	sc.infoLock.Lock()
	sc.workerName = name
	sc.infoLock.Unlock()
}

// Software returns the miner software banner from mining.subscribe.
func (sc *Client) Software() string {
	sc.infoLock.RLock()
	defer sc.infoLock.RUnlock()
	return sc.software
}

func (sc *Client) setSoftware(software string) {
	sc.infoLock.Lock()
	sc.software = software
	sc.infoLock.Unlock()
}

func (sc *Client) touchActivity() {
	sc.lastActivity.Store(time.Now().Unix())
}

func (sc *Client) isDisconnecting() bool {
	return sc.disconnecting.Load()
}

// send delivers one message to the socket writer. It returns false without
// blocking forever when the client is being torn down.
func (sc *Client) send(v daemons.JsonRpc) bool {
	select {
	case sc.jsonCh <- v:
		return true
	case <-sc.ctx.Done():
		return false
	}
}

// applyLogOverrides looks up the per-wallet logging overrides that operators
// maintain in Redis (fetched periodically by the job manager).
func (sc *Client) applyLogOverrides() {
	wallet := strings.Split(sc.WorkerName(), ".")[0]
	disableCommon, enableSpecial := sc.JobManager.LogOverrides(wallet)
	sc.DisableCommonLog.Store(disableCommon)
	sc.EnableSpecialLog.Store(enableSpecial)
}

// subscribeJobBroker joins the job broker matching the miner's dialect.
// It is a no-op when the client is already tearing down.
func (sc *Client) subscribeJobBroker() bool {
	var broker *Broker[daemons.JsonRpc]
	if sc.IsAntMiner {
		broker = sc.jobBroker
	} else if sc.IsAsic || sc.UsingBigJob || sc.IsWindminer || sc.IsIbelink || sc.IsGoldShell {
		broker = sc.bigJobBroker
	} else {
		broker = sc.jobBroker
	}

	sc.WriteLock.Lock()
	defer sc.WriteLock.Unlock()
	if sc.isDisconnecting() {
		return false
	}
	sc.subscribedJobBroker = broker
	sc.joinedJobBroker = broker.Subscribe()
	return true
}

// pullJob forwards new jobs from the subscribed broker to the send loop,
// rate-limited per miner type.
func (sc *Client) pullJob() {
	ch := sc.joinedJobBroker
	for {
		select {
		case val := <-ch:
			intervalBetweenJobs := 1.0
			if sc.IsAntMinerKeepAlive {
				intervalBetweenJobs = 10
			}
			if time.Since(sc.AsicLastJobTime).Seconds() > intervalBetweenJobs {
				sc.AsicLastJobTime = time.Now()
				if !sc.isDisconnecting() {
					sc.send(val)
				}
			}
		case <-sc.ctx.Done():
			return
		}
	}
}

// sendCh serializes every outbound message onto the socket.
func (sc *Client) sendCh() {
	for {
		select {
		case <-sc.ctx.Done():
			return
		case v := <-sc.jsonCh:
			message := append(v.Json(), '\n')
			sc.WriteLock.Lock()
			if sc.isDisconnecting() {
				sc.WriteLock.Unlock()
				return
			}
			sc.Socket.SetWriteDeadline(time.Now().Add(writeTimeout))
			if _, err := sc.SocketBufIO.Write(message); err != nil {
				sc.WriteLock.Unlock()
				sc.disconnect("SendFailed")
				return
			}
			if err := sc.SocketBufIO.Flush(); err != nil {
				sc.WriteLock.Unlock()
				sc.disconnect("FlushFailed")
				return
			}
			sc.WriteLock.Unlock()
		}
	}
}

// processChannel watches for reset broadcasts and inactivity timeouts.
func (sc *Client) processChannel() {
	ticker := time.NewTicker(60 * time.Second)
	defer ticker.Stop()
	for {
		select {
		case target := <-sc.joinedResetBroker:
			switch {
			case strings.Contains(sc.WorkerName(), target):
				sc.disconnect("ResetTargetA")
				return
			case sc.RemoteAddress.String() == target:
				sc.disconnect("ResetTargetB")
				return
			case target == "all":
				sc.disconnect("ResetAll")
				return
			}
		case <-ticker.C:
			if time.Now().Unix()-sc.lastActivity.Load() > 720 {
				sc.disconnect("Timeout")
				return
			}
		case <-sc.ctx.Done():
			return
		}
	}
}

func (sc *Client) HandleMessage(message *daemons.JsonRpcRequest) {
	switch message.Method {
	case "mining.subscribe":
		sc.HandleSubscribe(message)
	case "mining.authorize":
		sc.HandleAuthorize(message)
	case "mining.submit":
		sc.touchActivity()
		sc.IsAntMinerKeepAlive = false
		sc.HandleSubmit(message)
	}
}

// mustAuth bans and drops clients that connect but never authorize.
func (sc *Client) mustAuth() {
	select {
	case <-time.After(15 * time.Second):
	case <-sc.ctx.Done():
		return
	}
	if !sc.isDisconnecting() && !sc.IsAuthorized.Load() {
		// Use the stored remote address: behind a PROXY-protocol load
		// balancer, Socket.RemoteAddr() is the balancer itself, and flagging
		// that address would eventually ban every forwarded miner at once.
		addr := sc.RemoteAddress.String()
		if host, _, err := net.SplitHostPort(addr); err == nil {
			addr = host
		}
		sc.BanningManager.AddSusAct(addr, "")
		sc.disconnect("AuthTimeout")
	}
}

// disconnect tears the client down exactly once; safe to call from any
// goroutine and from multiple failure paths.
func (sc *Client) disconnect(reason string) {
	sc.disconnecting.Store(true)
	sc.cancel()
	sc.removeSelf(reason)
}

func (sc *Client) removeSelf(reason string) {
	sc.onceDissconnect.Do(func() {
		sc.nonceManager.pushNonceFirst(sc.ExtraNonce1)
		sc.WriteLock.Lock()
		defer sc.WriteLock.Unlock()

		software := sc.Software()
		if software == "" {
			software = "NoSoftware"
		}
		workerName := sc.WorkerName()
		if workerName == "" {
			workerName = "NoWorkerName"
		}
		if !sc.DisableCommonLog.Load() {
			log.Info("Close:", reason, " ", software, " ", workerName, " ", sc.RemoteAddress, " ", sc.ConnectTo, " nonce left:", sc.nonceManager.available())
		}

		if sc.joinedResetBroker != nil {
			// Never close a subscribed channel: the broker may still be
			// about to send on it. Unsubscribing is enough; the channel is
			// garbage-collected once both sides drop it.
			sc.resetBroker.Unsubscribe(sc.joinedResetBroker)
		}
		if sc.joinedJobBroker != nil && sc.subscribedJobBroker != nil {
			sc.subscribedJobBroker.Unsubscribe(sc.joinedJobBroker)
		}
		sc.Socket.Close()
	})
}

// SetupSocket is the read loop: one JSON-RPC request per line. Requests are
// handled synchronously so all per-client state is owned by this goroutine.
func (sc *Client) SetupSocket() {
	for {
		select {
		case <-sc.ctx.Done():
			return
		default:
			if sc.isDisconnecting() {
				return
			}
			sc.Socket.SetReadDeadline(time.Now().Add(readIdleTimeout))
			raw, err := sc.SocketBufIO.ReadSlice('\n')
			if err == bufio.ErrBufferFull {
				// The client streamed maxLineBytes without a newline.
				addr := sc.RemoteAddress.String()
				if host, _, splitErr := net.SplitHostPort(addr); splitErr == nil {
					addr = host
				}
				sc.BanningManager.AddSusAct(addr, sc.WorkerName())
				sc.disconnect("SocketFlood")
				return
			}
			if err != nil {
				sc.disconnect("SocketReadFail")
				return
			}

			if len(raw) <= 1 {
				continue
			}

			var message daemons.JsonRpcRequest
			if err := json.Unmarshal(raw, &message); err != nil {
				sc.disconnect("UnmarshalFailed")
				return
			}
			sc.HandleMessage(&message)
		}
	}
}

func trimQuotes(s string) string {
	if len(s) >= 2 && s[0] == '"' && s[len(s)-1] == '"' {
		return s[1 : len(s)-1]
	}
	return s
}
