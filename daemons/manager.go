package daemons

import (
	"context"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	"github.com/kaspanet/kaspad/app/appmessage"
	"github.com/kaspanet/kaspad/domain/consensus/model/externalapi"
	"github.com/kaspanet/kaspad/infrastructure/network/rpcclient"
	"github.com/pkg/errors"

	logging "github.com/ipfs/go-log/v2"
)

type KaspaApi struct {
	address       string
	blockWaitTime string

	// kaspad is replaced by the initial-connect retry loop and Reconnect
	// while being read from every submit/template path, hence the atomic
	// pointer. It is nil until the first successful connect.
	kaspad atomic.Pointer[rpcclient.RPCClient]

	// Status flags are written by the CheckForSync goroutine and read from
	// many others, hence atomics.
	IsConnected  atomic.Bool
	IsSynced     atomic.Bool
	IsRegistered atomic.Bool

	Index int

	// handlersLock guards the callbacks: they are installed by the pool and
	// the stratum server after construction, and read whenever a client is
	// (re)created or reconnects.
	handlersLock       sync.Mutex
	disconnectHandler  func()
	errorHandler       func(err error)
	reconnectedHandler func()
}

var log = logging.Logger("kasapi")

const reconnectRetryDelay = 2 * time.Second

// NewKaspaAPI returns a manager for one kaspad node. When the initial
// connection fails the manager still functions: a background loop keeps
// retrying, and handlers registered in the meantime are installed as soon as
// a connection is established.
func NewKaspaAPI(address string, blockWaitTime string, index int) (*KaspaApi, error) {
	kasapi := &KaspaApi{address: address, blockWaitTime: blockWaitTime, Index: index}
	client, err := rpcclient.NewRPCClient(address)
	if err != nil {
		log.Warn("daemon down:", index)
		go kasapi.retryInitialConnect()
		return kasapi, err
	}

	client.SetTimeout(2 * time.Second)
	kasapi.setClient(client)
	kasapi.IsConnected.Store(true)
	return kasapi, nil
}

func (ks *KaspaApi) retryInitialConnect() {
	for {
		log.Info("retry init dm:", ks.Index)
		client, err := rpcclient.NewRPCClient(ks.address)
		if err == nil {
			log.Warn("reinit ok dm:", ks.Index)
			client.SetTimeout(2 * time.Second)
			// Only publish the client: CheckForSync owns IsConnected and,
			// on seeing the connection come up, runs the full reconnect
			// path (handler install + reconnected callback), so template
			// notifications get registered for a daemon that was down at
			// boot.
			ks.setClient(client)
			return
		}
		time.Sleep(reconnectRetryDelay)
	}
}

// client returns the current RPC client, or nil while disconnected.
func (ks *KaspaApi) client() *rpcclient.RPCClient {
	return ks.kaspad.Load()
}

// Client exposes the current RPC client for callers outside the package
// (may be nil while disconnected).
func (ks *KaspaApi) Client() *rpcclient.RPCClient {
	return ks.client()
}

// setClient publishes a new RPC client and installs the currently
// registered handlers on it.
func (ks *KaspaApi) setClient(client *rpcclient.RPCClient) {
	ks.kaspad.Store(client)
	ks.installHandlers(client)
}

func (ks *KaspaApi) installHandlers(client *rpcclient.RPCClient) {
	if client == nil {
		return
	}
	ks.handlersLock.Lock()
	disconnect, onError := ks.disconnectHandler, ks.errorHandler
	ks.handlersLock.Unlock()
	if disconnect != nil {
		client.SetOnDisconnectedHandler(disconnect)
	}
	if onError != nil {
		client.SetOnErrorHandler(onError)
	}
}

// SetDisconnectHandler registers the disconnect callback. Unlike before, it
// is safe to call while the daemon is still down: the handler is stored and
// installed once a connection exists.
func (ks *KaspaApi) SetDisconnectHandler(handler func()) {
	ks.handlersLock.Lock()
	ks.disconnectHandler = handler
	ks.handlersLock.Unlock()
	if client := ks.client(); client != nil {
		client.SetOnDisconnectedHandler(handler)
	}
}

func (ks *KaspaApi) SetErrorHandler(handler func(err error)) {
	ks.handlersLock.Lock()
	ks.errorHandler = handler
	ks.handlersLock.Unlock()
	if client := ks.client(); client != nil {
		client.SetOnErrorHandler(handler)
	}
}

func (ks *KaspaApi) SetReconnectedHandler(handler func()) {
	ks.handlersLock.Lock()
	ks.reconnectedHandler = handler
	ks.handlersLock.Unlock()
}

func (ks *KaspaApi) onReconnected() {
	ks.handlersLock.Lock()
	handler := ks.reconnectedHandler
	ks.handlersLock.Unlock()
	if handler != nil {
		handler()
	}
}

func (ks *KaspaApi) Start(ctx context.Context, blockCb func()) {
	go ks.startBlockTemplateListener(ctx, blockCb)
}

func (ks *KaspaApi) Reconnect() error {
	if client := ks.client(); client != nil {
		return client.Reconnect()
	}

	client, err := rpcclient.NewRPCClient(ks.address)
	if err != nil {
		log.Info("manager reconnect error")
		return err
	}
	client.SetTimeout(3 * time.Second)
	ks.setClient(client)
	return nil
}

func (s *KaspaApi) CheckForSync() {
	for {
		client := s.client()
		if client == nil {
			s.IsConnected.Store(false)
			s.IsSynced.Store(false)
			s.IsRegistered.Store(false)
			time.Sleep(reconnectRetryDelay)
			continue
		}
		clientInfo, err := client.GetInfo()
		switch {
		case err != nil:
			s.IsSynced.Store(false)
			s.IsConnected.Store(false)
			s.IsRegistered.Store(false)
		case clientInfo == nil:
			s.IsSynced.Store(false)
		case clientInfo.IsSynced:
			if !s.IsConnected.Load() {
				log.Info("dm:", s.Index, " reconnected")
				s.IsConnected.Store(true)
				s.installHandlers(client)
				s.onReconnected()
			}
			s.IsSynced.Store(true)
		default:
			s.IsSynced.Store(false)
		}
		time.Sleep(2 * time.Second)
	}
}

func (s *KaspaApi) startBlockTemplateListener(ctx context.Context, blockReadyCb func()) {

	for !s.IsConnected.Load() {
		time.Sleep(3 * time.Second)
	}

	log.Warn("ready to pull: ", s.Index)
	blockReadyChan := make(chan bool)
	client := s.client()
	if client == nil {
		log.Error("fatal: daemon not connected when starting block listener")
		return
	}
	err := client.RegisterForNewBlockTemplateNotifications(func(_ *appmessage.NewBlockTemplateNotificationMessage) {
		blockReadyChan <- true
	})
	if err != nil {
		log.Error("fatal: failed to register for block notifications from kaspa")
	}

	i, err := strconv.ParseUint(s.blockWaitTime, 10, 64)
	if err != nil {
		i = 1000
	}
	tickerTime := time.Duration(i) * time.Millisecond
	ticker := time.NewTicker(tickerTime)
	for {

		select {
		case <-ctx.Done():
			log.Warn("context cancelled, stopping block update listener")
			return
		case <-blockReadyChan:
			blockReadyCb()
			ticker.Reset(tickerTime)
		case <-ticker.C: // timeout, manually check for new blocks
			blockReadyCb()
		}
	}
}

var errNotConnected = errors.New("daemon not connected")

func (ks *KaspaApi) GetBlockTemplate(address string, gbtstring string) (*appmessage.GetBlockTemplateResponseMessage, error) {
	client := ks.client()
	if client == nil {
		return nil, errNotConnected
	}
	return client.GetBlockTemplate(address, gbtstring)
}

func (ks *KaspaApi) GetBlockDAGInfo() (*appmessage.GetBlockDAGInfoResponseMessage, error) {
	client := ks.client()
	if client == nil {
		return nil, errNotConnected
	}
	return client.GetBlockDAGInfo()
}

func (ks *KaspaApi) GetBalanceByAddressString(addressString string) (*appmessage.GetUTXOsByAddressesResponseMessage, error) {
	client := ks.client()
	if client == nil {
		return nil, errNotConnected
	}
	strArray1 := []string{addressString}
	template, err := client.GetUTXOsByAddresses(strArray1)
	if err != nil {
		return nil, errors.Wrap(err, "failed to decode client wallet address")
	}
	return template, nil
}

func (ks *KaspaApi) SubmitBlock(block *externalapi.DomainBlock) (appmessage.RejectReason, error) {
	client := ks.client()
	if client == nil {
		return appmessage.RejectReasonNone, errNotConnected
	}
	return client.SubmitBlock(block)
}
