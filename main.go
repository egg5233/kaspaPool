package main

import (
	"flag"
	"net/http"
	_ "net/http/pprof"
	"os"
	"os/signal"
	"syscall"

	logging "github.com/ipfs/go-log/v2"

	"github.com/egg5233/kaspool/config"
	"github.com/egg5233/kaspool/pool"
)

var log = logging.Logger("main")

var logLevel = flag.String("l", "info", "log level")

func main() {
	flag.Parse()

	lvl, err := logging.LevelFromString(*logLevel)
	if err != nil {
		log.Panic(err)
	}
	logging.SetAllLoggers(lvl)

	go func() {
		// pprof endpoint for live debugging; loopback only, and no longer
		// shared with the operator API (which serves its own router).
		if err := http.ListenAndServe("localhost:6061", nil); err != nil {
			log.Warn("pprof server: ", err)
		}
	}()

	configFileName := os.Getenv("APP_CONF")
	if flag.NArg() > 0 {
		configFileName = flag.Arg(0)
	}

	conf, err := config.LoadFile(configFileName)
	if err != nil {
		log.Panic(err)
	}

	p, err := pool.NewPool(conf)
	if err != nil {
		log.Panic(err)
	}
	p.Init()

	// Run until asked to stop, then shut down gracefully: stop accepting
	// connections, disconnect miners, and flush pending shares.
	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, os.Interrupt, syscall.SIGTERM)
	sig := <-sigCh
	log.Warn("received ", sig, ", shutting down")
	p.Shutdown()
}
