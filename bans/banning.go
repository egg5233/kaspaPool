package bans

import (
	"context"
	"encoding/json"
	"strings"
	"sync"
	"time"

	"github.com/egg5233/kaspool/config"

	"github.com/go-redis/redis/v8"
	logging "github.com/ipfs/go-log/v2"
)

var log = logging.Logger("Banning")

type BanningManager struct {
	Options        *config.BanningOptions
	BannedIPList   map[string]*time.Time
	SusCount       map[string]int
	BanedCount     map[string]int
	SusLock        sync.RWMutex
	BanLock        sync.RWMutex
	Redis          *redis.Client
	StorageOptions *config.RedisOptions

	goodLock sync.RWMutex
	goodList map[string]map[string]float64
}

func NewBanningManager(options *config.BanningOptions, storageOption *config.RedisOptions) *BanningManager {
	return &BanningManager{
		Options:        options,
		BannedIPList:   make(map[string]*time.Time),
		SusCount:       make(map[string]int),
		BanedCount:     make(map[string]int),
		StorageOptions: storageOption,
	}
}

func (bm *BanningManager) Init() {
	if bm.Options == nil {
		return
	}
	redisOptions, err := bm.StorageOptions.ToRedisOptions()
	if err != nil {
		log.Error("banning redis config: ", err)
		return
	}
	bm.Redis = redis.NewClient(redisOptions)
	go func() {
		ticker := time.NewTicker(time.Duration(bm.Options.PurgeInterval) * time.Second)
		defer ticker.Stop()

		for {
			<-ticker.C
			bm.BanLock.Lock()
			for ip, banTime := range bm.BannedIPList {
				if time.Since(*banTime) > time.Duration(bm.Options.Time)*time.Second {
					delete(bm.BannedIPList, ip)
				}
			}
			bm.BanLock.Unlock()
		}
	}()

	// Refresh the operator-maintained whitelist hourly.
	go func() {
		for {
			ctx := context.Background()
			jsonStr, err := bm.Redis.Get(ctx, "iptable-kaspa").Result()
			if err != nil {
				log.Info("get iptables err:", err)
			} else {
				var data map[string]map[string]float64
				if err := json.Unmarshal([]byte(jsonStr), &data); err != nil {
					log.Info("get iptables err:", err)
				} else {
					bm.goodLock.Lock()
					bm.goodList = data
					bm.goodLock.Unlock()
				}
			}
			time.Sleep(time.Hour)
		}
	}()
}

func (bm *BanningManager) CheckBan(strRemoteAddr string) (shouldCloseSocket bool) {
	if bm.Options == nil {
		return false
	}
	bm.BanLock.Lock()
	shouldClose := false
	if bm.BannedIPList[strRemoteAddr] != nil {
		if bm.BanedCount[strRemoteAddr] < bm.Options.PermaBanCount {
			bannedTime := bm.BannedIPList[strRemoteAddr]
			bannedTimeAgo := time.Since(*bannedTime)
			timeLeft := time.Duration(bm.Options.Time)*time.Second - bannedTimeAgo
			if timeLeft > 0 {
				shouldClose = true
			} else {
				delete(bm.BannedIPList, strRemoteAddr)
			}
		} else {
			//too many bans , block it
			dt := time.Now()
			log.Warn(dt.String(), "  ip:", strRemoteAddr, " banned over 10 times, blocking")
			shouldClose = true
		}
	}
	bm.BanLock.Unlock()
	return shouldClose
}

// AddBannedIP bans an address for the configured time window unless it is
// whitelisted.
func (bm *BanningManager) AddBannedIP(strRemoteAddr string) {
	if bm.Options == nil {
		return
	}
	bm.BanLock.Lock()
	defer bm.BanLock.Unlock()
	if bm.ipWhitelisted(strRemoteAddr) {
		return
	}
	log.Warn("will ban ", strRemoteAddr, " count:", bm.BanedCount[strRemoteAddr]+1)
	now := time.Now()
	bm.BannedIPList[strRemoteAddr] = &now
	bm.BanedCount[strRemoteAddr]++
}

// AddSusAct records a suspicious act (failed auth, socket flood, ...) for
// an address and bans it once it crosses the threshold. Known miners get a
// higher threshold than anonymous connections.
func (bm *BanningManager) AddSusAct(strRemoteAddr string, wallet string) (shouldCloseSocket bool) {
	if bm.Options == nil {
		return false
	}
	bm.SusLock.Lock()
	defer bm.SusLock.Unlock()

	if bm.isWhitelisted(strRemoteAddr, wallet) {
		return false
	}

	threshold := bm.Options.SusCountForOther
	if strings.Contains(wallet, "kaspa") {
		threshold = bm.Options.SusCountForMiner
	}

	bm.SusCount[strRemoteAddr]++
	if bm.SusCount[strRemoteAddr] > threshold {
		bm.AddBannedIP(strRemoteAddr)
		bm.SusCount[strRemoteAddr] = 0
		return true
	}
	return false
}

// ipWhitelisted reports whether the address appears in the
// operator-maintained whitelist.
func (bm *BanningManager) ipWhitelisted(strRemoteAddr string) bool {
	bm.goodLock.RLock()
	defer bm.goodLock.RUnlock()
	_, ok := bm.goodList[strRemoteAddr]
	return ok
}

// isWhitelisted reports whether the address or the wallet appears in the
// operator-maintained whitelist.
func (bm *BanningManager) isWhitelisted(strRemoteAddr string, wallet string) bool {
	bm.goodLock.RLock()
	defer bm.goodLock.RUnlock()
	for ip, ipData := range bm.goodList {
		if strRemoteAddr == ip {
			return true
		}
		for name := range ipData {
			if name == wallet {
				return true
			}
		}
	}
	return false
}

func (bm *BanningManager) RemoveBan(strRemoteAddr string) {
	log.Warn("will unban ", strRemoteAddr)
	bm.BanLock.Lock()
	delete(bm.BannedIPList, strRemoteAddr)
	bm.BanedCount[strRemoteAddr] = 0
	bm.BanLock.Unlock()

	bm.SusLock.Lock()
	bm.SusCount[strRemoteAddr] = 0
	bm.SusLock.Unlock()
}
