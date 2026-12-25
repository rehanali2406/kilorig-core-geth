package main

import (
	"bufio"
	"context"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"flag"
	"fmt"
	"math/big"
	"math/rand"
	"net"
	"os"
	"os/signal"
	"strings"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/ethereum/go-ethereum/consensus/ethash"
)

const minerVersion = "1.2.0"

type Job struct {
	ID          string
	HeaderHex   string
	HeaderBytes []byte
	Target      *big.Int
	BlockNumber uint64
}

type Share struct {
	Worker    string
	JobID     string
	NonceHex  string
	HeaderHex string
	MixHex    string
	BlockNum  uint64
}

type StratumMsg struct {
	ID     interface{}   `json:"id"`
	Method string        `json:"method,omitempty"`
	Params []interface{} `json:"params,omitempty"`
	Result interface{}   `json:"result,omitempty"`
	Error  interface{}   `json:"error,omitempty"`
}

func main() {
	poolAddr := flag.String("pool", "127.0.0.1:3333", "Primary Stratum pool address (host:port)")
	backupPool := flag.String("backup-pool", "", "Optional backup Stratum pool address (host:port)")
	readTimeout := flag.Duration("read-timeout", 3*time.Minute, "Read-timeout watchdog duration (e.g. 3m, 120s)")
	worker := flag.String("worker", "rig1", "Worker name or wallet.worker")
	threads := flag.Int("threads", 2, "Number of CPU mining threads")
	showVer := flag.Bool("version", false, "Print miner version and exit")
	flag.Parse()

	if *showVer {
		fmt.Printf("kilorig-miner v%s\n", minerVersion)
		return
	}

	fmt.Printf("============================================================\n")
	fmt.Printf(" KiloRig CPU Miner v%s\n", minerVersion)
	fmt.Printf(" Primary Pool: %s | Worker: %s | Threads: %d\n", *poolAddr, *worker, *threads)
	if *backupPool != "" {
		fmt.Printf(" Backup Pool : %s | Read Watchdog: %s\n", *backupPool, *readTimeout)
	} else {
		fmt.Printf(" Read Watchdog: %s\n", *readTimeout)
	}
	fmt.Printf("============================================================\n")

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	var currentJob atomic.Pointer[Job]
	var hashCount atomic.Uint64
	var acceptedCount atomic.Uint64
	var rejectedCount atomic.Uint64
	var staleSkipped atomic.Uint64

	submitCh := make(chan Share, 64)

	// Hashrate reporter (exact format kept for HiveOS h-stats.sh compatibility)
	go func() {
		ticker := time.NewTicker(5 * time.Second)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
				hashes := hashCount.Swap(0)
				fmt.Printf("[HASHRATE] %.2f H/s\n", float64(hashes)/5.0)
			}
		}
	}()

	// Mining workers
	for t := 0; t < *threads; t++ {
		go func(tid int) {
			rng := rand.New(rand.NewSource(time.Now().UnixNano() + int64(tid)*1000))
			nonce := rng.Uint64()
			var hashInt big.Int
			nonceBuf := make([]byte, 8)

			for {
				if ctx.Err() != nil {
					return
				}
				job := currentJob.Load()
				if job == nil {
					time.Sleep(100 * time.Millisecond)
					continue
				}
				nonce++

				digest, result := ethash.KiloRigHash(job.BlockNumber, job.HeaderBytes, nonce)
				hashCount.Add(1)

				if hashInt.SetBytes(result).Cmp(job.Target) <= 0 {
					// Fast stale-job check before submitting
					if currentJob.Load() != job {
						staleSkipped.Add(1)
						continue
					}

					binary.BigEndian.PutUint64(nonceBuf, nonce)
					nonceHex := "0x" + hex.EncodeToString(nonceBuf)
					mixHex := "0x" + hex.EncodeToString(digest)

					fmt.Printf("[FOUND] Block #%d | Nonce: %s\n", job.BlockNumber, nonceHex)
					select {
					case submitCh <- Share{
						Worker:    *worker,
						JobID:     job.ID,
						NonceHex:  nonceHex,
						HeaderHex: job.HeaderHex,
						MixHex:    mixHex,
						BlockNum:  job.BlockNumber,
					}:
					default:
						fmt.Println("[WARN] Submit queue full, dropping share")
					}
				}
			}
		}(t)
	}

	// Auto-reconnect + failover loop
	backoff := 2 * time.Second
	const maxBackoff = 30 * time.Second
	const maxPrimaryFails = 3

	var submitSeq atomic.Uint64
	submitSeq.Store(10)

	usingBackup := false
	primaryFails := 0

	for {
		if ctx.Err() != nil {
			break
		}

		targetPool := *poolAddr
		poolLabel := "PRIMARY"
		if usingBackup && *backupPool != "" {
			targetPool = *backupPool
			poolLabel = "BACKUP"
		}

		dialer := net.Dialer{
			Timeout:   10 * time.Second,
			KeepAlive: 30 * time.Second,
		}
		conn, err := dialer.DialContext(ctx, "tcp", targetPool)
		if err != nil {
			if ctx.Err() != nil {
				break
			}
			fmt.Printf("[CONNECT] [%s] Failed to connect to %s: %v\n", poolLabel, targetPool, err)

			if *backupPool != "" {
				if !usingBackup {
					primaryFails++
					if primaryFails >= maxPrimaryFails {
						fmt.Printf("[FAILOVER] Primary failed %d times — switching to backup pool %s\n", primaryFails, *backupPool)
						usingBackup = true
						backoff = 2 * time.Second
						continue
					}
				} else {
					fmt.Printf("[FAILBACK] Backup pool unreachable — retrying primary pool %s\n", *poolAddr)
					usingBackup = false
					primaryFails = 0
					backoff = 2 * time.Second
					continue
				}
			}

			fmt.Printf("[CONNECT] Retrying in %s...\n", backoff)
			select {
			case <-ctx.Done():
				break
			case <-time.After(backoff):
			}
			backoff *= 2
			if backoff > maxBackoff {
				backoff = maxBackoff
			}
			continue
		}

		fmt.Printf("[CONNECT] [%s] Connected to %s\n", poolLabel, targetPool)
		backoff = 2 * time.Second
		if !usingBackup {
			primaryFails = 0
		}

		connCtx, cancelConn := context.WithCancel(ctx)
		var failbackTriggered atomic.Bool

		// Close socket immediately on shutdown/disconnect/failback
		go func() {
			<-connCtx.Done()
			conn.Close()
		}()

		// If on backup pool, probe primary every 60s for auto-failback
		if usingBackup && *backupPool != "" {
			go func() {
				ticker := time.NewTicker(60 * time.Second)
				defer ticker.Stop()
				for {
					select {
					case <-connCtx.Done():
						return
					case <-ticker.C:
						probeDialer := net.Dialer{Timeout: 5 * time.Second}
						probeConn, probeErr := probeDialer.DialContext(connCtx, "tcp", *poolAddr)
						if probeErr == nil {
							probeConn.Close()
							fmt.Printf("[FAILBACK] Primary pool %s is back online — switching back!\n", *poolAddr)
							failbackTriggered.Store(true)
							cancelConn()
							return
						}
					}
				}
			}()
		}

		writeMsg := func(msg map[string]interface{}) error {
			data, err := json.Marshal(msg)
			if err != nil {
				return err
			}
			_ = conn.SetWriteDeadline(time.Now().Add(10 * time.Second))
			_, err = conn.Write(append(data, '\n'))
			return err
		}

		// Subscribe & Authorize
		_ = writeMsg(map[string]interface{}{"id": 1, "method": "mining.subscribe", "params": []string{"kilorig-miner/" + minerVersion}})
		_ = writeMsg(map[string]interface{}{"id": 2, "method": "mining.authorize", "params": []string{*worker, "x", "kilorig-miner/v" + minerVersion}})

		// Non-blocking share writer goroutine
		go func() {
			for {
				select {
				case <-connCtx.Done():
					return
				case s := <-submitCh:
					if cur := currentJob.Load(); cur == nil || cur.ID != s.JobID {
						staleSkipped.Add(1)
						continue
					}
					id := submitSeq.Add(1)
					err := writeMsg(map[string]interface{}{
						"id":     id,
						"method": "mining.submit",
						"params": []string{s.Worker, s.JobID, s.NonceHex, s.HeaderHex, s.MixHex},
					})
					if err != nil {
						fmt.Printf("[ERROR] Submit write failed: %v\n", err)
						cancelConn()
						return
					}
				}
			}
		}()

		// Read pool messages with read-timeout watchdog
		scanner := bufio.NewScanner(conn)
		if *readTimeout > 0 {
			_ = conn.SetReadDeadline(time.Now().Add(*readTimeout))
		}
		for scanner.Scan() {
			if *readTimeout > 0 {
				_ = conn.SetReadDeadline(time.Now().Add(*readTimeout))
			}

			var msg StratumMsg
			if err := json.Unmarshal(scanner.Bytes(), &msg); err != nil {
				continue
			}

			if msg.Method == "mining.notify" && len(msg.Params) >= 5 {
				jobID, _ := msg.Params[0].(string)
				headerHex, _ := msg.Params[1].(string)
				targetHex, _ := msg.Params[3].(string)
				blockNumFloat, _ := msg.Params[4].(float64)

				headerBytes, _ := hex.DecodeString(strings.TrimPrefix(headerHex, "0x"))
				targetBytes, _ := hex.DecodeString(strings.TrimPrefix(targetHex, "0x"))

				job := &Job{
					ID:          jobID,
					HeaderHex:   headerHex,
					HeaderBytes: headerBytes,
					Target:      new(big.Int).SetBytes(targetBytes),
					BlockNumber: uint64(blockNumFloat),
				}
				currentJob.Store(job)
				fmt.Printf("[NEW JOB] #%s | Block %d\n", job.ID, job.BlockNumber)
			} else if msg.ID != nil {
				if idFloat, ok := msg.ID.(float64); ok && int(idFloat) >= 10 {
					if accepted, ok := msg.Result.(bool); ok && accepted {
						a := acceptedCount.Add(1)
						fmt.Printf("[ACCEPTED] Share accepted! (A:%d R:%d Skipped:%d)\n", a, rejectedCount.Load(), staleSkipped.Load())
					} else {
						r := rejectedCount.Add(1)
						fmt.Printf("[REJECTED] %v (A:%d R:%d Skipped:%d)\n", msg.Error, acceptedCount.Load(), r, staleSkipped.Load())
					}
				}
			}
		}

		// Disconnected — pause workers until reconnected
		currentJob.Store(nil)
		cancelConn()
		conn.Close()

		if ctx.Err() != nil {
			break
		}

		if failbackTriggered.Load() {
			usingBackup = false
			primaryFails = 0
			backoff = 2 * time.Second
			continue
		}

		scanErr := scanner.Err()
		if netErr, ok := scanErr.(net.Error); ok && netErr.Timeout() {
			fmt.Printf("[WATCHDOG] No data from %s for %s — forcing reconnect!\n", targetPool, *readTimeout)
		} else {
			fmt.Printf("[DISCONNECT] [%s] Connection lost (%v)\n", poolLabel, scanErr)
		}

		if *backupPool != "" {
			if !usingBackup {
				primaryFails++
				if primaryFails >= maxPrimaryFails {
					fmt.Printf("[FAILOVER] Primary dropped %d times — switching to backup pool %s\n", primaryFails, *backupPool)
					usingBackup = true
					backoff = 2 * time.Second
					continue
				}
			} else {
				usingBackup = false
				primaryFails = 0
				backoff = 2 * time.Second
				continue
			}
		}

		fmt.Printf("[DISCONNECT] Reconnecting in %s...\n", backoff)
		select {
		case <-ctx.Done():
			break
		case <-time.After(backoff):
		}
	}

	fmt.Printf("\n[SHUTDOWN] KiloRig Miner v%s stopped cleanly. (Accepted: %d | Rejected: %d | Stale Skipped: %d)\n",
		minerVersion, acceptedCount.Load(), rejectedCount.Load(), staleSkipped.Load())
}
