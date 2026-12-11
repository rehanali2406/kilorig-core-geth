package main

import (
	"bufio"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"flag"
	"fmt"
	"math/big"
	"math/rand"
	"net"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/ethereum/go-ethereum/consensus/ethash"
)

type Job struct {
	ID          string
	HeaderHex   string
	HeaderBytes []byte
	Target      *big.Int
	BlockNumber uint64
}

type StratumMsg struct {
	ID     interface{}   `json:"id"`
	Method string        `json:"method,omitempty"`
	Params []interface{} `json:"params,omitempty"`
	Result interface{}   `json:"result,omitempty"`
	Error  interface{}   `json:"error,omitempty"`
}

func main() {
	poolAddr := flag.String("pool", "127.0.0.1:3333", "Stratum pool address (host:port)")
	worker := flag.String("worker", "rig1", "Worker name or wallet.worker")
	threads := flag.Int("threads", 2, "Number of CPU mining threads")
	flag.Parse()

	fmt.Printf("Starting KiloRig CPU Miner | Pool: %s | Worker: %s | Threads: %d\n", *poolAddr, *worker, *threads)

	conn, err := net.Dial("tcp", *poolAddr)
	if err != nil {
		panic(fmt.Sprintf("Failed to connect to pool: %v", err))
	}
	defer conn.Close()

	var writeMu sync.Mutex
	send := func(msg map[string]interface{}) {
		data, _ := json.Marshal(msg)
		writeMu.Lock()
		conn.Write(append(data, '\n'))
		writeMu.Unlock()
	}

	send(map[string]interface{}{"id": 1, "method": "mining.subscribe", "params": []string{"kilorig-miner/1.0"}})
	send(map[string]interface{}{"id": 2, "method": "mining.authorize", "params": []string{*worker, "x"}})

	var currentJob atomic.Value
	var hashCount uint64

	// Hashrate reporter
	go func() {
		ticker := time.NewTicker(5 * time.Second)
		for range ticker.C {
			hashes := atomic.SwapUint64(&hashCount, 0)
			fmt.Printf("[HASHRATE] %.2f H/s\n", float64(hashes)/5.0)
		}
	}()

	// Mining workers
	for t := 0; t < *threads; t++ {
		go func(tid int) {
			rng := rand.New(rand.NewSource(time.Now().UnixNano() + int64(tid)*1000))
			nonce := rng.Uint64()

			for {
				j := currentJob.Load()
				if j == nil {
					time.Sleep(100 * time.Millisecond)
					continue
				}
				job := j.(*Job)
				nonce++

				digest, result := ethash.KiloRigHash(job.BlockNumber, job.HeaderBytes, nonce)
				atomic.AddUint64(&hashCount, 1)

				if new(big.Int).SetBytes(result).Cmp(job.Target) <= 0 {
					nonceBuf := make([]byte, 8)
					binary.BigEndian.PutUint64(nonceBuf, nonce)
					nonceHex := "0x" + hex.EncodeToString(nonceBuf)
					mixHex := "0x" + hex.EncodeToString(digest)

					fmt.Printf("[FOUND] Block #%d | Nonce: %s\n", job.BlockNumber, nonceHex)
					send(map[string]interface{}{
						"id":     3,
						"method": "mining.submit",
						"params": []string{*worker, job.ID, nonceHex, job.HeaderHex, mixHex},
					})
				}
			}
		}(t)
	}

	// Read pool messages
	scanner := bufio.NewScanner(conn)
	for scanner.Scan() {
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
			if idFloat, ok := msg.ID.(float64); ok && int(idFloat) == 3 {
				if accepted, ok := msg.Result.(bool); ok && accepted {
					fmt.Println("[ACCEPTED] Block accepted by pool!")
				} else {
					fmt.Printf("[REJECTED] %v\n", msg.Error)
				}
			}
		}
	}
}
