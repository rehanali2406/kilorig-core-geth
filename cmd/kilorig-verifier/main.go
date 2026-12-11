package main

import (
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"math/big"
	"net/http"
	"strings"

	"github.com/ethereum/go-ethereum/consensus/ethash"
)

type VerifyReq struct {
	BlockNumber uint64 `json:"blockNumber"`
	HeaderHash  string `json:"headerHash"`
	Nonce       string `json:"nonce"`
	Target      string `json:"target"`
}

type VerifyRes struct {
	Valid     bool   `json:"valid"`
	MixDigest string `json:"mixDigest,omitempty"`
	Error     string `json:"error,omitempty"`
}

func main() {
	http.HandleFunc("/verify", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		var req VerifyReq
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			json.NewEncoder(w).Encode(VerifyRes{Valid: false, Error: "invalid json"})
			return
		}

		headerBytes, err1 := hex.DecodeString(strings.TrimPrefix(req.HeaderHash, "0x"))
		nonceBytes, err2 := hex.DecodeString(strings.TrimPrefix(req.Nonce, "0x"))
		targetBytes, err3 := hex.DecodeString(strings.TrimPrefix(req.Target, "0x"))

		if err1 != nil || err2 != nil || err3 != nil || len(headerBytes) != 32 || len(nonceBytes) != 8 {
			json.NewEncoder(w).Encode(VerifyRes{Valid: false, Error: "invalid hex lengths"})
			return
		}

		nonce := binary.BigEndian.Uint64(nonceBytes)
		target := new(big.Int).SetBytes(targetBytes)

		digest, result := ethash.KiloRigHash(req.BlockNumber, headerBytes, nonce)
		isValid := new(big.Int).SetBytes(result).Cmp(target) <= 0

		json.NewEncoder(w).Encode(VerifyRes{
			Valid:     isValid,
			MixDigest: "0x" + hex.EncodeToString(digest),
		})
	})

	fmt.Println("KiloRig RandomX Share Verifier listening on 127.0.0.1:8091")
	if err := http.ListenAndServe("127.0.0.1:8091", nil); err != nil {
		panic(err)
	}
}
