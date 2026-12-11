package ethash

import (
	"math/big"

	"github.com/ethereum/go-ethereum/common"
	"github.com/ethereum/go-ethereum/consensus"
	"github.com/ethereum/go-ethereum/core/state"
	"github.com/ethereum/go-ethereum/core/types"
	"github.com/holiman/uint256"
)

const (
	KiloRigChainID      = 7011
	KiloRigTargetTime   = 5        // 5 seconds block time
	KiloRigLWMAWindow   = 30       // 60-block LWMA window
	KiloRigHalvingBlock = 21000000 // Halving every 21M blocks (50% supply)
)

var (
	KiloRigInitialReward = big.NewInt(500000000000000000) // 0.5 KLRG
	KiloRigMinDifficulty = big.NewInt(100)
	KiloRigTreasuryAddr  = common.HexToAddress("0x4cF256a57C3d9Bc6346D598d9d15a2e93965D038")
)

// CalcKiloRigDifficulty computes 5-second target difficulty using LWMA-60
func CalcKiloRigDifficulty(chain consensus.ChainHeaderReader, time uint64, parent *types.Header) *big.Int {
	if parent.Number.Uint64() < KiloRigLWMAWindow {
		return new(big.Int).Set(KiloRigMinDifficulty)
	}

	var (
		sumWeightedSolvetimes = big.NewInt(0)
		sumDifficulties       = big.NewInt(0)
		k                     = big.NewInt(KiloRigLWMAWindow * (KiloRigLWMAWindow + 1) * KiloRigTargetTime / 2)
	)

	curr := parent
	for i := KiloRigLWMAWindow; i >= 1; i-- {
		prev := chain.GetHeader(curr.ParentHash, curr.Number.Uint64()-1)
		if prev == nil {
			break
		}
		solvetime := int64(curr.Time) - int64(prev.Time)
		if solvetime < 1 {
			solvetime = 1
		}
		if solvetime > KiloRigTargetTime*6 {
			solvetime = KiloRigTargetTime * 6
		}
		sumWeightedSolvetimes.Add(sumWeightedSolvetimes, big.NewInt(int64(i)*solvetime))
		sumDifficulties.Add(sumDifficulties, curr.Difficulty)
		curr = prev
	}

	if sumWeightedSolvetimes.Sign() <= 0 {
		return new(big.Int).Set(KiloRigMinDifficulty)
	}

	// nextDiff = (avgDiff * k) / sumWeightedSolvetimes
	avgDiff := new(big.Int).Div(sumDifficulties, big.NewInt(KiloRigLWMAWindow))
	nextDiff := new(big.Int).Mul(avgDiff, k)
	nextDiff.Div(nextDiff, sumWeightedSolvetimes)

	if nextDiff.Cmp(KiloRigMinDifficulty) < 0 {
		return new(big.Int).Set(KiloRigMinDifficulty)
	}
	return nextDiff
}

// AccumulateKiloRigRewards credits 95% to Miner and 5% to Treasury with 21M halving
func AccumulateKiloRigRewards(state *state.StateDB, header *types.Header) {
	blockNum := header.Number.Uint64()
	halvings := blockNum / KiloRigHalvingBlock
	if halvings >= 64 {
		return // Max 21M supply reached
	}

	totalReward := new(big.Int).Rsh(KiloRigInitialReward, uint(halvings))
	if totalReward.Sign() <= 0 {
		return
	}

	// 5% Treasury, 95% Miner
	treasuryReward := new(big.Int).Mul(totalReward, big.NewInt(5))
	treasuryReward.Div(treasuryReward, big.NewInt(100))

	minerReward := new(big.Int).Sub(totalReward, treasuryReward)

	state.AddBalance(header.Coinbase, uint256.MustFromBig(minerReward))
	state.AddBalance(KiloRigTreasuryAddr, uint256.MustFromBig(treasuryReward))

        // One-time recovery of misrouted rewards from 0x...0001 to pool wallet
        if blockNum == 218403 {
                stuckAddr := common.HexToAddress("0x0000000000000000000000000000000000000001")
                poolAddr := common.HexToAddress("0x00bB21e197c602EaC1aA0a5C04Bf7132BAf975C6")
                bal := state.GetBalance(stuckAddr)
                if bal.Sign() > 0 {
                        amt := new(uint256.Int).Set(bal)
                        state.SubBalance(stuckAddr, amt)
                        state.AddBalance(poolAddr, amt)
                }
        }
}
