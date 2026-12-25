package ethash

/*
#cgo CFLAGS: -I/usr/local/include
#cgo LDFLAGS: -L/usr/local/lib -lrandomx -Wl,-Bstatic -lstdc++ -Wl,-Bdynamic -lm
#include <randomx.h>
#include <stdlib.h>
*/
import "C"
import (
	"sync"
	"unsafe"
)

var (
	rxMu      sync.Mutex
	rxCache   *C.randomx_cache
	rxVM      *C.randomx_vm
	rxSeedKey []byte
)

// RandomXHash computes a 32-byte RandomX hash using a dynamic seed (changes every 2048 blocks)
func RandomXHash(seed []byte, input []byte) []byte {
	rxMu.Lock()
	defer rxMu.Unlock()

	if rxCache == nil || string(rxSeedKey) != string(seed) {
		if rxVM != nil {
			C.randomx_destroy_vm(rxVM)
		}
		if rxCache != nil {
			C.randomx_release_cache(rxCache)
		}
		flags := C.randomx_get_flags()
		rxCache = C.randomx_alloc_cache(flags)
		C.randomx_init_cache(rxCache, unsafe.Pointer(&seed[0]), C.size_t(len(seed)))
		rxVM = C.randomx_create_vm(flags, rxCache, nil)
		rxSeedKey = append([]byte(nil), seed...)
	}

	out := make([]byte, 32)
	C.randomx_calculate_hash(rxVM, unsafe.Pointer(&input[0]), C.size_t(len(input)), unsafe.Pointer(&out[0]))
	return out
}

// KiloRigHash returns (digest, result) using RandomX with epoch seed every 2048 blocks
func KiloRigHash(blockNumber uint64, sealHash []byte, nonce uint64) ([]byte, []byte) {
	epoch := blockNumber / 2048
	seed := make([]byte, 32)
	copy(seed, []byte("KiloRig-RandomX-Epoch-"))
	for i := 0; i < 8; i++ {
		seed[24+i] = byte(epoch >> (8 * i))
	}

	input := make([]byte, len(sealHash)+8)
	copy(input, sealHash)
	for i := 0; i < 8; i++ {
		input[len(sealHash)+i] = byte(nonce >> (8 * i))
	}

	res := RandomXHash(seed, input)
	return res, res
}
