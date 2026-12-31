package legacyasicwork

import (
	"crypto/sha256"
	"encoding/binary"
)

// LegacyASICWorkerParent binds the canonical per-worker nonce prefix that is
// part of the native block identity. The pool derives this from its assigned
// prefix, and the node derives the same value from the validated block.
func LegacyASICWorkerParent(template [32]byte, prefix uint32) [32]byte {
	const domain = "BlockDAG/legacy-asic-worker-parent/v1\x00"
	b := make([]byte, 0, len(domain)+32+4)
	b = append(b, domain...)
	b = append(b, template[:]...)
	b = binary.LittleEndian.AppendUint32(b, prefix)
	return sha256.Sum256(b)
}
