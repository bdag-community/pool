package server

import (
	"encoding/binary"
	"encoding/hex"
	"errors"

	"asicPool/internal/legacyasicwork"
)

func legacyASICTemplateKey(s *string) string {
	if s == nil {
		return ""
	}
	return normalizeHex(*s)
}

func parseLegacyASICTemplate(s string) ([32]byte, error) {
	var out [32]byte
	b, err := hex.DecodeString(normalizeHex(s))
	if err != nil || len(b) != len(out) {
		return out, errors.New("invalid ASIC work template binding")
	}
	copy(out[:], b)
	return out, nil
}

func deriveLegacyASICWorkParent(template [32]byte, prefix [4]byte) [32]byte {
	return legacyasicwork.LegacyASICWorkerParent(template, binary.LittleEndian.Uint32(prefix[:]))
}
