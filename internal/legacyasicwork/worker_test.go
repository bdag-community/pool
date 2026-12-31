package legacyasicwork

import "testing"

func TestLegacyASICWorkerParentBindsAssignedPrefix(t *testing.T) {
	template := [32]byte{7, 8, 9}
	expect := [32]byte{0xf6, 0x34, 0x57, 0xdc, 0x44, 0x52, 0x57, 0x69, 0x44, 0xc0, 0x30, 0x63, 0x96, 0x52, 0xd6, 0x8e, 0x3b, 0x17, 0x04, 0xa3, 0xc3, 0xab, 0xbf, 0xdf, 0x17, 0x30, 0xad, 0x39, 0xe5, 0x9f, 0xcf, 0x44}
	const prefix = uint32(0x01020304)
	if got := LegacyASICWorkerParent(template, prefix); got != expect || got != LegacyASICWorkerParent(template, prefix) {
		t.Fatal("worker commitment differs from fixed encoding")
	}
	if LegacyASICWorkerParent(template, prefix+1) == expect ||
		LegacyASICWorkerParent([32]byte{8, 8, 9}, prefix) == expect {
		t.Fatal("worker and template must independently bind the resulting field")
	}
}
