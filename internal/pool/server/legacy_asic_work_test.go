package server

import (
	"encoding/hex"
	"testing"
)

func TestLegacyASICWorkTemplateContract(t *testing.T) {
	v := "0708090000000000000000000000000000000000000000000000000000000000"
	tpl, err := parseLegacyASICTemplate(v)
	if err != nil {
		t.Fatal(err)
	}
	if got := deriveLegacyASICWorkParent(tpl, [4]byte{4, 3, 2, 1}); hex.EncodeToString(got[:]) != "f63457dc4452576944c030639652d68e3b1704a3c3abbfdf1730ad39e59fcf44" {
		t.Fatal("node and pool disagree on assigned worker binding")
	}
	if _, err := parseLegacyASICTemplate("00"); err == nil {
		t.Fatal("a malformed explicit work binding must not silently select the old path")
	}
	a := &BlockTemplate{}
	b := &BlockTemplate{ASICWorkTemplate: &v}
	if templateKey(a) == templateKey(b) {
		t.Fatal("template cache merged jobs from distinct work formats")
	}
	r := &remoteGBTResult{ASICWorkTemplate: &v, PreviousHash: "canonical"}
	w, err := r.toBlockTemplate()
	if err != nil || w.ASICWorkTemplate == nil || *w.ASICWorkTemplate != v || w.PreviousHash != "canonical" {
		t.Fatal("WebSocket decoding lost work binding or changed the canonical parent")
	}
}
