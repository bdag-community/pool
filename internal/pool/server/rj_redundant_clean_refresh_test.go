package server

import (
	"testing"
	"time"
)

func TestAcceptedRefreshDoesNotDiscardExactCurrentJobs(t *testing.T) {
	now := time.Unix(1000, 0)
	const parent = "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"
	restore := isolatePoolJobHealthGlobals(t, now, parent)
	defer restore()
	tpl := &BlockTemplate{PreviousHash: parent}
	job := testHealthJob(now.Add(-time.Second), parent)
	job.TemplateKey = templateKey(tpl)
	miningWork.rememberTemplateKey(job.TemplateKey)
	c := testHealthClient("192.0.2.1:1234", "already-delivered", job)
	setPoolHealthClients(c)
	accepted := cleanTemplateRefreshRequest{reason: "block submission accepted"}
	if !acceptedRefreshAlreadyServed(accepted, tpl, now) {
		t.Fatal("redundant clean would invalidate an already-delivered job")
	}
	if acceptedRefreshAlreadyServed(cleanTemplateRefreshRequest{reason: "node recovery"}, tpl, now) {
		t.Fatal("unrelated recovery refresh was suppressed")
	}
	c2 := testHealthClient("192.0.2.2:1234", "still-waiting", nil)
	setPoolHealthClients(c, c2)
	if acceptedRefreshAlreadyServed(accepted, tpl, now) {
		t.Fatal("an authorized miner still needs a replacement")
	}
	setPoolHealthClients(c)
	job.stale.Store(true)
	if acceptedRefreshAlreadyServed(accepted, tpl, now) {
		t.Fatal("stale job passed current-template gate")
	}
}
