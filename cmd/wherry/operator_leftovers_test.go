package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"path/filepath"
	"slices"
	"strconv"
	"testing"

	"github.com/benemon/wherry/internal/operator"
	"github.com/benemon/wherry/internal/telemetry"
	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"
)

// Brief tests 1 and 2: after every check passes, operator check lists the topics of an ended tenant and its host, of an
// ended host of a live tenant and of an ended receiver, then a pool's signature topic that a relabel left, each with the
// offsets it retains after records were deleted from its start, marks the receiver key topic kept, and exits 0, ok.
// Live and revoking actors' topics are not listed, a clean install lists none, a leftover topic an admin deleted is not
// listed, and a check that fails prints no leftovers.
func TestCheckReportsLeftovers(t *testing.T) {
	noTerminal(t)
	b, _ := kfakeInitBroker(t)
	dir := t.TempDir()
	if err := b.init(t, dir); err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	// The leftovers check --format json lists; a host on its enrolment password is reported apart from them.
	check := func() ([]leftoverTopic, error) {
		t.Helper()
		var stdout bytes.Buffer
		if err := runOperator([]string{"check", "--dir", dir, "-F", "json"}, &stdout, io.Discard); err != nil {
			return nil, err
		}
		var report checked
		if err := json.Unmarshal(stdout.Bytes(), &report); err != nil {
			t.Fatalf("check -F json printed %q: %v", stdout.String(), err)
		}
		if report.Leftovers == nil {
			t.Fatalf("check -F json printed %q; want leftovers present", stdout.String())
		}
		return report.Leftovers, nil
	}
	if out, err := check(); err != nil || len(out) != 0 {
		t.Fatalf("check on a clean install listed %+v, %v; want none", out, err)
	}
	wherry := func(args ...string) {
		t.Helper()
		if err := runOperator(append(args, "--dir", dir), io.Discard, io.Discard); err != nil {
			t.Fatalf("%v: %v", args, err)
		}
	}
	pool := filepath.Join(writeTree(t, map[string]string{"pool.yaml": "name: pool-a\nagents:\n  - name: claude\nproducer_byte_rate: 1048576\nrequest_percentage: 10\n"}), "pool.yaml")
	for _, args := range [][]string{
		{"apply", "--pool", pool},
		{"add", "--tenant", "ta"}, {"allow", "--tenant", "ta", "--pool", "pool-a"}, {"add", "--host", "ha", "--tenant", "ta"},
		{"add", "--tenant", "tb"}, {"allow", "--tenant", "tb", "--pool", "pool-a"}, {"add", "--host", "hb-live", "--tenant", "tb"},
		{"add", "--host", "hb-ended", "--tenant", "tb"}, {"add", "--host", "hb-revoking", "--tenant", "tb"},
	} {
		wherry(args...)
	}
	// ra's first profile is relabelled, which leaves its signature topic; rb shares ra's second signature.
	profile := func(name, zone string) string {
		return "name: " + name + "\npool: pool-a\nplugin_sha256: {nomad: " + fakeSHA256 + "}\n" + basePlugin + item("name: claude\nagent: claude\nlabels: {zone: "+zone+"}\n", "      ")
	}
	for _, receiver := range []string{"ra", "rb"} {
		localFixture(t, dir, receiver)
	}
	wherry("apply", "--receiver", filepath.Join(writeTree(t, map[string]string{"receiver.yaml": profile("ra", "a")}), "receiver.yaml"))
	wherry("apply", "--receiver", filepath.Join(writeTree(t, map[string]string{"receiver.yaml": profile("rb", "b")}), "receiver.yaml"))
	revoking, err := operator.EncodeRecord(operator.Record{Kind: "revoking", Tenant: "tb", Host: "hb-revoking"})
	if err != nil {
		t.Fatal(err)
	}
	if err := b.root.ProduceSync(ctx, &kgo.Record{Topic: operator.OperatorTopic, Key: []byte("revoking"), Value: revoking}).FirstErr(); err != nil {
		t.Fatal(err)
	}
	if out, err := check(); err != nil || len(out) != 0 {
		t.Fatalf("check with every actor live or revoking listed %+v, %v; want none", out, err)
	}
	wherry("apply", "--receiver", filepath.Join(writeTree(t, map[string]string{"receiver.yaml": profile("ra", "b")}), "receiver.yaml"))
	stale := operator.SignatureTopic("pool-a", "claude", map[string]string{"platform": "nomad", "tier": "base", "zone": "a"})
	revocationBounds(t, &operator.Service{Operator: b.root}, "1")
	stubProbe(t, deniedProbe)
	for _, args := range [][]string{{"remove", "--host", "ha", "--tenant", "ta"}, {"remove", "--tenant", "ta"}, {"remove", "--host", "hb-ended", "--tenant", "tb"}, {"remove", "--receiver", "rb"}} {
		wherry(args...)
	}
	// Five records on ta's feed, the first two deleted, and two on rb's key topic: the offsets are what is retained.
	produce := func(topic string, count int) {
		t.Helper()
		for i := range count {
			if err := b.root.ProduceSync(ctx, &kgo.Record{Topic: topic, Value: []byte(strconv.Itoa(i))}).FirstErr(); err != nil {
				t.Fatal(err)
			}
		}
	}
	produce(operator.TenantTopic("ta"), 5)
	produce(operator.ReceiverTopic("rb"), 2)
	admin := kadm.NewClient(b.root)
	deleted, err := admin.DeleteRecords(ctx, kadm.Offsets{operator.TenantTopic("ta"): {0: {Topic: operator.TenantTopic("ta"), Partition: 0, At: 2}}})
	if err == nil {
		err = deleted.Error()
	}
	if err != nil {
		t.Fatal(err)
	}
	want := []leftoverTopic{
		{Topic: "wherry.tenant.ta", Tenant: "ta", Offsets: 3},
		{Topic: "wherry.tenant.ta.transcript", Tenant: "ta"},
		{Topic: telemetry.TraceTopic("ta"), Tenant: "ta"},
		{Topic: "wherry.host.ta.ha", Tenant: "ta"},
		{Topic: "wherry.host.tb.hb-ended", Tenant: "tb", Host: "hb-ended"},
		{Topic: "wherry.receiver.rb", Receiver: "rb", Offsets: 2, HoldsKeys: true},
		{Topic: "wherry.receiver.rb.progress", Receiver: "rb"},
		{Topic: stale, Pool: "pool-a"},
	}
	if out, err := check(); err != nil || !slices.Equal(out, want) {
		t.Fatalf("check listed\n%+v\nwith %v; want\n%+v", out, err, want)
	}
	// Brief test 2: an admin deleted the progress topic.
	responses, err := admin.DeleteTopics(ctx, operator.ReceiverProgressTopic("rb"))
	if err == nil {
		err = responses.Error()
	}
	if err != nil {
		t.Fatal(err)
	}
	want = slices.Delete(want, 6, 7)
	if out, err := check(); err != nil || !slices.Equal(out, want) {
		t.Fatalf("check after the progress topic's deletion listed\n%+v\nwith %v; want\n%+v", out, err, want)
	}
	// A check that fails before the leftovers step prints none.
	responses, err = admin.DeleteTopics(ctx, telemetry.TraceTopic(""))
	if err == nil {
		err = responses.Error()
	}
	if err != nil {
		t.Fatal(err)
	}
	var stdout bytes.Buffer
	if err := runOperator([]string{"check", "--dir", dir}, &stdout, io.Discard); err == nil || stdout.Len() != 0 {
		t.Fatalf("check with a missing trace topic printed %q, %v; want nothing and the failure", stdout.String(), err)
	}
}

func TestLeftoversWriteErrorIsReturned(t *testing.T) {
	report := checkedOf(nil, []operator.Leftover{{Topic: "wherry.host.t.h", Tenant: "t", Host: "h"}})
	if err := writeChecked(errorWriter{}, io.Discard, report); !errors.Is(err, io.ErrClosedPipe) {
		t.Fatalf("write to a closed pipe = %v, want it returned", err)
	}
}
