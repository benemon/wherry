package operator

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/twmb/franz-go/pkg/kmsg"
)

func TestDesignTopicCountFormula(t *testing.T) {
	doc, err := os.ReadFile("../../docs/design.md")
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(doc), "A deployment has 3 + 2R + 3P + S + 3T + H topics") {
		t.Fatal("design.md does not name the deployment topic-count formula")
	}

	_, service, closeFixture := kfakeService(t)
	defer closeFixture()
	ctx := context.Background()
	for _, pool := range []string{"pool-a", "pool-b"} {
		if _, err := service.PoolApplied(ctx, pool, modelTerms(), false); err != nil {
			t.Fatal(err)
		}
	}
	for _, item := range [][2]string{{"receiver-a", "pool-a"}, {"receiver-b", "pool-b"}} {
		if err := service.ReceiverAdd(ctx, modelConfig(item[0], item[1]), service.Broker, filepath.Join(t.TempDir(), item[0]+".yaml")); err != nil {
			t.Fatal(err)
		}
	}
	for _, item := range [][2]string{{"tenant-a", "host-a"}, {"tenant-b", "host-b"}} {
		if err := service.TenantAdd(ctx, item[0]); err != nil {
			t.Fatal(err)
		}
		if err := service.HostAdd(ctx, item[0], item[1], filepath.Join(t.TempDir(), item[1]+".yaml")); err != nil {
			t.Fatal(err)
		}
	}

	metadata, err := kmsg.NewPtrMetadataRequest().RequestWith(ctx, service.Operator)
	if err != nil {
		t.Fatal(err)
	}
	count := 0
	for _, topic := range metadata.Topics {
		if topic.Topic != nil && strings.HasPrefix(*topic.Topic, "wherry.") {
			count++
		}
	}
	// Two receivers, two pools, two signature topics, two tenants and two hosts.
	const want = 3 + 2*2 + 3*2 + 2 + 3*2 + 2
	if count != want {
		t.Fatalf("created %d topics; documented formula gives %d", count, want)
	}
}
