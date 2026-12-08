package templatecenter

import (
	"context"
	"errors"
	"github.com/tencentcloud/CubeSandbox/CubeMaster/pkg/base/db/models"
	"testing"
)

func TestCorevelosCreateReplicaReadIsRequestScoped(t *testing.T) {
	calls := 0
	read := func() ([]models.TemplateReplica, error) {
		calls++
		return []models.TemplateReplica{{NodeID: "node-a"}}, nil
	}
	ctx := WithCreateReplicaRead(context.Background())
	rows, err := readCreateReplicas(ctx, "template", read)
	if err != nil {
		t.Fatal(err)
	}
	rows[0].NodeID = "mutated"
	again, err := readCreateReplicas(ctx, "template", read)
	if err != nil || again[0].NodeID != "node-a" || calls != 1 {
		t.Fatal("duplicated or mutated read")
	}
	_, _ = readCreateReplicas(WithCreateReplicaRead(context.Background()), "template", read)
	if calls != 2 {
		t.Fatal("cross-request reuse")
	}
	_, _ = readCreateReplicas(context.Background(), "template", read)
	if calls != 3 {
		t.Fatal("ordinary reads must be fresh")
	}
}
func TestCorevelosCreateReplicaReadRetriesErrors(t *testing.T) {
	ctx := WithCreateReplicaRead(context.Background())
	calls := 0
	read := func() ([]models.TemplateReplica, error) { calls++; return nil, errors.New("unavailable") }
	_, _ = readCreateReplicas(ctx, "template", read)
	_, _ = readCreateReplicas(ctx, "template", read)
	if calls != 2 {
		t.Fatal("failed read cached")
	}
}
