package templatecenter

import (
	"context"
	"github.com/tencentcloud/CubeSandbox/CubeMaster/pkg/base/db/models"
	"sync"
)

type createReplicaReadKey struct{}
type createReplicaReads struct {
	mu   sync.Mutex
	rows map[string][]models.TemplateReplica
}

// WithCreateReplicaRead shares fresh replica rows only within one create.
// Every new create rechecks readiness; final node cordon admission is unchanged.
func WithCreateReplicaRead(ctx context.Context) context.Context {
	return context.WithValue(ctx, createReplicaReadKey{}, &createReplicaReads{rows: make(map[string][]models.TemplateReplica)})
}
func readCreateReplicas(ctx context.Context, id string, read func() ([]models.TemplateReplica, error)) ([]models.TemplateReplica, error) {
	cache, _ := ctx.Value(createReplicaReadKey{}).(*createReplicaReads)
	if cache == nil {
		return read()
	}
	cache.mu.Lock()
	defer cache.mu.Unlock()
	if rows, ok := cache.rows[id]; ok {
		return append([]models.TemplateReplica(nil), rows...), nil
	}
	rows, err := read()
	if err == nil {
		cache.rows[id] = append([]models.TemplateReplica(nil), rows...)
	}
	return rows, err
}
