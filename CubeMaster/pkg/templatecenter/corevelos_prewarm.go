package templatecenter

import (
	"context"
	"encoding/json"
	"github.com/tencentcloud/CubeSandbox/CubeMaster/pkg/base/constants"
	"github.com/tencentcloud/CubeSandbox/CubeMaster/pkg/base/db/models"
	sandboxtypes "github.com/tencentcloud/CubeSandbox/CubeMaster/pkg/service/sandbox/types"
	"strings"
)

// Prime only existing immutable definition caches. Each create still reads
// current replica readiness and passes the final node admission gate.
func warmReadyTemplateRequests(ctx context.Context) error {
	var definitions []models.TemplateDefinition
	if err := store.db.WithContext(ctx).Table(constants.TemplateDefinitionTableName).
		Select("template_id,kind,status,request_json,storage_backend").Where("status = ? AND kind = ?", StatusReady, TemplateKindTemplate).
		Order("updated_at desc").Limit(256).Find(&definitions).Error; err != nil {
		return err
	}
	bytes := 0
	for _, def := range definitions {
		if bytes+len(def.RequestJSON) > 4*1024*1024 {
			continue
		}
		if primeReadyTemplateRequest(def) {
			bytes += len(def.RequestJSON)
		}
	}
	return nil
}
func primeReadyTemplateRequest(def models.TemplateDefinition) bool {
	if def.Status != StatusReady || def.Kind != TemplateKindTemplate {
		return false
	}
	req := &sandboxtypes.CreateCubeSandboxReq{}
	if json.Unmarshal([]byte(def.RequestJSON), req) != nil {
		return false
	}
	if req.Annotations == nil {
		req.Annotations = map[string]string{}
	}
	constants.NormalizeAppSnapshotAnnotations(req.Annotations)
	if applyStoredCreateBackend(req, def.StorageBackend) != nil {
		return false
	}
	if setTemplateRequestCache(def.TemplateID, req) != nil {
		return false
	}
	setTemplateKindCache(def.TemplateID, strings.TrimSpace(def.Kind))
	return true
}
