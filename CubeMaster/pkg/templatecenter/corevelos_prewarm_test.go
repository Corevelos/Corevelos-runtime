package templatecenter

import (
	"github.com/tencentcloud/CubeSandbox/CubeMaster/pkg/base/db/models"
	"testing"
)

func TestCorevelosWarmReadyTemplateRequest(t *testing.T) {
	id := "tpl-corevelos-prewarm"
	defer invalidateTemplateCaches(id)
	def := models.TemplateDefinition{TemplateID: id, Status: StatusReady, Kind: TemplateKindTemplate, RequestJSON: `{}`}
	if !primeReadyTemplateRequest(def) {
		t.Fatal("valid definition not warmed")
	}
	if _, hit, err := getCachedTemplateRequest(id); err != nil || !hit {
		t.Fatal("request missing")
	}
	if kind, hit := getCachedTemplateKind(id); !hit || kind != TemplateKindTemplate {
		t.Fatal("kind missing")
	}
	invalidateTemplateCaches(id)
	def.Status = StatusDeleted
	if primeReadyTemplateRequest(def) {
		t.Fatal("deleted definition warmed")
	}
	if _, hit, _ := getCachedTemplateRequest(id); hit {
		t.Fatal("rejected definition entered cache")
	}
	def.Status = StatusReady
	def.RequestJSON = `invalid`
	if primeReadyTemplateRequest(def) {
		t.Fatal("invalid JSON warmed")
	}
}
