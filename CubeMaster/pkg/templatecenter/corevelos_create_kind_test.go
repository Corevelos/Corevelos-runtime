package templatecenter

import (
	"context"
	"github.com/agiledragon/gomonkey/v2"
	"github.com/tencentcloud/CubeSandbox/CubeMaster/pkg/base/db/models"
	"gorm.io/gorm"
	"testing"
)

func TestCorevelosCreateRequestKeepsResolvedKind(t *testing.T) {
	oldDB := store.db
	store.db = &gorm.DB{}
	defer func() { store.db = oldDB }()
	for _, snapshot := range []bool{false, true} {
		id := "tpl-corevelos-kind"
		kind := TemplateKindTemplate
		if snapshot {
			id = "snap-corevelos-kind"
			kind = TemplateKindSnapshot
		}
		invalidateTemplateCaches(id)
		reads := 0
		patches := gomonkey.NewPatches()
		patches.ApplyFunc(getSnapshotRecord, func(context.Context, string) (*models.SnapshotRecord, error) {
			reads++
			if snapshot {
				return &models.SnapshotRecord{SnapshotID: id, Status: StatusReady, RequestJSON: `{}`}, nil
			}
			return nil, ErrSnapshotNotFound
		})
		patches.ApplyFunc(GetDefinition, func(context.Context, string) (*models.TemplateDefinition, error) {
			reads++
			return &models.TemplateDefinition{TemplateID: id, Kind: kind, RequestJSON: `{}`}, nil
		})
		_, err := GetTemplateRequest(context.Background(), id)
		if err != nil {
			patches.Reset()
			t.Fatal(err)
		}
		expected := reads
		actual, err := GetTemplateKind(context.Background(), id)
		patches.Reset()
		invalidateTemplateCaches(id)
		if err != nil || actual != kind || reads != expected {
			t.Fatalf("kind=%s err=%v extra reads=%d", actual, err, reads-expected)
		}
	}
}
