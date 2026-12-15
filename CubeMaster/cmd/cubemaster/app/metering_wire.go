// Copyright (c) 2026 Corevelos.
// SPDX-License-Identifier: Apache-2.0

package app

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"strconv"
	"strings"
	"time"

	"github.com/tencentcloud/CubeSandbox/CubeMaster/pkg/base/config"
	"github.com/tencentcloud/CubeSandbox/CubeMaster/pkg/base/constants"
	"github.com/tencentcloud/CubeSandbox/CubeMaster/pkg/base/log"
	"github.com/tencentcloud/CubeSandbox/CubeMaster/pkg/errorcode"
	"github.com/tencentcloud/CubeSandbox/CubeMaster/pkg/lifecycle"
	"github.com/tencentcloud/CubeSandbox/CubeMaster/pkg/localcache"
	"github.com/tencentcloud/CubeSandbox/CubeMaster/pkg/metering"
	"github.com/tencentcloud/CubeSandbox/CubeMaster/pkg/service/sandbox"
	sandboxtypes "github.com/tencentcloud/CubeSandbox/CubeMaster/pkg/service/sandbox/types"
	"github.com/tencentcloud/CubeSandbox/CubeMaster/pkg/task"
	"github.com/tencentcloud/CubeSandbox/CubeMaster/pkg/templatecenter"
	"github.com/tencentcloud/CubeSandbox/CubeMaster/pkg/webhook"
	"github.com/tencentcloud/CubeSandbox/pkgs/cubedb/dao"
	"k8s.io/apimachinery/pkg/api/resource"
)

type masterSandboxOperator struct {
	nodeHTTPPort int
}

func (o *masterSandboxOperator) PauseSandbox(ctx context.Context, sandboxID, instanceType string) error {
	if instanceType == "" {
		instanceType = "cubebox"
	}
	rsp := sandbox.Update(ctx, &sandboxtypes.UpdateRequest{
		SandboxID:    sandboxID,
		InstanceType: instanceType,
		Action:       "pause",
	})
	if rsp == nil || rsp.Ret == nil {
		return fmt.Errorf("pause sandbox %s: empty response", sandboxID)
	}
	if rsp.Ret.RetCode != int(errorcode.ErrorCode_Success) {
		return fmt.Errorf("pause sandbox %s: code=%d msg=%s", sandboxID, rsp.Ret.RetCode, rsp.Ret.RetMsg)
	}
	return nil
}

func (o *masterSandboxOperator) KillSandbox(ctx context.Context, sandboxID, instanceType, reason string) error {
	if instanceType == "" {
		instanceType = "cubebox"
	}
	rsp := sandbox.DestroySandbox(webhook.WithKillReason(ctx, reason), &sandboxtypes.DeleteCubeSandboxReq{
		SandboxID:    sandboxID,
		InstanceType: instanceType,
		Sync:         true,
		KillReason:   reason,
	})
	if rsp == nil || rsp.Ret == nil {
		return fmt.Errorf("kill sandbox %s: empty response", sandboxID)
	}
	if rsp.Ret.RetCode != int(errorcode.ErrorCode_Success) {
		return fmt.Errorf("kill sandbox %s: code=%d msg=%s", sandboxID, rsp.Ret.RetCode, rsp.Ret.RetMsg)
	}
	return nil
}

func (o *masterSandboxOperator) ListNodes(_ context.Context) ([]metering.NodeTarget, error) {
	nodes := localcache.GetNodes(-1)
	targets := make([]metering.NodeTarget, 0, nodes.Len())
	for _, n := range nodes {
		if n == nil || strings.TrimSpace(n.IP) == "" {
			continue
		}
		nodeID := n.InsID
		if nodeID == "" {
			nodeID = n.IP
		}
		targets = append(targets, metering.NodeTarget{
			NodeID:   nodeID,
			NodeIP:   n.IP,
			HTTPPort: o.nodeHTTPPort,
		})
	}
	return targets, nil
}

type lifecyclePauseLockSync struct{}

func (lifecyclePauseLockSync) SetPauseLocked(ctx context.Context, sandboxID string, locked bool) error {
	return lifecycle.SetPauseLocked(ctx, sandboxID, locked)
}

// meteringWebhookTee forwards upstream lifecycle webhook events (such as
// checkpointed and timeout updates) into the durable metering event log while
// passing 100% of calls straight through to the upstream webhook Publisher.
type meteringWebhookTee struct {
	next webhook.Publisher
	svc  *metering.Service
}

func (t *meteringWebhookTee) TryPublish(ev *webhook.CapturedEvent) webhook.PublishResult {
	if t.svc != nil && ev != nil {
		// Mirror checkpointed & updated events into the durable metering outbox;
		// created/paused/resumed/terminated are captured synchronously via hooks.
		if encoded, err := webhook.Encode(ev, nil); err == nil && encoded != nil {
			switch encoded.Type() {
			case webhook.TypeCheckpointed, webhook.TypeUpdated:
				var body struct {
					SandboxID  string `json:"sandboxId"`
					TemplateID string `json:"templateId"`
				}
				if json.Unmarshal(encoded.Body(), &body) == nil && body.SandboxID != "" {
					if encoded.Type() == webhook.TypeCheckpointed {
						_ = t.svc.RecordCheckpoint(context.Background(), body.SandboxID, body.TemplateID, encoded.OccurredAt())
					} else {
						_ = t.svc.RecordUpdate(context.Background(), body.SandboxID, 0, encoded.OccurredAt())
					}
				}
			}
		}
	}
	if t.next == nil {
		return webhook.PublishResult{Status: webhook.PublishDisabled}
	}
	return t.next.TryPublish(ev)
}

func (a *App) startMetering(ctx context.Context, _ *config.Config) {
	if strings.EqualFold(strings.TrimSpace(os.Getenv("CUBE_METERING_ENABLED")), "false") {
		metering.SetDefault(nil)
		return
	}
	gdb := dao.Default()
	if gdb == nil {
		log.G(ctx).Warnf("metering: database unavailable; metering plane disabled")
		metering.SetDefault(nil)
		return
	}

	nodePort := parseEnvInt("CUBE_METERING_NODE_PORT", 9998)
	nodeToken := strings.TrimSpace(os.Getenv("CUBELET_METERING_TOKEN"))
	nodeFetchTimeout := parseEnvDuration("CUBE_METERING_NODE_FETCH_TIMEOUT", 10*time.Second)
	collectInterval := parseEnvDuration("CUBE_METERING_COLLECT_INTERVAL", 15*time.Second)
	enforceInterval := parseEnvDuration("CUBE_METERING_ENFORCE_INTERVAL", 5*time.Second)
	webhookInterval := parseEnvDuration("CUBE_METERING_WEBHOOK_INTERVAL", 2*time.Second)

	svc := metering.NewService(metering.ServiceOptions{
		Store:               metering.NewStore(gdb),
		Operator:            &masterSandboxOperator{nodeHTTPPort: nodePort},
		MetaSync:            lifecyclePauseLockSync{},
		NodeMeteringPort:    nodePort,
		NodeMeteringToken:   nodeToken,
		NodeFetchTimeout:    nodeFetchTimeout,
		CollectionInterval:  collectInterval,
		EnforcementInterval: enforceInterval,
		WebhookPushInterval: webhookInterval,
	})
	metering.SetDefault(svc)

	// Register on existing upstream lifecycle hook chains (zero invasive edits!).
	sandbox.RegisterAfterCreateSandboxSuccessHook(func(hctx context.Context, sandboxID, hostID, hostIP string, req *sandboxtypes.CreateCubeSandboxReq) error {
		rec := buildMeteringCreateRecord(sandboxID, hostID, hostIP, req)
		if err := svc.RecordCreate(hctx, rec); err != nil {
			log.G(hctx).Warnf("metering: record create sandbox=%s failed: %v", sandboxID, err)
		}
		return nil
	})
	sandbox.RegisterAfterUpdateSandboxSuccessHook(func(hctx context.Context, sandboxID, _, action, _ string) {
		switch action {
		case "pause":
			if err := svc.RecordPause(hctx, sandboxID, "api", time.Now().UTC()); err != nil {
				log.G(hctx).Warnf("metering: record pause sandbox=%s failed: %v", sandboxID, err)
			}
		case "resume":
			if err := svc.RecordResume(hctx, sandboxID, "api", time.Now().UTC()); err != nil {
				log.G(hctx).Warnf("metering: record resume sandbox=%s failed: %v", sandboxID, err)
			}
		}
	})
	onDestroy := func(hctx context.Context, sandboxID string) error {
		reason := webhook.KillReasonFromContext(hctx)
		if err := svc.RecordTerminate(hctx, sandboxID, reason, time.Now().UTC()); err != nil {
			log.G(hctx).Warnf("metering: record terminate sandbox=%s failed: %v", sandboxID, err)
		}
		return nil
	}
	sandbox.RegisterAfterDestroySandboxSuccessHook(onDestroy)
	task.RegisterAfterDestroyTaskSuccessHook(onDestroy)

	// Wrap the installed webhook publisher so checkpointed/updated events also
	// enter the durable metering event outbox without altering upstream behavior.
	tee := &meteringWebhookTee{next: a.WebhookPublisher(), svc: svc}
	sandbox.SetWebhookPublisher(tee)
	task.SetWebhookPublisher(tee)
	templatecenter.SetWebhookPublisher(tee)

	svc.StartBackground(ctx)
	log.G(ctx).Infof("metering: multi-tenant metering & enforcement plane started (collect=%s enforce=%s)",
		collectInterval, enforceInterval)
}

func buildMeteringCreateRecord(sandboxID, hostID, hostIP string, req *sandboxtypes.CreateCubeSandboxReq) metering.CreateRecord {
	rec := metering.CreateRecord{
		SandboxID:  sandboxID,
		NodeID:     hostID,
		NodeIP:     hostIP,
		OccurredAt: time.Now().UTC(),
	}
	if req == nil {
		return rec
	}
	rec.InstanceType = req.InstanceType
	if req.Annotations != nil {
		rec.TemplateID = req.Annotations[constants.CubeAnnotationAppSnapshotTemplateID]
		if rawDisk := strings.TrimSpace(req.Annotations[constants.CubeAnnotationsSystemDiskSize]); rawDisk != "" {
			if gib, err := strconv.Atoi(rawDisk); err == nil && gib > 0 {
				rec.DiskSizeMB = gib * 1024
			}
		}
	}
	if len(req.Labels) > 0 {
		meta := make(map[string]string, len(req.Labels))
		for k, v := range req.Labels {
			if webhook.IsUserMetadataKey(k) {
				meta[k] = v
			}
		}
		rec.Metadata = meta
	}
	if len(req.Containers) > 0 && req.Containers[0] != nil && req.Containers[0].Resources != nil {
		if q, err := resource.ParseQuantity(req.Containers[0].Resources.Cpu); err == nil && q.MilliValue() > 0 {
			rec.CPUMilli = int(q.MilliValue())
		}
		if q, err := resource.ParseQuantity(req.Containers[0].Resources.Mem); err == nil && q.Value() > 0 {
			rec.MemoryMB = int(q.Value() / (1024 * 1024))
		}
	}
	return rec
}

func parseEnvInt(key string, fallback int) int {
	if raw := strings.TrimSpace(os.Getenv(key)); raw != "" {
		if v, err := strconv.Atoi(raw); err == nil && v > 0 {
			return v
		}
	}
	return fallback
}

func parseEnvDuration(key string, fallback time.Duration) time.Duration {
	if raw := strings.TrimSpace(os.Getenv(key)); raw != "" {
		if d, err := time.ParseDuration(raw); err == nil && d > 0 {
			return d
		}
	}
	return fallback
}
