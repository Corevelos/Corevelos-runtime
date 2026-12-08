// Copyright (c) 2026 Corevelos.
// SPDX-License-Identifier: Apache-2.0

package metering

import (
	"bytes"
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"net/http"
	"strings"
	"time"
)

const defaultWebhookBatchSize = 100

// WebhookPusher delivers durable events from t_cube_metering_event to
// registered subscriptions in CloudEvents / OpenMeter / Lago / Flexprice
// formats, advancing last_acked_seq ONLY after a 2xx acknowledgement.
type WebhookPusher struct {
	store  *Store
	client *http.Client
	now    func() time.Time
}

func NewWebhookPusher(store *Store, client *http.Client, now func() time.Time) *WebhookPusher {
	if client == nil {
		client = &http.Client{Timeout: 10 * time.Second}
	}
	if now == nil {
		now = time.Now
	}
	return &WebhookPusher{store: store, client: client, now: now}
}

// DeliverPendingOnce delivers one batch per enabled subscription and persists
// updated cursors so process restarts never lose or duplicate unacked events.
func (p *WebhookPusher) DeliverPendingOnce(ctx context.Context) error {
	if p == nil || p.store == nil {
		return nil
	}
	subs, err := p.store.ListWebhooks(ctx)
	if err != nil {
		return err
	}
	for _, sub := range subs {
		if !sub.Enabled {
			continue
		}
		_ = p.deliverSubscription(ctx, sub)
	}
	return nil
}

func (p *WebhookPusher) deliverSubscription(ctx context.Context, sub WebhookSubscriptionRow) error {
	rows, _, _, err := p.store.QueryEvents(ctx, EventQuery{
		AfterSeq: sub.LastAckedSeq,
		Limit:    defaultWebhookBatchSize,
	})
	if err != nil || len(rows) == 0 {
		return err
	}

	var allowedTypes []string
	_ = json.Unmarshal([]byte(sub.EventTypesJSON), &allowedTypes)
	typeFilter := make(map[string]struct{}, len(allowedTypes))
	for _, t := range allowedTypes {
		if tt := strings.TrimSpace(t); tt != "" {
			typeFilter[tt] = struct{}{}
		}
	}

	var customHeaders map[string]string
	_ = json.Unmarshal([]byte(sub.HeadersJSON), &customHeaders)

	format, err := NormalizeFormat(sub.Format)
	if err != nil {
		format = FormatCloudEvents
	}

	projected := make([]any, 0, len(rows))
	var maxSeq int64
	for _, r := range rows {
		if r.Seq > maxSeq {
			maxSeq = r.Seq
		}
		if len(typeFilter) > 0 {
			if _, ok := typeFilter[r.EventType]; !ok {
				continue
			}
		}
		ev, pErr := ProjectEvent(r, format)
		if pErr != nil {
			continue
		}
		projected = append(projected, ev)
	}

	// If every event in the window was filtered out by event_types, advance
	// cursor cleanly without sending an empty HTTP request.
	if len(projected) == 0 {
		return p.store.AdvanceWebhookCursor(ctx, sub.ID, maxSeq, nil, "")
	}

	body, contentType, err := encodeWebhookBatch(format, projected)
	if err != nil {
		_ = p.store.AdvanceWebhookCursor(ctx, sub.ID, 0, nil, err.Error())
		return err
	}

	req, err := http.NewRequestWithContext(ctx, http.MethodPost, sub.URL, bytes.NewReader(body))
	if err != nil {
		_ = p.store.AdvanceWebhookCursor(ctx, sub.ID, 0, nil, err.Error())
		return err
	}
	req.Header.Set("Content-Type", contentType)
	req.Header.Set("X-Cube-Metering-Format", format)
	req.Header.Set("X-Cube-Metering-Subscription-ID", sub.ID)
	req.Header.Set("X-Cube-Metering-Cursor-Seq", fmt.Sprintf("%d", maxSeq))
	for k, v := range customHeaders {
		if strings.TrimSpace(k) != "" {
			req.Header.Set(k, v)
		}
	}
	if sub.Secret != "" {
		mac := hmac.New(sha256.New, []byte(sub.Secret))
		mac.Write(body)
		req.Header.Set("X-Cube-Signature-256", "sha256="+hex.EncodeToString(mac.Sum(nil)))
	}

	resp, err := p.client.Do(req)
	if err != nil {
		_ = p.store.AdvanceWebhookCursor(ctx, sub.ID, 0, nil, err.Error())
		return err
	}
	defer resp.Body.Close()

	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		errMsg := fmt.Sprintf("webhook HTTP %d", resp.StatusCode)
		_ = p.store.AdvanceWebhookCursor(ctx, sub.ID, 0, nil, errMsg)
		return fmt.Errorf("%s", errMsg)
	}

	deliveredAt := p.now().UTC()
	return p.store.AdvanceWebhookCursor(ctx, sub.ID, maxSeq, &deliveredAt, "")
}

func encodeWebhookBatch(format string, events []any) ([]byte, string, error) {
	switch format {
	case FormatOpenMeter, FormatCloudEvents:
		// CNCF CloudEvents HTTP Batch format (natively accepted by OpenMeter POST /api/v1/events).
		b, err := json.Marshal(events)
		return b, "application/cloudevents-batch+json", err
	case FormatLago:
		// Lago batch endpoint format: {"events": [...]}
		b, err := json.Marshal(map[string]any{"events": events})
		return b, ContentTypeJSON, err
	case FormatFlexprice:
		// Flexprice batch endpoint format: {"events": [...]}
		b, err := json.Marshal(map[string]any{"events": events})
		return b, ContentTypeJSON, err
	default:
		b, err := json.Marshal(events)
		return b, ContentTypeJSON, err
	}
}
