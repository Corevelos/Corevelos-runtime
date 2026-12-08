// Copyright (c) 2026 Corevelos.
// SPDX-License-Identifier: Apache-2.0

package metering

import (
	"errors"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/gin-gonic/gin"
)

// RegisterRoutes mounts the isolated /cube/metering/* endpoints onto a Gin
// router group (called via a single 1-line hook in CubeMaster/pkg/server/server.go).
func RegisterRoutes(group *gin.RouterGroup, svcFn func() *Service) {
	if group == nil {
		return
	}
	h := &httpHandlers{svcFn: svcFn}
	m := group.Group("/metering")
	{
		m.GET("/events", h.listEvents)
		m.GET("/fleet", h.listFleet)
		m.GET("/sandboxes/:sandbox_id", h.getSandbox)
		m.GET("/usage/summary", h.usageSummary)
		m.GET("/storage", h.storageBreakdown)

		// Runtime enforcement controls
		m.POST("/sandboxes/:sandbox_id/enforcement", h.updateSandboxEnforcement)
		m.POST("/sandboxes/:sandbox_id/pause-lock", h.pauseLockSandbox)
		m.POST("/sandboxes/:sandbox_id/unlock", h.unlockSandbox)
		m.POST("/tenants/:tenant_id/stop", h.stopTenant)

		m.GET("/policies", h.listPolicies)
		m.GET("/policies/:scope_type/:scope_id", h.getPolicy)
		m.PUT("/policies/:scope_type/:scope_id", h.upsertPolicy)
		m.DELETE("/policies/:scope_type/:scope_id", h.deletePolicy)

		// Durable cursor-backed webhook subscriptions (CloudEvents/OpenMeter/Lago/Flexprice)
		m.GET("/webhooks", h.listWebhooks)
		m.POST("/webhooks", h.createWebhook)
		m.DELETE("/webhooks/:id", h.deleteWebhook)
	}
}

type httpHandlers struct {
	svcFn func() *Service
}

func (h *httpHandlers) service(c *gin.Context) (*Service, bool) {
	if h.svcFn == nil {
		c.JSON(http.StatusServiceUnavailable, gin.H{"error": "metering service not initialized"})
		return nil, false
	}
	svc := h.svcFn()
	if svc == nil || svc.Store() == nil {
		c.JSON(http.StatusServiceUnavailable, gin.H{"error": "metering service not initialized"})
		return nil, false
	}
	return svc, true
}

func (h *httpHandlers) listEvents(c *gin.Context) {
	svc, ok := h.service(c)
	if !ok {
		return
	}
	q := EventQuery{
		Subject:   strings.TrimSpace(c.Query("subject")),
		TenantID:  strings.TrimSpace(c.Query("tenant_id")),
		ProjectID: strings.TrimSpace(c.Query("project_id")),
		SandboxID: strings.TrimSpace(c.Query("sandbox_id")),
		EventType: strings.TrimSpace(c.Query("type")),
		Format:    strings.TrimSpace(c.Query("format")),
	}
	if raw := strings.TrimSpace(c.Query("after_seq")); raw != "" {
		v, err := strconv.ParseInt(raw, 10, 64)
		if err != nil || v < 0 {
			c.JSON(http.StatusBadRequest, gin.H{"error": "invalid after_seq"})
			return
		}
		q.AfterSeq = v
	}
	if raw := strings.TrimSpace(c.Query("cursor")); raw != "" && q.AfterSeq == 0 {
		v, err := strconv.ParseInt(raw, 10, 64)
		if err != nil || v < 0 {
			c.JSON(http.StatusBadRequest, gin.H{"error": "invalid cursor"})
			return
		}
		q.AfterSeq = v
	}
	if raw := strings.TrimSpace(c.Query("limit")); raw != "" {
		v, err := strconv.Atoi(raw)
		if err != nil || v <= 0 {
			c.JSON(http.StatusBadRequest, gin.H{"error": "invalid limit"})
			return
		}
		q.Limit = v
	}
	if raw := strings.TrimSpace(c.Query("since")); raw != "" {
		ts, err := time.Parse(time.RFC3339, raw)
		if err != nil {
			c.JSON(http.StatusBadRequest, gin.H{"error": "invalid since timestamp (RFC3339)"})
			return
		}
		q.Since = &ts
	}
	if raw := strings.TrimSpace(c.Query("until")); raw != "" {
		ts, err := time.Parse(time.RFC3339, raw)
		if err != nil {
			c.JSON(http.StatusBadRequest, gin.H{"error": "invalid until timestamp (RFC3339)"})
			return
		}
		q.Until = &ts
	}

	resp, err := svc.QueryEvents(c.Request.Context(), q)
	if err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": err.Error()})
		return
	}
	c.Header("X-Next-Cursor", strconv.FormatInt(resp.NextCursor, 10))
	c.Header("X-Latest-Seq", strconv.FormatInt(resp.LatestSeq, 10))
	c.JSON(http.StatusOK, resp)
}

func (h *httpHandlers) listFleet(c *gin.Context) {
	svc, ok := h.service(c)
	if !ok {
		return
	}
	q := FleetQuery{
		AfterSandboxID:    strings.TrimSpace(c.Query("cursor")),
		TenantID:          strings.TrimSpace(c.Query("tenant_id")),
		ProjectID:         strings.TrimSpace(c.Query("project_id")),
		Subject:           strings.TrimSpace(c.Query("subject")),
		State:             strings.TrimSpace(c.Query("state")),
		IncludeTerminated: strings.EqualFold(strings.TrimSpace(c.Query("include_terminated")), "true"),
	}
	if raw := strings.TrimSpace(c.Query("limit")); raw != "" {
		v, err := strconv.Atoi(raw)
		if err != nil || v <= 0 {
			c.JSON(http.StatusBadRequest, gin.H{"error": "invalid limit"})
			return
		}
		q.Limit = v
	}
	resp, err := svc.QueryFleet(c.Request.Context(), q)
	if err != nil {
		c.JSON(http.StatusInternalServerError, gin.H{"error": err.Error()})
		return
	}
	if resp.NextCursor != "" {
		c.Header("X-Next-Cursor", resp.NextCursor)
	}
	c.JSON(http.StatusOK, resp)
}

func (h *httpHandlers) getSandbox(c *gin.Context) {
	svc, ok := h.service(c)
	if !ok {
		return
	}
	view, err := svc.GetSandboxView(c.Request.Context(), c.Param("sandbox_id"))
	if errors.Is(err, ErrNotFound) {
		c.JSON(http.StatusNotFound, gin.H{"error": "sandbox not found"})
		return
	}
	if err != nil {
		c.JSON(http.StatusInternalServerError, gin.H{"error": err.Error()})
		return
	}
	c.JSON(http.StatusOK, view)
}

func (h *httpHandlers) usageSummary(c *gin.Context) {
	svc, ok := h.service(c)
	if !ok {
		return
	}
	resp, err := svc.QueryUsageSummary(
		c.Request.Context(),
		strings.TrimSpace(c.Query("tenant_id")),
		strings.TrimSpace(c.Query("project_id")),
		strings.TrimSpace(c.Query("subject")),
	)
	if err != nil {
		c.JSON(http.StatusInternalServerError, gin.H{"error": err.Error()})
		return
	}
	c.JSON(http.StatusOK, resp)
}

func (h *httpHandlers) storageBreakdown(c *gin.Context) {
	svc, ok := h.service(c)
	if !ok {
		return
	}
	resp, err := svc.QueryStorageBreakdown(c.Request.Context())
	if err != nil {
		c.JSON(http.StatusInternalServerError, gin.H{"error": err.Error()})
		return
	}
	c.JSON(http.StatusOK, resp)
}

func (h *httpHandlers) updateSandboxEnforcement(c *gin.Context) {
	svc, ok := h.service(c)
	if !ok {
		return
	}
	var req EnforcementUpdateRequest
	if err := c.ShouldBindJSON(&req); err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": err.Error()})
		return
	}
	row, err := svc.SetSandboxEnforcement(c.Request.Context(), c.Param("sandbox_id"), req)
	if errors.Is(err, ErrNotFound) {
		c.JSON(http.StatusNotFound, gin.H{"error": "sandbox not found"})
		return
	}
	if err != nil {
		c.JSON(http.StatusInternalServerError, gin.H{"error": err.Error()})
		return
	}
	c.JSON(http.StatusOK, row)
}

func (h *httpHandlers) pauseLockSandbox(c *gin.Context) {
	svc, ok := h.service(c)
	if !ok {
		return
	}
	var req PauseLockRequest
	_ = c.ShouldBindJSON(&req)
	row, err := svc.PauseLockSandbox(c.Request.Context(), c.Param("sandbox_id"), req.Reason)
	if errors.Is(err, ErrNotFound) {
		c.JSON(http.StatusNotFound, gin.H{"error": "sandbox not found"})
		return
	}
	if err != nil {
		c.JSON(http.StatusConflict, gin.H{"error": err.Error()})
		return
	}
	c.JSON(http.StatusOK, row)
}

func (h *httpHandlers) unlockSandbox(c *gin.Context) {
	svc, ok := h.service(c)
	if !ok {
		return
	}
	row, err := svc.UnlockSandbox(c.Request.Context(), c.Param("sandbox_id"))
	if errors.Is(err, ErrNotFound) {
		c.JSON(http.StatusNotFound, gin.H{"error": "sandbox not found"})
		return
	}
	if err != nil {
		c.JSON(http.StatusInternalServerError, gin.H{"error": err.Error()})
		return
	}
	c.JSON(http.StatusOK, row)
}

func (h *httpHandlers) stopTenant(c *gin.Context) {
	svc, ok := h.service(c)
	if !ok {
		return
	}
	var req TenantStopRequest
	if c.Request.ContentLength > 0 {
		if err := c.ShouldBindJSON(&req); err != nil {
			c.JSON(http.StatusBadRequest, gin.H{"error": err.Error()})
			return
		}
	}
	resp, err := svc.StopTenant(c.Request.Context(), c.Param("tenant_id"), req)
	if err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": err.Error()})
		return
	}
	c.JSON(http.StatusOK, resp)
}

func (h *httpHandlers) listPolicies(c *gin.Context) {
	svc, ok := h.service(c)
	if !ok {
		return
	}
	rows, err := svc.Store().ListPolicies(c.Request.Context(), strings.TrimSpace(c.Query("scope_type")))
	if err != nil {
		c.JSON(http.StatusInternalServerError, gin.H{"error": err.Error()})
		return
	}
	c.JSON(http.StatusOK, gin.H{"policies": rows})
}

func (h *httpHandlers) getPolicy(c *gin.Context) {
	svc, ok := h.service(c)
	if !ok {
		return
	}
	row, err := svc.Store().GetPolicy(c.Request.Context(), c.Param("scope_type"), c.Param("scope_id"))
	if errors.Is(err, ErrNotFound) {
		c.JSON(http.StatusNotFound, gin.H{"error": "policy not found"})
		return
	}
	if err != nil {
		c.JSON(http.StatusInternalServerError, gin.H{"error": err.Error()})
		return
	}
	c.JSON(http.StatusOK, row)
}

func (h *httpHandlers) upsertPolicy(c *gin.Context) {
	svc, ok := h.service(c)
	if !ok {
		return
	}
	scopeType := strings.ToLower(strings.TrimSpace(c.Param("scope_type")))
	if scopeType != ScopeSandbox && scopeType != ScopeTenant && scopeType != ScopeProject {
		c.JSON(http.StatusBadRequest, gin.H{"error": "scope_type must be sandbox, tenant, or project"})
		return
	}
	scopeID := strings.TrimSpace(c.Param("scope_id"))
	if scopeID == "" {
		c.JSON(http.StatusBadRequest, gin.H{"error": "scope_id is required"})
		return
	}
	var req PolicyUpsertRequest
	if err := c.ShouldBindJSON(&req); err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": err.Error()})
		return
	}
	row := &EnforcementPolicyRow{
		ScopeType:              scopeType,
		ScopeID:                scopeID,
		FreezeNewCreates:       req.FreezeNewCreates,
		FreezeResumes:          req.FreezeResumes,
		HardMaxLifetimeSeconds: req.HardMaxLifetimeSeconds,
		Reason:                 req.Reason,
		ExpiresAt:              req.ExpiresAt,
	}
	if err := svc.Store().UpsertPolicy(c.Request.Context(), row); err != nil {
		c.JSON(http.StatusInternalServerError, gin.H{"error": err.Error()})
		return
	}
	c.JSON(http.StatusOK, row)
}

func (h *httpHandlers) deletePolicy(c *gin.Context) {
	svc, ok := h.service(c)
	if !ok {
		return
	}
	if err := svc.Store().DeletePolicy(c.Request.Context(), c.Param("scope_type"), c.Param("scope_id")); err != nil {
		c.JSON(http.StatusInternalServerError, gin.H{"error": err.Error()})
		return
	}
	c.Status(http.StatusNoContent)
}

func (h *httpHandlers) listWebhooks(c *gin.Context) {
	svc, ok := h.service(c)
	if !ok {
		return
	}
	views, err := svc.ListWebhookSubscriptions(c.Request.Context())
	if err != nil {
		c.JSON(http.StatusInternalServerError, gin.H{"error": err.Error()})
		return
	}
	c.JSON(http.StatusOK, gin.H{"webhooks": views})
}

func (h *httpHandlers) createWebhook(c *gin.Context) {
	svc, ok := h.service(c)
	if !ok {
		return
	}
	var req WebhookSubscriptionRequest
	if err := c.ShouldBindJSON(&req); err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": err.Error()})
		return
	}
	view, err := svc.CreateWebhookSubscription(c.Request.Context(), req)
	if err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": err.Error()})
		return
	}
	c.JSON(http.StatusCreated, view)
}

func (h *httpHandlers) deleteWebhook(c *gin.Context) {
	svc, ok := h.service(c)
	if !ok {
		return
	}
	if err := svc.DeleteWebhookSubscription(c.Request.Context(), c.Param("id")); err != nil {
		c.JSON(http.StatusInternalServerError, gin.H{"error": err.Error()})
		return
	}
	c.Status(http.StatusNoContent)
}
