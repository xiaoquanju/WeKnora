package router

import (
	"errors"
	"net/http"
	"strconv"
	"strings"

	"github.com/Tencent/WeKnora/internal/dataplane"
	"github.com/Tencent/WeKnora/internal/logger"
	"github.com/Tencent/WeKnora/internal/types"
	"github.com/gin-gonic/gin"
)

// DataPlaneAdminHandlers exposes the dedicated knowledge data plane state.
// Routes are mounted under the SystemAdmin-only group.
type DataPlaneAdminHandlers struct {
	manager *dataplane.Manager
}

// NewDataPlaneAdminHandlers builds the management handlers.
func NewDataPlaneAdminHandlers(manager *dataplane.Manager) *DataPlaneAdminHandlers {
	return &DataPlaneAdminHandlers{manager: manager}
}

func parseTenantIDForDataPlane(c *gin.Context) (uint64, bool) {
	id, err := strconv.ParseUint(c.Param("id"), 10, 64)
	if err != nil || id == 0 {
		c.JSON(http.StatusBadRequest, gin.H{"error": "invalid tenant id"})
		return 0, false
	}
	return id, true
}

// dataPlaneErrorStatus maps a manager sentinel error to an HTTP status and a
// fixed message. ok=false means the error is not a sentinel: driver,
// migration and probe errors can carry host names, user names and DSN
// fragments, so callers log them and return a generic message instead. Both
// the admin and the workspace endpoints use this one mapping.
func dataPlaneErrorStatus(err error) (status int, message string, ok bool) {
	switch {
	case errors.Is(err, dataplane.ErrTenantNotFound):
		return http.StatusNotFound, "workspace not found", true
	case errors.Is(err, dataplane.ErrStoreMissing):
		return http.StatusNotFound, "workspace has no configured dedicated data plane", true
	case errors.Is(err, dataplane.ErrNotDedicated):
		return http.StatusConflict, "workspace does not use a dedicated data plane", true
	case errors.Is(err, dataplane.ErrAlreadyConfigured):
		return http.StatusConflict, "workspace dedicated data plane is already configured", true
	case errors.Is(err, dataplane.ErrInvalidConfig):
		return http.StatusBadRequest, "invalid connection configuration", true
	}
	return 0, "", false
}

func writeDataPlaneError(c *gin.Context, status int, message string, err error) {
	if code, msg, ok := dataPlaneErrorStatus(err); ok {
		if code == http.StatusBadRequest {
			logger.Warnf(c.Request.Context(), "[DataPlaneAdmin] %s: %v", msg, err)
		}
		c.JSON(code, gin.H{"error": msg})
		return
	}
	logger.Errorf(c.Request.Context(), "[DataPlaneAdmin] %s: %v", message, err)
	c.JSON(status, gin.H{"error": message})
}

// GetDataPlaneStatus returns mode, connection status, capabilities and last probe time.
func (h *DataPlaneAdminHandlers) GetDataPlaneStatus(c *gin.Context) {
	tenantID, ok := parseTenantIDForDataPlane(c)
	if !ok {
		return
	}
	view, err := h.manager.Status(c.Request.Context(), tenantID)
	if err != nil {
		writeDataPlaneError(c, http.StatusInternalServerError, "failed to read the data plane status", err)
		return
	}
	c.JSON(http.StatusOK, view)
}

type dataPlanePutRequest struct {
	Action           string                  `json:"action"`
	ConnectionConfig *types.ConnectionConfig `json:"connection_config,omitempty"`
}

// UpdateDataPlaneStatus handles lifecycle actions and late binding of the
// PostgreSQL connection for a tenant that was created in dedicated mode
// without connection_config.
func (h *DataPlaneAdminHandlers) UpdateDataPlaneStatus(c *gin.Context) {
	tenantID, ok := parseTenantIDForDataPlane(c)
	if !ok {
		return
	}
	var req dataPlanePutRequest
	if err := c.ShouldBindJSON(&req); err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": "invalid request body"})
		return
	}
	ctx := c.Request.Context()
	action := strings.TrimSpace(req.Action)
	if action == "" && req.ConnectionConfig != nil {
		action = "configure"
	}
	switch action {
	case "configure":
		if req.ConnectionConfig == nil {
			c.JSON(http.StatusBadRequest, gin.H{"error": "connection_config is required"})
			return
		}
		actor := strings.TrimSpace(types.CallerFromContext(ctx).UserID)
		if actor == "" {
			actor = "admin"
		}
		if err := h.manager.Bind(ctx, tenantID, *req.ConnectionConfig, actor); err != nil {
			// A sentinel error already carries its own status; anything else is
			// a server-side failure (control-plane rows, migration, probe) and
			// must not be reported as a malformed request.
			writeDataPlaneError(c, http.StatusInternalServerError,
				"failed to configure the dedicated data plane", err)
			return
		}
	case "probe":
		if _, err := h.manager.Reprobe(ctx, tenantID); err != nil {
			writeDataPlaneError(c, http.StatusBadGateway, "failed to probe the dedicated data plane", err)
			return
		}
	case "disable":
		if err := h.manager.Disable(ctx, tenantID); err != nil {
			writeDataPlaneError(c, http.StatusInternalServerError, "failed to disable the dedicated data plane", err)
			return
		}
	case "enable":
		if err := h.manager.Enable(ctx, tenantID); err != nil {
			writeDataPlaneError(c, http.StatusBadGateway, "failed to enable the dedicated data plane", err)
			return
		}
	case "upgrade":
		if _, err := h.manager.Upgrade(ctx, tenantID); err != nil {
			writeDataPlaneError(c, http.StatusBadGateway, "failed to upgrade the dedicated data plane schema", err)
			return
		}
	default:
		c.JSON(http.StatusBadRequest, gin.H{"error": "action must be probe, upgrade, disable, enable or configure"})
		return
	}
	view, err := h.manager.Status(ctx, tenantID)
	if err != nil {
		writeDataPlaneError(c, http.StatusInternalServerError, "failed to read the data plane status", err)
		return
	}
	c.JSON(http.StatusOK, view)
}
