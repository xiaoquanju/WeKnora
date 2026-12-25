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
	"gorm.io/gorm"
)

// DataPlaneAdminHandlers exposes the dedicated knowledge data plane state.
// Routes are mounted under the SystemAdmin-only group.
type DataPlaneAdminHandlers struct {
	manager *dataplane.Manager
}

// NewDataPlaneAdminHandlers builds the management handlers.
func NewDataPlaneAdminHandlers(control *gorm.DB, router dataplane.Router) *DataPlaneAdminHandlers {
	return &DataPlaneAdminHandlers{manager: dataplane.NewManager(control, router)}
}

func parseTenantIDForDataPlane(c *gin.Context) (uint64, bool) {
	id, err := strconv.ParseUint(c.Param("id"), 10, 64)
	if err != nil || id == 0 {
		c.JSON(http.StatusBadRequest, gin.H{"error": "invalid tenant id"})
		return 0, false
	}
	return id, true
}

// writeDataPlaneError maps a manager error to a response. Driver, migration
// and probe errors can carry host names, user names and DSN fragments, so the
// raw text is logged and never returned — only the sentinel cases get a
// specific status and message.
func writeDataPlaneError(c *gin.Context, status int, message string, err error) {
	switch {
	case errors.Is(err, dataplane.ErrTenantNotFound):
		c.JSON(http.StatusNotFound, gin.H{"error": "tenant not found"})
	case errors.Is(err, dataplane.ErrStoreMissing):
		c.JSON(http.StatusNotFound, gin.H{"error": "tenant has no dedicated data plane"})
	case errors.Is(err, dataplane.ErrNotDedicated):
		c.JSON(http.StatusConflict, gin.H{"error": "tenant does not use a dedicated data plane"})
	case errors.Is(err, dataplane.ErrAlreadyConfigured):
		c.JSON(http.StatusConflict, gin.H{"error": "tenant dedicated data plane is already configured"})
	case errors.Is(err, dataplane.ErrInvalidConfig):
		logger.Warnf(c.Request.Context(), "[DataPlaneAdmin] invalid dedicated data plane configuration: %v", err)
		c.JSON(http.StatusBadRequest, gin.H{"error": "invalid connection configuration"})
	default:
		logger.Errorf(c.Request.Context(), "[DataPlaneAdmin] %s: %v", message, err)
		c.JSON(status, gin.H{"error": message})
	}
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
	default:
		c.JSON(http.StatusBadRequest, gin.H{"error": "action must be probe, disable, enable or configure"})
		return
	}
	view, err := h.manager.Status(ctx, tenantID)
	if err != nil {
		writeDataPlaneError(c, http.StatusInternalServerError, "failed to read the data plane status", err)
		return
	}
	c.JSON(http.StatusOK, view)
}
