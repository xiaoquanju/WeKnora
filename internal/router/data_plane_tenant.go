package router

import (
	stderrors "errors"
	"net/http"
	"strconv"
	"strings"

	"github.com/Tencent/WeKnora/internal/dataplane"
	apperrors "github.com/Tencent/WeKnora/internal/errors"
	"github.com/Tencent/WeKnora/internal/logger"
	"github.com/Tencent/WeKnora/internal/types"
	"github.com/gin-gonic/gin"
	"gorm.io/gorm"
)

// DataPlaneTenantHandlers lets a workspace inspect and configure its dedicated
// knowledge data plane. Mounted under /tenants/:id/data-plane; workspace
// Admin+/Owner or a system admin may call it.
type DataPlaneTenantHandlers struct {
	manager *dataplane.Manager
}

// NewDataPlaneTenantHandlers builds the workspace-facing handlers.
func NewDataPlaneTenantHandlers(control *gorm.DB, router dataplane.Router) *DataPlaneTenantHandlers {
	return &DataPlaneTenantHandlers{manager: dataplane.NewManager(control, router)}
}

func parseTenantDataPlaneID(c *gin.Context) (uint64, bool) {
	id, err := strconv.ParseUint(strings.TrimSpace(c.Param("id")), 10, 64)
	if err != nil || id == 0 {
		_ = c.Error(apperrors.NewValidationError("invalid workspace id"))
		return 0, false
	}
	return id, true
}

// abortDataPlaneTenantError maps manager errors to safe client responses.
// Driver, migration and probe errors can carry host names, user names and DSN
// fragments, so they are logged and replaced with a generic message.
func abortDataPlaneTenantError(c *gin.Context, message string, err error) {
	ctx := c.Request.Context()
	switch {
	case stderrors.Is(err, dataplane.ErrTenantNotFound):
		_ = c.Error(apperrors.NewNotFoundError("workspace not found"))
	case stderrors.Is(err, dataplane.ErrNotDedicated):
		_ = c.Error(apperrors.NewBadRequestError("workspace does not use a dedicated data plane"))
	case stderrors.Is(err, dataplane.ErrAlreadyConfigured):
		_ = c.Error(apperrors.NewConflictError("workspace dedicated data plane is already configured"))
	case stderrors.Is(err, dataplane.ErrInvalidConfig):
		logger.Warnf(ctx, "[DataPlane] invalid dedicated data plane configuration: %v", err)
		_ = c.Error(apperrors.NewValidationError("invalid connection configuration"))
	default:
		logger.Errorf(ctx, "[DataPlane] %s: %v", message, err)
		_ = c.Error(apperrors.NewInternalServerError(message))
	}
}

// Get returns the workspace's data plane mode, configuration state and the
// masked PostgreSQL connection settings.
func (h *DataPlaneTenantHandlers) Get(c *gin.Context) {
	tenantID, ok := parseTenantDataPlaneID(c)
	if !ok {
		return
	}
	view, err := h.manager.Status(c.Request.Context(), tenantID)
	if err != nil {
		abortDataPlaneTenantError(c, "failed to read the data plane status", err)
		return
	}
	c.JSON(http.StatusOK, gin.H{"success": true, "data": view})
}

type dataPlaneConfigureRequest struct {
	ConnectionConfig *types.ConnectionConfig `json:"connection_config"`
}

// Configure binds a PostgreSQL instance to a workspace that was created in
// dedicated mode without connection details. The mode cannot be changed here;
// a workspace that already has a store must use the admin lifecycle endpoints.
func (h *DataPlaneTenantHandlers) Configure(c *gin.Context) {
	tenantID, ok := parseTenantDataPlaneID(c)
	if !ok {
		return
	}
	var req dataPlaneConfigureRequest
	if err := c.ShouldBindJSON(&req); err != nil || req.ConnectionConfig == nil {
		_ = c.Error(apperrors.NewValidationError("connection_config is required"))
		return
	}
	ctx := c.Request.Context()
	actor := strings.TrimSpace(types.CallerFromContext(ctx).UserID)
	if actor == "" {
		actor = "system"
	}
	if err := h.manager.Bind(ctx, tenantID, *req.ConnectionConfig, actor); err != nil {
		abortDataPlaneTenantError(c, "failed to initialize the dedicated PostgreSQL instance", err)
		return
	}
	view, err := h.manager.Status(ctx, tenantID)
	if err != nil {
		abortDataPlaneTenantError(c, "failed to read the data plane status", err)
		return
	}
	c.JSON(http.StatusOK, gin.H{"success": true, "data": view})
}

// RegisterTenantDataPlaneRoutes registers the workspace-scoped data plane
// configuration endpoints. JWT callers need Admin+ in the active workspace
// (system admins pass), and the path :id must match the active workspace.
// Machine callers need a full-access tenant key or manage_tenant_settings; a
// platform key reaches other workspaces through X-Tenant-ID, so it must also
// carry system_tenants_manage.
func RegisterTenantDataPlaneRoutes(r *gin.RouterGroup, h *DataPlaneTenantHandlers, g *rbacGuards) {
	policy := apiKeyManageTenantSettings(apiKeyFullAccess()).
		WithPlatformCapability(types.APIKeyCapabilitySystemTenantsManage)
	g.apiKeyRoute(r, http.MethodGet, "/tenants/:id/data-plane", policy,
		g.PathTenantMatch(), g.AdminOrSystemAdmin(), h.Get)
	g.apiKeyRoute(r, http.MethodPut, "/tenants/:id/data-plane", policy,
		g.PathTenantMatch(), g.AdminOrSystemAdmin(), h.Configure)
}
