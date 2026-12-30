package router

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/Tencent/WeKnora/internal/config"
	"github.com/Tencent/WeKnora/internal/dataplane"
	"github.com/Tencent/WeKnora/internal/middleware"
	"github.com/Tencent/WeKnora/internal/types"
	"github.com/gin-gonic/gin"
	"github.com/stretchr/testify/require"
	"gorm.io/driver/sqlite"
	"gorm.io/gorm"
)

func setupDataPlaneTenantRoutes(
	t *testing.T, role types.TenantRole, tenantID uint64,
) (*gin.Engine, *rbacGuards, *gorm.DB) {
	t.Helper()
	gin.SetMode(gin.TestMode)
	control, err := gorm.Open(sqlite.Open(":memory:"), &gorm.Config{})
	require.NoError(t, err)
	sqlDB, err := control.DB()
	require.NoError(t, err)
	sqlDB.SetMaxOpenConns(1)
	t.Cleanup(func() { _ = sqlDB.Close() })
	require.NoError(t, control.AutoMigrate(&types.Tenant{}, &types.TenantDataStore{}, &types.Knowledge{}))
	require.NoError(t, control.Create(&types.Tenant{ID: 10000, Name: "shared"}).Error)
	require.NoError(t, control.Create(&types.Tenant{
		ID: 10001, Name: "dedicated", KnowledgeDataPlaneMode: types.KnowledgeDataPlaneDedicated,
	}).Error)

	enforce := true
	cfg := &config.Config{Tenant: &config.TenantConfig{EnableRBAC: &enforce}}
	r := gin.New()
	r.Use(middleware.ErrorHandler(), func(c *gin.Context) {
		ctx := context.WithValue(c.Request.Context(), types.TenantIDContextKey, tenantID)
		ctx = context.WithValue(ctx, types.UserIDContextKey, "operator")
		ctx = types.WithCaller(ctx, types.Caller{TenantID: tenantID, UserID: "operator", Role: role})
		c.Request = c.Request.WithContext(ctx)
		c.Next()
	})
	g := &rbacGuards{cfg: cfg, apiKeyAuthorizer: middleware.NewAPIKeyRouteAuthorizer()}
	api := r.Group("/api/v1", g.apiKeyAuthorizer.Middleware())
	router := dataplane.NewRouter(control, dataplane.Options{})
	t.Cleanup(router.Close)
	RegisterTenantDataPlaneRoutes(api, NewDataPlaneTenantHandlers(dataplane.NewManager(control, router)), g)
	return r, g, control
}

func doDataPlaneTenantRequest(r *gin.Engine, method, path, body string) *httptest.ResponseRecorder {
	rec := httptest.NewRecorder()
	req := httptest.NewRequest(method, path, strings.NewReader(body))
	if body != "" {
		req.Header.Set("Content-Type", "application/json")
	}
	r.ServeHTTP(rec, req)
	return rec
}

func TestTenantDataPlaneRoutesGetAndPermissions(t *testing.T) {
	dedicated, _, _ := setupDataPlaneTenantRoutes(t, types.TenantRoleAdmin, 10001)
	rec := doDataPlaneTenantRequest(dedicated, http.MethodGet, "/api/v1/tenants/10001/data-plane", "")
	require.Equal(t, http.StatusOK, rec.Code, rec.Body.String())
	require.Contains(t, rec.Body.String(), `"mode":"dedicated"`)
	require.Contains(t, rec.Body.String(), `"configured":false`)

	shared, _, _ := setupDataPlaneTenantRoutes(t, types.TenantRoleAdmin, 10000)
	rec = doDataPlaneTenantRequest(shared, http.MethodGet, "/api/v1/tenants/10000/data-plane", "")
	require.Equal(t, http.StatusOK, rec.Code, rec.Body.String())
	require.Contains(t, rec.Body.String(), `"mode":"shared"`)

	viewer, _, _ := setupDataPlaneTenantRoutes(t, types.TenantRoleViewer, 10001)
	rec = doDataPlaneTenantRequest(viewer, http.MethodGet, "/api/v1/tenants/10001/data-plane", "")
	require.Equal(t, http.StatusForbidden, rec.Code, rec.Body.String())

	mismatch, _, _ := setupDataPlaneTenantRoutes(t, types.TenantRoleAdmin, 10001)
	rec = doDataPlaneTenantRequest(mismatch, http.MethodGet, "/api/v1/tenants/10000/data-plane", "")
	require.Equal(t, http.StatusForbidden, rec.Code, rec.Body.String())

	missing, _, _ := setupDataPlaneTenantRoutes(t, types.TenantRoleAdmin, 10002)
	rec = doDataPlaneTenantRequest(missing, http.MethodGet, "/api/v1/tenants/10002/data-plane", "")
	require.Equal(t, http.StatusNotFound, rec.Code, rec.Body.String())
}

func TestTenantDataPlaneRoutesConfigureGuards(t *testing.T) {
	validConfig := `{"connection_config":{"host":"db","username":"u","database":"d"}}`

	shared, _, _ := setupDataPlaneTenantRoutes(t, types.TenantRoleAdmin, 10000)
	rec := doDataPlaneTenantRequest(shared, http.MethodPut, "/api/v1/tenants/10000/data-plane", validConfig)
	require.Equal(t, http.StatusConflict, rec.Code, rec.Body.String())
	require.Contains(t, rec.Body.String(), "does not use a dedicated data plane")

	dedicated, _, control := setupDataPlaneTenantRoutes(t, types.TenantRoleAdmin, 10001)
	rec = doDataPlaneTenantRequest(dedicated, http.MethodPut, "/api/v1/tenants/10001/data-plane",
		`{"connection_config":{"host":"db"}}`)
	require.Equal(t, http.StatusBadRequest, rec.Code, rec.Body.String())
	require.Contains(t, rec.Body.String(), "invalid connection configuration")
	var count int64
	require.NoError(t, control.Model(&types.TenantDataStore{}).Count(&count).Error)
	require.Zero(t, count)

	rec = doDataPlaneTenantRequest(dedicated, http.MethodPut, "/api/v1/tenants/10001/data-plane", `{}`)
	require.Equal(t, http.StatusBadRequest, rec.Code, rec.Body.String())

	viewer, _, _ := setupDataPlaneTenantRoutes(t, types.TenantRoleViewer, 10001)
	rec = doDataPlaneTenantRequest(viewer, http.MethodPut, "/api/v1/tenants/10001/data-plane", validConfig)
	require.Equal(t, http.StatusForbidden, rec.Code, rec.Body.String())
}

func TestTenantDataPlaneRoutesAPIKeyPolicy(t *testing.T) {
	_, g, _ := setupDataPlaneTenantRoutes(t, types.TenantRoleAdmin, 10001)
	for _, method := range []string{http.MethodGet, http.MethodPut} {
		policy := mustLookupAPIKeyPolicy(t, g, method, "/api/v1/tenants/:id/data-plane")
		if !policy.RequireFullAccess || !policyHasCapability(policy, types.APIKeyCapabilityManageTenantSettings) {
			t.Fatalf("%s must require full access or manage_tenant_settings: %#v", method, policy)
		}
		// system_tenants_manage must not be an any-of grant: a workspace key
		// carrying only that capability would otherwise pass.
		if policyHasCapability(policy, types.APIKeyCapabilitySystemTenantsManage) {
			t.Fatalf("%s must not admit a workspace key on system_tenants_manage alone: %#v", method, policy)
		}
		if !policyHasPlatformCapability(policy, types.APIKeyCapabilitySystemTenantsManage) {
			t.Fatalf("%s must require system_tenants_manage from platform keys: %#v", method, policy)
		}
	}
}

func policyHasPlatformCapability(policy middleware.APIKeyRoutePolicy, cap types.APIKeyCapability) bool {
	for _, got := range policy.PlatformCapabilities {
		if got == cap {
			return true
		}
	}
	return false
}
