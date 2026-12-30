package router

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/Tencent/WeKnora/internal/config"
	"github.com/Tencent/WeKnora/internal/dataplane"
	"github.com/Tencent/WeKnora/internal/handler"
	"github.com/Tencent/WeKnora/internal/types"
	"github.com/gin-gonic/gin"
	"github.com/stretchr/testify/require"
	"gorm.io/driver/sqlite"
	"gorm.io/gorm"
)

func setupDataPlaneAdminRoutes(t *testing.T, admin bool) *gin.Engine {
	t.Helper()
	gin.SetMode(gin.TestMode)
	control, err := gorm.Open(sqlite.Open(":memory:"), &gorm.Config{})
	require.NoError(t, err)
	require.NoError(t, control.AutoMigrate(&types.Tenant{}, &types.TenantDataStore{}, &types.Knowledge{}))
	require.NoError(t, control.Create(&types.Tenant{ID: 10000, Name: "t"}).Error)
	require.NoError(t, control.Create(&types.Tenant{
		ID: 10001, Name: "dedicated", KnowledgeDataPlaneMode: types.KnowledgeDataPlaneDedicated,
	}).Error)

	r := gin.New()
	r.Use(func(c *gin.Context) {
		ctx := context.WithValue(c.Request.Context(), types.SystemAdminContextKey, admin)
		c.Request = c.Request.WithContext(ctx)
	})
	planes := dataplane.NewRouter(control, dataplane.Options{})
	t.Cleanup(planes.Close)
	handlers := NewDataPlaneAdminHandlers(dataplane.NewManager(control, planes))
	RegisterSystemAdminRoutes(r.Group("/api/v1"), &handler.SystemHandler{}, nil, handlers,
		&rbacGuards{cfg: &config.Config{}})
	return r
}

func TestDataPlaneAdminStatusEndpoint(t *testing.T) {
	r := setupDataPlaneAdminRoutes(t, true)
	rec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodGet, "/api/v1/system/admin/tenants/10000/data-plane", nil)
	r.ServeHTTP(rec, req)
	require.Equal(t, http.StatusOK, rec.Code)
	require.Contains(t, rec.Body.String(), `"mode":"shared"`)
}

func TestDataPlaneAdminRequiresSystemAdmin(t *testing.T) {
	r := setupDataPlaneAdminRoutes(t, false)
	rec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodGet, "/api/v1/system/admin/tenants/10000/data-plane", nil)
	r.ServeHTTP(rec, req)
	require.Equal(t, http.StatusForbidden, rec.Code)
}

func TestDataPlaneAdminUpdateValidation(t *testing.T) {
	r := setupDataPlaneAdminRoutes(t, true)
	for _, tc := range []struct {
		body string
		want int
	}{
		{`{"action":"unknown"}`, http.StatusBadRequest},
		{`{"action":"provision"}`, http.StatusBadRequest},
		{`{"action":"configure"}`, http.StatusBadRequest},
		{`{}`, http.StatusBadRequest},
	} {
		rec := httptest.NewRecorder()
		req := httptest.NewRequest(http.MethodPut, "/api/v1/system/admin/tenants/10000/data-plane", strings.NewReader(tc.body))
		req.Header.Set("Content-Type", "application/json")
		r.ServeHTTP(rec, req)
		require.Equal(t, tc.want, rec.Code, tc.body)
	}

	rec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodGet, "/api/v1/system/admin/tenants/not-a-number/data-plane", nil)
	r.ServeHTTP(rec, req)
	require.Equal(t, http.StatusBadRequest, rec.Code)

	// Configuring a shared tenant is rejected by the mode guard.
	rec = httptest.NewRecorder()
	req = httptest.NewRequest(http.MethodPut, "/api/v1/system/admin/tenants/10000/data-plane",
		strings.NewReader(`{"action":"configure","connection_config":{"host":"db","username":"u","database":"d"}}`))
	req.Header.Set("Content-Type", "application/json")
	r.ServeHTTP(rec, req)
	require.Equal(t, http.StatusConflict, rec.Code)
	require.Contains(t, rec.Body.String(), "does not use a dedicated data plane")

	// A dedicated tenant with an incomplete config is a client error, not a
	// driver failure, and must not persist a store row.
	rec = httptest.NewRecorder()
	req = httptest.NewRequest(http.MethodPut, "/api/v1/system/admin/tenants/10001/data-plane",
		strings.NewReader(`{"connection_config":{"host":"db"}}`))
	req.Header.Set("Content-Type", "application/json")
	r.ServeHTTP(rec, req)
	require.Equal(t, http.StatusBadRequest, rec.Code)
	require.Contains(t, rec.Body.String(), "invalid connection configuration")
}

// Sentinel cases get a specific status, and no driver text reaches the client.
func TestDataPlaneAdminMapsSentinelErrors(t *testing.T) {
	r := setupDataPlaneAdminRoutes(t, true)

	rec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodGet, "/api/v1/system/admin/tenants/99999/data-plane", nil)
	r.ServeHTTP(rec, req)
	require.Equal(t, http.StatusNotFound, rec.Code)
	require.Contains(t, rec.Body.String(), "workspace not found")

	// A shared tenant has no dedicated plane at all, so the lifecycle action is
	// refused by the mode guard instead of leaking a driver error.
	rec = httptest.NewRecorder()
	req = httptest.NewRequest(http.MethodPut, "/api/v1/system/admin/tenants/10000/data-plane",
		strings.NewReader(`{"action":"probe"}`))
	req.Header.Set("Content-Type", "application/json")
	r.ServeHTTP(rec, req)
	require.Equal(t, http.StatusConflict, rec.Code)
	require.Contains(t, rec.Body.String(), "workspace does not use a dedicated data plane")
	require.NotContains(t, rec.Body.String(), "sql")
}
