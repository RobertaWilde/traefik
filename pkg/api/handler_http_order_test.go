package api

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/traefik/traefik/v3/pkg/config/dynamic"
	"github.com/traefik/traefik/v3/pkg/config/runtime"
	"github.com/traefik/traefik/v3/pkg/config/static"
)

func TestHandler_GetRouterMiddlewareOrder(t *testing.T) {
	rtConf := &runtime.Configuration{
		Routers: map[string]*runtime.RouterInfo{
			"foo@file": {
				Router: &dynamic.Router{
					Middlewares: []string{"rate-limit@file", "auth@file"},
				},
			},
		},
		Middlewares: map[string]*runtime.MiddlewareInfo{
			"auth@file": {
				Middleware: &dynamic.Middleware{Order: 10, BasicAuth: &dynamic.BasicAuth{Users: []string{"user:hash"}}},
			},
			"rate-limit@file": {
				Middleware: &dynamic.Middleware{Order: 20, RateLimit: &dynamic.RateLimit{Average: 100, Burst: 50}},
			},
		},
	}

	handler := New(static.Configuration{API: &static.API{}, Global: &static.Global{}}, rtConf)
	server := httptest.NewServer(handler.createRouter())
	t.Cleanup(server.Close)

	resp, err := http.Get(server.URL + "/api/http/routers/foo@file/middleware-order")
	require.NoError(t, err)
	t.Cleanup(func() { _ = resp.Body.Close() })

	require.Equal(t, http.StatusOK, resp.StatusCode)

	var result middlewareOrderRepresentation
	require.NoError(t, json.NewDecoder(resp.Body).Decode(&result))

	assert.Equal(t, []string{"rate-limit@file", "auth@file"}, result.Declared)
	assert.Equal(t, []string{"auth@file", "rate-limit@file"}, result.Effective)
	assert.Empty(t, result.Changes.Added)
	assert.Empty(t, result.Changes.Removed)
	assert.Empty(t, result.Changes.Moved)
}

func TestHandler_GetRouterMiddlewareOrder_Preview(t *testing.T) {
	rtConf := &runtime.Configuration{
		Routers: map[string]*runtime.RouterInfo{
			"foo@file": {
				Router: &dynamic.Router{
					Middlewares: []string{"rate-limit@file", "auth@file"},
				},
			},
		},
		Middlewares: map[string]*runtime.MiddlewareInfo{
			"auth@file": {
				Middleware: &dynamic.Middleware{Order: 10, BasicAuth: &dynamic.BasicAuth{Users: []string{"user:hash"}}},
			},
			"rate-limit@file": {
				Middleware: &dynamic.Middleware{Order: 20, RateLimit: &dynamic.RateLimit{Average: 100, Burst: 50}},
			},
		},
	}

	handler := New(static.Configuration{API: &static.API{}, Global: &static.Global{}}, rtConf)
	server := httptest.NewServer(handler.createRouter())
	t.Cleanup(server.Close)

	resp, err := http.Get(server.URL + "/api/http/routers/foo@file/middleware-order?middleware=auth:20&middleware=rate-limit:10")
	require.NoError(t, err)
	t.Cleanup(func() { _ = resp.Body.Close() })

	require.Equal(t, http.StatusOK, resp.StatusCode)

	var result middlewareOrderRepresentation
	require.NoError(t, json.NewDecoder(resp.Body).Decode(&result))

	assert.Equal(t, []string{"auth@file", "rate-limit@file"}, result.Proposed)
	assert.Equal(t, []string{"rate-limit@file", "auth@file"}, result.ProposedEffective)
	assert.Equal(t, []string{"auth@file", "rate-limit@file"}, result.Changes.Moved)
}

func TestHandler_GetRouterMiddlewareOrder_Conflict(t *testing.T) {
	rtConf := &runtime.Configuration{
		Routers: map[string]*runtime.RouterInfo{
			"foo@file": {
				Router: &dynamic.Router{
					Middlewares: []string{"rate-limit@file", "auth@file"},
				},
			},
		},
		Middlewares: map[string]*runtime.MiddlewareInfo{
			"auth@file": {
				Middleware: &dynamic.Middleware{Order: 10, BasicAuth: &dynamic.BasicAuth{Users: []string{"user:hash"}}},
			},
			"rate-limit@file": {
				Middleware: &dynamic.Middleware{Order: 20, RateLimit: &dynamic.RateLimit{Average: 100, Burst: 50}},
			},
		},
	}

	handler := New(static.Configuration{API: &static.API{}, Global: &static.Global{}}, rtConf)
	server := httptest.NewServer(handler.createRouter())
	t.Cleanup(server.Close)

	resp, err := http.Get(server.URL + "/api/http/routers/foo@file/middleware-order?middleware=auth:10&middleware=rate-limit:10")
	require.NoError(t, err)
	t.Cleanup(func() { _ = resp.Body.Close() })

	assert.Equal(t, http.StatusBadRequest, resp.StatusCode)
}
