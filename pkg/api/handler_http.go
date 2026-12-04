package api

import (
	"encoding/json"
	"fmt"
	"net/http"
	"net/url"
	"strconv"
	"strings"

	"github.com/gorilla/mux"
	"github.com/rs/zerolog/log"
	"github.com/traefik/traefik/v3/pkg/config/runtime"
	"github.com/traefik/traefik/v3/pkg/server/middleware"
	"github.com/traefik/traefik/v3/pkg/server/provider"
	"github.com/traefik/traefik/v3/pkg/tls"
)

type routerRepresentation struct {
	*runtime.RouterInfo

	Name        string `json:"name,omitempty"`
	Provider    string `json:"provider,omitempty"`
	PriorityStr string `json:"priorityStr,omitempty"`
}

func newRouterRepresentation(name string, rt *runtime.RouterInfo) routerRepresentation {
	if rt.TLS != nil && rt.TLS.Options == "" {
		rt.TLS.Options = tls.DefaultTLSConfigName
	}

	return routerRepresentation{
		RouterInfo:  rt,
		Name:        name,
		Provider:    getProviderName(name),
		PriorityStr: strconv.FormatInt(int64(rt.Priority), 10),
	}
}

type serviceRepresentation struct {
	*runtime.ServiceInfo

	Name         string            `json:"name,omitempty"`
	Provider     string            `json:"provider,omitempty"`
	Type         string            `json:"type,omitempty"`
	ServerStatus map[string]string `json:"serverStatus,omitempty"`
}

func newServiceRepresentation(name string, si *runtime.ServiceInfo) serviceRepresentation {
	return serviceRepresentation{
		ServiceInfo:  si,
		Name:         name,
		Provider:     getProviderName(name),
		Type:         strings.ToLower(extractType(si.Service)),
		ServerStatus: si.GetAllStatus(),
	}
}

type middlewareRepresentation struct {
	*runtime.MiddlewareInfo

	Name     string `json:"name,omitempty"`
	Provider string `json:"provider,omitempty"`
	Type     string `json:"type,omitempty"`
}

func newMiddlewareRepresentation(name string, mi *runtime.MiddlewareInfo) middlewareRepresentation {
	return middlewareRepresentation{
		MiddlewareInfo: mi,
		Name:           name,
		Provider:       getProviderName(name),
		Type:           strings.ToLower(extractType(mi.Middleware)),
	}
}

type middlewareOrderRepresentation struct {
	Router            string                            `json:"router"`
	Declared          []string                          `json:"declared"`
	Effective         []string                          `json:"effective"`
	Proposed          []string                          `json:"proposed,omitempty"`
	ProposedEffective []string                          `json:"proposedEffective,omitempty"`
	Changes           middleware.MiddlewareOrderPreview `json:"changes"`
}

func (h *Handler) getRouters(rw http.ResponseWriter, request *http.Request) {
	results := make([]routerRepresentation, 0, len(h.runtimeConfiguration.Routers))

	query := request.URL.Query()
	criterion := newSearchCriterion(query)

	for name, rt := range h.runtimeConfiguration.Routers {
		if keepRouter(name, rt, criterion) {
			results = append(results, newRouterRepresentation(name, rt))
		}
	}

	sortRouters(query, results)

	rw.Header().Set("Content-Type", "application/json")

	pageInfo, err := pagination(request, len(results))
	if err != nil {
		writeError(rw, err.Error(), http.StatusBadRequest)
		return
	}

	rw.Header().Set(nextPageHeader, strconv.Itoa(pageInfo.nextPage))

	err = json.NewEncoder(rw).Encode(results[pageInfo.startIndex:pageInfo.endIndex])
	if err != nil {
		log.Ctx(request.Context()).Error().Err(err).Send()
		writeError(rw, err.Error(), http.StatusInternalServerError)
	}
}

func (h *Handler) getRouter(rw http.ResponseWriter, request *http.Request) {
	scapedRouterID := mux.Vars(request)["routerID"]

	routerID, err := url.PathUnescape(scapedRouterID)
	if err != nil {
		writeError(rw, fmt.Sprintf("unable to decode routerID %q: %s", scapedRouterID, err), http.StatusBadRequest)
		return
	}

	rw.Header().Set("Content-Type", "application/json")

	router, ok := h.runtimeConfiguration.Routers[routerID]
	if !ok {
		writeError(rw, fmt.Sprintf("router not found: %s", routerID), http.StatusNotFound)
		return
	}

	result := newRouterRepresentation(routerID, router)

	err = json.NewEncoder(rw).Encode(result)
	if err != nil {
		log.Ctx(request.Context()).Error().Err(err).Send()
		writeError(rw, err.Error(), http.StatusInternalServerError)
	}
}

func (h *Handler) getServices(rw http.ResponseWriter, request *http.Request) {
	results := make([]serviceRepresentation, 0, len(h.runtimeConfiguration.Services))

	query := request.URL.Query()
	criterion := newSearchCriterion(query)

	for name, si := range h.runtimeConfiguration.Services {
		if keepService(name, si, criterion) {
			results = append(results, newServiceRepresentation(name, si))
		}
	}

	sortServices(query, results)

	rw.Header().Set("Content-Type", "application/json")

	pageInfo, err := pagination(request, len(results))
	if err != nil {
		writeError(rw, err.Error(), http.StatusBadRequest)
		return
	}

	rw.Header().Set(nextPageHeader, strconv.Itoa(pageInfo.nextPage))

	err = json.NewEncoder(rw).Encode(results[pageInfo.startIndex:pageInfo.endIndex])
	if err != nil {
		log.Ctx(request.Context()).Error().Err(err).Send()
		writeError(rw, err.Error(), http.StatusInternalServerError)
	}
}

func (h *Handler) getService(rw http.ResponseWriter, request *http.Request) {
	scapedServiceID := mux.Vars(request)["serviceID"]

	serviceID, err := url.PathUnescape(scapedServiceID)
	if err != nil {
		writeError(rw, fmt.Sprintf("unable to decode serviceID %q: %s", scapedServiceID, err), http.StatusBadRequest)
		return
	}

	rw.Header().Add("Content-Type", "application/json")

	service, ok := h.runtimeConfiguration.Services[serviceID]
	if !ok {
		writeError(rw, fmt.Sprintf("service not found: %s", serviceID), http.StatusNotFound)
		return
	}

	result := newServiceRepresentation(serviceID, service)

	err = json.NewEncoder(rw).Encode(result)
	if err != nil {
		log.Ctx(request.Context()).Error().Err(err).Send()
		writeError(rw, err.Error(), http.StatusInternalServerError)
	}
}

func (h *Handler) getMiddlewares(rw http.ResponseWriter, request *http.Request) {
	results := make([]middlewareRepresentation, 0, len(h.runtimeConfiguration.Middlewares))

	query := request.URL.Query()
	criterion := newSearchCriterion(query)

	for name, mi := range h.runtimeConfiguration.Middlewares {
		if keepMiddleware(name, mi, criterion) {
			results = append(results, newMiddlewareRepresentation(name, mi))
		}
	}

	sortMiddlewares(query, results)

	rw.Header().Set("Content-Type", "application/json")

	pageInfo, err := pagination(request, len(results))
	if err != nil {
		writeError(rw, err.Error(), http.StatusBadRequest)
		return
	}

	rw.Header().Set(nextPageHeader, strconv.Itoa(pageInfo.nextPage))

	err = json.NewEncoder(rw).Encode(results[pageInfo.startIndex:pageInfo.endIndex])
	if err != nil {
		log.Ctx(request.Context()).Error().Err(err).Send()
		writeError(rw, err.Error(), http.StatusInternalServerError)
	}
}

func (h *Handler) getMiddleware(rw http.ResponseWriter, request *http.Request) {
	scapedMiddlewareID := mux.Vars(request)["middlewareID"]

	middlewareID, err := url.PathUnescape(scapedMiddlewareID)
	if err != nil {
		writeError(rw, fmt.Sprintf("unable to decode middlewareID %q: %s", scapedMiddlewareID, err), http.StatusBadRequest)
		return
	}

	rw.Header().Set("Content-Type", "application/json")

	middleware, ok := h.runtimeConfiguration.Middlewares[middlewareID]
	if !ok {
		writeError(rw, fmt.Sprintf("middleware not found: %s", middlewareID), http.StatusNotFound)
		return
	}

	result := newMiddlewareRepresentation(middlewareID, middleware)

	err = json.NewEncoder(rw).Encode(result)
	if err != nil {
		log.Ctx(request.Context()).Error().Err(err).Send()
		writeError(rw, err.Error(), http.StatusInternalServerError)
	}
}

func (h *Handler) getRouterMiddlewareOrder(rw http.ResponseWriter, request *http.Request) {
	scapedRouterID := mux.Vars(request)["routerID"]

	routerID, err := url.PathUnescape(scapedRouterID)
	if err != nil {
		writeError(rw, fmt.Sprintf("unable to decode routerID %q: %s", scapedRouterID, err), http.StatusBadRequest)
		return
	}

	router, ok := h.runtimeConfiguration.Routers[routerID]
	if !ok {
		writeError(rw, fmt.Sprintf("router not found: %s", routerID), http.StatusNotFound)
		return
	}

	providerName := getProviderName(routerID)
	declared := qualifyMiddlewareNames(providerName, router.Middlewares)

	currentOrders, err := h.middlewareOrders(declared)
	if err != nil {
		writeError(rw, err.Error(), http.StatusBadRequest)
		return
	}

	effective, err := middleware.ResolveMiddlewareOrder(declared, currentOrders)
	if err != nil {
		writeError(rw, err.Error(), http.StatusBadRequest)
		return
	}

	result := middlewareOrderRepresentation{
		Router:    routerID,
		Declared:  declared,
		Effective: effective,
		Changes:   middleware.PreviewMiddlewareOrder(effective, effective),
	}

	if proposedParams := request.URL.Query()["middleware"]; len(proposedParams) > 0 {
		proposed, proposedOrders, err := h.proposedMiddlewareOrder(providerName, proposedParams)
		if err != nil {
			writeError(rw, err.Error(), http.StatusBadRequest)
			return
		}

		proposedEffective, err := middleware.ResolveMiddlewareOrder(proposed, proposedOrders)
		if err != nil {
			writeError(rw, err.Error(), http.StatusBadRequest)
			return
		}

		result.Proposed = proposed
		result.ProposedEffective = proposedEffective
		result.Changes = middleware.PreviewMiddlewareOrder(effective, proposedEffective)
	}

	rw.Header().Set("Content-Type", "application/json")

	err = json.NewEncoder(rw).Encode(result)
	if err != nil {
		log.Ctx(request.Context()).Error().Err(err).Send()
		writeError(rw, err.Error(), http.StatusInternalServerError)
	}
}

func (h *Handler) middlewareOrders(middlewares []string) (map[string]int, error) {
	orders := make(map[string]int, len(middlewares))
	for _, name := range middlewares {
		info, ok := h.runtimeConfiguration.Middlewares[name]
		if !ok || info.Middleware == nil {
			return nil, fmt.Errorf("middleware %q does not exist", name)
		}
		orders[name] = info.Middleware.Order
	}
	return orders, nil
}

func (h *Handler) proposedMiddlewareOrder(providerName string, params []string) ([]string, map[string]int, error) {
	names := make([]string, 0, len(params))
	orders := make(map[string]int, len(params))

	for _, param := range params {
		name, rawOrder, hasOrder := strings.Cut(param, ":")
		qualifiedName := provider.MakeQualifiedName(providerName, name)
		if strings.Contains(name, "@") {
			qualifiedName = name
		}

		info, ok := h.runtimeConfiguration.Middlewares[qualifiedName]
		if !ok || info.Middleware == nil {
			return nil, nil, fmt.Errorf("middleware %q does not exist", qualifiedName)
		}

		order := info.Middleware.Order
		if hasOrder {
			order, err := strconv.Atoi(rawOrder)
			if err != nil {
				return nil, nil, fmt.Errorf("invalid execution order %q for middleware %q", rawOrder, qualifiedName)
			}
		}

		names = append(names, qualifiedName)
		orders[qualifiedName] = order
	}

	return names, orders, nil
}

func qualifyMiddlewareNames(providerName string, middlewares []string) []string {
	qualifiedNames := make([]string, 0, len(middlewares))
	for _, name := range middlewares {
		if strings.Contains(name, "@") {
			qualifiedNames = append(qualifiedNames, name)
			continue
		}
		qualifiedNames = append(qualifiedNames, provider.MakeQualifiedName(providerName, name))
	}
	return qualifiedNames
}

func keepRouter(name string, item *runtime.RouterInfo, criterion *searchCriterion) bool {
	if criterion == nil {
		return true
	}

	return criterion.withStatus(item.Status) &&
		criterion.searchIn(item.Rule, name) &&
		criterion.filterService(item.Service) &&
		criterion.filterMiddleware(item.Middlewares)
}

func keepService(name string, item *runtime.ServiceInfo, criterion *searchCriterion) bool {
	if criterion == nil {
		return true
	}

	return criterion.withStatus(item.Status) && criterion.searchIn(name)
}

func keepMiddleware(name string, item *runtime.MiddlewareInfo, criterion *searchCriterion) bool {
	if criterion == nil {
		return true
	}

	return criterion.withStatus(item.Status) && criterion.searchIn(name)
}
