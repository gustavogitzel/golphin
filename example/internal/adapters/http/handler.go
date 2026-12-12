// Package http is the HTTP adapter of the Order bounded context: it exposes the
// write (dispatch command) and read (query) endpoints.
package http

import (
	"context"
	"encoding/json"
	nethttp "net/http"

	"github.com/gustavogitzel/golphin"
	"github.com/gustavogitzel/golphin/commandbus"
	ordercommand "github.com/gustavogitzel/golphin/example/internal/application/command/order"
	orderquery "github.com/gustavogitzel/golphin/example/internal/application/query/order"
	orderdomain "github.com/gustavogitzel/golphin/example/internal/domain/order"
	"github.com/gustavogitzel/golphin/logging"
	"github.com/gustavogitzel/golphin/querybus"
)

// correlationHeader is the HTTP header that carries the correlation id.
const correlationHeader = "X-Correlation-Id"

// triggerUserHeader is the HTTP header that carries the triggering user id.
const triggerUserHeader = "X-User-Id"

// requestContext returns the request context carrying the correlation id and
// triggering user id from the headers, so the produced events inherit them
// (end-to-end causality).
func requestContext(r *nethttp.Request) context.Context {
	ctx := r.Context()
	if id := r.Header.Get(correlationHeader); id != "" {
		ctx = golphin.WithCorrelationID(ctx, id)
	}
	if id := r.Header.Get(triggerUserHeader); id != "" {
		ctx = golphin.WithTriggerUserID(ctx, id)
	}
	return ctx
}

// OrderHandler exposes the Order HTTP endpoints.
type OrderHandler struct {
	commandBus commandbus.CommandBus
	queryBus   querybus.QueryBus
	logger     logging.Logger
}

// NewOrderHandler builds the Order HTTP handler.
func NewOrderHandler(commandBus commandbus.CommandBus, queryBus querybus.QueryBus, logger logging.Logger) *OrderHandler {
	return &OrderHandler{commandBus: commandBus, queryBus: queryBus, logger: logger}
}

// Register mounts the Order routes onto the mux.
func (h *OrderHandler) Register(mux golphin.Mux) {
	mux.HandleFunc("POST /orders", h.createOrder)
	mux.HandleFunc("POST /orders/{id}/pay", h.payOrder)
	mux.HandleFunc("POST /orders/{id}/cancel", h.cancelOrder)
	mux.HandleFunc("GET /orders/{id}", h.getOrder)
	mux.HandleFunc("GET /orders", h.listOrdersByCustomer)
}

func (h *OrderHandler) createOrder(w nethttp.ResponseWriter, r *nethttp.Request) {
	var body struct {
		OrderID    string `json:"orderId"`
		CustomerID string `json:"customerId"`
		Amount     int    `json:"amount"`
	}
	if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
		nethttp.Error(w, err.Error(), nethttp.StatusBadRequest)
		return
	}
	ctx := requestContext(r)
	cmd := ordercommand.NewCreateOrderCommand(orderdomain.OrderID(body.OrderID), orderdomain.CustomerID(body.CustomerID), body.Amount)
	if err := h.commandBus.Dispatch(ctx, cmd); err != nil {
		h.logger.ErrorContext(ctx, "create order failed", "error", err)
		nethttp.Error(w, err.Error(), nethttp.StatusInternalServerError)
		return
	}
	h.logger.InfoContext(ctx, "create order dispatched", "orderId", body.OrderID)
	w.WriteHeader(nethttp.StatusAccepted)
}

func (h *OrderHandler) payOrder(w nethttp.ResponseWriter, r *nethttp.Request) {
	id := r.PathValue("id")
	ctx := requestContext(r)
	cmd := ordercommand.NewPayOrderCommand(orderdomain.OrderID(id))
	if err := h.commandBus.Dispatch(ctx, cmd); err != nil {
		h.logger.ErrorContext(ctx, "pay order failed", "error", err)
		nethttp.Error(w, err.Error(), nethttp.StatusInternalServerError)
		return
	}
	h.logger.InfoContext(ctx, "pay order dispatched", "orderId", id)
	w.WriteHeader(nethttp.StatusAccepted)
}

func (h *OrderHandler) cancelOrder(w nethttp.ResponseWriter, r *nethttp.Request) {
	id := r.PathValue("id")
	ctx := requestContext(r)
	cmd := ordercommand.NewCancelOrderCommand(orderdomain.OrderID(id))
	if err := h.commandBus.Dispatch(ctx, cmd); err != nil {
		h.logger.ErrorContext(ctx, "cancel order failed", "error", err)
		nethttp.Error(w, err.Error(), nethttp.StatusInternalServerError)
		return
	}
	h.logger.InfoContext(ctx, "cancel order dispatched", "orderId", id)
	w.WriteHeader(nethttp.StatusAccepted)
}

func (h *OrderHandler) getOrder(w nethttp.ResponseWriter, r *nethttp.Request) {
	id := r.PathValue("id")
	ctx := requestContext(r)
	result, err := h.queryBus.DispatchAndReturn(ctx, orderquery.FindOrderByIdQuery{OrderID: id})
	if err != nil {
		h.logger.ErrorContext(ctx, "get order failed", "error", err)
		nethttp.Error(w, err.Error(), nethttp.StatusInternalServerError)
		return
	}
	order, _ := result.(*orderdomain.Order)
	if order == nil {
		nethttp.NotFound(w, r)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(order)
}

func (h *OrderHandler) listOrdersByCustomer(w nethttp.ResponseWriter, r *nethttp.Request) {
	customerID := r.URL.Query().Get("customerId")
	if customerID == "" {
		nethttp.Error(w, "missing customerId query parameter", nethttp.StatusBadRequest)
		return
	}
	ctx := requestContext(r)
	result, err := h.queryBus.DispatchAndReturn(ctx, orderquery.FindOrdersByCustomerQuery{CustomerID: customerID})
	if err != nil {
		h.logger.ErrorContext(ctx, "list orders failed", "error", err)
		nethttp.Error(w, err.Error(), nethttp.StatusInternalServerError)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(result)
}
