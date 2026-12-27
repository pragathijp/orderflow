package orderapi

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"regexp"
	"strings"

	"github.com/pragathijp/orderflow/internal/domain"
	"github.com/pragathijp/orderflow/internal/notificationcontract"
	"github.com/pragathijp/orderflow/internal/platform/postgres"
)

const (
	maxRequestBytes = 1 << 20
	maxOrderLines   = 100
	maxSKUBytes     = 100
	maxCustomerRef  = 128
	maxIdemKeyBytes = 200
)

var currencyPattern = regexp.MustCompile(`^[A-Z]{3}$`)

type Store interface {
	AcceptOrder(ctx context.Context, key string, request domain.CreateOrder, requestHash []byte) (domain.AcceptedOrder, error)
	GetOrder(ctx context.Context, id string) (domain.Order, error)
}

type Handler struct {
	store Store
	mux   *http.ServeMux
}

func NewHandler(store Store) *Handler {
	h := &Handler{store: store, mux: http.NewServeMux()}
	h.mux.HandleFunc("POST /v1/orders", h.createOrder)
	h.mux.HandleFunc("GET /v1/orders/{id}", h.getOrder)
	return h
}

func (h *Handler) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	h.mux.ServeHTTP(w, r)
}

func (h *Handler) createOrder(w http.ResponseWriter, r *http.Request) {
	key := strings.TrimSpace(r.Header.Get("Idempotency-Key"))
	if key == "" {
		writeError(w, http.StatusBadRequest, "idempotency_key_required", "Idempotency-Key header is required")
		return
	}
	if len(key) > maxIdemKeyBytes {
		writeError(w, http.StatusBadRequest, "invalid_idempotency_key", "Idempotency-Key is too long")
		return
	}

	r.Body = http.MaxBytesReader(w, r.Body, maxRequestBytes)
	decoder := json.NewDecoder(r.Body)
	decoder.DisallowUnknownFields()
	var request domain.CreateOrder
	if err := decoder.Decode(&request); err != nil {
		writeError(w, http.StatusBadRequest, "invalid_json", "Request body must be valid order JSON")
		return
	}
	if err := ensureSingleJSONValue(decoder); err != nil {
		writeError(w, http.StatusBadRequest, "invalid_json", "Request body must contain exactly one JSON value")
		return
	}
	if err := normalizeAndValidate(&request); err != nil {
		writeError(w, http.StatusBadRequest, "invalid_order", err.Error())
		return
	}

	hash, err := postgres.RequestHash(request)
	if err != nil {
		writeError(w, http.StatusInternalServerError, "internal_error", "The order could not be processed")
		return
	}
	accepted, err := h.store.AcceptOrder(r.Context(), key, request, hash)
	if err != nil {
		if errors.Is(err, postgres.ErrIdempotencyConflict) {
			writeError(w, http.StatusConflict, "idempotency_conflict", "Idempotency-Key was already used with a different request")
			return
		}
		writeError(w, http.StatusServiceUnavailable, "order_unavailable", "The order could not be durably accepted")
		return
	}
	w.Header().Set("Location", "/v1/orders/"+accepted.OrderID)
	w.Header().Set("Cache-Control", "no-store")
	writeJSON(w, http.StatusAccepted, accepted)
}

func (h *Handler) getOrder(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	if !validUUID(id) {
		writeError(w, http.StatusBadRequest, "invalid_order_id", "Order ID must be a UUID")
		return
	}
	order, err := h.store.GetOrder(r.Context(), id)
	if err != nil {
		if errors.Is(err, postgres.ErrNotFound) {
			writeError(w, http.StatusNotFound, "order_not_found", "Order was not found")
			return
		}
		writeError(w, http.StatusServiceUnavailable, "order_unavailable", "Order status is temporarily unavailable")
		return
	}
	w.Header().Set("Cache-Control", "no-store")
	writeJSON(w, http.StatusOK, order)
}

func normalizeAndValidate(request *domain.CreateOrder) error {
	request.CustomerReference = strings.TrimSpace(request.CustomerReference)
	if len(request.CustomerReference) > maxCustomerRef {
		return errors.New("customer_reference must be at most 128 characters")
	}
	normalizedEmail, err := notificationcontract.NormalizeAndValidateEmail(request.NotificationEmail)
	if err != nil {
		return err
	}
	request.NotificationEmail = normalizedEmail
	request.Currency = strings.ToUpper(strings.TrimSpace(request.Currency))
	if !currencyPattern.MatchString(request.Currency) || request.Currency != "INR" {
		return errors.New("currency must be INR")
	}
	if len(request.Items) == 0 {
		return errors.New("at least one item is required")
	}
	if len(request.Items) > maxOrderLines {
		return errors.New("order may contain at most 100 items")
	}
	for i := range request.Items {
		request.Items[i].SKU = strings.TrimSpace(request.Items[i].SKU)
		if request.Items[i].SKU == "" || len(request.Items[i].SKU) > maxSKUBytes {
			return errors.New("each SKU must contain between 1 and 100 characters")
		}
		if request.Items[i].Quantity <= 0 {
			return errors.New("each item quantity must be positive")
		}
	}
	return nil
}

func ensureSingleJSONValue(decoder *json.Decoder) error {
	var extra any
	if err := decoder.Decode(&extra); !errors.Is(err, io.EOF) {
		if err == nil {
			return errors.New("extra JSON value")
		}
		return err
	}
	return nil
}

func validUUID(value string) bool {
	if len(value) != 36 || value[8] != '-' || value[13] != '-' || value[18] != '-' || value[23] != '-' {
		return false
	}
	for i, r := range value {
		if i == 8 || i == 13 || i == 18 || i == 23 {
			continue
		}
		if !(r >= '0' && r <= '9' || r >= 'a' && r <= 'f' || r >= 'A' && r <= 'F') {
			return false
		}
	}
	return true
}

type errorResponse struct {
	Error apiError `json:"error"`
}

type apiError struct {
	Code    string `json:"code"`
	Message string `json:"message"`
}

func writeError(w http.ResponseWriter, status int, code, message string) {
	writeJSON(w, status, errorResponse{Error: apiError{Code: code, Message: message}})
}

func writeJSON(w http.ResponseWriter, status int, value any) {
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(value)
}
