package logging

import (
	"fmt"
	"reflect"
	"strings"

	"github.com/gustavogitzel/golphin/messaging"
)

// handlerDetail describes how the resolved error handler will handle a message
// failure.
func handlerDetail(handler messaging.MessageErrorHandler, errorCount int64) string {
	retrying := retryDetail(handler.Retries())

	switch h := handler.(type) {
	case messaging.RetryErrorHandler:
		return fmt.Sprintf("retrying it (%d)...", errorCount)
	case messaging.IgnoreErrorHandler:
		return fmt.Sprintf("ignoring it %s...", retrying)
	case messaging.PublishErrorHandler:
		return fmt.Sprintf("publishing it to endpoint(s) %s %s...", formatEndpoints(h.Publisher().Endpoints()), retrying)
	default:
		return fmt.Sprintf("executing %s %s...", handlerName(handler), retrying)
	}
}

func retryDetail(retries int) string {
	switch {
	case retries < 1:
		return "without retrying"
	case retries == 1:
		return "after 1 retry"
	default:
		return fmt.Sprintf("after %d retries", retries)
	}
}

func formatEndpoints(endpoints []messaging.Endpoint) string {
	values := make([]string, 0, len(endpoints))
	for _, e := range endpoints {
		values = append(values, e.String())
	}
	return strings.Join(values, ", ")
}

func handlerName(handler messaging.MessageErrorHandler) string {
	t := reflect.TypeOf(handler)
	for t != nil && t.Name() == "" {
		t = t.Elem()
	}
	if t == nil {
		return "unknown"
	}
	return t.Name()
}
