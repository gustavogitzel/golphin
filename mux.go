package golphin

import "net/http"

// Mux is the minimal HTTP multiplexer surface shared by the bootstrap and the
// endpoint registrars. It is satisfied by *http.ServeMux and by vendor muxes
// (e.g. dd-trace-go's traced ServeMux), so the tracing backend can be swapped
// without touching endpoint registration code.
type Mux interface {
	http.Handler
	Handle(pattern string, handler http.Handler)
	HandleFunc(pattern string, handler func(http.ResponseWriter, *http.Request))
}
