package logging

import (
	"log"
	"log/slog"
)

// HTTPServerErrorLog adapts the standard library http.Server.ErrorLog sink to
// the bounded operational contract. net/http writes arbitrary text there,
// including peer addresses, TLS details and request data, so the adapter never
// formats or forwards the supplied bytes. Each write produces one fixed DEBUG
// record, and a broken sink cannot affect the server.
func HTTPServerErrorLog(logger *slog.Logger) *log.Logger {
	if logger == nil {
		logger = slog.Default()
	}
	return log.New(&serverErrorWriter{log: logger}, "", 0)
}

type serverErrorWriter struct{ log *slog.Logger }

func (w *serverErrorWriter) Write(p []byte) (int, error) {
	Emit(w.log, slog.LevelDebug, MsgHTTPServerError,
		Component(ComponentHTTP),
		Stage("serve"),
		Operation("unknown"),
		ErrorClass("internal"),
	)
	return len(p), nil
}
