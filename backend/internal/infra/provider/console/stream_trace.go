package console

import (
	"hash/maphash"
	"log/slog"
	"reflect"
	"strconv"

	"github.com/bogdanfinn/fhttp/httptrace"
)

var streamConnectionSeed = maphash.MakeSeed()

// Correlate consecutive responses in this process without retaining connections
// or logging addresses. A fresh connection starts a new lifetime even if the
// allocator recycles a pointer. Ignore non-pointer transports.
func traceStreamConnection(log *slog.Logger, requestID string, nodeID uint64) func(httptrace.GotConnInfo) {
	return func(info httptrace.GotConnInfo) {
		var tag string
		if reflect.ValueOf(info.Conn).Kind() == reflect.Pointer {
			tag = strconv.FormatUint(maphash.Comparable(streamConnectionSeed, info.Conn), 16)
		}
		log.Info("console_stream_connection", "request_id", requestID, "egress_node_id", nodeID,
			"connection_tag", tag, "reused", info.Reused, "was_idle", info.WasIdle, "idle_ms", info.IdleTime.Milliseconds())
	}
}
