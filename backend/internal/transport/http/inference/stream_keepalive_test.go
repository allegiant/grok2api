package inference

import (
	"net/http/httptest"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/gin-gonic/gin"
)

func newKeepaliveTestWriter(t *testing.T) (*httptest.ResponseRecorder, gin.ResponseWriter) {
	t.Helper()
	gin.SetMode(gin.TestMode)
	recorder := httptest.NewRecorder()
	context, _ := gin.CreateTestContext(recorder)
	return recorder, context.Writer
}

// An idle stream must receive SSE comment heartbeats so a proxy with a short
// origin read timeout does not drop a long high-reasoning turn.
func TestStreamKeepaliveWritesCommentWhileIdle(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		recorder, writer := newKeepaliveTestWriter(t)
		keepalive := newStreamKeepalive(writer, time.Second)
		defer keepalive.stop()
		time.Sleep(1500 * time.Millisecond)
		synctest.Wait()
		if got := recorder.Body.String(); got != streamKeepaliveComment {
			t.Fatalf("idle heartbeat = %q", got)
		}
	})
}

// Recent writes mean the connection is alive, so no comment may be injected
// between them.
func TestStreamKeepaliveSkipsWhenStreamIsActive(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		recorder, writer := newKeepaliveTestWriter(t)
		keepalive := newStreamKeepalive(writer, time.Second)
		defer keepalive.stop()
		time.Sleep(750 * time.Millisecond)
		if _, err := keepalive.WriteString("data: ok\n\n"); err != nil {
			t.Fatal(err)
		}
		time.Sleep(500 * time.Millisecond)
		synctest.Wait()
		if body := recorder.Body.String(); strings.Contains(body, streamKeepaliveComment) {
			t.Fatalf("heartbeat after recent write: %q", body)
		}
	})
}

func TestStreamKeepaliveWaitsForEventBoundary(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		recorder, writer := newKeepaliveTestWriter(t)
		keepalive := newStreamKeepalive(writer, time.Second)
		defer keepalive.stop()
		for _, part := range []string{"event: delta\r\n", "data: hel", "lo\r", "\n", "\r"} {
			if _, err := keepalive.Write([]byte(part)); err != nil {
				t.Fatal(err)
			}
			time.Sleep(2 * time.Second)
			synctest.Wait()
		}
		if _, err := keepalive.WriteString("\n"); err != nil {
			t.Fatal(err)
		}
		time.Sleep(1500 * time.Millisecond)
		synctest.Wait()
		want := "event: delta\r\ndata: hello\r\n\r\n" + streamKeepaliveComment
		if got := recorder.Body.String(); got != want {
			t.Fatalf("framed stream = %q, want %q", got, want)
		}
	})
}

// stop() must be idempotent and must not emit anything after the handler has
// returned.
func TestStreamKeepaliveStopIsIdempotent(t *testing.T) {
	recorder, writer := newKeepaliveTestWriter(t)
	keepalive := newStreamKeepalive(writer, 10*time.Millisecond)

	keepalive.stop()
	keepalive.stop()

	recorded := recorder.Body.Len()
	time.Sleep(50 * time.Millisecond)
	if recorder.Body.Len() != recorded {
		t.Fatalf("keepalive wrote after stop: %q", recorder.Body.String())
	}
}

// Unwrap keeps http.ResponseController able to reach the real writer.
func TestStreamKeepaliveUnwrap(t *testing.T) {
	_, writer := newKeepaliveTestWriter(t)
	keepalive := newStreamKeepalive(writer, 0)
	defer keepalive.stop()

	if keepalive.Unwrap() != writer {
		t.Fatal("Unwrap must return the wrapped ResponseWriter")
	}
}
