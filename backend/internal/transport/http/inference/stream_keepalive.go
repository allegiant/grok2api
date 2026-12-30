package inference

import (
	"net/http"
	"sync"
	"time"

	"github.com/gin-gonic/gin"
)

const streamKeepaliveInterval = 15 * time.Second

// streamKeepaliveComment is an SSE comment. SSE parsers must ignore comment
// lines, so it never reaches the message body of any protocol we proxy.
const streamKeepaliveComment = ": keepalive\n\n"

const guardStreamKey = "grok2api.guardStream"

// The gateway calls this synchronously only when it is waiting for a
// terminal event. Until the first comment, HTTP errors are still possible.
func guardHeartbeat(c *gin.Context, protocol streamProtocol) func() error {
	return func() error {
		if err := setResponseWriteDeadline(c.Writer); err != nil {
			return err
		}
		if !c.Writer.Written() {
			c.Header("Content-Type", "text/event-stream")
			c.Header("Cache-Control", "no-cache")
			c.Header("X-Accel-Buffering", "no")
			c.Set(guardStreamKey, protocol)
		}
		if _, err := c.Writer.WriteString(streamKeepaliveComment); err != nil {
			return err
		}
		c.Writer.Flush()
		return nil
	}
}

func writeGuardStreamError(c *gin.Context, code, message string) bool {
	raw, ok := c.Get(guardStreamKey)
	if !ok {
		return false
	}
	protocol := raw.(streamProtocol)
	if protocol == streamProtocolAnthropic && code != "" {
		message = code + ": " + message
	}
	c.Abort()
	if setResponseWriteDeadline(c.Writer) == nil {
		_, _ = c.Writer.Write(streamErrorTrailer(protocol, code, message, responseMetadata{}, nil))
		c.Writer.Flush()
	}
	return true
}

// streamKeepalive serializes SSE writes and adds idle heartbeats between events.
type streamKeepalive struct {
	gin.ResponseWriter
	interval      time.Duration
	mu            sync.Mutex
	once          sync.Once
	last          time.Time
	lineStart     bool
	betweenEvents bool
	done          chan struct{}
	finished      chan struct{}
}

func newStreamKeepalive(writer gin.ResponseWriter, interval time.Duration) *streamKeepalive {
	value := &streamKeepalive{
		ResponseWriter: writer,
		interval:       interval,
		last:           time.Now(),
		lineStart:      true,
		betweenEvents:  true,
		done:           make(chan struct{}),
		finished:       make(chan struct{}),
	}
	if interval > 0 {
		go value.loop()
	} else {
		close(value.finished)
	}
	return value
}

func (k *streamKeepalive) loop() {
	defer close(k.finished)
	ticker := time.NewTicker(k.interval)
	defer ticker.Stop()
	for {
		select {
		case <-k.done:
			return
		case now := <-ticker.C:
			if err := k.heartbeat(now); err != nil {
				return
			}
		}
	}
}

func (k *streamKeepalive) heartbeat(now time.Time) error {
	k.mu.Lock()
	defer k.mu.Unlock()
	// The blank line after a comment would dispatch an unfinished event.
	if !k.betweenEvents || now.Sub(k.last) < k.interval {
		return nil
	}
	if err := setResponseWriteDeadline(k.ResponseWriter); err != nil {
		return err
	}
	if _, err := k.ResponseWriter.WriteString(streamKeepaliveComment); err != nil {
		return err
	}
	k.ResponseWriter.Flush()
	k.last = time.Now()
	return nil
}

func (k *streamKeepalive) Write(payload []byte) (int, error) {
	k.mu.Lock()
	defer k.mu.Unlock()
	n, err := k.ResponseWriter.Write(payload)
	if n > 0 {
		k.last = time.Now()
		for _, b := range payload[:n] {
			k.betweenEvents = b == '\n' && k.lineStart
			if b != '\r' {
				k.lineStart = b == '\n'
			}
		}
	}
	return n, err
}

func (k *streamKeepalive) WriteString(value string) (int, error) {
	return k.Write([]byte(value))
}

func (k *streamKeepalive) SetWriteDeadline(deadline time.Time) error {
	k.mu.Lock()
	defer k.mu.Unlock()
	return http.NewResponseController(k.ResponseWriter).SetWriteDeadline(deadline)
}

func (k *streamKeepalive) Flush() {
	k.mu.Lock()
	defer k.mu.Unlock()
	k.ResponseWriter.Flush()
}

// Unwrap lets http.ResponseController reach the underlying writer.
func (k *streamKeepalive) Unwrap() http.ResponseWriter { return k.ResponseWriter }

// stop ends the heartbeat and waits for the goroutine, so no write can happen
// after the handler returns. It is safe to call more than once.
func (k *streamKeepalive) stop() {
	k.once.Do(func() { close(k.done) })
	<-k.finished
}
