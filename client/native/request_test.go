package native

import (
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
)

func TestNewTransportKeepsIdlePool(t *testing.T) {
	c := New(&Options{Application: "test"})

	transport, ok := c.httpClient.Transport.(*http.Transport)
	assert.True(t, ok)
	assert.Equal(t, MaxIdleConnections, transport.MaxIdleConns)
	assert.Equal(t, MaxIdleConnections, transport.MaxIdleConnsPerHost)
	assert.Equal(t, IdleConnTimeout, transport.IdleConnTimeout)
}

func TestRequestsReuseConnections(t *testing.T) {
	var newConns atomic.Int32

	srv := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_, _ = w.Write([]byte(`{"id":"x"}` + "\n"))
	}))
	srv.Config.ConnState = func(_ net.Conn, state http.ConnState) {
		if state == http.StateNew {
			newConns.Add(1)
		}
	}
	srv.Start()
	defer srv.Close()

	c := New(&Options{Application: "test", URL: srv.URL})

	const parallel = 10
	const rounds = 20

	for i := 0; i < rounds; i++ {
		var wg sync.WaitGroup
		for j := 0; j < parallel; j++ {
			wg.Add(1)
			go func() {
				defer wg.Done()
				var resp struct {
					ID string `json:"id"`
				}
				assert.NoError(t, c.get("/channels/x", &resp))
				assert.Equal(t, "x", resp.ID)
			}()
		}
		wg.Wait()
	}

	// A dial can race an idle connection, so allow some slack; without the pool this is ~160.
	assert.LessOrEqual(t, int(newConns.Load()), 2*parallel)
}

func TestUndecodedResponsesReuseConnections(t *testing.T) {
	var newConns atomic.Int32

	srv := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_, _ = w.Write([]byte(`{"id":"x"}` + "\n"))
	}))
	srv.Config.ConnState = func(_ net.Conn, state http.ConnState) {
		if state == http.StateNew {
			newConns.Add(1)
		}
	}
	srv.Start()
	defer srv.Close()

	c := New(&Options{Application: "test", URL: srv.URL})

	for i := 0; i < 10; i++ {
		assert.NoError(t, c.del("/channels/x", nil, ""))
	}

	assert.Equal(t, 1, int(newConns.Load()))
}

func TestStalledBodyDoesNotBlockRequest(t *testing.T) {
	release := make(chan struct{})
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Length", "100")
		w.WriteHeader(http.StatusNotFound)
		_, _ = w.Write([]byte("partial"))
		w.(http.Flusher).Flush()
		<-release
	}))
	defer srv.Close()
	defer close(release)

	c := New(&Options{Application: "test", URL: srv.URL})

	done := make(chan error, 1)
	go func() { done <- c.del("/channels/x", nil, "") }()

	select {
	case err := <-done:
		assert.EqualError(t, err, "Non-2XX response: 404 Not Found")
	case <-time.After(2 * time.Second):
		assert.Fail(t, "request blocked on a stalled response body")
	}
}

func TestLargeUndecodedBodyIsNotFullyDrained(t *testing.T) {
	const size = 4 * maxDrainBytes
	var read int64

	drainBody(io.NopCloser(io.TeeReader(
		io.LimitReader(zeroReader{}, size), writerFunc(func(p []byte) (int, error) {
			read += int64(len(p))
			return len(p), nil
		}))), func() {})

	assert.Equal(t, int64(maxDrainBytes), read)
}

type zeroReader struct{}

func (zeroReader) Read(p []byte) (int, error) { return len(p), nil }

type writerFunc func([]byte) (int, error)

func (f writerFunc) Write(p []byte) (int, error) { return f(p) }
