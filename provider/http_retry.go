package provider

import (
	"bytes"
	"io"
	"log"
	"net/http"
	"time"
)

const (
	unavailableRetries    = 8
	unavailableMinBackoff = 250 * time.Millisecond
	unavailableMaxBackoff = 5 * time.Second
)

// retryUnavailable repeats idempotent requests that get a 503. Writing a
// security role makes Amazon OpenSearch Service answer some requests with a 503
// for a moment, and the elastic client gives up on the first one: its health
// check marks the only connection as dead, and most calls set no retry for 503.
type retryUnavailable struct {
	rt    http.RoundTripper
	sleep func(*http.Request, time.Duration) error
}

func withRetryUnavailable(rt http.RoundTripper) http.RoundTripper {
	return retryUnavailable{rt: rt, sleep: sleepWithRequest}
}

func sleepWithRequest(req *http.Request, d time.Duration) error {
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-req.Context().Done():
		return req.Context().Err()
	case <-timer.C:
		return nil
	}
}

func (r retryUnavailable) RoundTrip(req *http.Request) (*http.Response, error) {
	switch req.Method {
	case http.MethodGet, http.MethodHead, http.MethodPut, http.MethodDelete:
	default:
		return r.rt.RoundTrip(req)
	}

	var body []byte
	if req.Body != nil && req.Body != http.NoBody {
		var err error
		body, err = io.ReadAll(req.Body)
		req.Body.Close()
		if err != nil {
			return nil, err
		}
	}

	backoff := unavailableMinBackoff
	for attempt := 0; ; attempt++ {
		try := req.Clone(req.Context())
		if body != nil {
			try.Body = io.NopCloser(bytes.NewReader(body))
		}

		res, err := r.rt.RoundTrip(try)
		if err != nil || res.StatusCode != http.StatusServiceUnavailable || attempt == unavailableRetries {
			return res, err
		}

		log.Printf("[WARN] %s %s returned 503, retrying in %s", req.Method, req.URL.Path, backoff)
		io.Copy(io.Discard, io.LimitReader(res.Body, 64<<10)) //nolint:errcheck
		res.Body.Close()
		if err := r.sleep(req, backoff); err != nil {
			return nil, err
		}
		backoff = min(backoff*2, unavailableMaxBackoff)
	}
}
