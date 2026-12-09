package store

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
	"time"
)

const (
	initialBackoff = 100 * time.Millisecond
	maxBackoff     = 30 * time.Second
	userAgent      = "timeseries-zarr-go"

	// drainLimit bounds how much unread body is discarded so the
	// connection can be reused.
	drainLimit = 64 << 10
)

// HTTPOptions configures an [HTTPStore]. The zero value is valid.
type HTTPOptions struct {
	// Client sends the requests. A nil Client means
	// [http.DefaultClient].
	Client *http.Client

	// Query returns query parameters to add to the URL of every
	// request, for example a signature. It runs before each attempt.
	Query func(context.Context) (url.Values, error)

	// OnForbidden runs when the server answers 403. When it returns
	// true, the request is sent once more. When it returns false, the
	// request fails with [ErrForbidden]. A nil OnForbidden fails the
	// request.
	OnForbidden func(context.Context) (retry bool, err error)

	// Retries is the number of extra attempts after a network error or
	// a 5xx status. Zero means no retries. The wait before the first
	// retry is 100 ms and doubles for each later one, up to 30 s.
	Retries int
}

// HTTPStore reads objects from an HTTP server that supports range
// requests. It reads the object for key from "root/key".
type HTTPStore struct {
	base      *url.URL
	baseQuery url.Values
	rootErr   error
	opts      HTTPOptions
	client    *http.Client
	backoff   time.Duration
}

// NewHTTPStore returns an HTTPStore for the objects below root, an
// http or https URL. The query of root is sent with every request. An
// invalid root makes every read fail.
func NewHTTPStore(root string, opts *HTTPOptions) *HTTPStore {
	s := &HTTPStore{backoff: initialBackoff}
	if opts != nil {
		s.opts = *opts
	}
	s.opts.Retries = max(s.opts.Retries, 0)
	s.client = s.opts.Client
	if s.client == nil {
		s.client = http.DefaultClient
	}
	u, err := url.Parse(root)
	switch {
	case err != nil:
		s.rootErr = fmt.Errorf("store: invalid root URL: %w", redact(err))
	case (u.Scheme != "http" && u.Scheme != "https") || u.Host == "":
		s.rootErr = errors.New("store: root URL must be http or https " +
			"with a host")
	default:
		s.baseQuery = u.Query()
		u.RawQuery, u.Fragment, u.RawFragment = "", "", ""
		u.Path = strings.TrimRight(u.Path, "/")
		u.RawPath = strings.TrimRight(u.RawPath, "/")
		s.base = u
	}
	return s
}

// Get implements [Store].
func (s *HTTPStore) Get(ctx context.Context, key string) ([]byte, error) {
	resp, err := s.fetch(ctx, request{op: "get", key: key, limit: -1})
	if err != nil {
		return nil, err
	}
	if resp.status != http.StatusOK {
		return nil, statusError("get", key, resp.status)
	}
	return resp.body, nil
}

// GetRange implements [Store]. It requires a 206 answer that holds
// exactly n bytes. A 200 answer is an error.
func (s *HTTPStore) GetRange(
	ctx context.Context, key string, off, n int64,
) ([]byte, error) {
	const op = "get range"
	if err := checkKey(key); err != nil {
		return nil, err
	}
	if err := checkRange(op, key, off, n); err != nil {
		return nil, err
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if n == 0 {
		return []byte{}, nil
	}
	resp, err := s.fetch(ctx, request{
		op:     op,
		key:    key,
		header: fmt.Sprintf("bytes=%d-%d", off, off+n-1),
		limit:  n,
	})
	if err != nil {
		return nil, err
	}
	if resp.status != http.StatusPartialContent {
		return nil, statusError(op, key, resp.status)
	}
	if int64(len(resp.body)) != n {
		return nil, fmt.Errorf("store: %s %q: got %d bytes, want %d: %w",
			op, key, len(resp.body), n, io.ErrUnexpectedEOF)
	}
	if first, _, _, ok := parseContentRange(resp.header); ok && first != off {
		return nil, fmt.Errorf("store: %s %q: answer starts at byte %d, "+
			"want %d", op, key, first, off)
	}
	return resp.body, nil
}

// GetSuffix implements [Store]. It requires a 206 answer. A 200 answer
// is an error.
func (s *HTTPStore) GetSuffix(
	ctx context.Context, key string, n int64,
) ([]byte, error) {
	const op = "get suffix"
	if err := checkKey(key); err != nil {
		return nil, err
	}
	if err := checkRange(op, key, 0, n); err != nil {
		return nil, err
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if n == 0 {
		return []byte{}, nil
	}
	resp, err := s.fetch(ctx, request{
		op:     op,
		key:    key,
		header: fmt.Sprintf("bytes=-%d", n),
		limit:  n,
	})
	if err != nil {
		return nil, err
	}
	if resp.status != http.StatusPartialContent {
		return nil, statusError(op, key, resp.status)
	}
	want := int64(-1)
	if _, _, total, ok := parseContentRange(resp.header); ok && total >= 0 {
		want = min(n, total)
	}
	got := int64(len(resp.body))
	if got > n || got == 0 || (want >= 0 && got != want) {
		return nil, fmt.Errorf("store: %s %q: got %d bytes for a suffix "+
			"of %d: %w", op, key, got, n, io.ErrUnexpectedEOF)
	}
	return resp.body, nil
}

// request describes one logical read.
type request struct {
	op, key string
	header  string // Range header value, or empty
	limit   int64  // most body bytes to read, or -1 for no limit
}

// response is a 200 or 206 answer with its body read.
type response struct {
	status int
	header http.Header
	body   []byte
}

// fetch sends r, retrying network errors and 5xx statuses. It returns
// only 200 and 206 answers.
func (s *HTTPStore) fetch(ctx context.Context, r request) (*response, error) {
	if s.rootErr != nil {
		return nil, s.rootErr
	}
	if err := checkKey(r.key); err != nil {
		return nil, err
	}
	forbiddenRetried := false
	for attempt := 0; ; {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		target, err := s.requestURL(ctx, r.key)
		if err != nil {
			return nil, fmt.Errorf("store: %s %q: query: %w",
				r.op, r.key, err)
		}
		resp, err := s.send(ctx, target, r)
		if err == nil {
			switch {
			case resp.status == http.StatusOK ||
				resp.status == http.StatusPartialContent:
				return resp, nil
			case resp.status == http.StatusNotFound:
				return nil, fmt.Errorf("store: %s %q: %w",
					r.op, r.key, ErrNotFound)
			case resp.status == http.StatusForbidden:
				if !forbiddenRetried && s.opts.OnForbidden != nil {
					retry, hookErr := s.opts.OnForbidden(ctx)
					if hookErr != nil {
						return nil, fmt.Errorf("store: %s %q: %w",
							r.op, r.key, hookErr)
					}
					if retry {
						forbiddenRetried = true
						continue
					}
				}
				return nil, fmt.Errorf("store: %s %q: %w",
					r.op, r.key, ErrForbidden)
			case resp.status < 500:
				return nil, statusError(r.op, r.key, resp.status)
			}
			err = statusError(r.op, r.key, resp.status)
		} else if ctx.Err() != nil {
			return nil, ctx.Err()
		} else {
			err = fmt.Errorf("store: %s %q: %w", r.op, r.key, err)
		}
		if attempt >= s.opts.Retries {
			return nil, err
		}
		if waitErr := sleep(ctx, s.delay(attempt)); waitErr != nil {
			return nil, waitErr
		}
		attempt++
	}
}

// send makes one HTTP request. It reads the body of a 200 or 206
// answer and discards the body of any other answer. It always closes
// the body.
func (s *HTTPStore) send(
	ctx context.Context, target string, r request,
) (*response, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, target, nil)
	if err != nil {
		return nil, redact(err)
	}
	req.Header.Set("User-Agent", userAgent)
	if r.header != "" {
		req.Header.Set("Range", r.header)
	}
	httpResp, err := s.client.Do(req)
	if err != nil {
		return nil, redact(err)
	}
	defer func() {
		_, _ = io.Copy(io.Discard, io.LimitReader(httpResp.Body, drainLimit))
		_ = httpResp.Body.Close()
	}()
	resp := &response{status: httpResp.StatusCode, header: httpResp.Header}
	if resp.status != http.StatusOK &&
		resp.status != http.StatusPartialContent {
		return resp, nil
	}
	var body io.Reader = httpResp.Body
	if r.limit >= 0 {
		body = io.LimitReader(body, r.limit+1)
	}
	resp.body, err = io.ReadAll(body)
	if err != nil {
		return nil, err
	}
	return resp, nil
}

// requestURL joins key onto the root and merges the query values of
// the root and of the Query option.
func (s *HTTPStore) requestURL(
	ctx context.Context, key string,
) (string, error) {
	query := url.Values{}
	for name, values := range s.baseQuery {
		query[name] = append([]string(nil), values...)
	}
	if s.opts.Query != nil {
		extra, err := s.opts.Query(ctx)
		if err != nil {
			return "", err
		}
		for name, values := range extra {
			for _, value := range values {
				query.Add(name, value)
			}
		}
	}
	elements := strings.Split(key, "/")
	for i, element := range elements {
		elements[i] = url.PathEscape(element)
	}
	u := s.base.JoinPath(strings.Join(elements, "/"))
	u.RawQuery = query.Encode()
	return u.String(), nil
}

// delay returns the wait before retry number attempt+1.
func (s *HTTPStore) delay(attempt int) time.Duration {
	d := s.backoff
	for i := 0; i < attempt && d < maxBackoff; i++ {
		d *= 2
	}
	return min(d, maxBackoff)
}

func sleep(ctx context.Context, d time.Duration) error {
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return nil
	}
}

func statusError(op, key string, status int) error {
	return fmt.Errorf("store: %s %q: unexpected HTTP status %d",
		op, key, status)
}

// redact removes the URL, which can hold a signature, from a client
// error.
func redact(err error) error {
	var urlErr *url.Error
	if errors.As(err, &urlErr) {
		return urlErr.Err
	}
	return err
}

// parseContentRange reads a "bytes first-last/total" header. The total
// is -1 when the server does not know it.
func parseContentRange(h http.Header) (first, last, total int64, ok bool) {
	value := h.Get("Content-Range")
	if value == "" {
		return 0, 0, 0, false
	}
	total = -1
	n, _ := fmt.Sscanf(value, "bytes %d-%d/%d", &first, &last, &total)
	if n < 2 {
		return 0, 0, 0, false
	}
	return first, last, total, true
}
