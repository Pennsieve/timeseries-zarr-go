package store

import (
	"bytes"
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// recorder counts requests and keeps the ones it sees.
type recorder struct {
	next http.Handler

	mu       sync.Mutex
	requests []recorded
}

type recorded struct {
	path, query, rangeHeader, userAgent string
}

func (r *recorder) ServeHTTP(w http.ResponseWriter, req *http.Request) {
	r.mu.Lock()
	r.requests = append(r.requests, recorded{
		path:        req.URL.Path,
		query:       req.URL.RawQuery,
		rangeHeader: req.Header.Get("Range"),
		userAgent:   req.Header.Get("User-Agent"),
	})
	r.mu.Unlock()
	r.next.ServeHTTP(w, req)
}

func (r *recorder) count() int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return len(r.requests)
}

func (r *recorder) all() []recorded {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]recorded(nil), r.requests...)
}

// newServer starts a server for h that records its requests.
func newServer(t *testing.T, h http.Handler) (*httptest.Server, *recorder) {
	t.Helper()
	rec := &recorder{next: h}
	srv := httptest.NewServer(rec)
	t.Cleanup(srv.Close)
	return srv, rec
}

// scripted answers the nth request with steps[n] and every later
// request with the last step.
func scripted(steps ...http.HandlerFunc) http.Handler {
	var n atomic.Int64
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		i := min(int(n.Add(1))-1, len(steps)-1)
		steps[i](w, r)
	})
}

func status(code int) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(code)
		_, _ = w.Write([]byte("body of an error"))
	}
}

// serve answers with data and honors Range headers.
func serve(data []byte) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		http.ServeContent(w, r, "object", time.Time{}, bytes.NewReader(data))
	}
}

// ignoreRange answers 200 with the whole object, whatever the request.
func ignoreRange(data []byte) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write(data)
	}
}

func dropConnection(w http.ResponseWriter, r *http.Request) {
	conn, _, err := w.(http.Hijacker).Hijack()
	if err == nil {
		_ = conn.Close()
	}
}

// newClient returns a client that opens a new connection per request.
func newClient() *http.Client {
	return &http.Client{Transport: &http.Transport{DisableKeepAlives: true}}
}

// method is one read of the fixture, with the bytes it must return.
type method struct {
	name string
	call func(ctx context.Context, s Store) ([]byte, error)
	want func(data []byte) []byte
}

var methods = []method{
	{
		"get",
		func(ctx context.Context, s Store) ([]byte, error) {
			return s.Get(ctx, "obj")
		},
		func(data []byte) []byte { return data },
	},
	{
		"get range",
		func(ctx context.Context, s Store) ([]byte, error) {
			return s.GetRange(ctx, "obj", 10, 20)
		},
		func(data []byte) []byte { return data[10:30] },
	},
	{
		"get suffix",
		func(ctx context.Context, s Store) ([]byte, error) {
			return s.GetSuffix(ctx, "obj", 20)
		},
		func(data []byte) []byte { return data[len(data)-20:] },
	},
}

func TestHTTPStoreContract(t *testing.T) {
	srv, _ := newServer(t, http.FileServer(http.Dir(testdataDir)))
	s := NewHTTPStore(srv.URL, &HTTPOptions{Client: newClient()})
	testStoreContract(t, s)
	testStoreConcurrent(t, s)
}

func TestHTTPStoreSendsRangeHeaders(t *testing.T) {
	srv, rec := newServer(t, http.FileServer(http.Dir(testdataDir)))
	s := NewHTTPStore(srv.URL, &HTTPOptions{Client: newClient()})
	ctx := context.Background()
	calls := []struct {
		name      string
		call      func() error
		wantRange string
	}{
		{"get", func() error {
			_, err := s.Get(ctx, fixtureKey)
			return err
		}, ""},
		{"get range", func() error {
			_, err := s.GetRange(ctx, fixtureKey, 16, 8)
			return err
		}, "bytes=16-23"},
		{"get suffix", func() error {
			_, err := s.GetSuffix(ctx, fixtureKey, 20)
			return err
		}, "bytes=-20"},
	}
	for i, tc := range calls {
		if err := tc.call(); err != nil {
			t.Fatalf("%s: %v", tc.name, err)
		}
		got := rec.all()
		if len(got) != i+1 {
			t.Fatalf("%s: got %d requests, want %d", tc.name, len(got), i+1)
		}
		last := got[i]
		if last.rangeHeader != tc.wantRange {
			t.Errorf("%s: Range %q, want %q",
				tc.name, last.rangeHeader, tc.wantRange)
		}
		if last.path != "/"+fixtureKey {
			t.Errorf("%s: path %q", tc.name, last.path)
		}
		if last.userAgent != userAgent {
			t.Errorf("%s: User-Agent %q", tc.name, last.userAgent)
		}
	}
}

func TestHTTPStoreEmptyReadSendsNoRequest(t *testing.T) {
	srv, rec := newServer(t, serve(nil))
	s := NewHTTPStore(srv.URL, &HTTPOptions{Client: newClient()})
	ctx := context.Background()
	for name, call := range map[string]func() ([]byte, error){
		"range":  func() ([]byte, error) { return s.GetRange(ctx, "k", 9, 0) },
		"suffix": func() ([]byte, error) { return s.GetSuffix(ctx, "k", 0) },
	} {
		got, err := call()
		if err != nil || got == nil || len(got) != 0 {
			t.Errorf("%s: got %v, %v; want an empty slice", name, got, err)
		}
	}
	if n := rec.count(); n != 0 {
		t.Errorf("got %d requests, want 0", n)
	}
}

func TestHTTPStoreBuildsURLs(t *testing.T) {
	tests := []struct {
		name      string
		rootPath  string
		rootQuery string
		query     url.Values
		key       string
		wantPath  string
		wantQuery url.Values
	}{
		{name: "plain root", rootPath: "", key: "a/b", wantPath: "/a/b"},
		{name: "trailing slash", rootPath: "/", key: "a/b", wantPath: "/a/b"},
		{name: "root prefix", rootPath: "/pre/fix", key: "a",
			wantPath: "/pre/fix/a"},
		{name: "root prefix with slashes", rootPath: "/pre//", key: "a/b",
			wantPath: "/pre/a/b"},
		{name: "escaped characters", rootPath: "/p", key: "a b/c%d",
			wantPath: "/p/a b/c%d"},
		{name: "question mark in key", rootPath: "/p", key: "a?b",
			wantPath: "/p/a?b"},
		{name: "root query", rootPath: "/p", rootQuery: "sig=1&x=y", key: "k",
			wantPath:  "/p/k",
			wantQuery: url.Values{"sig": {"1"}, "x": {"y"}}},
		{name: "query option", rootPath: "/p", key: "k",
			query:     url.Values{"token": {"t"}},
			wantPath:  "/p/k",
			wantQuery: url.Values{"token": {"t"}}},
		{name: "root query and query option", rootPath: "/p",
			rootQuery: "a=1", key: "k",
			query:     url.Values{"a": {"3"}, "b": {"2"}},
			wantPath:  "/p/k",
			wantQuery: url.Values{"a": {"1", "3"}, "b": {"2"}}},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			var gotPath string
			var gotQuery url.Values
			srv, _ := newServer(t, http.HandlerFunc(
				func(w http.ResponseWriter, r *http.Request) {
					gotPath, gotQuery = r.URL.Path, r.URL.Query()
					_, _ = w.Write([]byte("ok"))
				}))
			root := srv.URL + tc.rootPath
			if tc.rootQuery != "" {
				root += "?" + tc.rootQuery
			}
			opts := &HTTPOptions{Client: newClient()}
			if tc.query != nil {
				opts.Query = func(context.Context) (url.Values, error) {
					return tc.query, nil
				}
			}
			if _, err := NewHTTPStore(root, opts).Get(
				context.Background(), tc.key); err != nil {
				t.Fatal(err)
			}
			if gotPath != tc.wantPath {
				t.Errorf("path %q, want %q", gotPath, tc.wantPath)
			}
			if len(gotQuery) != len(tc.wantQuery) {
				t.Errorf("query %v, want %v", gotQuery, tc.wantQuery)
			}
			for name, want := range tc.wantQuery {
				if got := gotQuery[name]; strings.Join(got, ",") !=
					strings.Join(want, ",") {
					t.Errorf("query %q = %v, want %v", name, got, want)
				}
			}
		})
	}
}

func TestHTTPStoreRejectsBadInput(t *testing.T) {
	ctx := context.Background()
	roots := []string{"", "ftp://example.com/x", "http://", "://bad", "/rel"}
	for _, root := range roots {
		s := NewHTTPStore(root, nil)
		if _, err := s.Get(ctx, "k"); err == nil {
			t.Errorf("root %q: got nil error", root)
		}
	}
	s := NewHTTPStore("http://127.0.0.1:1", nil)
	for _, key := range []string{"", "/abs", "../up", "a/../b", `a\b`} {
		if _, err := s.Get(ctx, key); err == nil ||
			strings.Contains(err.Error(), "dial") {
			t.Errorf("key %q: got %v, want a key error", key, err)
		}
	}
}

func TestHTTPStoreQueryErrorStopsRequest(t *testing.T) {
	srv, rec := newServer(t, serve([]byte("data")))
	boom := errors.New("token service down")
	s := NewHTTPStore(srv.URL, &HTTPOptions{
		Client: newClient(),
		Query:  func(context.Context) (url.Values, error) { return nil, boom },
	})
	if _, err := s.Get(context.Background(), "k"); !errors.Is(err, boom) {
		t.Errorf("got %v, want %v", err, boom)
	}
	if n := rec.count(); n != 0 {
		t.Errorf("got %d requests, want 0", n)
	}
}

func TestHTTPStoreRefreshesQueryOnEveryAttempt(t *testing.T) {
	srv, rec := newServer(t, scripted(status(500), serve([]byte("data"))))
	var calls atomic.Int64
	s := NewHTTPStore(srv.URL, &HTTPOptions{
		Client:  newClient(),
		Retries: 1,
		Query: func(context.Context) (url.Values, error) {
			return url.Values{"n": {string(rune('0' + calls.Add(1)))}}, nil
		},
	})
	s.backoff = time.Millisecond
	if _, err := s.Get(context.Background(), "k"); err != nil {
		t.Fatal(err)
	}
	got := rec.all()
	if len(got) != 2 || got[0].query != "n=1" || got[1].query != "n=2" {
		t.Errorf("requests %+v, want queries n=1 then n=2", got)
	}
}

func TestHTTPStoreHidesQueryInErrors(t *testing.T) {
	srv, _ := newServer(t, http.NotFoundHandler())
	srv.Close()
	s := NewHTTPStore(srv.URL+"?sig=SECRET1", &HTTPOptions{
		Client: newClient(),
		Query: func(context.Context) (url.Values, error) {
			return url.Values{"token": {"SECRET2"}}, nil
		},
	})
	_, err := s.Get(context.Background(), "k")
	if err == nil {
		t.Fatal("got nil error from a closed server")
	}
	if strings.Contains(err.Error(), "SECRET") {
		t.Errorf("error leaks the query: %v", err)
	}
}

func TestHTTPStoreMapsStatuses(t *testing.T) {
	data := bytes.Repeat([]byte("0123456789"), 10)
	type hookState struct {
		retry bool
		err   error
	}
	boom := errors.New("refresh failed")
	tests := []struct {
		name         string
		steps        []http.HandlerFunc
		hook         *hookState // nil means no OnForbidden
		wantErr      error
		wantRequests int
		wantHook     int
	}{
		{name: "404 is not found",
			steps: []http.HandlerFunc{status(404)}, wantErr: ErrNotFound,
			wantRequests: 1},
		{name: "403 then success after OnForbidden",
			steps:        []http.HandlerFunc{status(403), serve(data)},
			hook:         &hookState{retry: true},
			wantRequests: 2, wantHook: 1},
		{name: "403 with no hook is forbidden",
			steps:   []http.HandlerFunc{status(403), serve(data)},
			wantErr: ErrForbidden, wantRequests: 1},
		{name: "403 with a hook that declines is forbidden",
			steps:   []http.HandlerFunc{status(403), serve(data)},
			hook:    &hookState{retry: false},
			wantErr: ErrForbidden, wantRequests: 1, wantHook: 1},
		{name: "403 twice retries once",
			steps:   []http.HandlerFunc{status(403)},
			hook:    &hookState{retry: true},
			wantErr: ErrForbidden, wantRequests: 2, wantHook: 1},
		{name: "403 with a failing hook returns the hook error",
			steps:   []http.HandlerFunc{status(403), serve(data)},
			hook:    &hookState{err: boom},
			wantErr: boom, wantRequests: 1, wantHook: 1},
		{name: "401 is an error without retry",
			steps: []http.HandlerFunc{status(401), serve(data)},
			hook:  &hookState{retry: true}, wantRequests: 1,
			wantErr: errAnyError},
		{name: "301 without a location is an error without retry",
			steps:        []http.HandlerFunc{status(301), serve(data)},
			wantRequests: 1, wantErr: errAnyError},
	}
	for _, tc := range tests {
		for _, m := range methods {
			t.Run(tc.name+"/"+m.name, func(t *testing.T) {
				srv, rec := newServer(t, scripted(tc.steps...))
				opts := &HTTPOptions{Client: newClient()}
				var hookCalls atomic.Int64
				if tc.hook != nil {
					opts.OnForbidden = func(context.Context) (bool, error) {
						hookCalls.Add(1)
						return tc.hook.retry, tc.hook.err
					}
				}
				s := NewHTTPStore(srv.URL, opts)
				got, err := m.call(context.Background(), s)
				switch {
				case tc.wantErr == nil:
					if err != nil {
						t.Fatal(err)
					}
					if !bytes.Equal(got, m.want(data)) {
						t.Errorf("got %d bytes, differs from the object",
							len(got))
					}
				case tc.wantErr == errAnyError:
					if err == nil {
						t.Error("got nil error")
					}
				case !errors.Is(err, tc.wantErr):
					t.Errorf("got %v, want %v", err, tc.wantErr)
				}
				if n := rec.count(); n != tc.wantRequests {
					t.Errorf("got %d requests, want %d", n, tc.wantRequests)
				}
				if n := int(hookCalls.Load()); n != tc.wantHook {
					t.Errorf("OnForbidden ran %d times, want %d",
						n, tc.wantHook)
				}
			})
		}
	}
}

// errAnyError marks a test case that wants some error.
var errAnyError = errors.New("any error")

func TestHTTPStoreRetries(t *testing.T) {
	data := bytes.Repeat([]byte("abcdefghij"), 10)
	tests := []struct {
		name         string
		retries      int
		steps        []http.HandlerFunc
		wantOK       bool
		wantRequests int
	}{
		{"500 then success", 1,
			[]http.HandlerFunc{status(500), serve(data)}, true, 2},
		{"two 503 then success", 2,
			[]http.HandlerFunc{status(503), status(503), serve(data)}, true, 3},
		{"dropped connection then success", 1,
			[]http.HandlerFunc{dropConnection, serve(data)}, true, 2},
		{"500 beyond the retries", 1,
			[]http.HandlerFunc{status(500)}, false, 2},
		{"500 with no retries", 0,
			[]http.HandlerFunc{status(500), serve(data)}, false, 1},
		{"negative retries mean none", -3,
			[]http.HandlerFunc{status(500), serve(data)}, false, 1},
		{"400 is not retried", 3,
			[]http.HandlerFunc{status(400), serve(data)}, false, 1},
		{"404 is not retried", 3,
			[]http.HandlerFunc{status(404), serve(data)}, false, 1},
	}
	for _, tc := range tests {
		for _, m := range methods {
			t.Run(tc.name+"/"+m.name, func(t *testing.T) {
				srv, rec := newServer(t, scripted(tc.steps...))
				s := NewHTTPStore(srv.URL, &HTTPOptions{
					Client:  newClient(),
					Retries: tc.retries,
				})
				s.backoff = time.Millisecond
				got, err := m.call(context.Background(), s)
				if tc.wantOK {
					if err != nil {
						t.Fatal(err)
					}
					if !bytes.Equal(got, m.want(data)) {
						t.Error("body differs from the object")
					}
				} else if err == nil {
					t.Error("got nil error")
				}
				if n := rec.count(); n != tc.wantRequests {
					t.Errorf("got %d requests, want %d", n, tc.wantRequests)
				}
			})
		}
	}
}

func TestHTTPStoreBackoffDoublesFromOneHundredMilliseconds(t *testing.T) {
	s := NewHTTPStore("http://example.com", nil)
	tests := []struct {
		attempt int
		want    time.Duration
	}{
		{0, 100 * time.Millisecond},
		{1, 200 * time.Millisecond},
		{2, 400 * time.Millisecond},
		{3, 800 * time.Millisecond},
		{8, 25600 * time.Millisecond},
		{9, maxBackoff},
		{1000, maxBackoff},
	}
	for _, tc := range tests {
		if got := s.delay(tc.attempt); got != tc.want {
			t.Errorf("delay(%d) = %v, want %v", tc.attempt, got, tc.want)
		}
	}
}

func TestHTTPStoreBackoffStopsOnContextDone(t *testing.T) {
	srv, rec := newServer(t, scripted(status(500)))
	s := NewHTTPStore(srv.URL, &HTTPOptions{Client: newClient(), Retries: 5})
	s.backoff = time.Hour
	ctx, cancel := context.WithTimeout(
		context.Background(), 100*time.Millisecond)
	defer cancel()
	start := time.Now()
	_, err := s.Get(ctx, "k")
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Errorf("got %v, want context.DeadlineExceeded", err)
	}
	if elapsed := time.Since(start); elapsed > 10*time.Second {
		t.Errorf("took %v, want a stop at the deadline", elapsed)
	}
	if n := rec.count(); n != 1 {
		t.Errorf("got %d requests, want 1", n)
	}
}

func TestHTTPStoreHonorsCanceledContext(t *testing.T) {
	srv, rec := newServer(t, serve([]byte("data")))
	s := NewHTTPStore(srv.URL, &HTTPOptions{Client: newClient()})
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	for _, m := range methods {
		if _, err := m.call(ctx, s); !errors.Is(err, context.Canceled) {
			t.Errorf("%s: got %v, want context.Canceled", m.name, err)
		}
	}
	if n := rec.count(); n != 0 {
		t.Errorf("got %d requests, want 0", n)
	}
}

func TestHTTPStoreChecksRangeAnswers(t *testing.T) {
	data := bytes.Repeat([]byte("abcdefghij"), 10)
	partial := func(contentRange string, body []byte) http.HandlerFunc {
		return func(w http.ResponseWriter, r *http.Request) {
			if contentRange != "" {
				w.Header().Set("Content-Range", contentRange)
			}
			w.WriteHeader(http.StatusPartialContent)
			_, _ = w.Write(body)
		}
	}
	tests := []struct {
		name    string
		handler http.HandlerFunc
		call    func(Store) error
		wantErr bool
	}{
		{"range answered with 200",
			ignoreRange(data), getRange(10, 20), true},
		{"suffix answered with 200",
			ignoreRange(data), getSuffix(20), true},
		{"range answered with a short 206",
			partial("bytes 10-29/100", data[10:25]), getRange(10, 20), true},
		{"range answered with a long 206",
			partial("bytes 10-29/100", data[10:35]), getRange(10, 20), true},
		{"range answered from another offset",
			partial("bytes 20-39/100", data[20:40]), getRange(10, 20), true},
		{"range answered with an empty 206",
			partial("", nil), getRange(10, 20), true},
		{"range answered correctly without Content-Range",
			partial("", data[10:30]), getRange(10, 20), false},
		{"range answered correctly",
			partial("bytes 10-29/*", data[10:30]), getRange(10, 20), false},
		{"suffix answered with too many bytes",
			partial("", data[:30]), getSuffix(20), true},
		{"suffix answered with an empty 206",
			partial("", nil), getSuffix(20), true},
		{"suffix answered short of the total",
			partial("bytes 85-99/100", data[85:]), getSuffix(20), true},
		{"suffix answered with the whole short object",
			partial("bytes 0-99/100", data), getSuffix(500), false},
		{"suffix answered correctly",
			partial("bytes 80-99/100", data[80:]), getSuffix(20), false},
		{"suffix answered correctly without Content-Range",
			partial("", data[80:]), getSuffix(20), false},
		{"416 for a range", status(416), getRange(500, 5), true},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			srv, _ := newServer(t, tc.handler)
			s := NewHTTPStore(srv.URL, &HTTPOptions{
				Client: newClient(), Retries: 2,
			})
			s.backoff = time.Millisecond
			err := tc.call(s)
			if (err != nil) != tc.wantErr {
				t.Errorf("got %v, want error %v", err, tc.wantErr)
			}
		})
	}
}

func TestHTTPStoreRejectsPartialAnswerToGet(t *testing.T) {
	srv, _ := newServer(t, status(http.StatusPartialContent))
	s := NewHTTPStore(srv.URL, &HTTPOptions{Client: newClient()})
	if _, err := s.Get(context.Background(), "k"); err == nil {
		t.Error("got nil error")
	}
}

func getRange(off, n int64) func(Store) error {
	return func(s Store) error {
		_, err := s.GetRange(context.Background(), "obj", off, n)
		return err
	}
}

func getSuffix(n int64) func(Store) error {
	return func(s Store) error {
		_, err := s.GetSuffix(context.Background(), "obj", n)
		return err
	}
}

// bodyTracker counts the response bodies it opens and closes.
type bodyTracker struct {
	opened, closed atomic.Int64
}

func (b *bodyTracker) RoundTrip(r *http.Request) (*http.Response, error) {
	resp, err := (&http.Transport{DisableKeepAlives: true}).RoundTrip(r)
	if err != nil {
		return nil, err
	}
	b.opened.Add(1)
	resp.Body = &trackedBody{ReadCloser: resp.Body, tracker: b}
	return resp, nil
}

type trackedBody struct {
	io.ReadCloser
	tracker *bodyTracker
	once    sync.Once
}

func (t *trackedBody) Close() error {
	t.once.Do(func() { t.tracker.closed.Add(1) })
	return t.ReadCloser.Close()
}

func TestHTTPStoreClosesEveryBody(t *testing.T) {
	data := bytes.Repeat([]byte("abcdefghij"), 10)
	steps := []http.HandlerFunc{
		serve(data), status(404), status(403), status(500),
		ignoreRange(data), serve(data),
	}
	srv, _ := newServer(t, scripted(steps...))
	tracker := &bodyTracker{}
	s := NewHTTPStore(srv.URL, &HTTPOptions{
		Client: &http.Client{Transport: tracker},
	})
	ctx := context.Background()
	for range steps {
		_, _ = s.GetRange(ctx, "k", 0, 10)
	}
	if opened, closed := tracker.opened.Load(), tracker.closed.Load(); opened !=
		int64(len(steps)) || closed != opened {
		t.Errorf("opened %d bodies, closed %d, want %d of each",
			opened, closed, len(steps))
	}
}
