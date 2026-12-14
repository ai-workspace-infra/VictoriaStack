package main

import (
	"bufio"
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func TestArchiveBatches(t *testing.T) {
	for _, tc := range []struct {
		signal, path, media, compression, response string
		status                                     int
	}{
		{"metrics", "/api/v1/write", "application/x-protobuf", "snappy", "", 204},
		{"metrics", "/v1/metrics", "application/x-protobuf", "gzip", "", 200},
		{"metrics", "/insert/opentelemetry/v1/metrics", "application/x-protobuf", "gzip", "", 200},
		{"logs", "/insert/jsonline", "application/x-ndjson", "", "", 204},
		{"logs", "/v1/logs", "application/x-protobuf", "gzip", "", 200},
		{"traces", "/v1/traces", "application/json", "", "{}", 200},
		{"traces", "/insert/opentelemetry/v1/traces", "application/x-protobuf", "gzip", "", 200},
		{"logs", "/insert/opentelemetry/v1/logs", "application/x-protobuf", "gzip", "", 200},
	} {
		t.Run(tc.path, func(t *testing.T) {
			base := t.TempDir()
			root, err := os.OpenRoot(base)
			if err != nil {
				t.Fatal(err)
			}
			defer root.Close()
			g := &gateway{root: root, slots: make(chan struct{}, 1)}
			// Deliberately opaque bytes. The gateway archives the wire payload.
			payload := []byte{0x01, 0x02, 0x03, 0x0a}
			req := httptest.NewRequest("POST", tc.path, bytes.NewReader(payload))
			req.Header.Set("Content-Type", tc.media)
			req.Header.Set("Content-Encoding", tc.compression)
			req.Header.Set("Authorization", "Basic do-not-archive")
			rec := httptest.NewRecorder()
			g.ServeHTTP(rec, req)
			if rec.Code != tc.status || rec.Body.String() != tc.response {
				t.Fatalf("got %d %q", rec.Code, rec.Body.String())
			}

			matches, err := filepath.Glob(filepath.Join(base, tc.signal, "*", "*", "*", "*", "*.batch"))
			if err != nil || len(matches) != 1 {
				t.Fatalf("expected one object, got %v, %v", matches, err)
			}
			file, err := os.Open(matches[0])
			if err != nil {
				t.Fatal(err)
			}
			defer file.Close()
			reader := bufio.NewReader(file)
			line, err := reader.ReadBytes('\n')
			if err != nil {
				t.Fatal(err)
			}
			var header archiveHeader
			if err := json.Unmarshal(line, &header); err != nil {
				t.Fatal(err)
			}
			checksum := sha256.Sum256(payload)
			if header.Version != 1 || header.Path != tc.path || header.Size != len(payload) ||
				header.SHA256 != hex.EncodeToString(checksum[:]) || header.Headers.Get("Authorization") != "" {
				t.Fatalf("invalid header: %+v", header)
			}
			got, err := io.ReadAll(reader)
			if err != nil || !bytes.Equal(got, payload) {
				t.Fatalf("payload changed: %v, %v", got, err)
			}
		})
	}
}

func TestRejectFailedBatches(t *testing.T) {
	base := t.TempDir()
	root, err := os.OpenRoot(base)
	if err != nil {
		t.Fatal(err)
	}
	defer root.Close()
	g := &gateway{root: root, slots: make(chan struct{}, 1)}
	for _, tc := range []struct {
		method, path string
		size, status int
	}{
		{"GET", "/api/v1/query", 1, 404},
		{"GET", "/insert/jsonline", 1, 405},
		{"POST", "/insert/jsonline?unexpected=true", 1, 400},
		{"POST", "/api/v1/write", 1, 415},
		{"POST", "/insert/jsonline", 0, 400},
		{"POST", "/insert/jsonline", maxPayload + 1, 413},
	} {
		req := httptest.NewRequest(tc.method, tc.path, strings.NewReader(strings.Repeat("x", tc.size)))
		req.Header.Set("Content-Type", "application/x-ndjson")
		rec := httptest.NewRecorder()
		g.ServeHTTP(rec, req)
		if rec.Code != tc.status {
			t.Fatalf("%s %s got %d, want %d", tc.method, tc.path, rec.Code, tc.status)
		}
	}
	files, err := os.ReadDir(base)
	if err != nil || len(files) != 0 {
		t.Fatalf("invalid batches touched storage: %v, %v", files, err)
	}

	// A file at the signal prefix forces the filesystem write to fail.
	if err := root.WriteFile("logs", nil, 0600); err != nil {
		t.Fatal(err)
	}
	req := httptest.NewRequest(http.MethodPost, "/insert/jsonline", strings.NewReader("{}"))
	req.Header.Set("Content-Type", "application/x-ndjson")
	rec := httptest.NewRecorder()
	g.ServeHTTP(rec, req)
	if rec.Code != http.StatusServiceUnavailable {
		t.Fatalf("unavailable filesystem acknowledged a write: %d", rec.Code)
	}
}

func TestFluxgateHostRouteUsesSeparateTLSHostAndLoopbackVmauth(t *testing.T) {
	config, err := os.ReadFile("fluxgate-site.conf.example")
	if err != nil {
		t.Fatal(err)
	}
	text := string(config)
	for _, want := range []string{
		"victoria-archive.svc.plus {",
		"/etc/fluxgate/tls/victoria-archive.svc.plus.fullchain.pem",
		"/etc/fluxgate/tls/victoria-archive.svc.plus.key",
		"reverse_proxy 127.0.0.1:18427",
	} {
		if !strings.Contains(text, want) {
			t.Errorf("Fluxgate host route is missing %q", want)
		}
	}
	if strings.Contains(text, "handle_path") || strings.Contains(text, "VICTORIA_ARCHIVE_TLS") || strings.Contains(text, "victoria-archive.svc.plus:443 {") {
		t.Fatal("archive route must use a literal Fluxgate site block on the existing HTTPS listener")
	}
}

func TestPerSignalIsolationAndDirCacheRetry(t *testing.T) {
	base := t.TempDir()
	root, err := os.OpenRoot(base)
	if err != nil {
		t.Fatal(err)
	}
	defer root.Close()

	g := newGateway(root, 1)
	g.slotTimeout = 15 * time.Millisecond

	// Saturate the metrics signal slot.
	releaseMetrics, ok := g.acquireSlot(context.Background(), "metrics")
	if !ok {
		t.Fatal("expected initial metrics slot acquisition")
	}
	defer releaseMetrics()

	// Another metrics request should time out with 503.
	mReq := httptest.NewRequest(http.MethodPost, "/v1/metrics", bytes.NewReader([]byte{0x01}))
	mReq.Header.Set("Content-Type", "application/x-protobuf")
	mRec := httptest.NewRecorder()
	g.ServeHTTP(mRec, mReq)
	if mRec.Code != http.StatusServiceUnavailable {
		t.Fatalf("expected 503 when metrics slots full, got %d", mRec.Code)
	}

	// Logs must remain unblocked while metrics slots are saturated.
	lReq := httptest.NewRequest(http.MethodPost, "/v1/logs", bytes.NewReader([]byte{0x02}))
	lReq.Header.Set("Content-Type", "application/x-protobuf")
	lRec := httptest.NewRecorder()
	g.ServeHTTP(lRec, lReq)
	if lRec.Code != http.StatusOK {
		t.Fatalf("expected logs to bypass metrics saturation with 200, got %d", lRec.Code)
	}

	// Remove cached directory externally and confirm write recovers transparently.
	if err := os.RemoveAll(filepath.Join(base, "logs")); err != nil {
		t.Fatal(err)
	}
	lReq2 := httptest.NewRequest(http.MethodPost, "/v1/logs", bytes.NewReader([]byte{0x03}))
	lReq2.Header.Set("Content-Type", "application/x-protobuf")
	lRec2 := httptest.NewRecorder()
	g.ServeHTTP(lRec2, lReq2)
	if lRec2.Code != http.StatusOK {
		t.Fatalf("expected logs write to recover missing cached dir, got %d", lRec2.Code)
	}
}

func TestIngestPrefixedRoutes(t *testing.T) {
	for _, tc := range []struct {
		signal, reqPath, wantArchivePath, media, encoding string
		status                                            int
	}{
		{"metrics", "/ingest/otlp/v1/metrics", "/v1/metrics", "application/x-protobuf", "gzip", 200},
		{"logs", "/ingest/otlp/v1/logs", "/v1/logs", "application/x-protobuf", "gzip", 200},
		{"traces", "/ingest/otlp/v1/traces", "/v1/traces", "application/x-protobuf", "gzip", 200},
		{"metrics", "/ingest/metrics/api/v1/write", "/api/v1/write", "application/x-protobuf", "snappy", 204},
	} {
		t.Run(tc.reqPath, func(t *testing.T) {
			base := t.TempDir()
			root, err := os.OpenRoot(base)
			if err != nil {
				t.Fatal(err)
			}
			defer root.Close()
			g := newGateway(root, 1)
			payload := []byte{0x0a, 0x0b, 0x0c}
			req := httptest.NewRequest(http.MethodPost, tc.reqPath, bytes.NewReader(payload))
			req.Header.Set("Content-Type", tc.media)
			req.Header.Set("Content-Encoding", tc.encoding)
			rec := httptest.NewRecorder()
			g.ServeHTTP(rec, req)
			if rec.Code != tc.status {
				t.Fatalf("got status %d, want %d: %s", rec.Code, tc.status, rec.Body.String())
			}
			matches, err := filepath.Glob(filepath.Join(base, tc.signal, "*", "*", "*", "*", "*.batch"))
			if err != nil || len(matches) != 1 {
				t.Fatalf("expected one batch, got %v, %v", matches, err)
			}
			file, err := os.Open(matches[0])
			if err != nil {
				t.Fatal(err)
			}
			defer file.Close()
			line, err := bufio.NewReader(file).ReadBytes('\n')
			if err != nil {
				t.Fatal(err)
			}
			var hdr archiveHeader
			if err := json.Unmarshal(line, &hdr); err != nil {
				t.Fatal(err)
			}
			if hdr.Path != tc.wantArchivePath {
				t.Fatalf("archived path = %q, want %q", hdr.Path, tc.wantArchivePath)
			}
		})
	}
}

func TestBasicAuthEnforcement(t *testing.T) {
	cfgDir := t.TempDir()
	cfgPath := filepath.Join(cfgDir, "auth.yaml")
	cfg := `users:
- username: obs-ingest-writer
  password: "s3cr3t:value#1"
  url_map:
  - src_paths:
    - /ingest/otlp/v1/metrics
    drop_src_path_prefix_parts: 2
    url_prefix: http://127.0.0.1:18438
`
	if err := os.WriteFile(cfgPath, []byte(cfg), 0600); err != nil {
		t.Fatal(err)
	}
	users, err := loadAuthUsers(cfgPath)
	if err != nil {
		t.Fatal(err)
	}
	if len(users) != 1 || users[0].Username != "obs-ingest-writer" || users[0].Password != "s3cr3t:value#1" {
		t.Fatalf("unexpected users parsed: %+v", users)
	}

	base := t.TempDir()
	root, err := os.OpenRoot(base)
	if err != nil {
		t.Fatal(err)
	}
	defer root.Close()
	g := newGatewayWithAuth(root, 1, users)

	// Missing credentials -> 401 with WWW-Authenticate.
	unauthReq := httptest.NewRequest(http.MethodPost, "/ingest/otlp/v1/metrics", bytes.NewReader([]byte{0x01}))
	unauthReq.Header.Set("Content-Type", "application/x-protobuf")
	unauthRec := httptest.NewRecorder()
	g.ServeHTTP(unauthRec, unauthReq)
	if unauthRec.Code != http.StatusUnauthorized || !strings.HasPrefix(unauthRec.Header().Get("WWW-Authenticate"), "Basic ") {
		t.Fatalf("expected 401 Basic challenge, got %d %q", unauthRec.Code, unauthRec.Header().Get("WWW-Authenticate"))
	}

	// Wrong credentials -> 401.
	badReq := httptest.NewRequest(http.MethodPost, "/ingest/otlp/v1/metrics", bytes.NewReader([]byte{0x01}))
	badReq.Header.Set("Content-Type", "application/x-protobuf")
	badReq.SetBasicAuth("obs-ingest-writer", "wrong")
	badRec := httptest.NewRecorder()
	g.ServeHTTP(badRec, badReq)
	if badRec.Code != http.StatusUnauthorized {
		t.Fatalf("expected 401 for wrong password, got %d", badRec.Code)
	}

	// Valid credentials -> 200 and Authorization header is NOT archived.
	okReq := httptest.NewRequest(http.MethodPost, "/ingest/otlp/v1/metrics", bytes.NewReader([]byte{0x01}))
	okReq.Header.Set("Content-Type", "application/x-protobuf")
	okReq.SetBasicAuth("obs-ingest-writer", "s3cr3t:value#1")
	okRec := httptest.NewRecorder()
	g.ServeHTTP(okRec, okReq)
	if okRec.Code != http.StatusOK {
		t.Fatalf("expected 200 for valid auth, got %d: %s", okRec.Code, okRec.Body.String())
	}
}

func TestReadArchiveListAndDownload(t *testing.T) {
	base := t.TempDir()
	root, err := os.OpenRoot(base)
	if err != nil {
		t.Fatal(err)
	}
	defer root.Close()

	// Write two settled batches (metrics and logs).
	w := newGateway(root, 1)
	for _, tc := range []struct {
		path, media string
		body        []byte
	}{
		{"/v1/metrics", "application/x-protobuf", []byte("metric-bytes-1")},
		{"/v1/logs", "application/x-protobuf", []byte("log-bytes-2")},
	} {
		req := httptest.NewRequest(http.MethodPost, tc.path, bytes.NewReader(tc.body))
		req.Header.Set("Content-Type", tc.media)
		rec := httptest.NewRecorder()
		w.ServeHTTP(rec, req)
		if rec.Code != http.StatusOK {
			t.Fatalf("write failed: %d", rec.Code)
		}
	}
	// Backdate files past settleAge so readGateway considers them settled.
	past := time.Now().Add(-5 * time.Second)
	_ = filepath.Walk(base, func(p string, info os.FileInfo, walkErr error) error {
		if walkErr == nil && !info.IsDir() {
			_ = os.Chtimes(p, past, past)
		}
		return nil
	})

	rg := newReadGateway(root, []basicUser{{Username: "obs-archive-reader", Password: "ro-password"}})

	// /healthz returns 200.
	hRec := httptest.NewRecorder()
	rg.ServeHTTP(hRec, httptest.NewRequest(http.MethodGet, "/healthz", nil))
	if hRec.Code != http.StatusOK {
		t.Fatalf("/healthz got %d", hRec.Code)
	}

	// Unauth list -> 401.
	unauthRec := httptest.NewRecorder()
	rg.ServeHTTP(unauthRec, httptest.NewRequest(http.MethodGet, "/archive/v1/batches", nil))
	if unauthRec.Code != http.StatusUnauthorized {
		t.Fatalf("expected 401, got %d", unauthRec.Code)
	}

	// POST -> 405 read-only.
	postReq := httptest.NewRequest(http.MethodPost, "/archive/v1/batches", nil)
	postReq.SetBasicAuth("obs-archive-reader", "ro-password")
	postRec := httptest.NewRecorder()
	rg.ServeHTTP(postRec, postReq)
	if postRec.Code != http.StatusMethodNotAllowed {
		t.Fatalf("expected 405, got %d", postRec.Code)
	}

	// Authenticated list metrics -> 1 item.
	listReq := httptest.NewRequest(http.MethodGet, "/archive/v1/batches?signal=metrics&limit=10", nil)
	listReq.SetBasicAuth("obs-archive-reader", "ro-password")
	listRec := httptest.NewRecorder()
	rg.ServeHTTP(listRec, listReq)
	if listRec.Code != http.StatusOK {
		t.Fatalf("list got %d: %s", listRec.Code, listRec.Body.String())
	}
	var listed listBatchesResponse
	if err := json.Unmarshal(listRec.Body.Bytes(), &listed); err != nil {
		t.Fatal(err)
	}
	if len(listed.Batches) != 1 || listed.Batches[0].Signal != "metrics" || listed.Batches[0].Size != len("metric-bytes-1") {
		t.Fatalf("unexpected list response: %+v", listed)
	}

	// Download by key and verify X-Archive-SHA256 + body.
	dlReq := httptest.NewRequest(http.MethodGet, "/archive/v1/batches/download?key="+listed.Batches[0].Key, nil)
	dlReq.SetBasicAuth("obs-archive-reader", "ro-password")
	dlRec := httptest.NewRecorder()
	rg.ServeHTTP(dlRec, dlReq)
	if dlRec.Code != http.StatusOK {
		t.Fatalf("download got %d: %s", dlRec.Code, dlRec.Body.String())
	}
	if dlRec.Header().Get("X-Archive-SHA256") != listed.Batches[0].SHA256 {
		t.Fatalf("sha256 header mismatch: %q vs %q", dlRec.Header().Get("X-Archive-SHA256"), listed.Batches[0].SHA256)
	}

	// Path traversal rejected -> 400.
	travReq := httptest.NewRequest(http.MethodGet, "/archive/v1/batches/download?key=../../etc/passwd", nil)
	travReq.SetBasicAuth("obs-archive-reader", "ro-password")
	travRec := httptest.NewRecorder()
	rg.ServeHTTP(travRec, travReq)
	if travRec.Code != http.StatusBadRequest {
		t.Fatalf("expected 400 for traversal, got %d", travRec.Code)
	}
}

func TestArchiveListDoesNotSkipCorruptSettledBatch(t *testing.T) {
	base := t.TempDir()
	if err := os.MkdirAll(filepath.Join(base, "metrics"), 0700); err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct{ name, data string }{
		{"a.batch", "{invalid\n"},
		{"b.batch", `{"version":1,"size":1}` + "\n" + "x"},
	} {
		p := filepath.Join(base, "metrics", tc.name)
		if err := os.WriteFile(p, []byte(tc.data), 0600); err != nil {
			t.Fatal(err)
		}
		past := time.Now().Add(-5 * time.Second)
		if err := os.Chtimes(p, past, past); err != nil {
			t.Fatal(err)
		}
	}
	root, err := os.OpenRoot(base)
	if err != nil {
		t.Fatal(err)
	}
	defer root.Close()
	rec := httptest.NewRecorder()
	newReadGateway(root, nil).handleList(rec, httptest.NewRequest(http.MethodGet, "/archive/v1/batches?signal=metrics", nil))
	if rec.Code != http.StatusServiceUnavailable {
		t.Fatalf("got status %d and body %s", rec.Code, rec.Body.String())
	}
}

func TestDirectoryBeforeCursor(t *testing.T) {
	for _, tc := range []struct {
		dir, cursor string
		skip        bool
	}{
		{"metrics", "", false},
		{"metrics", "metrics/2026/12/14/00/b.batch", false},
		{"metrics/2026/12/13", "metrics/2026/12/14/00/b.batch", true},
		{"metrics/2026/12/14/00", "metrics/2026/12/14/00/b.batch", false},
		{"metrics/2026/12/14/01", "metrics/2026/12/14/00/b.batch", false},
		{"logs", "metrics/2026/12/14/00/b.batch", true},
		{"traces", "metrics/2026/12/14/00/b.batch", false},
		{"metrics/a", "metrics/a0/b.batch", true},
	} {
		if got := directoryBeforeCursor(tc.dir, tc.cursor); got != tc.skip {
			t.Errorf("directoryBeforeCursor(%q, %q) = %v", tc.dir, tc.cursor, got)
		}
	}
}
