package main

import (
	"bufio"
	"encoding/json"
	"errors"
	"io"
	"io/fs"
	"net/http"
	"os"
	"path"
	"sort"
	"strconv"
	"strings"
	"time"
)

const (
	defaultListLimit = 100
	maxListLimit     = 1000
	settleAge        = 1 * time.Second
)

type readGateway struct {
	root  *os.Root
	users []basicUser
}

type batchItem struct {
	Key        string      `json:"key"`
	Signal     string      `json:"signal"`
	ReceivedAt time.Time   `json:"received_at"`
	Path       string      `json:"path"`
	Size       int         `json:"size"`
	SHA256     string      `json:"sha256"`
	Headers    http.Header `json:"headers,omitempty"`
}

type listBatchesResponse struct {
	Batches    []batchItem `json:"batches"`
	NextCursor string      `json:"next_cursor,omitempty"`
	HasMore    bool        `json:"has_more"`
}

// Every descendant begins with dir + "/". A directory that sorts entirely
// before the exclusive cursor cannot contain any result for this page.
func directoryBeforeCursor(dir, after string) bool {
	prefix := dir + "/"
	return after != "" && prefix < after && !strings.HasPrefix(after, prefix)
}

func newReadGateway(root *os.Root, users []basicUser) *readGateway {
	return &readGateway{root: root, users: users}
}

func (g *readGateway) authorized(r *http.Request) bool {
	return checkBasicAuth(g.users, r)
}

func (g *readGateway) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if r.URL.Path == "/healthz" {
		if r.Method != http.MethodGet && r.Method != http.MethodHead {
			w.Header().Set("Allow", "GET, HEAD")
			http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
			return
		}
		writeJSON(w, http.StatusOK, map[string]string{"status": "ok", "mode": "read-only"})
		return
	}

	if !g.authorized(r) {
		w.Header().Set("WWW-Authenticate", `Basic realm="obs-archive"`)
		http.Error(w, "unauthorized", http.StatusUnauthorized)
		return
	}

	if r.Method != http.MethodGet && r.Method != http.MethodHead {
		w.Header().Set("Allow", "GET, HEAD")
		http.Error(w, "read-only archive: GET or HEAD required", http.StatusMethodNotAllowed)
		return
	}

	switch {
	case r.URL.Path == "/":
		writeJSON(w, http.StatusOK, map[string]any{
			"service":   "obs-archive",
			"mode":      "read-only",
			"endpoints": []string{"/archive/v1/batches", "/archive/v1/batches/download", "/healthz"},
		})
	case r.URL.Path == "/archive/v1/batches" || r.URL.Path == "/v1/batches":
		g.handleList(w, r)
	case r.URL.Path == "/archive/v1/batches/download" || r.URL.Path == "/v1/batches/download":
		key := r.URL.Query().Get("key")
		g.handleDownload(w, r, key)
	case strings.HasPrefix(r.URL.Path, "/archive/v1/objects/"):
		key := strings.TrimPrefix(r.URL.Path, "/archive/v1/objects/")
		g.handleDownload(w, r, key)
	default:
		http.NotFound(w, r)
	}
}

func (g *readGateway) handleList(w http.ResponseWriter, r *http.Request) {
	q := r.URL.Query()
	sigParam := strings.TrimSpace(q.Get("signal"))
	var signals []string
	switch sigParam {
	case "":
		signals = []string{"metrics", "logs", "traces"}
	case "metrics", "logs", "traces":
		signals = []string{sigParam}
	default:
		http.Error(w, "invalid signal (expected metrics, logs, or traces)", http.StatusBadRequest)
		return
	}

	limit := defaultListLimit
	if rawLimit := strings.TrimSpace(q.Get("limit")); rawLimit != "" {
		parsed, err := strconv.Atoi(rawLimit)
		if err != nil || parsed < 1 {
			http.Error(w, "invalid limit", http.StatusBadRequest)
			return
		}
		if parsed > maxListLimit {
			parsed = maxListLimit
		}
		limit = parsed
	}
	after := strings.TrimSpace(q.Get("after"))
	cutoff := time.Now().Add(-settleAge)

	type candidate struct {
		signal string
		key    string
	}
	var candidates []candidate
	rootFS := g.root.FS()

	for _, sig := range signals {
		if _, err := fs.Stat(rootFS, sig); err != nil {
			if errors.Is(err, fs.ErrNotExist) {
				continue
			}
			http.Error(w, "archive unavailable", http.StatusServiceUnavailable)
			return
		}
		err := fs.WalkDir(rootFS, sig, func(p string, d fs.DirEntry, walkErr error) error {
			if walkErr != nil {
				return walkErr
			}
			if d.IsDir() {
				if directoryBeforeCursor(p, after) {
					return fs.SkipDir
				}
				return nil
			}
			if !strings.HasSuffix(p, ".batch") {
				return nil
			}
			if after != "" && p <= after {
				return nil
			}
			info, err := d.Info()
			if err != nil {
				return err
			}
			if info.ModTime().After(cutoff) {
				return nil
			}
			candidates = append(candidates, candidate{signal: sig, key: p})
			return nil
		})
		if err != nil {
			http.Error(w, "archive unavailable", http.StatusServiceUnavailable)
			return
		}
	}

	sort.Slice(candidates, func(i, j int) bool {
		return candidates[i].key < candidates[j].key
	})

	items := make([]batchItem, 0, min(limit, len(candidates)))
	hasMore := false
	for i, c := range candidates {
		if len(items) >= limit {
			hasMore = i < len(candidates)
			break
		}
		hdr, err := g.readBatchHeader(c.key)
		if err != nil {
			http.Error(w, "archive unavailable", http.StatusServiceUnavailable)
			return
		}
		items = append(items, batchItem{
			Key:        c.key,
			Signal:     c.signal,
			ReceivedAt: hdr.ReceivedAt,
			Path:       hdr.Path,
			Size:       hdr.Size,
			SHA256:     hdr.SHA256,
			Headers:    hdr.Headers,
		})
	}

	resp := listBatchesResponse{
		Batches: items,
		HasMore: hasMore,
	}
	if len(items) > 0 {
		resp.NextCursor = items[len(items)-1].Key
	}
	writeJSON(w, http.StatusOK, resp)
}

func validateBatchKey(raw string) (string, bool) {
	cleaned := path.Clean(strings.TrimSpace(raw))
	if cleaned == "." || cleaned == "" || strings.HasPrefix(cleaned, "/") || strings.HasPrefix(cleaned, "..") {
		return "", false
	}
	if !strings.HasSuffix(cleaned, ".batch") {
		return "", false
	}
	if !strings.HasPrefix(cleaned, "metrics/") &&
		!strings.HasPrefix(cleaned, "logs/") &&
		!strings.HasPrefix(cleaned, "traces/") {
		return "", false
	}
	return cleaned, true
}

func (g *readGateway) readBatchHeader(key string) (*archiveHeader, error) {
	f, err := g.root.Open(key)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	line, err := bufio.NewReaderSize(f, 32<<10).ReadBytes('\n')
	if err != nil {
		return nil, err
	}
	var hdr archiveHeader
	if err := json.Unmarshal(line, &hdr); err != nil {
		return nil, err
	}
	return &hdr, nil
}

func (g *readGateway) handleDownload(w http.ResponseWriter, r *http.Request, rawKey string) {
	key, ok := validateBatchKey(rawKey)
	if !ok {
		http.Error(w, "invalid batch key", http.StatusBadRequest)
		return
	}
	f, err := g.root.Open(key)
	if err != nil {
		if os.IsNotExist(err) {
			http.NotFound(w, r)
			return
		}
		http.Error(w, "archive unavailable", http.StatusServiceUnavailable)
		return
	}
	defer f.Close()

	info, err := f.Stat()
	if err != nil || info.IsDir() {
		http.NotFound(w, r)
		return
	}
	line, err := bufio.NewReaderSize(f, 32<<10).ReadBytes('\n')
	if err != nil {
		http.Error(w, "incomplete batch", http.StatusConflict)
		return
	}
	var hdr archiveHeader
	if err := json.Unmarshal(line, &hdr); err != nil {
		http.Error(w, "corrupt batch header", http.StatusConflict)
		return
	}
	if _, err := f.Seek(0, io.SeekStart); err != nil {
		http.Error(w, "archive read error", http.StatusInternalServerError)
		return
	}

	w.Header().Set("Content-Type", "application/octet-stream")
	w.Header().Set("Content-Length", strconv.FormatInt(info.Size(), 10))
	w.Header().Set("X-Archive-Path", hdr.Path)
	w.Header().Set("X-Archive-Size", strconv.Itoa(hdr.Size))
	w.Header().Set("X-Archive-SHA256", hdr.SHA256)
	w.WriteHeader(http.StatusOK)
	if r.Method == http.MethodGet {
		_, _ = io.Copy(w, f)
	}
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}
