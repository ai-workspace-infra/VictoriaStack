package main

import (
	"bytes"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"log"
	"mime"
	"net/http"
	"os"
	"path"
	"strings"
	"time"
)

const maxPayload = 4 << 20

type gateway struct {
	root  *os.Root
	slots chan struct{}
}

type archiveHeader struct {
	Version    int         `json:"version"`
	ReceivedAt time.Time   `json:"received_at"`
	Path       string      `json:"path"`
	Headers    http.Header `json:"headers"`
	Size       int         `json:"size"`
	SHA256     string      `json:"sha256"`
}

func (g *gateway) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	var signal string
	switch r.URL.EscapedPath() {
	case "/api/v1/write", "/v1/metrics", "/insert/opentelemetry/v1/metrics":
		signal = "metrics"
	case "/insert/jsonline", "/v1/logs", "/insert/opentelemetry/v1/logs":
		signal = "logs"
	case "/v1/traces", "/insert/opentelemetry/v1/traces":
		signal = "traces"
	default:
		http.NotFound(w, r)
		return
	}
	if r.Method != http.MethodPost {
		w.Header().Set("Allow", http.MethodPost)
		http.Error(w, "POST required", http.StatusMethodNotAllowed)
		return
	}
	if r.URL.RawQuery != "" {
		http.Error(w, "query parameters are unsupported", http.StatusBadRequest)
		return
	}

	media, _, err := mime.ParseMediaType(r.Header.Get("Content-Type"))
	encoding := strings.ToLower(r.Header.Get("Content-Encoding"))
	otlp := signal == "traces" || strings.HasSuffix(r.URL.Path, "/v1/logs") || strings.HasSuffix(r.URL.Path, "/v1/metrics")
	version := r.Header.Get("X-Prometheus-Remote-Write-Version")
	switch {
	case err != nil,
		otlp && media != "application/x-protobuf" && media != "application/json",
		otlp && encoding != "" && encoding != "gzip",
		!otlp && signal == "metrics" && (media != "application/x-protobuf" || encoding != "snappy" || (version != "" && version != "0.1.0")),
		!otlp && signal == "logs" && media != "application/x-ndjson" && media != "application/json" && media != "application/stream+json",
		!otlp && signal == "logs" && encoding != "" && encoding != "gzip":
		http.Error(w, "unsupported telemetry format", http.StatusUnsupportedMediaType)
		return
	}

	select {
	case g.slots <- struct{}{}:
		defer func() { <-g.slots }()
	default:
		http.Error(w, "archive busy", http.StatusServiceUnavailable)
		return
	}

	payload, err := io.ReadAll(http.MaxBytesReader(w, r.Body, maxPayload))
	if err != nil {
		var tooLarge *http.MaxBytesError
		if errors.As(err, &tooLarge) {
			http.Error(w, "batch exceeds 4 MiB", http.StatusRequestEntityTooLarge)
			return
		}
		http.Error(w, "could not read batch", http.StatusBadRequest)
		return
	}
	if len(payload) == 0 {
		http.Error(w, "empty batch", http.StatusBadRequest)
		return
	}
	headers := make(http.Header)
	for _, name := range []string{
		"Content-Type", "Content-Encoding", "X-Prometheus-Remote-Write-Version",
		"VL-Stream-Fields", "VL-Time-Field", "VL-Msg-Field", "AccountID", "ProjectID",
	} {
		if values := r.Header.Values(name); len(values) > 0 {
			headers[name] = values
		}
	}
	checksum := sha256.Sum256(payload)
	header := archiveHeader{
		Version: 1, ReceivedAt: time.Now().UTC(), Path: r.URL.Path,
		Headers: headers, Size: len(payload), SHA256: hex.EncodeToString(checksum[:]),
	}
	if err := g.write(signal, header, payload); err != nil {
		log.Printf("archive write failed (%s): %v", signal, err)
		http.Error(w, "archive unavailable", http.StatusServiceUnavailable)
		return
	}

	if otlp {
		w.Header().Set("Content-Type", media)
		if media == "application/json" {
			_, _ = io.WriteString(w, "{}")
		} else {
			w.WriteHeader(http.StatusOK)
		}
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

func (g *gateway) write(signal string, header archiveHeader, payload []byte) error {
	dir := path.Join(signal, header.ReceivedAt.Format("2006/01/02/15"))
	if err := g.root.MkdirAll(dir, 0700); err != nil {
		return err
	}
	// A new object per batch avoids S3FS append and rename operations.
	name := path.Join(dir, header.ReceivedAt.Format("150405.000000000")+"-"+rand.Text()+".batch")
	var prefix bytes.Buffer
	if err := json.NewEncoder(&prefix).Encode(header); err != nil {
		return err
	}
	file, err := g.root.OpenFile(name, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0600)
	if err != nil {
		return err
	}
	_, writeErr := io.Copy(file, io.MultiReader(&prefix, bytes.NewReader(payload)))
	if writeErr == nil {
		writeErr = file.Sync()
	}
	closeErr := file.Close()
	// Failed batches may leave artifacts. Readers verify size and checksum
	// before replay, and writers never delete or overwrite an object.
	return errors.Join(writeErr, closeErr)
}
