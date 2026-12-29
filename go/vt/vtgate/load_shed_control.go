/*
Copyright 2026 The Vitess Authors.

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

package vtgate

import (
	"encoding/json"
	"fmt"
	"io"
	"mime"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"sync"
	"time"

	"vitess.io/vitess/go/vt/log"
)

const loadShedControlPath = "/api/v1/vtgate/load-shed-max-attempts"

var loadShedControlMu sync.Mutex

func StartLoadShedControl(socket string) (func(), error) {
	if !filepath.IsAbs(socket) || filepath.Clean(socket) != socket {
		return nil, fmt.Errorf("load-shed control socket requires an absolute, clean path")
	}
	dir, err := os.Lstat(filepath.Dir(socket))
	if err != nil {
		return nil, fmt.Errorf("inspect load-shed control socket directory: %w", err)
	}
	if !dir.IsDir() || dir.Mode().Perm() != 0700 {
		return nil, fmt.Errorf("load-shed control socket directory must be a real directory with mode 0700")
	}
	listener, err := net.Listen("unix", socket)
	if err != nil {
		return nil, fmt.Errorf("listen on load-shed control socket: %w", err)
	}
	if err := os.Chmod(socket, 0600); err != nil {
		_ = listener.Close()
		return nil, fmt.Errorf("set load-shed control socket permissions: %w", err)
	}
	server := &http.Server{
		Handler:           http.HandlerFunc(loadShedControlHandler),
		ReadHeaderTimeout: 5 * time.Second,
		ReadTimeout:       5 * time.Second,
		WriteTimeout:      5 * time.Second,
		IdleTimeout:       30 * time.Second,
		MaxHeaderBytes:    4096,
	}
	go func() {
		if err := server.Serve(listener); err != nil && err != http.ErrServerClosed {
			log.Errorf("load-shed control socket: %v", err)
		}
	}()
	return func() { _ = server.Close(); _ = listener.Close() }, nil
}

func loadShedControlHandler(w http.ResponseWriter, r *http.Request) {
	if r.RequestURI != loadShedControlPath {
		http.NotFound(w, r)
		return
	}
	w.Header().Set("Cache-Control", "no-store")
	var attempts int
	switch r.Method {
	case http.MethodGet:
		attempts = loadShedMaxAttempts.Get()
	case http.MethodPost:
		typ, _, err := mime.ParseMediaType(r.Header.Get("Content-Type"))
		if err != nil || typ != "application/json" {
			http.Error(w, "expected application/json", http.StatusUnsupportedMediaType)
			return
		}
		decoder := json.NewDecoder(http.MaxBytesReader(w, r.Body, 128))
		decoder.DisallowUnknownFields()
		var change struct {
			Expected *int `json:"expected_attempts"`
			Attempts *int `json:"attempts"`
		}
		if err := decoder.Decode(&change); err != nil || change.Expected == nil || *change.Expected < 1 || change.Attempts == nil || *change.Attempts < 1 || decoder.Decode(new(any)) != io.EOF {
			http.Error(w, "expected current attempts and a positive new cap", http.StatusBadRequest)
			return
		}
		loadShedControlMu.Lock()
		if loadShedMaxAttempts.Get() != *change.Expected {
			loadShedControlMu.Unlock()
			http.Error(w, "load-shed attempt cap changed", http.StatusConflict)
			return
		}
		loadShedMaxAttempts.Set(*change.Attempts)
		attempts = loadShedMaxAttempts.Get()
		loadShedControlMu.Unlock()
	default:
		w.Header().Set("Allow", "GET, POST")
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	_, _ = fmt.Fprintf(w, "{\"attempts\":%d}\n", attempts)
}
