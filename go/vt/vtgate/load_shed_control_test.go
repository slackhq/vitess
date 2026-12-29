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
	"context"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestLoadShedControlSocket(t *testing.T) {
	dir := t.TempDir()
	socket := filepath.Join(dir, "cap.sock")
	require.NoError(t, os.Chmod(dir, 0755))
	_, err := StartLoadShedControl(socket)
	require.ErrorContains(t, err, "mode 0700")
	require.NoError(t, os.Chmod(dir, 0700))
	closeControl, err := StartLoadShedControl(socket)
	require.NoError(t, err)
	t.Cleanup(closeControl)
	info, err := os.Stat(socket)
	require.NoError(t, err)
	require.Equal(t, os.FileMode(0600), info.Mode().Perm())
	transport := &http.Transport{DialContext: func(ctx context.Context, _, _ string) (net.Conn, error) {
		return (&net.Dialer{}).DialContext(ctx, "unix", socket)
	}}
	t.Cleanup(transport.CloseIdleConnections)
	req, err := http.NewRequestWithContext(t.Context(), http.MethodGet, "http://localhost"+loadShedControlPath, nil)
	require.NoError(t, err)
	resp, err := transport.RoundTrip(req)
	require.NoError(t, err)
	defer resp.Body.Close()
	require.Equal(t, http.StatusOK, resp.StatusCode)
}

func TestLoadShedControlSocketRestart(t *testing.T) {
	dir := t.TempDir()
	require.NoError(t, os.Chmod(dir, 0700))
	socket := filepath.Join(dir, "cap.sock")
	previous, err := net.ListenUnix("unix", &net.UnixAddr{Name: socket, Net: "unix"})
	require.NoError(t, err)
	defer previous.Close()
	_, err = StartLoadShedControl(socket)
	require.ErrorContains(t, err, "already listening")
	conn, err := net.Dial("unix", socket)
	require.NoError(t, err)
	require.NoError(t, conn.Close())

	previous.SetUnlinkOnClose(false)
	require.NoError(t, previous.Close())
	_, err = os.Lstat(socket)
	require.NoError(t, err)
	closeControl, err := StartLoadShedControl(socket)
	require.NoError(t, err)
	closeControl()
	_, err = os.Lstat(socket)
	require.ErrorIs(t, err, os.ErrNotExist)
}

func TestLoadShedControlSocketPreservesNonSocket(t *testing.T) {
	dir := t.TempDir()
	require.NoError(t, os.Chmod(dir, 0700))
	file := filepath.Join(dir, "file")
	require.NoError(t, os.WriteFile(file, []byte("keep"), 0600))
	link := filepath.Join(dir, "symlink")
	require.NoError(t, os.Symlink(file, link))
	for _, path := range []string{file, link} {
		_, err := StartLoadShedControl(path)
		require.ErrorContains(t, err, "not a socket")
		data, err := os.ReadFile(path)
		require.NoError(t, err)
		require.Equal(t, "keep", string(data))
	}
}

func TestLoadShedControlRejectsStaleDebugEnvValue(t *testing.T) {
	previous := loadShedMaxAttempts.Get()
	t.Cleanup(func() { loadShedMaxAttempts.Set(previous) })
	loadShedMaxAttempts.Set(2)

	w := httptest.NewRecorder()
	debugEnvHandler(nil, w, httptest.NewRequest(http.MethodPost, "/debug/env?format=json&varname="+loadShedMaxAttemptsKey+"&value=3", nil))
	require.Equal(t, http.StatusOK, w.Code)

	w = httptest.NewRecorder()
	r := httptest.NewRequest(http.MethodPost, loadShedControlPath, strings.NewReader(`{"expected_attempts":2,"attempts":1}`))
	r.Header.Set("Content-Type", "application/json")
	loadShedControlHandler(w, r)
	require.Equal(t, http.StatusConflict, w.Code)
	require.Equal(t, 3, loadShedMaxAttempts.Get())
}

func TestLoadShedControlConcurrentWrite(t *testing.T) {
	previous := loadShedMaxAttempts.Get()
	t.Cleanup(func() { loadShedMaxAttempts.Set(previous) })
	loadShedMaxAttempts.Set(2)

	start := make(chan struct{})
	codes := make(chan int, 2)
	for _, body := range []string{`{"expected_attempts":2,"attempts":1}`, `{"expected_attempts":2,"attempts":3}`} {
		go func() {
			<-start
			r := httptest.NewRequest(http.MethodPost, loadShedControlPath, strings.NewReader(body))
			r.Header.Set("Content-Type", "application/json")
			w := httptest.NewRecorder()
			loadShedControlHandler(w, r)
			codes <- w.Code
		}()
	}
	close(start)
	require.ElementsMatch(t, []int{http.StatusOK, http.StatusConflict}, []int{<-codes, <-codes})
}

func TestLoadShedControl(t *testing.T) {
	previous := loadShedMaxAttempts.Get()
	t.Cleanup(func() { loadShedMaxAttempts.Set(previous) })
	loadShedMaxAttempts.Set(2)

	for _, tc := range []struct {
		name, method, suffix, body string
		status, attempts           int
	}{
		{"read", http.MethodGet, "", "", 200, 2},
		{"unrelated path", http.MethodGet, "/other", "", 404, 2},
		{"query not allowed", http.MethodGet, "?varname=other", "", 404, 2},
		{"wrong method", http.MethodPut, "", "", 405, 2},
		{"missing expected", http.MethodPost, "", `{"attempts":1}`, 400, 2},
		{"unknown field", http.MethodPost, "", `{"expected_attempts":2,"attempts":1,"varname":"other"}`, 400, 2},
		{"invalid expected cap", http.MethodPost, "", `{"expected_attempts":0,"attempts":1}`, 400, 2},
		{"invalid cap", http.MethodPost, "", `{"expected_attempts":2,"attempts":0}`, 400, 2},
		{"stale", http.MethodPost, "", `{"expected_attempts":3,"attempts":1}`, 409, 2},
		{"update", http.MethodPost, "", `{"expected_attempts":2,"attempts":1}`, 200, 1},
		{"readback", http.MethodGet, "", "", 200, 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := httptest.NewRequest(tc.method, loadShedControlPath+tc.suffix, strings.NewReader(tc.body))
			r.Header.Set("Content-Type", "application/json")
			w := httptest.NewRecorder()
			loadShedControlHandler(w, r)
			require.Equal(t, tc.status, w.Code)
			require.Equal(t, tc.attempts, loadShedMaxAttempts.Get())
			if tc.status == 200 {
				require.JSONEq(t, map[int]string{1: `{"attempts":1}`, 2: `{"attempts":2}`}[tc.attempts], w.Body.String())
			}
		})
	}
}
