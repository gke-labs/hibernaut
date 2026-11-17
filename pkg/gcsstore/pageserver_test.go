// Copyright 2026 Google LLC
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     https://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package gcsstore

import (
	"bytes"
	"context"
	"encoding/binary"
	"fmt"
	"hash/crc32"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"
	"unsafe"

	"github.com/checkpoint-restore/go-criu/v8/crit"
	"github.com/checkpoint-restore/go-criu/v8/crit/images/pagemap"
	"github.com/go-logr/logr"
	"google.golang.org/protobuf/proto"

	"github.com/ai-dynamo/snapshot/agent/pkg/nsmount"
)

func TestEncodePagemapImageCritCompat(t *testing.T) {
	entries := []*pagemap.PagemapEntry{
		{
			Vaddr:         proto.Uint64(0x7f0000000000),
			CompatNrPages: proto.Uint32(256),
			NrPages:       proto.Uint64(256),
			Flags:         proto.Uint32(pePresent),
		},
		{
			Vaddr:         proto.Uint64(0x7f0000200000),
			CompatNrPages: proto.Uint32(64),
			NrPages:       proto.Uint64(64),
			Flags:         proto.Uint32(pePresent),
		},
	}

	raw, err := encodePagemapImage(0x10001, entries)
	if err != nil {
		t.Fatalf("encodePagemapImage failed: %v", err)
	}

	tmpDir := t.TempDir()
	pmPath := filepath.Join(tmpDir, "pagemap-60.img")
	if err := os.WriteFile(pmPath, raw, 0o600); err != nil {
		t.Fatalf("WriteFile failed: %v", err)
	}

	f, err := os.Open(pmPath)
	if err != nil {
		t.Fatalf("Open failed: %v", err)
	}
	defer f.Close()

	img, err := crit.New(f, nil, "", false, false).Decode(&pagemap.PagemapEntry{})
	if err != nil {
		t.Fatalf("crit Decode failed: %v", err)
	}
	if img.Magic != "PAGEMAP" {
		t.Fatalf("unexpected magic %q, want PAGEMAP", img.Magic)
	}
	if len(img.Entries) != 3 {
		t.Fatalf("got %d entries, want 3 (1 head + 2 entries)", len(img.Entries))
	}
	head, ok := img.Entries[0].Message.(*pagemap.PagemapHead)
	if !ok {
		t.Fatalf("entry 0 is %T, want *pagemap.PagemapHead", img.Entries[0].Message)
	}
	if head.GetPagesId() != 0x10001 {
		t.Fatalf("got PagesId %#x, want 0x10001", head.GetPagesId())
	}
	pe0, ok := img.Entries[1].Message.(*pagemap.PagemapEntry)
	if !ok {
		t.Fatalf("entry 1 is %T, want *pagemap.PagemapEntry", img.Entries[1].Message)
	}
	if pe0.GetVaddr() != 0x7f0000000000 || pe0.GetNrPages() != 256 || pe0.GetFlags() != pePresent {
		t.Fatalf("unexpected entry 1: %+v", pe0)
	}
}

type rewriteTransport struct {
	baseURL *url.URL
	rt      http.RoundTripper
}

func (r *rewriteTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	clone := req.Clone(req.Context())
	clone.URL.Scheme = r.baseURL.Scheme
	clone.URL.Host = r.baseURL.Host
	return r.rt.RoundTrip(clone)
}

func writePSHeader(w io.Writer, cmd uint32, nrPages, vaddr, dstID uint64) error {
	var hdr [32]byte
	binary.LittleEndian.PutUint32(hdr[0:4], cmd)
	binary.LittleEndian.PutUint64(hdr[8:16], nrPages)
	binary.LittleEndian.PutUint64(hdr[16:24], vaddr)
	binary.LittleEndian.PutUint64(hdr[24:32], dstID)
	_, err := w.Write(hdr[:])
	return err
}

func writeMockGCSUploadJSON(w http.ResponseWriter, name string, data []byte) {
	crcB64 := encodeCRC32CBase64(crc32.Checksum(data, castagnoliTable))
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("X-Goog-Hash", "crc32c="+crcB64)
	w.WriteHeader(http.StatusOK)
	_, _ = fmt.Fprintf(w, `{"name":%q,"size":"%d","crc32c":%q,"generation":"1"}`, name, len(data), crcB64)
}

func writeMockGCSGetObject(w http.ResponseWriter, r *http.Request, name string, data []byte) {
	crcB64 := encodeCRC32CBase64(crc32.Checksum(data, castagnoliTable))
	if r.URL.Query().Get("alt") != "media" {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusOK)
		_, _ = fmt.Fprintf(w, `{"name":%q,"size":"%d","crc32c":%q,"generation":"1"}`, name, len(data), crcB64)
		return
	}
	w.Header().Set("X-Goog-Hash", "crc32c="+crcB64)
	w.Header().Set("Content-Length", fmt.Sprintf("%d", len(data)))
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write(data)
}

func TestMultiRankPageServerUploadAndBufferedDownload(t *testing.T) {
	var mu sync.Mutex
	objects := make(map[string][]byte)

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.Method {
		case http.MethodPost:
			name := r.URL.Query().Get("name")
			data, err := io.ReadAll(r.Body)
			if err != nil {
				http.Error(w, err.Error(), http.StatusInternalServerError)
				return
			}
			mu.Lock()
			if r.URL.Query().Get("ifGenerationMatch") == "0" {
				if _, exists := objects[name]; exists {
					mu.Unlock()
					http.Error(w, "precondition failed", http.StatusPreconditionFailed)
					return
				}
			}
			objects[name] = data
			mu.Unlock()
			writeMockGCSUploadJSON(w, name, data)
		case http.MethodGet:
			const prefix = "/storage/v1/b/test-bucket/o/"
			objEscaped := r.URL.EscapedPath()[len(prefix):]
			objName, _ := url.PathUnescape(objEscaped)
			mu.Lock()
			data, ok := objects[objName]
			mu.Unlock()
			if !ok {
				http.Error(w, "not found: "+objName, http.StatusNotFound)
				return
			}
			writeMockGCSGetObject(w, r, objName, data)
		default:
			http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		}
	}))
	defer srv.Close()

	srvURL, err := url.Parse(srv.URL)
	if err != nil {
		t.Fatalf("Parse server URL: %v", err)
	}

	t.Setenv("GCE_ACCESS_TOKEN", "test-token")
	client := NewClient("test-bucket", "spot-test")
	client.RequireSignedManifests = false
	client.ChunkSize = 64 * 1024 // 64 KiB chunks so multi-chunk assembly is exercised
	client.httpClient = &http.Client{
		Transport: &rewriteTransport{
			baseURL: srvURL,
			rt:      srv.Client().Transport,
		},
	}

	srcBase := t.TempDir()
	contentUID := "snap-multirank-1"
	containerName := "pytorch-trainer"

	sess, err := client.StartPipelinedUpload(context.Background(), srcBase, contentUID, containerName, logr.Discard())
	if err != nil {
		t.Fatalf("StartPipelinedUpload failed: %v", err)
	}

	conn, err := net.Dial("tcp", fmt.Sprintf("127.0.0.1:%d", sess.PageServerPort()))
	if err != nil {
		t.Fatalf("Dial page-server failed: %v", err)
	}

	const numRanks = 8
	const pagesPerRank = 48 // 48 * 4 KiB = 192 KiB per rank (3 chunks of 64 KiB each)
	expectedRankData := make([][]byte, numRanks)

	for rank := 0; rank < numRanks; rank++ {
		pid := uint64(100 + rank)
		dstID := (pid << 8) | psTypePID
		if err := writePSHeader(conn, psCmdOpen2, 0, 0, dstID); err != nil {
			t.Fatalf("write open2 rank %d: %v", rank, err)
		}
		var openAck [1]byte
		if _, err := io.ReadFull(conn, openAck[:]); err != nil {
			t.Fatalf("read open2 ack rank %d: %v", rank, err)
		}
		addCmd := uint32(psCmdAddF) | (uint32(pePresent) << 16)
		if err := writePSHeader(conn, addCmd, pagesPerRank, 0x7f0000000000, dstID); err != nil {
			t.Fatalf("write add_f rank %d: %v", rank, err)
		}
		payload := make([]byte, pagesPerRank*criuPageSize)
		for i := range payload {
			payload[i] = byte((rank*31 + i) & 0xff)
		}
		expectedRankData[rank] = payload
		if _, err := conn.Write(payload); err != nil {
			t.Fatalf("write payload rank %d: %v", rank, err)
		}
	}

	if err := writePSHeader(conn, psCmdClose, 0, 0, 0); err != nil {
		t.Fatalf("write close: %v", err)
	}
	var closeStatus [4]byte
	if _, err := io.ReadFull(conn, closeStatus[:]); err != nil {
		t.Fatalf("read close status: %v", err)
	}
	_ = conn.Close()

	// Write a dummy manifest file in finalDir so Finish includes it alongside the 8 rank page files.
	finalDir, err := nsmount.ResolveArtifactPath(srcBase, contentUID, containerName)
	if err != nil {
		t.Fatalf("ResolveArtifactPath: %v", err)
	}
	if err := os.MkdirAll(finalDir, 0o755); err != nil {
		t.Fatalf("MkdirAll finalDir: %v", err)
	}
	if err := os.WriteFile(filepath.Join(finalDir, "cuinterpose.state"), []byte("ok-topology"), 0o600); err != nil {
		t.Fatalf("WriteFile cuinterpose.state: %v", err)
	}
	if err := os.WriteFile(filepath.Join(finalDir, "checkpoint-manifest.yaml"), []byte("manifest: ok\n"), 0o600); err != nil {
		t.Fatalf("WriteFile checkpoint-manifest.yaml: %v", err)
	}
	if err := os.WriteFile(filepath.Join(finalDir, "pstree.img"), []byte("pstree-data"), 0o600); err != nil {
		t.Fatalf("WriteFile pstree.img: %v", err)
	}

	upStats, err := sess.Finish(context.Background())
	if err != nil {
		t.Fatalf("Finish failed: %v", err)
	}
	if upStats.StreamMode != StreamModePageServer {
		t.Fatalf("got StreamMode %q, want %q", upStats.StreamMode, StreamModePageServer)
	}

	dstBase := t.TempDir()
	dlStats, err := client.DownloadSnapshot(context.Background(), dstBase, contentUID, containerName, logr.Discard())
	if err != nil {
		t.Fatalf("DownloadSnapshot failed: %v", err)
	}
	if dlStats.TotalBytes != upStats.TotalBytes {
		t.Fatalf("downloaded %d bytes, uploaded %d bytes", dlStats.TotalBytes, upStats.TotalBytes)
	}

	restoredDir, err := nsmount.ResolveArtifactPath(dstBase, contentUID, containerName)
	if err != nil {
		t.Fatalf("ResolveArtifactPath dst: %v", err)
	}
	for rank := 0; rank < numRanks; rank++ {
		pagesID := 0x10001 + rank
		pagesFile := filepath.Join(restoredDir, fmt.Sprintf("pages-%d.img", pagesID))
		got, err := os.ReadFile(pagesFile)
		if err != nil {
			t.Fatalf("read restored %s: %v", pagesFile, err)
		}
		if !bytes.Equal(got, expectedRankData[rank]) {
			t.Fatalf("rank %d pages-%d.img content mismatch (len=%d)", rank, pagesID, len(got))
		}
	}
}

func TestConcurrentMultiConnPageServer(t *testing.T) {
	var mu sync.Mutex
	objects := make(map[string][]byte)

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.Method {
		case http.MethodPost:
			name := r.URL.Query().Get("name")
			data, err := io.ReadAll(r.Body)
			if err != nil {
				http.Error(w, err.Error(), http.StatusInternalServerError)
				return
			}
			mu.Lock()
			if r.URL.Query().Get("ifGenerationMatch") == "0" {
				if _, exists := objects[name]; exists {
					mu.Unlock()
					http.Error(w, "precondition failed", http.StatusPreconditionFailed)
					return
				}
			}
			objects[name] = data
			mu.Unlock()
			writeMockGCSUploadJSON(w, name, data)
		case http.MethodGet:
			const prefix = "/storage/v1/b/test-bucket/o/"
			objEscaped := r.URL.EscapedPath()[len(prefix):]
			objName, _ := url.PathUnescape(objEscaped)
			mu.Lock()
			data, ok := objects[objName]
			mu.Unlock()
			if !ok {
				http.Error(w, "not found: "+objName, http.StatusNotFound)
				return
			}
			writeMockGCSGetObject(w, r, objName, data)
		default:
			http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		}
	}))
	defer srv.Close()

	srvURL, err := url.Parse(srv.URL)
	if err != nil {
		t.Fatalf("Parse server URL: %v", err)
	}

	t.Setenv("GCE_ACCESS_TOKEN", "test-token")
	client := NewClient("test-bucket", "spot-test")
	client.RequireSignedManifests = false
	client.ChunkSize = 64 * 1024
	for i := range client.httpClients {
		client.httpClients[i] = &http.Client{
			Transport: &rewriteTransport{
				baseURL: srvURL,
				rt:      srv.Client().Transport,
			},
		}
	}
	client.httpClient = client.httpClients[0]

	srcBase := t.TempDir()
	contentUID := "snap-multiconn-1"
	containerName := "pytorch-trainer"

	sess, err := client.StartPipelinedUpload(context.Background(), srcBase, contentUID, containerName, logr.Discard())
	if err != nil {
		t.Fatalf("StartPipelinedUpload failed: %v", err)
	}

	const numConns = 4
	const pagesPerConn = 32
	var wg sync.WaitGroup
	errCh := make(chan error, numConns)

	for c := 0; c < numConns; c++ {
		c := c
		wg.Add(1)
		go func() {
			defer wg.Done()
			conn, err := net.Dial("tcp", fmt.Sprintf("127.0.0.1:%d", sess.PageServerPort()))
			if err != nil {
				errCh <- err
				return
			}
			defer conn.Close()
			pid := uint64(200 + c)
			dstID := (pid << 8) | psTypePID
			if err := writePSHeader(conn, psCmdOpen2, 0, 0, dstID); err != nil {
				errCh <- err
				return
			}
			var openAck [1]byte
			if _, err := io.ReadFull(conn, openAck[:]); err != nil {
				errCh <- err
				return
			}
			addCmd := uint32(psCmdAddF) | (uint32(pePresent) << 16)
			if err := writePSHeader(conn, addCmd, pagesPerConn, 0x7f0000000000, dstID); err != nil {
				errCh <- err
				return
			}
			payload := bytes.Repeat([]byte{byte(0x41 + c)}, pagesPerConn*criuPageSize)
			if _, err := conn.Write(payload); err != nil {
				errCh <- err
				return
			}
			if err := writePSHeader(conn, psCmdClose, 0, 0, 0); err != nil {
				errCh <- err
				return
			}
			var closeStatus [4]byte
			if _, err := io.ReadFull(conn, closeStatus[:]); err != nil {
				errCh <- err
				return
			}
		}()
	}
	wg.Wait()
	close(errCh)
	for err := range errCh {
		if err != nil {
			t.Fatalf("concurrent page-server client error: %v", err)
		}
	}

	finalDir, err := nsmount.ResolveArtifactPath(srcBase, contentUID, containerName)
	if err != nil {
		t.Fatalf("ResolveArtifactPath: %v", err)
	}
	if err := os.MkdirAll(finalDir, 0o755); err != nil {
		t.Fatalf("MkdirAll: %v", err)
	}
	if err := os.WriteFile(filepath.Join(finalDir, "checkpoint-manifest.yaml"), []byte("manifest: ok\n"), 0o600); err != nil {
		t.Fatalf("WriteFile: %v", err)
	}
	if err := os.WriteFile(filepath.Join(finalDir, "pstree.img"), []byte("pstree-data"), 0o600); err != nil {
		t.Fatalf("WriteFile pstree.img: %v", err)
	}

	upStats, err := sess.Finish(context.Background())
	if err != nil {
		t.Fatalf("Finish failed: %v", err)
	}
	if upStats.TotalFiles != 2+2*numConns {
		t.Fatalf("got %d files, want %d", upStats.TotalFiles, 2+2*numConns)
	}

	dstBase := t.TempDir()
	dlStats, err := client.DownloadSnapshot(context.Background(), dstBase, contentUID, containerName, logr.Discard())
	if err != nil {
		t.Fatalf("DownloadSnapshot failed: %v", err)
	}
	if dlStats.TotalBytes != upStats.TotalBytes {
		t.Fatalf("downloaded %d bytes, uploaded %d bytes", dlStats.TotalBytes, upStats.TotalBytes)
	}
}

func TestVerifyCommitAndDeleteSnapshotLifecycle(t *testing.T) {
	var mu sync.Mutex
	objects := make(map[string][]byte)
	var deleteOrder []string

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.Method {
		case http.MethodPost:
			name := r.URL.Query().Get("name")
			data, err := io.ReadAll(r.Body)
			if err != nil {
				http.Error(w, err.Error(), http.StatusInternalServerError)
				return
			}
			mu.Lock()
			if r.URL.Query().Get("ifGenerationMatch") == "0" {
				if _, exists := objects[name]; exists {
					mu.Unlock()
					http.Error(w, "precondition failed", http.StatusPreconditionFailed)
					return
				}
			}
			objects[name] = data
			mu.Unlock()
			writeMockGCSUploadJSON(w, name, data)
		case http.MethodGet:
			if r.URL.EscapedPath() == "/storage/v1/b/test-bucket/o" {
				prefix := r.URL.Query().Get("prefix")
				delimiter := r.URL.Query().Get("delimiter")
				mu.Lock()
				defer mu.Unlock()
				if delimiter == "/" {
					prefixes := make(map[string]struct{})
					for name := range objects {
						if len(name) > len(prefix) && name[:len(prefix)] == prefix {
							rest := name[len(prefix):]
							for i := 0; i < len(rest); i++ {
								if rest[i] == '/' {
									prefixes[prefix+rest[:i+1]] = struct{}{}
									break
								}
							}
						}
					}
					w.WriteHeader(http.StatusOK)
					_, _ = w.Write([]byte(`{"prefixes":[`))
					first := true
					for p := range prefixes {
						if !first {
							_, _ = w.Write([]byte(`,`))
						}
						first = false
						_, _ = fmt.Fprintf(w, "%q", p)
					}
					_, _ = w.Write([]byte(`]}`))
					return
				}
				w.WriteHeader(http.StatusOK)
				_, _ = w.Write([]byte(`{"items":[`))
				first := true
				for name, data := range objects {
					if len(name) >= len(prefix) && name[:len(prefix)] == prefix {
						if !first {
							_, _ = w.Write([]byte(`,`))
						}
						first = false
						crcB64 := encodeCRC32CBase64(crc32.Checksum(data, castagnoliTable))
						_, _ = fmt.Fprintf(w, `{"name":%q,"size":"%d","crc32c":%q,"updated":%q}`, name, len(data), crcB64, time.Now().UTC().Format(time.RFC3339Nano))
					}
				}
				_, _ = w.Write([]byte(`]}`))
				return
			}
			const pfx = "/storage/v1/b/test-bucket/o/"
			objEscaped := r.URL.EscapedPath()[len(pfx):]
			objName, _ := url.PathUnescape(objEscaped)
			mu.Lock()
			data, ok := objects[objName]
			mu.Unlock()
			if !ok {
				http.Error(w, "not found: "+objName, http.StatusNotFound)
				return
			}
			writeMockGCSGetObject(w, r, objName, data)
		case http.MethodDelete:
			const pfx = "/storage/v1/b/test-bucket/o/"
			objEscaped := r.URL.EscapedPath()[len(pfx):]
			objName, _ := url.PathUnescape(objEscaped)
			mu.Lock()
			deleteOrder = append(deleteOrder, objName)
			delete(objects, objName)
			mu.Unlock()
			w.WriteHeader(http.StatusNoContent)
		default:
			http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		}
	}))
	defer srv.Close()

	srvURL, err := url.Parse(srv.URL)
	if err != nil {
		t.Fatalf("Parse server URL: %v", err)
	}

	t.Setenv("GCE_ACCESS_TOKEN", "test-token")
	client := NewClient("test-bucket", "spot-test")
	client.RequireSignedManifests = false
	client.ChunkSize = 64 * 1024
	for i := range client.httpClients {
		client.httpClients[i] = &http.Client{
			Transport: &rewriteTransport{
				baseURL: srvURL,
				rt:      srv.Client().Transport,
			},
		}
	}
	client.httpClient = client.httpClients[0]

	ctx := context.Background()

	// 1. Partial uncommitted snapshot should fail VerifySnapshotCommitted.
	partialObj := fmt.Sprintf("%s/chunks/pages-1.img.part.0000", client.objectPrefix("snap-partial", "trainer"))
	if err := client.uploadBytesWithRetry(ctx, partialObj, []byte("uncommitted-partial-chunk"), "application/octet-stream"); err != nil {
		t.Fatalf("upload partial chunk failed: %v", err)
	}
	if _, err := client.VerifySnapshotCommitted(ctx, "snap-partial", "trainer"); err == nil {
		t.Fatalf("expected VerifySnapshotCommitted to fail for partial snapshot without gcs-index.json")
	}

	// 2. Upload a complete committed snapshot using PE_DIRECT_PROC_VM (process_vm_readv)
	// and verify both VerifySnapshotCommitted and byte-exact DownloadSnapshot.
	srcBase := t.TempDir()
	finalDir, err := nsmount.ResolveArtifactPath(srcBase, "snap-committed", "trainer")
	if err != nil {
		t.Fatalf("ResolveArtifactPath: %v", err)
	}
	if err := os.MkdirAll(finalDir, 0o755); err != nil {
		t.Fatalf("MkdirAll: %v", err)
	}
	if err := os.WriteFile(filepath.Join(finalDir, "checkpoint-manifest.yaml"), []byte("manifest: ok\n"), 0o600); err != nil {
		t.Fatalf("WriteFile manifest: %v", err)
	}
	if err := os.WriteFile(filepath.Join(finalDir, "pstree.img"), []byte("pstree-bytes"), 0o600); err != nil {
		t.Fatalf("WriteFile pstree: %v", err)
	}

	const directPages = 32 // 128 KiB (2 chunks of 64 KiB)
	liveMem := make([]byte, directPages*criuPageSize)
	for i := range liveMem {
		liveMem[i] = byte((i*17 + 0x5a) & 0xff)
	}

	sess, err := client.StartPipelinedUpload(ctx, srcBase, "snap-committed", "trainer", logr.Discard())
	if err != nil {
		t.Fatalf("StartPipelinedUpload: %v", err)
	}
	sess.SetAllowedDirectDumpPIDs([]int{os.Getpid()})
	conn, err := net.Dial("tcp", fmt.Sprintf("127.0.0.1:%d", sess.PageServerPort()))
	if err != nil {
		t.Fatalf("Dial page-server: %v", err)
	}
	dstID := (uint64(77) << 8) | psTypePID
	if err := writePSHeader(conn, psCmdOpen2, 0, 0, dstID); err != nil {
		t.Fatalf("write open2: %v", err)
	}
	var openAck [1]byte
	if _, err := io.ReadFull(conn, openAck[:]); err != nil {
		t.Fatalf("read open2 ack: %v", err)
	}
	var directHdr [32]byte
	directCmd := uint32(psCmdAddF) | (uint32(pePresent|peDirectProcVM) << 16)
	binary.LittleEndian.PutUint32(directHdr[0:4], directCmd)
	binary.LittleEndian.PutUint32(directHdr[4:8], uint32(os.Getpid()))
	binary.LittleEndian.PutUint64(directHdr[8:16], directPages)
	binary.LittleEndian.PutUint64(directHdr[16:24], uint64(uintptr(unsafe.Pointer(&liveMem[0]))))
	binary.LittleEndian.PutUint64(directHdr[24:32], dstID)
	if _, err := conn.Write(directHdr[:]); err != nil {
		t.Fatalf("write direct header: %v", err)
	}
	if err := writePSHeader(conn, psCmdClose, 0, 0, 0); err != nil {
		t.Fatalf("write close: %v", err)
	}
	var closeStatus [4]byte
	if _, err := io.ReadFull(conn, closeStatus[:]); err != nil {
		t.Fatalf("read close status: %v", err)
	}
	_ = conn.Close()

	if _, err := sess.Finish(ctx); err != nil {
		t.Fatalf("Finish: %v", err)
	}
	_ = liveMem[0] // Keep liveMem reachable across Finish

	idx, err := client.VerifySnapshotCommitted(ctx, "snap-committed", "trainer")
	if err != nil {
		t.Fatalf("VerifySnapshotCommitted failed on committed snapshot: %v", err)
	}
	if idx.ContentUID != "snap-committed" {
		t.Fatalf("unexpected ContentUID %q", idx.ContentUID)
	}

	dlBase := t.TempDir()
	if _, err := client.DownloadSnapshot(ctx, dlBase, "snap-committed", "trainer", logr.Discard()); err != nil {
		t.Fatalf("DownloadSnapshot direct VM: %v", err)
	}
	dlDir, err := nsmount.ResolveArtifactPath(dlBase, "snap-committed", "trainer")
	if err != nil {
		t.Fatalf("ResolveArtifactPath dl: %v", err)
	}
	restoredPages, err := os.ReadFile(filepath.Join(dlDir, "pages-65537.img"))
	if err != nil {
		t.Fatalf("read restored direct pages: %v", err)
	}
	if !bytes.Equal(restoredPages, liveMem) {
		t.Fatalf("direct process_vm_readv restored bytes mismatch (got %d, want %d)", len(restoredPages), len(liveMem))
	}

	// 3. WorkloadState persistence & MultiKueue cross-cluster reference tracking.
	missingState, err := client.LoadWorkloadState(ctx, "default/multikueue-job")
	if err != nil || missingState != nil {
		t.Fatalf("expected (nil, nil) for missing WorkloadState, got (%+v, %v)", missingState, err)
	}
	ws := WorkloadState{
		LogicalKey:         "default/multikueue-job",
		Namespace:          "default",
		WorkloadKind:       "JobSet",
		WorkloadName:       "multikueue-job",
		ContainerName:      "trainer",
		LastSnapshotID:     "snap-committed",
		PreviousSnapshotID: "snap-prev-1",
		Phase:              "Suspended",
		PreemptionCount:    2,
		FallbackPolicy:     "ColdRestart",
		UpdatedAt:          time.Now().UTC(),
	}
	if err := client.SaveWorkloadState(ctx, ws); err != nil {
		t.Fatalf("SaveWorkloadState failed: %v", err)
	}
	loadedWS, err := client.LoadWorkloadState(ctx, "default/multikueue-job")
	if err != nil || loadedWS == nil {
		t.Fatalf("LoadWorkloadState failed: (%+v, %v)", loadedWS, err)
	}
	if loadedWS.LastSnapshotID != "snap-committed" || loadedWS.WorkloadKind != "JobSet" || loadedWS.PreemptionCount != 2 {
		t.Fatalf("unexpected loaded WorkloadState: %+v", loadedWS)
	}
	refs, err := client.ReferencedWorkloadSnapshots(ctx, 24*time.Hour)
	if err != nil {
		t.Fatalf("ReferencedWorkloadSnapshots failed: %v", err)
	}
	if !refs["snap-committed"] || !refs["snap-prev-1"] {
		t.Fatalf("expected snap-committed and snap-prev-1 in refs, got %+v", refs)
	}
	if err := client.DeleteWorkloadState(ctx, "default/multikueue-job"); err != nil {
		t.Fatalf("DeleteWorkloadState failed: %v", err)
	}
	afterDel, err := client.LoadWorkloadState(ctx, "default/multikueue-job")
	if err != nil || afterDel != nil {
		t.Fatalf("expected (nil, nil) after DeleteWorkloadState, got (%+v, %v)", afterDel, err)
	}

	// 4. DeleteSnapshot must delete gcs-index.json FIRST before chunk objects.
	mu.Lock()
	deleteOrder = nil
	mu.Unlock()

	delStats, err := client.DeleteSnapshot(ctx, "snap-committed", logr.Discard())
	if err != nil {
		t.Fatalf("DeleteSnapshot failed: %v", err)
	}
	if delStats.DeletedObjects < 3 {
		t.Fatalf("expected >= 3 deleted objects, got %d", delStats.DeletedObjects)
	}

	mu.Lock()
	firstDeleted := ""
	if len(deleteOrder) > 0 {
		firstDeleted = deleteOrder[0]
	}
	mu.Unlock()
	if firstDeleted != "spot-test/snap-committed/trainer/gcs-index.json" {
		t.Fatalf("expected gcs-index.json to be deleted first, got %q (order=%v)", firstDeleted, deleteOrder)
	}

	if _, err := client.VerifySnapshotCommitted(ctx, "snap-committed", "trainer"); err == nil {
		t.Fatalf("expected VerifySnapshotCommitted to fail after DeleteSnapshot")
	}
}
