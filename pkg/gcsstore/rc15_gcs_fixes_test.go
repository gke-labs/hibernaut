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
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"

	"github.com/go-logr/logr"

	"github.com/ai-dynamo/snapshot/agent/pkg/nsmount"
)

func TestRC15NewClientDefaultsNamespaceIsolationTrue(t *testing.T) {
	t.Setenv("GCS_NAMESPACE_ISOLATION", "")
	t.Setenv("GCE_ACCESS_TOKEN", "test-token")

	c := NewClient("gcs-fixes-bkt", "hibernaut")
	if !c.NamespaceIsolation {
		t.Fatal("expected NewClient to default NamespaceIsolation=true when GCS_NAMESPACE_ISOLATION is unset")
	}

	t.Setenv("GCS_NAMESPACE_ISOLATION", "false")
	cDisabled := NewClient("gcs-fixes-bkt", "hibernaut")
	if cDisabled.NamespaceIsolation {
		t.Fatal("expected explicit GCS_NAMESPACE_ISOLATION=false to be honored")
	}
}

func TestRC15DeleteSnapshotInNamespaceRefusesCrossNamespaceDeletion(t *testing.T) {
	ctx := context.Background()
	srv, backend := newFakeGCSServer(t)
	chunkSize := int64(256 * 1024)

	// Configure a shared-prefix client with NamespaceIsolation=false so objects live at
	// hibernaut/<snapID>/trainer/... without /ns/<ns>/ prefix separation.
	base := newTestGCSClient(srv, "shared-bkt", "hibernaut", chunkSize)
	base.NamespaceIsolation = false
	base.RequireSignedManifests = false

	// Upload a committed snapshot owned by namespace "team-victim".
	victimUploader := base.cloneShallow()
	victimUploader.Namespace = "team-victim"

	srcBase := t.TempDir()
	victimSnap := "a1b2-snap-victim-1793500001"
	srcDir, err := nsmount.ResolveArtifactPath(srcBase, victimSnap, "trainer")
	if err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(srcDir, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(srcDir, "pstree.img"), []byte("pstree-victim"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(srcDir, "manifest.yaml"), []byte("version: v1\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	if _, err := uploadDirHelper(ctx, victimUploader, srcBase, victimSnap, "trainer"); err != nil {
		t.Fatalf("victim upload failed: %v", err)
	}

	// 1. Cross-namespace deletion from "team-attacker" MUST be refused even with NamespaceIsolation=false,
	//    leaving gcs-index.json and all chunk objects intact!
	_, delErr := base.DeleteSnapshotInNamespace(ctx, "team-attacker", victimSnap, logr.Discard())
	if !errors.Is(delErr, ErrCrossNamespaceSnapshotDelete) {
		t.Fatalf("expected ErrCrossNamespaceSnapshotDelete when team-attacker deletes team-victim snapshot, got %v", delErr)
	}
	if _, vErr := victimUploader.VerifySnapshotCommitted(ctx, victimSnap, "trainer"); vErr != nil {
		t.Fatalf("victim snapshot was corrupted or deleted despite cross-namespace refusal: %v", vErr)
	}

	// Also verify uncommitted in-progress.json namespace protection when NamespaceIsolation=false.
	inProgSnap := "c3d4-snap-inprog-1793500002"
	backend.mu.Lock()
	if backend.buckets["shared-bkt"] == nil {
		backend.buckets["shared-bkt"] = make(map[string]fakeGCSObject)
	}
	backend.buckets["shared-bkt"]["hibernaut/"+inProgSnap+"/trainer/in-progress.json"] = fakeGCSObject{
		data: []byte(`{"contentUid":"` + inProgSnap + `","namespace":"team-victim","chunkSize":262144}`),
	}
	backend.buckets["shared-bkt"]["hibernaut/"+inProgSnap+"/trainer/chunks/0000.bin"] = fakeGCSObject{
		data: []byte("partial-chunk-bytes"),
	}
	backend.mu.Unlock()

	if _, ipErr := base.DeleteSnapshotInNamespace(ctx, "team-attacker", inProgSnap, logr.Discard()); !errors.Is(ipErr, ErrCrossNamespaceSnapshotDelete) {
		t.Fatalf("expected ErrCrossNamespaceSnapshotDelete for cross-namespace in-progress snapshot, got %v", ipErr)
	}

	// 2. Same-namespace deletion from "team-victim" succeeds cleanly and removes all objects.
	stats, okErr := base.DeleteSnapshotInNamespace(ctx, "team-victim", victimSnap, logr.Discard())
	if okErr != nil || stats.DeletedObjects == 0 {
		t.Fatalf("expected same-namespace DeleteSnapshotInNamespace to succeed, got stats=%+v err=%v", stats, okErr)
	}
	if _, vErr := victimUploader.VerifySnapshotCommitted(ctx, victimSnap, "trainer"); vErr == nil {
		t.Fatal("expected victim snapshot to be deleted after authorized same-namespace delete")
	}
}

func TestRC15PageServerPrematureEOFBeforeCloseFailsSession(t *testing.T) {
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
			objects[name] = data
			mu.Unlock()
			writeMockGCSUploadJSON(w, name, data)
		case http.MethodGet:
			const prefix = "/storage/v1/b/ps-eof-bkt/o/"
			if !strings.HasPrefix(r.URL.EscapedPath(), prefix) {
				http.Error(w, "not found", http.StatusNotFound)
				return
			}
			objName, _ := url.PathUnescape(r.URL.EscapedPath()[len(prefix):])
			mu.Lock()
			data, ok := objects[objName]
			mu.Unlock()
			if !ok {
				http.Error(w, "not found", http.StatusNotFound)
				return
			}
			writeMockGCSGetObject(w, r, objName, data)
		case http.MethodDelete:
			w.WriteHeader(http.StatusNoContent)
		default:
			http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		}
	}))
	defer srv.Close()

	srvURL, err := url.Parse(srv.URL)
	if err != nil {
		t.Fatal(err)
	}

	t.Setenv("GCE_ACCESS_TOKEN", "test-token")
	client := NewClient("ps-eof-bkt", "hibernaut")
	client.RequireSignedManifests = false
	client.ChunkSize = 64 * 1024
	client.httpClient = &http.Client{
		Transport: &rewriteTransport{
			baseURL: srvURL,
			rt:      srv.Client().Transport,
		},
	}

	srcBase := t.TempDir()
	contentUID := "e5f6-snap-ps-eof-1793500003"
	containerName := "trainer"
	finalDir, err := nsmount.ResolveArtifactPath(srcBase, contentUID, containerName)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(finalDir, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(finalDir, "pstree.img"), []byte("pstree"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(finalDir, "manifest.yaml"), []byte("version: v1\n"), 0o644); err != nil {
		t.Fatal(err)
	}

	sess, err := client.StartPipelinedUpload(context.Background(), srcBase, contentUID, containerName, logr.Discard())
	if err != nil {
		t.Fatalf("StartPipelinedUpload failed: %v", err)
	}

	// 1. Unvalidated 0-byte TCP probe followed by immediate close must still be ignored cleanly.
	probeConn, err := net.Dial("tcp", fmt.Sprintf("127.0.0.1:%d", sess.PageServerPort()))
	if err != nil {
		t.Fatal(err)
	}
	_ = probeConn.Close()

	// 2. Validated CRIU page-server connection that sends OPEN2 + ADD_F + payload and then closes
	//    at a header boundary WITHOUT sending psCmdClose MUST record firstErr and fail Finish()!
	conn, err := net.Dial("tcp", fmt.Sprintf("127.0.0.1:%d", sess.PageServerPort()))
	if err != nil {
		t.Fatal(err)
	}
	dstID := (uint64(100) << 8) | psTypePID
	if err := writePSHeader(conn, psCmdOpen2, 0, 0, dstID); err != nil {
		t.Fatal(err)
	}
	var openAck [1]byte
	if _, err := io.ReadFull(conn, openAck[:]); err != nil {
		t.Fatal(err)
	}
	addCmd := uint32(psCmdAddF) | (uint32(pePresent) << 16)
	if err := writePSHeader(conn, addCmd, 1, 0x7f0000000000, dstID); err != nil {
		t.Fatal(err)
	}
	if _, err := conn.Write(make([]byte, criuPageSize)); err != nil {
		t.Fatal(err)
	}
	// Close TCP connection abruptly without sending psCmdClose!
	_ = conn.Close()

	_, finishErr := sess.Finish(context.Background())
	if finishErr == nil || !strings.Contains(finishErr.Error(), "unexpected EOF on CRIU page-server connection before close command") {
		t.Fatalf("expected Finish to fail on premature CRIU page-server EOF before close command, got %v", finishErr)
	}
}
