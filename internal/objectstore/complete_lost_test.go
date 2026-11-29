package objectstore

import (
	"bytes"
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

// lostCompleteServer completes the multipart upload on the first CompleteMultipartUpload
// but drops the connection before answering; the client's retry then gets NoSuchUpload.
// headSize is what HEAD reports for the object.
func lostCompleteServer(t *testing.T, headSize string) (*S3, *int32) {
	t.Helper()
	var completes int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		q := r.URL.Query()
		switch {
		case r.Method == http.MethodPost && q.Has("uploads"):
			io.WriteString(w, "<InitiateMultipartUploadResult><UploadId>u1</UploadId></InitiateMultipartUploadResult>")
		case r.Method == http.MethodPut && q.Has("partNumber"):
			_, _ = io.Copy(io.Discard, r.Body)
			w.Header().Set("ETag", "\"e"+q.Get("partNumber")+"\"")
		case r.Method == http.MethodPost && q.Has("uploadId"):
			if atomic.AddInt32(&completes, 1) == 1 {
				hj, _ := w.(http.Hijacker)
				c, _, _ := hj.Hijack()
				c.Close()
				return
			}
			w.WriteHeader(http.StatusNotFound)
			io.WriteString(w, "<Error><Code>NoSuchUpload</Code><Message>gone</Message></Error>")
		case r.Method == http.MethodHead:
			w.Header().Set("ETag", "\"abc-3\"")
			w.Header().Set("Content-Length", headSize)
		case r.Method == http.MethodDelete:
			w.WriteHeader(http.StatusNoContent)
		}
	}))
	t.Cleanup(srv.Close)
	s, err := New(Config{Endpoint: strings.Replace(srv.URL, "127.0.0.1", "localhost", 1), Bucket: "bkt", AccessKey: "a", SecretKey: "b",
		AllowInsecureLocal: true, PartSize: 5 << 20, RetryBaseDelay: time.Millisecond})
	if err != nil {
		t.Fatal(err)
	}
	return s, &completes
}

// Review P2: when S3 completed the upload but the response was lost, do() retried the
// POST itself, got NoSuchUpload, and the HEAD check that recognises a finished upload
// never ran, so a stored backup was reported failed.
func TestUploadAcceptsCompletionWhoseResponseWasLost(t *testing.T) {
	const size = 10<<20 + 1
	s, completes := lostCompleteServer(t, "10485761")
	if _, err := s.Upload(context.Background(), "k/obj", bytes.NewReader(bytes.Repeat([]byte("x"), size)), -1, ""); err != nil {
		t.Fatalf("upload completed on the server but reported failed (completes=%d): %v", atomic.LoadInt32(completes), err)
	}
}

// The HEAD check still refuses an object that does not match the upload.
func TestUploadRefusesNoSuchUploadWhenTheObjectDiffers(t *testing.T) {
	const size = 10<<20 + 1
	s, _ := lostCompleteServer(t, "123")
	if _, err := s.Upload(context.Background(), "k/obj", bytes.NewReader(bytes.Repeat([]byte("x"), size)), -1, ""); err == nil || !strings.Contains(err.Error(), "NoSuchUpload") {
		t.Fatalf("NoSuchUpload with a different object accepted: %v", err)
	}
}
