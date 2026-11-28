package cmd

import (
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

type sourceTimeoutHTTPStore struct {
	client *http.Client
	url    string
}

func (s sourceTimeoutHTTPStore) GetObjectReader(ctx context.Context, _ string) (io.ReadCloser, error) {
	request, err := http.NewRequestWithContext(ctx, http.MethodGet, s.url, nil)
	if err != nil {
		return nil, err
	}
	response, err := s.client.Do(request)
	if err != nil {
		return nil, err
	}
	return response.Body, nil
}

func (s sourceTimeoutHTTPStore) GetObject(ctx context.Context, key string) ([]byte, error) {
	body, err := s.GetObjectReader(ctx, key)
	if err != nil {
		return nil, err
	}
	defer body.Close()
	return io.ReadAll(body)
}

func TestSourceStoreProgressingStreamOutlivesReadTimeout(t *testing.T) {
	const piece = "source-row\n"
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		for range 12 {
			if _, err := io.WriteString(w, piece); err != nil {
				return
			}
			w.(http.Flusher).Flush()
			time.Sleep(100 * time.Millisecond)
		}
	}))
	defer server.Close()
	store := sourceTimeoutStore{sourceObjectStore: sourceTimeoutHTTPStore{server.Client(), server.URL}, timeout: time.Second}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	body, err := store.GetObjectReader(ctx, "archive")
	if err != nil {
		t.Fatal(err)
	}
	defer body.Close()
	data, err := io.ReadAll(body)
	if err != nil {
		t.Fatal(err)
	}
	if string(data) != strings.Repeat(piece, 12) {
		t.Fatalf("progressing source bytes changed: %q", data)
	}
}

func TestSourceStoreBoundsResponseHeaderWait(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(_ http.ResponseWriter, r *http.Request) {
		<-r.Context().Done()
	}))
	defer server.Close()
	store := sourceTimeoutStore{sourceObjectStore: sourceTimeoutHTTPStore{server.Client(), server.URL}, timeout: 150 * time.Millisecond}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	body, err := store.GetObjectReader(ctx, "archive")
	if body != nil {
		body.Close()
	}
	if !errors.Is(err, context.DeadlineExceeded) || ctx.Err() != nil {
		t.Fatalf("header wait was not bounded independently of the parent: err=%v parent=%v", err, ctx.Err())
	}
}

func TestSourceStoreBoundsStalledBodyRead(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		io.WriteString(w, "prefix")
		w.(http.Flusher).Flush()
		<-r.Context().Done()
	}))
	defer server.Close()
	store := sourceTimeoutStore{sourceObjectStore: sourceTimeoutHTTPStore{server.Client(), server.URL}, timeout: 150 * time.Millisecond}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	body, err := store.GetObjectReader(ctx, "archive")
	if err != nil {
		t.Fatal(err)
	}
	defer body.Close()
	data, err := io.ReadAll(body)
	if string(data) != "prefix" || !errors.Is(err, context.DeadlineExceeded) || ctx.Err() != nil {
		t.Fatalf("stalled source read: data=%q err=%v parent=%v", data, err, ctx.Err())
	}
}

func TestSourceStoreMetadataTimeoutDoesNotReturnPartialSuccess(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		io.WriteString(w, "{")
		w.(http.Flusher).Flush()
		<-r.Context().Done()
	}))
	defer server.Close()
	store := sourceTimeoutStore{sourceObjectStore: sourceTimeoutHTTPStore{server.Client(), server.URL}, timeout: 150 * time.Millisecond}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	data, err := store.GetObject(ctx, "manifest")
	if string(data) != "{" || !errors.Is(err, context.DeadlineExceeded) || ctx.Err() != nil {
		t.Fatalf("metadata timeout became success or lost its cause: data=%q err=%v parent=%v", data, err, ctx.Err())
	}
}

func TestSourceStoreReadPreservesParentCancellation(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		io.WriteString(w, "prefix")
		w.(http.Flusher).Flush()
		<-r.Context().Done()
	}))
	defer server.Close()
	store := sourceTimeoutStore{sourceObjectStore: sourceTimeoutHTTPStore{server.Client(), server.URL}, timeout: 5 * time.Second}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	body, err := store.GetObjectReader(ctx, "archive")
	if err != nil {
		t.Fatal(err)
	}
	defer body.Close()
	prefix := make([]byte, len("prefix"))
	if _, err := io.ReadFull(body, prefix); err != nil {
		t.Fatal(err)
	}
	cancel()
	_, err = body.Read(make([]byte, 1))
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("parent cancellation lost: %v", err)
	}
}
