// Copyright 2026 Scitrera LLC
// SPDX-License-Identifier: AGPL-3.0-only

package s3stage_test

import (
	"bytes"
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"io"
	"net/http"
	"net/url"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"

	"github.com/scitrera/memorylayer-storage/blobgw/s3stage"
	"github.com/scitrera/memorylayer-storage/casstore/s3util"
)

// testConfig reads the RustFS/S3 endpoint from the environment, skipping the
// test when unset (mirrors casstore's RUSTFS_TEST_* convention).
//
//	BLOBGW_TEST_S3_ENDPOINT   e.g. http://127.0.0.1:59000
//	BLOBGW_TEST_S3_BUCKET     e.g. blobgw-test
//	BLOBGW_TEST_S3_ACCESS_KEY / BLOBGW_TEST_S3_SECRET_KEY
func testConfig(t *testing.T) s3stage.Config {
	t.Helper()
	endpoint := os.Getenv("BLOBGW_TEST_S3_ENDPOINT")
	if endpoint == "" {
		t.Skip("set BLOBGW_TEST_S3_ENDPOINT (+ _BUCKET/_ACCESS_KEY/_SECRET_KEY) to run s3stage tests")
	}
	bucket := os.Getenv("BLOBGW_TEST_S3_BUCKET")
	if bucket == "" {
		bucket = "blobgw-test"
	}
	return s3stage.Config{
		Bucket:         bucket,
		Region:         "us-east-1",
		Endpoint:       endpoint,
		AccessKey:      os.Getenv("BLOBGW_TEST_S3_ACCESS_KEY"),
		SecretKey:      os.Getenv("BLOBGW_TEST_S3_SECRET_KEY"),
		ForcePathStyle: true,
	}
}

// ensureBucket creates the test bucket if it doesn't already exist.
func ensureBucket(t *testing.T, cfg s3stage.Config) {
	t.Helper()
	ctx := context.Background()
	// s3stage.Config is an alias for s3util.Config, so the test client shares the
	// production client-construction path (BaseEndpoint + UsePathStyle) instead of
	// the deprecated global endpoint resolver.
	cli, err := s3util.NewClient(ctx, cfg)
	if err != nil {
		t.Fatalf("s3 client: %v", err)
	}
	if _, err := cli.CreateBucket(ctx, &s3.CreateBucketInput{Bucket: aws.String(cfg.Bucket)}); err != nil {
		// A pre-existing bucket (BucketAlreadyExists/OwnedByYou) is fine; only
		// a genuine connectivity/permission failure should surface, and the
		// subsequent PUT will fail loudly if the bucket truly isn't usable.
		t.Logf("CreateBucket (ok if bucket already exists): %v", err)
	}
}

func randHex(t *testing.T, n int) string {
	t.Helper()
	b := make([]byte, n)
	if _, err := rand.Read(b); err != nil {
		t.Fatalf("rand: %v", err)
	}
	return hex.EncodeToString(b)
}

func TestS3Stage_PresignOpenDelete(t *testing.T) {
	cfg := testConfig(t)
	ensureBucket(t, cfg)
	ctx := context.Background()

	store, err := s3stage.New(ctx, cfg)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	key := "s3stage-test/" + randHex(t, 8)
	payload := make([]byte, 256*1024)
	_, _ = rand.Read(payload)

	// Mint presigned PUT and upload to it as a plain client would.
	url, exp, err := store.PresignPut(ctx, key, 0, 5*time.Minute)
	if err != nil {
		t.Fatalf("PresignPut: %v", err)
	}
	if !exp.After(time.Now()) {
		t.Errorf("expiry %v not in the future", exp)
	}
	req, _ := http.NewRequest(http.MethodPut, url, bytes.NewReader(payload))
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("PUT to presigned URL: %v", err)
	}
	_, _ = io.Copy(io.Discard, resp.Body)
	resp.Body.Close()
	if resp.StatusCode/100 != 2 {
		t.Fatalf("presigned PUT status %d", resp.StatusCode)
	}

	// Open reads the staged bytes back exactly.
	rc, err := store.Open(ctx, key)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	got, _ := io.ReadAll(rc)
	rc.Close()
	if !bytes.Equal(got, payload) {
		t.Errorf("staged round-trip mismatch: %d vs %d bytes", len(got), len(payload))
	}

	// Delete removes it; a subsequent Open fails.
	if err := store.Delete(ctx, key); err != nil {
		t.Fatalf("Delete: %v", err)
	}
	if _, err := store.Open(ctx, key); err == nil {
		t.Error("Open after Delete should fail")
	}
}

// Exercise the browser's exact raw-Blob request shape against a real local S3
// implementation. No whole-file buffering or customer content is involved.
func TestS3Stage_MultipartLargeAndRestart(t *testing.T) {
	cfg := testConfig(t)
	ensureBucket(t, cfg)
	ctx := context.Background()
	store, err := s3stage.New(ctx, cfg)
	if err != nil {
		t.Fatal(err)
	}
	key := "multipart-test/" + randHex(t, 8)
	const size = int64(130128282) // about 124.1 MiB; exceeds CDN single-request limit
	const chunk = int64(16 << 20)
	state, parts, _, err := store.PresignMultipart(ctx, key, size, chunk, 15*time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	defer store.AbortMultipart(ctx, key, *state)
	defer store.Delete(ctx, key)
	if len(parts) != 8 {
		t.Fatalf("part count %d", len(parts))
	}
	var total int64
	for i, part := range parts {
		if part.Offset != total || part.Size > chunk || part.Number != i+1 {
			t.Fatal("invalid part plan")
		}
		// A fresh Store simulates restart; all required identity lives in state.
		restarted, err := s3stage.New(ctx, cfg)
		if err != nil {
			t.Fatal(err)
		}
		if i == len(parts)-1 && restarted.CompleteMultipart(ctx, key, *state) == nil {
			t.Fatal("completed while last part missing")
		}
		req, _ := http.NewRequest(http.MethodPut, part.URL, io.LimitReader(zeroReader{}, part.Size))
		req.ContentLength = part.Size
		for k, v := range part.Headers {
			req.Header.Set(k, v)
		}
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		body, _ := io.ReadAll(io.LimitReader(resp.Body, 2048))
		resp.Body.Close()
		if resp.StatusCode/100 != 2 {
			t.Fatalf("part %d status %d: %s", part.Number, resp.StatusCode, body)
		}
		total += part.Size
	}
	if total != size {
		t.Fatal("inexact total")
	}
	restarted, _ := s3stage.New(ctx, cfg)
	if err := restarted.CompleteMultipart(ctx, key, *state); err != nil {
		t.Fatal(err)
	}
	// Lost completion replies can be retried after a restart.
	if err := restarted.CompleteMultipart(ctx, key, *state); err != nil {
		t.Fatalf("idempotent completion: %v", err)
	}
	rc, err := restarted.Open(ctx, key)
	if err != nil {
		t.Fatal(err)
	}
	defer rc.Close()
	gotHash := sha256.New()
	count, err := io.Copy(gotHash, rc)
	expected := sha256.New()
	_, _ = io.Copy(expected, io.LimitReader(zeroReader{}, size))
	if err != nil || count != size || !bytes.Equal(gotHash.Sum(nil), expected.Sum(nil)) {
		t.Fatalf("reassembly differs: size %d err %v", count, err)
	}
}

type zeroReader struct{}

func (zeroReader) Read(b []byte) (int, error) { clear(b); return len(b), nil }

func TestS3Stage_MultipartAbortAndLengthSignature(t *testing.T) {
	cfg := testConfig(t)
	ensureBucket(t, cfg)
	ctx := context.Background()
	store, err := s3stage.New(ctx, cfg)
	if err != nil {
		t.Fatal(err)
	}
	key := "multipart-test/" + randHex(t, 8)
	state, parts, _, err := store.PresignMultipart(ctx, key, 6<<20, 5<<20, time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	defer store.AbortMultipart(ctx, key, *state)
	signed, _ := url.Parse(parts[0].URL)
	if !strings.Contains(signed.Query().Get("X-Amz-SignedHeaders"), "content-length") {
		t.Fatal("part length is not signed")
	}
	req, _ := http.NewRequest(http.MethodPut, parts[0].URL, bytes.NewReader([]byte("wrong size")))
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	io.Copy(io.Discard, resp.Body)
	resp.Body.Close()
	if resp.StatusCode/100 == 2 {
		t.Fatal("accepted wrong-length part")
	}
	if err := store.AbortMultipart(ctx, key, *state); err != nil {
		t.Fatal(err)
	}
	if err := store.AbortMultipart(ctx, key, *state); err != nil {
		t.Fatalf("abort retry: %v", err)
	}
	if err := store.CompleteMultipart(ctx, key, *state); err == nil {
		t.Fatal("completed aborted upload")
	}
}
