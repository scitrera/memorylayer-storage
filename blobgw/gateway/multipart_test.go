// Copyright 2026 Scitrera LLC
// SPDX-License-Identifier: AGPL-3.0-only
package gateway

import (
	"context"
	"errors"
	"testing"
	"time"
)

type multipartStage struct {
	*MemoryStagingStore
	completeErr, abortErr error
	completed, aborted    int
}

func (s *multipartStage) PresignMultipart(_ context.Context, key string, size, partSize int64, ttl time.Duration) (*MultipartState, []UploadPart, time.Time, error) {
	return &MultipartState{UploadID: "synthetic", Size: size, PartSize: partSize}, []UploadPart{{Number: 1, Offset: 0, Size: size, URL: "mem://" + key}}, time.Now().Add(ttl), nil
}
func (s *multipartStage) CompleteMultipart(_ context.Context, _ string, state MultipartState) error {
	s.completed++
	if state.UploadID != "synthetic" {
		panic("lost upload identity")
	}
	return s.completeErr
}
func (s *multipartStage) AbortMultipart(context.Context, string, MultipartState) error {
	s.aborted++
	return s.abortErr
}

func TestMultipartFinalizeAndRestart(t *testing.T) {
	ctx := context.Background()
	gw, _, memory, _ := testStack(t)
	stage := &multipartStage{MemoryStagingStore: memory}
	gw.stage = stage
	data := []byte("synthetic complete file")
	minted, err := gw.MintRefWithOptions(ctx, "part-file", MintOptions{PartSize: 5 << 20, ExpectedSize: int64(len(data)), TTL: time.Minute})
	if err != nil || len(minted.Parts) != 1 || minted.UploadURL != "" {
		t.Fatalf("mint: %v %+v", err, minted)
	}
	pending, _, _ := gw.refs.Get(ctx, testDomain, "part-file")
	if pending.Multipart == nil {
		t.Fatal("multipart state missing from pending ref")
	}
	stage.PutStaged(minted.StagingKey, data)
	// A fresh gateway uses only durable ref state, no local upload session map.
	restarted := New(gw.store, gw.refs, stage, testDomain)
	stage.completeErr = errors.New("part not yet uploaded")
	if _, err := restarted.Finalize(ctx, "part-file"); err == nil {
		t.Fatal("published incomplete upload")
	}
	stage.completeErr = nil
	final, err := restarted.Finalize(ctx, "part-file")
	if err != nil || final.Size != int64(len(data)) || final.ContentHash != sha256Hex(data) || final.Multipart != nil {
		t.Fatalf("final: %+v %v", final, err)
	}
	if _, err := restarted.Finalize(ctx, "part-file"); err != nil || stage.completed != 2 {
		t.Fatal("finalize retry not idempotent")
	}
}
func TestMultipartCleanupRetriesFailedAbort(t *testing.T) {
	ctx := context.Background()
	gw, _, memory, _ := testStack(t)
	stage := &multipartStage{MemoryStagingStore: memory}
	gw.stage = stage
	_, err := gw.MintRefWithOptions(ctx, "part-file", MintOptions{PartSize: 5 << 20, ExpectedSize: 8, TTL: time.Minute})
	if err != nil {
		t.Fatal(err)
	}
	gc := NewStagingGC(gw.refs, stage, testDomain, time.Minute, nil)
	gc.SetClock(func() time.Time { return time.Now().Add(time.Hour) })
	stage.abortErr = errors.New("temporary storage error")
	res, err := gc.RunOnce(ctx)
	if err != nil || res.SlotsReclaimed != 0 || res.StagingDeleteErrors != 1 {
		t.Fatalf("cleanup lost retry state: %+v %v", res, err)
	}
	stage.abortErr = nil
	res, err = gc.RunOnce(ctx)
	if err != nil || res.SlotsReclaimed != 1 || stage.aborted != 2 {
		t.Fatalf("cleanup: %+v %v", res, err)
	}
}
func TestMultipartDeleteAborts(t *testing.T) {
	ctx := context.Background()
	gw, _, memory, _ := testStack(t)
	stage := &multipartStage{MemoryStagingStore: memory}
	gw.stage = stage
	_, err := gw.MintRefWithOptions(ctx, "part-file", MintOptions{PartSize: 5 << 20, ExpectedSize: 8, TTL: time.Minute})
	if err != nil {
		t.Fatal(err)
	}
	if err := gw.Delete(ctx, "part-file"); err != nil || stage.aborted != 1 {
		t.Fatalf("delete failed to abort: %v", err)
	}
}
func TestMultipartLimits(t *testing.T) {
	for _, c := range [][3]int64{{0, 5 << 20, 0}, {-1, 5 << 20, 0}, {10, 4 << 20, 0}, {10, 33 << 20, 0}, {11, 5 << 20, 10}, {10001 * (5 << 20), 5 << 20, 0}} {
		if ValidateMultipart(c[0], c[1], c[2]) == nil {
			t.Fatalf("accepted invalid bounds %v", c)
		}
	}
	if err := ValidateMultipart(512<<20, 16<<20, 512<<20); err != nil {
		t.Fatal(err)
	}
}
