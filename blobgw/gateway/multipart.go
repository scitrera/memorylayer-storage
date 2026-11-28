// Copyright 2026 Scitrera LLC
// SPDX-License-Identifier: AGPL-3.0-only
package gateway

import (
	"context"
	"fmt"
	"time"
)

// MultipartState is durable, internal upload state on a pending ref. It never
// grants an arbitrary caller a bucket/key or permits a caller-supplied manifest.
type MultipartState struct {
	UploadID string `json:"upload_id"`
	Size     int64  `json:"size"`
	PartSize int64  `json:"part_size"`
}

type UploadPart struct {
	Number  int               `json:"number"`
	Offset  int64             `json:"offset"`
	Size    int64             `json:"size"`
	URL     string            `json:"url"`
	Headers map[string]string `json:"headers,omitempty"`
}

// MultipartStagingStore is optional: existing single-PUT backends keep working.
type MultipartStagingStore interface {
	PresignMultipart(context.Context, string, int64, int64, time.Duration) (*MultipartState, []UploadPart, time.Time, error)
	CompleteMultipart(context.Context, string, MultipartState) error
	AbortMultipart(context.Context, string, MultipartState) error
}

func ValidateMultipart(size, partSize, ceiling int64) error {
	if size <= 0 || partSize < 5<<20 || partSize > 32<<20 || (size-1)/partSize+1 > 10000 || (ceiling > 0 && size > ceiling) {
		return fmt.Errorf("blobgw: invalid multipart size or part size: %w", ErrIntegrity)
	}
	return nil
}

func cleanupStaging(ctx context.Context, store StagingStore, info ObjectInfo) error {
	if info.Multipart != nil {
		mp, ok := store.(MultipartStagingStore)
		if !ok {
			return fmt.Errorf("blobgw: multipart cleanup not supported")
		}
		if err := mp.AbortMultipart(ctx, info.StagingKey, *info.Multipart); err != nil {
			return err
		}
	}
	return store.Delete(ctx, info.StagingKey)
}
