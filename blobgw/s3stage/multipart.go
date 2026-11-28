// Copyright 2026 Scitrera LLC
// SPDX-License-Identifier: AGPL-3.0-only
package s3stage

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"
	"github.com/aws/smithy-go"
	"github.com/scitrera/memorylayer-storage/blobgw/gateway"
)

var _ gateway.MultipartStagingStore = (*Store)(nil)

func (s *Store) PresignMultipart(ctx context.Context, key string, size, partSize int64, ttl time.Duration) (*gateway.MultipartState, []gateway.UploadPart, time.Time, error) {
	if err := gateway.ValidateMultipart(size, partSize, 0); err != nil {
		return nil, nil, time.Time{}, err
	}
	created, err := s.client.CreateMultipartUpload(ctx, &s3.CreateMultipartUploadInput{Bucket: aws.String(s.bucket), Key: aws.String(s.objectKey(key))})
	if err != nil {
		return nil, nil, time.Time{}, fmt.Errorf("s3stage: initiate multipart: %w", err)
	}
	state := &gateway.MultipartState{UploadID: aws.ToString(created.UploadId), Size: size, PartSize: partSize}
	success := false
	defer func() {
		if !success {
			cleanupCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 30*time.Second)
			defer cancel()
			_ = s.AbortMultipart(cleanupCtx, key, *state)
		}
	}()
	var parts []gateway.UploadPart
	for offset := int64(0); offset < size; offset += partSize {
		n := len(parts) + 1
		length := min(partSize, size-offset)
		signed, err := s.presign.PresignUploadPart(ctx, &s3.UploadPartInput{
			Bucket: aws.String(s.bucket), Key: aws.String(s.objectKey(key)), UploadId: &state.UploadID,
			PartNumber: aws.Int32(int32(n)), ContentLength: aws.Int64(length),
		}, s3.WithPresignExpires(ttl))
		if err != nil {
			return nil, nil, time.Time{}, fmt.Errorf("s3stage: presign part: %w", err)
		}
		headers := map[string]string{}
		for name, values := range signed.SignedHeader {
			// Browsers set Host and Content-Length from the URL and sliced Blob.
			if name != "Host" && name != "Content-Length" && len(values) > 0 {
				headers[name] = values[0]
			}
		}
		parts = append(parts, gateway.UploadPart{Number: n, Offset: offset, Size: length, URL: signed.URL, Headers: headers})
	}
	success = true
	return state, parts, time.Now().UTC().Add(ttl), nil
}

func apiCode(err error, code string) bool {
	var api smithy.APIError
	return errors.As(err, &api) && api.ErrorCode() == code
}

// Completion uses S3's authoritative part list, never a browser-supplied ETag
// manifest. Exact part numbers/lengths reject gaps, duplicates and oversize data.
func (s *Store) CompleteMultipart(ctx context.Context, key string, state gateway.MultipartState) error {
	if err := gateway.ValidateMultipart(state.Size, state.PartSize, 0); err != nil {
		return err
	}
	pages := s3.NewListPartsPaginator(s.client, &s3.ListPartsInput{Bucket: aws.String(s.bucket), Key: aws.String(s.objectKey(key)), UploadId: &state.UploadID})
	var parts []types.CompletedPart
	var received int64
	for pages.HasMorePages() {
		page, err := pages.NextPage(ctx)
		if apiCode(err, "NoSuchUpload") {
			// S3 may have completed before a process restart/timeout. The key is unique
			// to this mint, so a complete object of the exact expected size is reusable.
			return s.checkCompletedSize(ctx, key, state.Size)
		}
		if err != nil {
			return fmt.Errorf("s3stage: list multipart parts: %w", err)
		}
		for _, part := range page.Parts {
			expected := min(state.PartSize, state.Size-received)
			if expected <= 0 || aws.ToInt32(part.PartNumber) != int32(len(parts)+1) || aws.ToInt64(part.Size) != expected || aws.ToString(part.ETag) == "" {
				return fmt.Errorf("s3stage: invalid multipart part layout: %w", gateway.ErrIntegrity)
			}
			received += expected
			parts = append(parts, types.CompletedPart{PartNumber: part.PartNumber, ETag: part.ETag})
		}
	}
	if received != state.Size {
		return fmt.Errorf("s3stage: incomplete multipart upload: %w", gateway.ErrIntegrity)
	}
	_, err := s.client.CompleteMultipartUpload(ctx, &s3.CompleteMultipartUploadInput{
		Bucket: aws.String(s.bucket), Key: aws.String(s.objectKey(key)), UploadId: &state.UploadID,
		MultipartUpload: &types.CompletedMultipartUpload{Parts: parts},
	})
	if apiCode(err, "NoSuchUpload") {
		return s.checkCompletedSize(ctx, key, state.Size)
	}
	if err != nil {
		return fmt.Errorf("s3stage: complete multipart: %w", err)
	}
	return s.checkCompletedSize(ctx, key, state.Size)
}

func (s *Store) checkCompletedSize(ctx context.Context, key string, size int64) error {
	head, err := s.client.HeadObject(ctx, &s3.HeadObjectInput{Bucket: aws.String(s.bucket), Key: aws.String(s.objectKey(key))})
	if err != nil {
		return fmt.Errorf("s3stage: completed object check: %w", err)
	}
	if aws.ToInt64(head.ContentLength) != size {
		return fmt.Errorf("s3stage: completed object size: %w", gateway.ErrIntegrity)
	}
	return nil
}

func (s *Store) AbortMultipart(ctx context.Context, key string, state gateway.MultipartState) error {
	_, err := s.client.AbortMultipartUpload(ctx, &s3.AbortMultipartUploadInput{Bucket: aws.String(s.bucket), Key: aws.String(s.objectKey(key)), UploadId: &state.UploadID})
	if apiCode(err, "NoSuchUpload") {
		return nil
	}
	return err
}
