/*
Copyright 2026 Arcade Data Ltd.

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

package objectstore

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	awsconfig "github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"
	"github.com/aws/smithy-go"
)

const (
	// Names of the files in Config.CredentialsDir, the keys of the credentials Secret.
	accessKeyIDFile     = "accessKeyId"
	secretAccessKeyFile = "secretAccessKey"
	sessionTokenFile    = "sessionToken"

	mib = int64(1) << 20
	// minPartSize is the smallest part S3 accepts, except for the last one.
	minPartSize = 5 * mib
	// maxPartSize is the largest part S3 accepts.
	maxPartSize = 5 * 1024 * mib
	// maxParts is the part limit of one S3 multipart upload.
	maxParts = 10000
	// defaultPartSize is the part size for archives of up to 9000 parts of it
	// (about 140 GiB), and so the memory bound of a normal upload.
	defaultPartSize = 16 * mib
	// unknownSizePartSize is used when the size is not known up front: at most
	// 10,000 parts of it, about 625 GB.
	unknownSizePartSize = 64 * mib
	// partsMargin keeps the planned part count below maxParts, so an archive
	// that is a little larger than announced still fits.
	partsMargin = 9000

	abortTimeout = 30 * time.Second

	// defaultRegion signs the requests to an S3 compatible store when nothing names a region. Most of these stores have
	// none and take this one, but the SDK sends nothing without a region.
	defaultRegion = "us-east-1"
)

// Config describes the bucket and how to reach it.
type Config struct {
	Bucket string
	// Region of the bucket. Empty means the one the environment names, and without one us-east-1 when Endpoint is set.
	Region string
	// Endpoint is the URL of an S3 compatible store (MinIO, Ceph...). Empty means AWS.
	Endpoint string
	// ForcePathStyle addresses the bucket in the path, as most S3 compatible stores need.
	ForcePathStyle bool
	// CredentialsDir is a directory with the files accessKeyId and
	// secretAccessKey, and optionally sessionToken (a mounted Secret). Empty
	// means the SDK's default chain: environment, IRSA, workload identity.
	CredentialsDir string
	// PartSize is a lower bound for the part size in bytes (0 = 16 MiB). It
	// never goes under the 5 MiB S3 minimum, and grows with the archive size.
	PartSize int64
}

// S3 is a Store on an S3 compatible bucket.
type S3 struct {
	client  *s3.Client
	presign *s3.PresignClient
	bucket  string
	minPart int64
	secrets []string
}

var _ Store = (*S3)(nil)

// NewS3 builds a Store for cfg. It does no network call.
func NewS3(ctx context.Context, cfg Config) (*S3, error) {
	if cfg.Bucket == "" {
		return nil, errors.New("objectstore: bucket is required")
	}
	opts := []func(*awsconfig.LoadOptions) error{awsconfig.WithRegion(cfg.Region)}
	var secrets []string
	if cfg.CredentialsDir != "" {
		creds, err := readCredentials(cfg.CredentialsDir)
		if err != nil {
			return nil, err
		}
		secrets = []string{creds.SecretAccessKey, creds.SessionToken}
		opts = append(opts, awsconfig.WithCredentialsProvider(aws.CredentialsProviderFunc(
			func(context.Context) (aws.Credentials, error) { return creds, nil })))
	}
	awsCfg, err := awsconfig.LoadDefaultConfig(ctx, opts...)
	if err != nil {
		return nil, fmt.Errorf("objectstore: load configuration: %w", err)
	}
	if awsCfg.Region == "" && cfg.Endpoint != "" {
		awsCfg.Region = defaultRegion
	}
	client := s3.NewFromConfig(awsCfg, func(o *s3.Options) {
		if cfg.Endpoint != "" {
			o.BaseEndpoint = aws.String(cfg.Endpoint)
		}
		o.UsePathStyle = cfg.ForcePathStyle
		// Recent SDK versions add a CRC checksum, sent as a trailer, to every
		// upload and validate one on every download. Several S3 compatible
		// stores reject the trailer or do not return the checksum. Compute and
		// validate checksums only when the operation requires one: integrity
		// is checked end to end by the SHA-256 the backup worker compares
		// before it completes the upload.
		o.RequestChecksumCalculation = aws.RequestChecksumCalculationWhenRequired
		o.ResponseChecksumValidation = aws.ResponseChecksumValidationWhenRequired
	})
	minPart := cfg.PartSize
	if minPart <= 0 {
		minPart = defaultPartSize
	}
	return &S3{
		client:  client,
		presign: s3.NewPresignClient(client),
		bucket:  cfg.Bucket,
		minPart: max(minPart, minPartSize),
		secrets: secrets,
	}, nil
}

func readCredentials(dir string) (aws.Credentials, error) {
	read := func(name string, required bool) (string, error) {
		b, err := os.ReadFile(filepath.Join(dir, name))
		if err != nil {
			if !required && errors.Is(err, os.ErrNotExist) {
				return "", nil
			}
			return "", fmt.Errorf("objectstore: read credentials file %q: %w", name, err)
		}
		return strings.TrimSpace(string(b)), nil
	}
	id, err := read(accessKeyIDFile, true)
	if err != nil {
		return aws.Credentials{}, err
	}
	secret, err := read(secretAccessKeyFile, true)
	if err != nil {
		return aws.Credentials{}, err
	}
	token, err := read(sessionTokenFile, false)
	if err != nil {
		return aws.Credentials{}, err
	}
	if id == "" || secret == "" {
		return aws.Credentials{}, errors.New("objectstore: credentials files are empty")
	}
	return aws.Credentials{AccessKeyID: id, SecretAccessKey: secret, SessionToken: token, Source: "files"}, nil
}

// partSizeFor returns the part size for a stream of size bytes (-1 unknown).
// Memory use of PutStream is one buffer of this size: 16 MiB for archives up to
// about 140 GiB, growing to about 600 MiB for the 5 TiB S3 maximum.
func partSizeFor(size, minPart int64) int64 {
	minPart = max(minPart, minPartSize)
	if size < 0 {
		return max(minPart, unknownSizePartSize)
	}
	need := (size + partsMargin - 1) / partsMargin
	need = (need + mib - 1) / mib * mib
	return min(max(minPart, need), maxPartSize)
}

// PutStream implements Store. Memory use is one part buffer, allocated up
// front: 16 MiB (or Config.PartSize if larger) for archives up to about
// 140 GiB, growing after that to size/9000 rounded up to MiB (about 600 MiB at
// the 5 TiB S3 maximum), and 64 MiB when size is -1. Size a Job's memory
// limit as that buffer plus the runtime and the SDK's request overhead. A stream smaller
// than one part is sent with a single PutObject after verify returned nil, so
// nothing is visible before verify passed in that case either.
func (s *S3) PutStream(ctx context.Context, key string, r io.Reader, size int64, verify func() error) error {
	partSize := partSizeFor(size, s.minPart)
	buf := make([]byte, partSize)
	n, err := fill(r, buf)
	if errors.Is(err, io.EOF) {
		if err := s.finishCheck(ctx, verify); err != nil {
			return err
		}
		_, err := s.client.PutObject(ctx, &s3.PutObjectInput{
			Bucket: &s.bucket, Key: &key, Body: bytes.NewReader(buf[:n]),
		})
		return s.wrap("put object", err)
	}
	if err != nil {
		return fmt.Errorf("objectstore: read stream: %w", err)
	}

	created, err := s.client.CreateMultipartUpload(ctx, &s3.CreateMultipartUploadInput{Bucket: &s.bucket, Key: &key})
	if err != nil {
		return s.wrap("create multipart upload", err)
	}
	uploadID := created.UploadId
	if err := s.uploadParts(ctx, key, uploadID, r, buf, n, verify); err != nil {
		return s.abort(key, uploadID, err)
	}
	return nil
}

// uploadParts sends the parts, runs verify and completes the upload. first
// holds the already read first n bytes.
func (s *S3) uploadParts(ctx context.Context, key string, uploadID *string, r io.Reader, buf []byte, first int, verify func() error) error {
	var parts []types.CompletedPart
	n := first
	for partNumber := int32(1); ; partNumber++ {
		if partNumber > maxParts {
			return fmt.Errorf("objectstore: stream exceeds %d parts of %d bytes; the announced size was too small", maxParts, len(buf))
		}
		if err := ctx.Err(); err != nil {
			return err
		}
		out, err := s.client.UploadPart(ctx, &s3.UploadPartInput{
			Bucket: &s.bucket, Key: &key, UploadId: uploadID, PartNumber: aws.Int32(partNumber),
			Body: bytes.NewReader(buf[:n]),
		})
		if err != nil {
			return s.wrap("upload part", err)
		}
		parts = append(parts, types.CompletedPart{ETag: out.ETag, PartNumber: aws.Int32(partNumber)})
		if n < len(buf) {
			break
		}
		n, err = fill(r, buf)
		if errors.Is(err, io.EOF) {
			if n == 0 {
				break // the stream ended exactly on a part boundary
			}
			continue // the last, short part: the next turn uploads it and stops
		}
		if err != nil {
			return fmt.Errorf("objectstore: read stream: %w", err)
		}
	}
	if err := s.finishCheck(ctx, verify); err != nil {
		return err
	}
	_, err := s.client.CompleteMultipartUpload(ctx, &s3.CompleteMultipartUploadInput{
		Bucket: &s.bucket, Key: &key, UploadId: uploadID,
		MultipartUpload: &types.CompletedMultipartUpload{Parts: parts},
	})
	return s.wrap("complete multipart upload", err)
}

// fill reads r into buf until buf is full or r ends. Only io.EOF from r is the
// end of the stream (returned with the bytes read so far); any other error,
// io.ErrUnexpectedEOF included, is a failed source: net/http returns
// io.ErrUnexpectedEOF when a body ends before its Content-Length, and
// io.ReadFull would report that as a normal short read.
func fill(r io.Reader, buf []byte) (int, error) {
	n := 0
	for n < len(buf) {
		m, err := r.Read(buf[n:])
		n += m
		if err != nil {
			return n, err
		}
	}
	return n, nil
}

func (s *S3) finishCheck(ctx context.Context, verify func() error) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if verify == nil {
		return nil
	}
	return verify()
}

// abort aborts the upload on a context that outlives a cancelled ctx (SIGTERM
// cancels ctx, and the abort must still reach S3), and returns cause with a
// failed abort mentioned beside it.
func (s *S3) abort(key string, uploadID *string, cause error) error {
	actx, cancel := context.WithTimeout(context.Background(), abortTimeout)
	defer cancel()
	_, err := s.client.AbortMultipartUpload(actx, &s3.AbortMultipartUploadInput{Bucket: &s.bucket, Key: &key, UploadId: uploadID})
	if err != nil {
		return fmt.Errorf("%w (abort of the multipart upload also failed: %w)", cause, s.scrub(err))
	}
	return cause
}

// PutJSON implements Store.
func (s *S3) PutJSON(ctx context.Context, key string, v any) error {
	b, err := json.Marshal(v)
	if err != nil {
		return fmt.Errorf("objectstore: encode %q: %w", key, err)
	}
	_, err = s.client.PutObject(ctx, &s3.PutObjectInput{
		Bucket: &s.bucket, Key: &key, Body: bytes.NewReader(b), ContentType: aws.String("application/json"),
	})
	return s.wrap("put object", err)
}

// GetJSON implements Store.
func (s *S3) GetJSON(ctx context.Context, key string, v any) error {
	out, err := s.client.GetObject(ctx, &s3.GetObjectInput{Bucket: &s.bucket, Key: &key})
	if err != nil {
		return s.wrap("get object", err)
	}
	defer func() { _ = out.Body.Close() }()
	if err := readJSON(out.Body, v); err != nil {
		return fmt.Errorf("objectstore: decode %q: %w", key, err)
	}
	return nil
}

// Stat implements Store.
func (s *S3) Stat(ctx context.Context, key string) (int64, error) {
	out, err := s.client.HeadObject(ctx, &s3.HeadObjectInput{Bucket: &s.bucket, Key: &key})
	if err != nil {
		return 0, s.wrap("head object", err)
	}
	return aws.ToInt64(out.ContentLength), nil
}

// List implements Store.
func (s *S3) List(ctx context.Context, prefix string) ([]string, error) {
	var keys []string
	p := s3.NewListObjectsV2Paginator(s.client, &s3.ListObjectsV2Input{Bucket: &s.bucket, Prefix: &prefix})
	for p.HasMorePages() {
		page, err := p.NextPage(ctx)
		if err != nil {
			return nil, s.wrap("list objects", err)
		}
		for _, o := range page.Contents {
			keys = append(keys, aws.ToString(o.Key))
		}
	}
	return keys, nil
}

// PresignGet implements Store.
func (s *S3) PresignGet(ctx context.Context, key string, ttl time.Duration) (string, error) {
	out, err := s.presign.PresignGetObject(ctx, &s3.GetObjectInput{Bucket: &s.bucket, Key: &key}, s3.WithPresignExpires(ttl))
	if err != nil {
		return "", s.wrap("presign get object", err)
	}
	return out.URL, nil
}

// wrap turns an SDK error into a scrubbed one, mapping "not found" to ErrNotFound.
func (s *S3) wrap(op string, err error) error {
	if err == nil {
		return nil
	}
	var nsk *types.NoSuchKey
	var nf *types.NotFound
	var apiErr smithy.APIError
	var httpErr interface{ HTTPStatusCode() int }
	if op != "get object" && op != "head object" {
		// only a read of one object can mean "not found"; NoSuchUpload on a
		// part or on Complete keeps its real cause
		return fmt.Errorf("objectstore: %s: %w", op, s.scrub(err))
	}
	switch {
	case errors.As(err, &apiErr) && apiErr.ErrorCode() == "NoSuchBucket":
		return fmt.Errorf("objectstore: %s: %w", op, s.scrub(err))
	case errors.As(err, &nsk), errors.As(err, &nf):
		return fmt.Errorf("objectstore: %s: %w", op, ErrNotFound)
	case errors.As(err, &apiErr) && (apiErr.ErrorCode() == "NoSuchKey" || apiErr.ErrorCode() == "NotFound"):
		return fmt.Errorf("objectstore: %s: %w", op, ErrNotFound)
	case errors.As(err, &httpErr) && httpErr.HTTPStatusCode() == http.StatusNotFound:
		return fmt.Errorf("objectstore: %s: %w", op, ErrNotFound)
	}
	return fmt.Errorf("objectstore: %s: %w", op, s.scrub(err))
}

var urlQuery = regexp.MustCompile(`(https?://[^\s"?]*)\?[^\s"]*`)

type scrubbedError struct{ msg string }

func (e scrubbedError) Error() string { return e.msg }

// scrub returns an error whose text has no query string of any URL and none of
// the credentials this store was built with. The error chain is dropped on
// purpose: a wrapped SDK error would print the original text.
func (s *S3) scrub(err error) error {
	if err == nil {
		return nil
	}
	if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
		return scrubbedCtx{err: scrubText(err.Error(), s.secrets), cause: ctxCause(err)}
	}
	return scrubbedError{msg: scrubText(err.Error(), s.secrets)}
}

// scrubbedCtx keeps errors.Is(context.Canceled / DeadlineExceeded) working.
type scrubbedCtx struct {
	err   string
	cause error
}

func (e scrubbedCtx) Error() string { return e.err }
func (e scrubbedCtx) Unwrap() error { return e.cause }

func ctxCause(err error) error {
	if errors.Is(err, context.DeadlineExceeded) {
		return context.DeadlineExceeded
	}
	return context.Canceled
}

func scrubText(msg string, secrets []string) string {
	msg = urlQuery.ReplaceAllString(msg, "$1?<redacted>")
	for _, sec := range secrets {
		if sec != "" {
			msg = strings.ReplaceAll(msg, sec, "<redacted>")
		}
	}
	return msg
}
