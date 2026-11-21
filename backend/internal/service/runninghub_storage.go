package service

import (
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"mime"
	"net"
	"net/http"
	"net/url"
	"os"
	"path"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	"github.com/Wei-Shaw/sub2api/internal/config"
	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/credentials"
	"github.com/aws/aws-sdk-go-v2/service/s3"
)

const (
	rhMaxOutputBytes     int64 = 2 << 30 // 2 GiB per output artifact
	rhOutputDownloadTTL        = 15 * time.Minute
	rhOutputFetchTimeout       = 5 * time.Minute
)

var defaultRHOutputAllowedDomains = []string{
	"runninghub.cn",
	"runninghub.ai",
	"xiaoyaoyou.com",
	"volces.com",
	"myqcloud.com",
	"aliyuncs.com",
}

// RunningHubOutputStorage abstracts MinIO/S3 output mirroring and short-lived presigned URLs (§3.6, D-5).
type RunningHubOutputStorage interface {
	PutOutput(ctx context.Context, key, contentType string, reader io.Reader, maxBytes int64) (size int64, sha256Hex string, err error)
	PresignGet(ctx context.Context, key string, ttl time.Duration) (string, error)
	OpenLocal(ctx context.Context, key string) (io.ReadCloser, string, error)
}

// ProvideRunningHubOutputStorage reuses config.EditingTemplates.S3 when configured (§3.6),
// falling back to signed local storage in dev/unit environments without S3.
func ProvideRunningHubOutputStorage(cfg *config.Config, localRoot string, signKey []byte, publicBaseURL string) (RunningHubOutputStorage, error) {
	if cfg != nil && strings.EqualFold(strings.TrimSpace(cfg.EditingTemplates.Storage), "s3") {
		return NewS3RunningHubOutputStorage(cfg.EditingTemplates.S3)
	}
	if strings.TrimSpace(localRoot) == "" {
		base := strings.TrimSpace(os.Getenv("DATA_DIR"))
		if base == "" {
			base = "./data"
		}
		localRoot = filepath.Join(base, "runninghub-outputs")
	}
	return NewLocalRunningHubOutputStorage(localRoot, signKey, publicBaseURL), nil
}

// S3RunningHubOutputStorage mirrors RunningHub task outputs to MinIO/S3 without expiration (D-5).
type S3RunningHubOutputStorage struct {
	client    *s3.Client
	presigner *s3.PresignClient
	bucket    string
}

func NewS3RunningHubOutputStorage(cfg config.EditingTemplateS3Config) (*S3RunningHubOutputStorage, error) {
	endpoint, err := url.Parse(cfg.Endpoint)
	if err != nil || (endpoint.Scheme != "http" && endpoint.Scheme != "https") || endpoint.Host == "" || endpoint.User != nil {
		return nil, fmt.Errorf("runninghub S3 endpoint must be an HTTP(S) URL")
	}
	if strings.TrimSpace(cfg.Bucket) == "" || cfg.AccessKeyID == "" || cfg.SecretAccessKey == "" {
		return nil, fmt.Errorf("runninghub S3 bucket and credentials are required")
	}
	region := strings.TrimSpace(cfg.Region)
	if region == "" {
		region = "us-east-1"
	}
	client := s3.NewFromConfig(aws.Config{
		Region:                     region,
		Credentials:                credentials.NewStaticCredentialsProvider(cfg.AccessKeyID, cfg.SecretAccessKey, ""),
		RequestChecksumCalculation: aws.RequestChecksumCalculationWhenRequired,
	}, func(o *s3.Options) {
		o.BaseEndpoint = aws.String(cfg.Endpoint)
		o.UsePathStyle = cfg.ForcePathStyle
	})
	return &S3RunningHubOutputStorage{
		client:    client,
		presigner: s3.NewPresignClient(client),
		bucket:    cfg.Bucket,
	}, nil
}

func validRHOutputObjectKey(key string) bool {
	if key == "" || path.Clean(key) != key || strings.HasPrefix(key, "/") || strings.Contains(key, "\\") || strings.Contains(key, "..") {
		return false
	}
	return strings.HasPrefix(key, "runninghub/outputs/")
}

func (s *S3RunningHubOutputStorage) PutOutput(ctx context.Context, key, contentType string, reader io.Reader, maxBytes int64) (int64, string, error) {
	if !validRHOutputObjectKey(key) {
		return 0, "", fmt.Errorf("invalid runninghub output key %q", key)
	}
	if maxBytes <= 0 {
		maxBytes = rhMaxOutputBytes
	}
	tmp, err := os.CreateTemp("", "rh-output-s3-*")
	if err != nil {
		return 0, "", err
	}
	defer os.Remove(tmp.Name())
	defer tmp.Close()

	hasher := sha256.New()
	written, err := io.Copy(io.MultiWriter(tmp, hasher), io.LimitReader(reader, maxBytes+1))
	if err != nil {
		return 0, "", err
	}
	if written == 0 {
		return 0, "", errors.New("runninghub output file is empty")
	}
	if written > maxBytes {
		return 0, "", fmt.Errorf("runninghub output exceeds %d bytes", maxBytes)
	}
	if _, err := tmp.Seek(0, io.SeekStart); err != nil {
		return 0, "", err
	}
	if strings.TrimSpace(contentType) == "" {
		contentType = mime.TypeByExtension(strings.ToLower(path.Ext(key)))
	}
	if strings.TrimSpace(contentType) == "" {
		contentType = "application/octet-stream"
	}
	_, err = s.client.PutObject(ctx, &s3.PutObjectInput{
		Bucket:        aws.String(s.bucket),
		Key:           aws.String(key),
		Body:          tmp,
		ContentLength: aws.Int64(written),
		ContentType:   aws.String(contentType),
	})
	if err != nil {
		return 0, "", fmt.Errorf("upload runninghub output to S3: %w", err)
	}
	return written, hex.EncodeToString(hasher.Sum(nil)), nil
}

func (s *S3RunningHubOutputStorage) PresignGet(ctx context.Context, key string, ttl time.Duration) (string, error) {
	if !validRHOutputObjectKey(key) {
		return "", fmt.Errorf("invalid runninghub output key %q", key)
	}
	if ttl <= 0 {
		ttl = rhOutputDownloadTTL
	}
	req, err := s.presigner.PresignGetObject(ctx, &s3.GetObjectInput{
		Bucket: aws.String(s.bucket),
		Key:    aws.String(key),
	}, s3.WithPresignExpires(ttl))
	if err != nil {
		return "", fmt.Errorf("presign runninghub output: %w", err)
	}
	return req.URL, nil
}

func (s *S3RunningHubOutputStorage) OpenLocal(_ context.Context, _ string) (io.ReadCloser, string, error) {
	return nil, "", ErrRunningHubNotFound
}

// LocalRunningHubOutputStorage stores mirrored outputs on local disk and issues HMAC-signed download URLs.
type LocalRunningHubOutputStorage struct {
	rootDir       string
	signKey       []byte
	publicBaseURL string
}

func NewLocalRunningHubOutputStorage(rootDir string, signKey []byte, publicBaseURL string) *LocalRunningHubOutputStorage {
	if len(signKey) == 0 {
		sum := sha256.Sum256([]byte("runninghub-local-output-dev-key"))
		signKey = sum[:]
	}
	return &LocalRunningHubOutputStorage{
		rootDir:       filepath.Clean(rootDir),
		signKey:       append([]byte(nil), signKey...),
		publicBaseURL: strings.TrimRight(strings.TrimSpace(publicBaseURL), "/"),
	}
}

func (s *LocalRunningHubOutputStorage) PutOutput(ctx context.Context, key, _ string, reader io.Reader, maxBytes int64) (int64, string, error) {
	if !validRHOutputObjectKey(key) {
		return 0, "", fmt.Errorf("invalid runninghub output key %q", key)
	}
	if err := ctx.Err(); err != nil {
		return 0, "", err
	}
	if maxBytes <= 0 {
		maxBytes = rhMaxOutputBytes
	}
	fullPath := filepath.Join(s.rootDir, filepath.FromSlash(key))
	if err := os.MkdirAll(filepath.Dir(fullPath), 0o750); err != nil {
		return 0, "", err
	}
	tmp, err := os.CreateTemp(filepath.Dir(fullPath), ".out-*")
	if err != nil {
		return 0, "", err
	}
	tmpName := tmp.Name()
	committed := false
	defer func() {
		_ = tmp.Close()
		if !committed {
			_ = os.Remove(tmpName)
		}
	}()

	hasher := sha256.New()
	written, err := io.Copy(io.MultiWriter(tmp, hasher), io.LimitReader(reader, maxBytes+1))
	if err != nil {
		return 0, "", err
	}
	if written == 0 {
		return 0, "", errors.New("runninghub output file is empty")
	}
	if written > maxBytes {
		return 0, "", fmt.Errorf("runninghub output exceeds %d bytes", maxBytes)
	}
	if err := tmp.Close(); err != nil {
		return 0, "", err
	}
	if err := os.Rename(tmpName, fullPath); err != nil {
		return 0, "", err
	}
	committed = true
	return written, hex.EncodeToString(hasher.Sum(nil)), nil
}

func (s *LocalRunningHubOutputStorage) sign(key string, expUnix int64) string {
	mac := hmac.New(sha256.New, s.signKey)
	_, _ = mac.Write([]byte(key))
	_, _ = mac.Write([]byte{'|'})
	_, _ = mac.Write([]byte(strconv.FormatInt(expUnix, 10)))
	return hex.EncodeToString(mac.Sum(nil))
}

func (s *LocalRunningHubOutputStorage) VerifySignature(key string, expUnix int64, sig string, now time.Time) bool {
	if !validRHOutputObjectKey(key) || now.Unix() > expUnix {
		return false
	}
	expected := s.sign(key, expUnix)
	return hmac.Equal([]byte(expected), []byte(strings.TrimSpace(sig)))
}

func (s *LocalRunningHubOutputStorage) PresignGet(_ context.Context, key string, ttl time.Duration) (string, error) {
	if !validRHOutputObjectKey(key) {
		return "", fmt.Errorf("invalid runninghub output key %q", key)
	}
	if ttl <= 0 {
		ttl = rhOutputDownloadTTL
	}
	exp := time.Now().UTC().Add(ttl).Unix()
	q := url.Values{
		"key": {key},
		"exp": {strconv.FormatInt(exp, 10)},
		"sig": {s.sign(key, exp)},
	}
	rel := "/api/v1/rh/v1/outputs/signed?" + q.Encode()
	if s.publicBaseURL != "" {
		return s.publicBaseURL + rel, nil
	}
	return rel, nil
}

func (s *LocalRunningHubOutputStorage) OpenLocal(_ context.Context, key string) (io.ReadCloser, string, error) {
	if !validRHOutputObjectKey(key) {
		return nil, "", ErrRunningHubNotFound
	}
	fullPath := filepath.Join(s.rootDir, filepath.FromSlash(key))
	f, err := os.Open(fullPath)
	if err != nil {
		if os.IsNotExist(err) {
			return nil, "", ErrRunningHubNotFound
		}
		return nil, "", err
	}
	ct := mime.TypeByExtension(strings.ToLower(filepath.Ext(fullPath)))
	if ct == "" {
		ct = "application/octet-stream"
	}
	return f, ct, nil
}

func rhOutputObjectKey(now time.Time, taskID string, index int, fileType, rawURL string) string {
	ext := strings.TrimSpace(strings.ToLower(fileType))
	if ext != "" && !strings.HasPrefix(ext, ".") {
		ext = "." + ext
	}
	if ext == "" {
		if u, err := url.Parse(rawURL); err == nil {
			ext = strings.ToLower(path.Ext(u.Path))
		}
	}
	if ext == "" || len(ext) > 10 || strings.ContainsAny(ext, "/\\") {
		ext = ".bin"
	}
	t := now.UTC()
	return fmt.Sprintf("runninghub/outputs/%04d/%02d/%s/%d%s", t.Year(), int(t.Month()), taskID, index, ext)
}

func isPrivateOrInternalIP(ip net.IP) bool {
	if ip == nil {
		return true
	}
	return ip.IsLoopback() ||
		ip.IsPrivate() ||
		ip.IsLinkLocalUnicast() ||
		ip.IsLinkLocalMulticast() ||
		ip.IsMulticast() ||
		ip.IsUnspecified()
}

func (s *RunningHubService) validateOutputSourceURL(rawURL string) (*url.URL, error) {
	u, err := url.Parse(strings.TrimSpace(rawURL))
	if err != nil || u.Host == "" {
		return nil, fmt.Errorf("invalid output URL")
	}
	host := strings.ToLower(u.Hostname())
	if s.allowLoopbackOutputs && (host == "127.0.0.1" || host == "localhost" || host == "::1") {
		if u.Scheme != "http" && u.Scheme != "https" {
			return nil, fmt.Errorf("unsupported scheme %q", u.Scheme)
		}
		return u, nil
	}
	if u.Scheme != "https" {
		return nil, fmt.Errorf("output URL must use https")
	}
	allowed := s.outputAllowedDomains()
	matched := false
	for _, domain := range allowed {
		d := strings.ToLower(strings.TrimSpace(domain))
		if d == "" {
			continue
		}
		if host == d || strings.HasSuffix(host, "."+d) {
			matched = true
			break
		}
	}
	if !matched {
		return nil, fmt.Errorf("output host %q is not in RunningHub allowlist", host)
	}
	return u, nil
}

func (s *RunningHubService) outputAllowedDomains() []string {
	out := append([]string{}, defaultRHOutputAllowedDomains...)
	if extra := strings.TrimSpace(os.Getenv("RUNNINGHUB_OUTPUT_ALLOWED_DOMAINS")); extra != "" {
		for _, part := range strings.Split(extra, ",") {
			if p := strings.TrimSpace(part); p != "" {
				out = append(out, p)
			}
		}
	}
	return out
}

func (s *RunningHubService) newSafeOutputHTTPClient() *http.Client {
	if s.allowLoopbackOutputs {
		return s.httpClient
	}
	dialer := &net.Dialer{Timeout: 15 * time.Second, KeepAlive: 30 * time.Second}
	transport := &http.Transport{
		Proxy: nil, // RunningHub output CDNs are domestic; bypass ambient proxy
		DialContext: func(ctx context.Context, network, addr string) (net.Conn, error) {
			host, port, err := net.SplitHostPort(addr)
			if err != nil {
				return nil, err
			}
			ips, err := net.DefaultResolver.LookupIPAddr(ctx, host)
			if err != nil {
				return nil, err
			}
			for _, ipAddr := range ips {
				if isPrivateOrInternalIP(ipAddr.IP) {
					return nil, fmt.Errorf("refusing private/internal IP %s for %s", ipAddr.IP.String(), host)
				}
			}
			if len(ips) == 0 {
				return nil, fmt.Errorf("no IP resolved for %s", host)
			}
			return dialer.DialContext(ctx, network, net.JoinHostPort(ips[0].IP.String(), port))
		},
	}
	return &http.Client{
		Transport: transport,
		Timeout:   rhOutputFetchTimeout,
		CheckRedirect: func(req *http.Request, via []*http.Request) error {
			if len(via) >= 5 {
				return errors.New("too many redirects fetching output")
			}
			_, err := s.validateOutputSourceURL(req.URL.String())
			return err
		},
	}
}

// mirrorTaskOutputs fetches each output file from RunningHub's CDN with SSRF protection,
// mirrors it to S3/MinIO (or signed local storage), probes media dimensions/duration,
// and strips raw upstream URLs before persisting outputs_json (§3.6, §3.9, D-5).
func (s *RunningHubService) mirrorTaskOutputs(ctx context.Context, taskID string, files []RunningHubOutputFile) ([]RunningHubOutputFile, error) {
	if len(files) == 0 {
		return nil, nil
	}
	store := s.ensureOutputStorage()
	client := s.newSafeOutputHTTPClient()
	now := s.nowUTC()
	mirrored := make([]RunningHubOutputFile, 0, len(files))

	for idx, f := range files {
		if strings.TrimSpace(f.ObjectKey) != "" && f.SizeBytes > 0 {
			cp := f
			cp.Index = idx
			cp.URL = ""
			mirrored = append(mirrored, cp)
			continue
		}
		u, err := s.validateOutputSourceURL(f.URL)
		if err != nil {
			return nil, fmt.Errorf("output[%d] URL rejected: %w", idx, err)
		}
		fetchCtx, cancel := context.WithTimeout(ctx, rhOutputFetchTimeout)
		req, err := http.NewRequestWithContext(fetchCtx, http.MethodGet, u.String(), nil)
		if err != nil {
			cancel()
			return nil, err
		}
		resp, err := client.Do(req)
		if err != nil {
			cancel()
			return nil, fmt.Errorf("download output[%d]: %w", idx, err)
		}
		if resp.StatusCode < 200 || resp.StatusCode >= 300 {
			_ = resp.Body.Close()
			cancel()
			return nil, fmt.Errorf("download output[%d] HTTP %d", idx, resp.StatusCode)
		}

		// Spool to temp file so we can probe video/audio metadata before uploading to S3.
		key := rhOutputObjectKey(now, taskID, idx, f.FileType, f.URL)
		tmp, err := os.CreateTemp("", "rh-mirror-*"+path.Ext(key))
		if err != nil {
			_ = resp.Body.Close()
			cancel()
			return nil, err
		}
		tmpName := tmp.Name()
		n, copyErr := io.Copy(tmp, io.LimitReader(resp.Body, rhMaxOutputBytes+1))
		_ = resp.Body.Close()
		cancel()
		if copyErr != nil {
			_ = tmp.Close()
			_ = os.Remove(tmpName)
			return nil, fmt.Errorf("read output[%d]: %w", idx, copyErr)
		}
		if n == 0 || n > rhMaxOutputBytes {
			_ = tmp.Close()
			_ = os.Remove(tmpName)
			return nil, fmt.Errorf("invalid output[%d] size %d", idx, n)
		}
		_ = tmp.Close()

		contentType := strings.TrimSpace(resp.Header.Get("Content-Type"))
		if contentType == "" {
			contentType = mime.TypeByExtension(strings.ToLower(path.Ext(key)))
		}
		probe := probeLocalMediaFile(ctx, tmpName, rhFileType(key, contentType))

		reopen, err := os.Open(tmpName)
		if err != nil {
			_ = os.Remove(tmpName)
			return nil, err
		}
		size, shaHex, putErr := store.PutOutput(ctx, key, contentType, reopen, rhMaxOutputBytes)
		_ = reopen.Close()
		_ = os.Remove(tmpName)
		if putErr != nil {
			return nil, fmt.Errorf("store output[%d]: %w: %w", idx, errRHOutputStore, putErr)
		}

		item := RunningHubOutputFile{
			Index:           idx,
			FileType:        f.FileType,
			MimeType:        contentType,
			NodeID:          f.NodeID,
			ObjectKey:       key,
			SizeBytes:       size,
			SHA256:          shaHex,
			DurationSeconds: probe.DurationSeconds,
			Width:           probe.Width,
			Height:          probe.Height,
		}
		mirrored = append(mirrored, item)
	}
	return mirrored, nil
}
