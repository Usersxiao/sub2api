package service

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"image"
	_ "image/gif"
	_ "image/jpeg"
	_ "image/png"
	"io"
	"net/http"
	"net/url"
	"os"
	"os/exec"
	"path"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	"github.com/google/uuid"
)

// Node values of the form "media:<uuid>" refer to files staged on sub2api.
// They are uploaded lazily to whichever account runs the task, because
// RunningHub file names are only valid on the account that uploaded them.
const rhMediaPrefix = "media:"

const rhMaxMediaBytes = 512 << 20

type RunningHubMedia struct {
	ID              string   `json:"id"`
	Ref             string   `json:"ref"` // value to put into a node's fieldValue
	FileName        string   `json:"file_name"`
	ContentType     string   `json:"content_type"`
	FileType        string   `json:"file_type"`
	SizeBytes       int64    `json:"size_bytes"`
	DurationSeconds *float64 `json:"duration_seconds,omitempty"`
	Width           *int     `json:"width,omitempty"`
	Height          *int     `json:"height,omitempty"`
}

// RunningHubMediaModerationHook allows plugging content moderation checks on staged uploads (§3.9).
type RunningHubMediaModerationHook func(ctx context.Context, m RunningHubMedia, storagePath string) error

type rhMediaProbeResult struct {
	DurationSeconds *float64
	Width           *int
	Height          *int
}

func rhFileType(filename, contentType string) string {
	ct := strings.ToLower(contentType)
	ext := strings.ToLower(path.Ext(filename))
	switch {
	case strings.HasPrefix(ct, "image/"), ext == ".jpg", ext == ".jpeg", ext == ".png", ext == ".webp", ext == ".gif":
		return "image"
	case strings.HasPrefix(ct, "audio/"), ext == ".mp3", ext == ".wav", ext == ".m4a", ext == ".flac", ext == ".ogg", ext == ".aac":
		return "audio"
	case strings.HasPrefix(ct, "video/"), ext == ".mp4", ext == ".mov", ext == ".webm", ext == ".mkv":
		return "video"
	}
	return "input"
}

func probeLocalMediaFile(ctx context.Context, filePath, fileType string) rhMediaProbeResult {
	var res rhMediaProbeResult
	if fileType == "image" {
		if f, err := os.Open(filePath); err == nil {
			cfg, _, decErr := image.DecodeConfig(f)
			_ = f.Close()
			if decErr == nil && cfg.Width > 0 && cfg.Height > 0 {
				w, h := cfg.Width, cfg.Height
				res.Width = &w
				res.Height = &h
				return res
			}
		}
	}
	ffprobeBin, err := exec.LookPath("ffprobe")
	if err != nil {
		return res
	}
	probeCtx, cancel := context.WithTimeout(ctx, 8*time.Second)
	defer cancel()
	out, err := exec.CommandContext(
		probeCtx,
		ffprobeBin,
		"-v", "error",
		"-show_entries", "format=duration:stream=width,height",
		"-of", "json",
		filePath,
	).Output()
	if err != nil {
		return res
	}
	var parsed struct {
		Streams []struct {
			Width  int `json:"width"`
			Height int `json:"height"`
		} `json:"streams"`
		Format struct {
			Duration string `json:"duration"`
		} `json:"format"`
	}
	if json.Unmarshal(out, &parsed) != nil {
		return res
	}
	if d, err := strconv.ParseFloat(strings.TrimSpace(parsed.Format.Duration), 64); err == nil && d > 0 {
		res.DurationSeconds = &d
	}
	for _, st := range parsed.Streams {
		if st.Width > 0 && st.Height > 0 {
			w, h := st.Width, st.Height
			res.Width = &w
			res.Height = &h
			break
		}
	}
	return res
}

// StageMedia stores an upload on local disk. Public media (admin defaults for a
// workflow) can be referenced by any user's task.
func (s *RunningHubService) StageMedia(ctx context.Context, userID int64, public bool, r io.Reader, filename, contentType string) (RunningHubMedia, error) {
	if s.db == nil {
		return RunningHubMedia{}, ErrRunningHubNoDB
	}
	base := filepath.Base(filename)
	if base == "." || base == string(filepath.Separator) || base == "" {
		base = "file"
	}
	ft := rhFileType(base, contentType)
	if !public && ft == "input" {
		return RunningHubMedia{}, fmt.Errorf("%w: 不支持的媒体类型，仅允许图片、音频或视频文件", ErrRunningHubInvalidInput)
	}
	if err := os.MkdirAll(s.mediaDir, 0o750); err != nil {
		return RunningHubMedia{}, err
	}
	id := uuid.New().String()
	dst := filepath.Join(s.mediaDir, id+strings.ToLower(filepath.Ext(base)))
	f, err := os.OpenFile(dst, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0o640)
	if err != nil {
		return RunningHubMedia{}, err
	}
	n, err := io.Copy(f, io.LimitReader(r, rhMaxMediaBytes+1))
	if cerr := f.Close(); err == nil {
		err = cerr
	}
	if err == nil && n == 0 {
		err = fmt.Errorf("%w: 上传文件不能为空", ErrRunningHubInvalidInput)
	}
	if err == nil && n > rhMaxMediaBytes {
		err = fmt.Errorf("%w: 文件超过最大限制 %d MB", ErrRunningHubInvalidInput, rhMaxMediaBytes>>20)
	}
	if err != nil {
		_ = os.Remove(dst)
		return RunningHubMedia{}, err
	}

	probe := probeLocalMediaFile(ctx, dst, ft)
	m := RunningHubMedia{
		ID:              id,
		Ref:             rhMediaPrefix + id,
		FileName:        base,
		ContentType:     contentType,
		FileType:        ft,
		SizeBytes:       n,
		DurationSeconds: probe.DurationSeconds,
		Width:           probe.Width,
		Height:          probe.Height,
	}
	if s.moderationHook != nil {
		if err := s.moderationHook(ctx, m, dst); err != nil {
			_ = os.Remove(dst)
			return RunningHubMedia{}, fmt.Errorf("%w: %v", ErrRunningHubInvalidInput, err)
		}
	}

	_, err = s.db.ExecContext(ctx,
		`INSERT INTO runninghub_media(id,user_id,is_public,file_name,content_type,file_type,size_bytes,storage_path,duration_seconds,width,height,moderation_status)
		 VALUES($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,'passed')`,
		m.ID, userID, public, m.FileName, m.ContentType, m.FileType, m.SizeBytes, dst, m.DurationSeconds, m.Width, m.Height)
	if err != nil {
		_ = os.Remove(dst)
		return RunningHubMedia{}, err
	}
	return m, nil
}

func (s *RunningHubService) getMediaMeta(ctx context.Context, userID int64, mediaID string) (RunningHubMedia, error) {
	if _, err := uuid.Parse(mediaID); err != nil {
		return RunningHubMedia{}, fmt.Errorf("%w: invalid media reference %q", ErrRunningHubInvalidInput, mediaID)
	}
	var m RunningHubMedia
	var dur sql.NullFloat64
	var w, h sql.NullInt64
	var modStatus string
	err := s.db.QueryRowContext(ctx,
		`SELECT id, file_name, content_type, file_type, size_bytes, duration_seconds, width, height, COALESCE(moderation_status, 'passed')
		 FROM runninghub_media
		 WHERE id=$1 AND (user_id=$2 OR is_public)`,
		mediaID, userID,
	).Scan(&m.ID, &m.FileName, &m.ContentType, &m.FileType, &m.SizeBytes, &dur, &w, &h, &modStatus)
	if errors.Is(err, sql.ErrNoRows) {
		return RunningHubMedia{}, fmt.Errorf("%w: media %s not found", ErrRunningHubInvalidInput, mediaID)
	}
	if err != nil {
		return RunningHubMedia{}, err
	}
	if modStatus != "" && modStatus != "passed" {
		return RunningHubMedia{}, fmt.Errorf("%w: 素材未通过内容安全审核", ErrRunningHubInvalidInput)
	}
	m.Ref = rhMediaPrefix + m.ID
	if dur.Valid {
		v := dur.Float64
		m.DurationSeconds = &v
	}
	if w.Valid {
		v := int(w.Int64)
		m.Width = &v
	}
	if h.Valid {
		v := int(h.Int64)
		m.Height = &v
	}
	return m, nil
}

// resolveMediaRefs replaces every "media:<uuid>" fieldValue with an upstream
// fileName valid on account a, uploading (and caching) as needed.
func (s *RunningHubService) resolveMediaRefs(ctx context.Context, userID int64, a rhAccountRow, nodes []rhNode) error {
	for _, n := range nodes {
		v, _ := n["fieldValue"].(string)
		if !strings.HasPrefix(v, rhMediaPrefix) {
			continue
		}
		name, err := s.mediaOnAccount(ctx, userID, strings.TrimPrefix(v, rhMediaPrefix), a)
		if err != nil {
			return err
		}
		n["fieldValue"] = name
	}
	return nil
}

func (s *RunningHubService) mediaOnAccount(ctx context.Context, userID int64, mediaID string, a rhAccountRow) (string, error) {
	if _, err := uuid.Parse(mediaID); err != nil {
		return "", fmt.Errorf("invalid media reference %q", mediaID)
	}
	var cached string
	err := s.db.QueryRowContext(ctx,
		`SELECT upstream_file_name FROM runninghub_media_uploads WHERE media_id=$1 AND account_id=$2`,
		mediaID, a.ID).Scan(&cached)
	if err == nil {
		if err := s.checkMediaAccess(ctx, userID, mediaID); err != nil {
			return "", err
		}
		return cached, nil
	}
	if !errors.Is(err, sql.ErrNoRows) {
		return "", err
	}

	var fileName, fileType, storagePath string
	err = s.db.QueryRowContext(ctx,
		`SELECT file_name, file_type, storage_path FROM runninghub_media
		 WHERE id=$1 AND (user_id=$2 OR is_public)`,
		mediaID, userID).Scan(&fileName, &fileType, &storagePath)
	if errors.Is(err, sql.ErrNoRows) {
		return "", fmt.Errorf("media %s not found", mediaID)
	}
	if err != nil {
		return "", err
	}
	f, err := os.Open(storagePath)
	if err != nil {
		return "", fmt.Errorf("media %s unavailable: %w", mediaID, err)
	}
	defer f.Close()
	name, err := s.uploadFile(ctx, a.APIKey, fileType, fileName, f)
	if err != nil {
		return "", fmt.Errorf("upload media to RunningHub: %w", err)
	}
	_, _ = s.db.ExecContext(ctx,
		`INSERT INTO runninghub_media_uploads(media_id, account_id, upstream_file_name)
		 VALUES($1,$2,$3) ON CONFLICT (media_id, account_id) DO UPDATE SET upstream_file_name=EXCLUDED.upstream_file_name`,
		mediaID, a.ID, name)
	return name, nil
}

func (s *RunningHubService) checkMediaAccess(ctx context.Context, userID int64, mediaID string) error {
	var ok bool
	err := s.db.QueryRowContext(ctx,
		`SELECT true FROM runninghub_media WHERE id=$1 AND (user_id=$2 OR is_public)`,
		mediaID, userID).Scan(&ok)
	if errors.Is(err, sql.ErrNoRows) {
		return fmt.Errorf("media %s not found", mediaID)
	}
	return err
}

// RunningHubMediaFile is a local media file ready to be served to a browser.
type RunningHubMediaFile struct {
	StoragePath string
	ContentType string
	FileName    string
}

// GetMediaFile looks up a staged media file by its UUID (without the "media:" prefix).
// Only public files are accessible here (admin workflow defaults).
func (s *RunningHubService) GetMediaFile(ctx context.Context, id string) (RunningHubMediaFile, error) {
	if s.db == nil {
		return RunningHubMediaFile{}, ErrRunningHubNoDB
	}
	var f RunningHubMediaFile
	err := s.db.QueryRowContext(ctx,
		`SELECT storage_path, content_type, file_name FROM runninghub_media WHERE id=$1 AND is_public`, id).
		Scan(&f.StoragePath, &f.ContentType, &f.FileName)
	if errors.Is(err, sql.ErrNoRows) {
		return f, ErrRunningHubNotFound
	}
	return f, err
}

// ProxyRHFile fetches a file from RunningHub using any enabled account key
// and returns the raw response body for the caller to stream to the browser.
func (s *RunningHubService) ProxyRHFile(ctx context.Context, fileName string) (*http.Response, error) {
	a, err := s.anyAccount(ctx)
	if err != nil {
		return nil, err
	}
	q := url.Values{"apiKey": {a.APIKey}, "fileName": {fileName}}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet,
		s.baseURL+"/task/openapi/download?"+q.Encode(), nil)
	if err != nil {
		return nil, err
	}
	resp, err := s.httpClient.Do(req)
	if err != nil {
		return nil, err
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		resp.Body.Close()
		return nil, fmt.Errorf("RunningHub download HTTP %d", resp.StatusCode)
	}
	return resp, nil
}
