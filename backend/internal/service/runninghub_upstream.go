package service

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"mime/multipart"
	"net/http"
	"net/url"
	"strconv"
	"strings"
)

// RunningHub business codes returned (typically with HTTP 200) in {code,msg,data}.
const (
	rhCodeQueueMaxed          = 421
	rhCodeInsufficientBalance = 605
	rhCodeTaskRunning         = 804
	rhCodeTaskQueued          = 813
)

var (
	errRHQueueMaxed          = errors.New("当前生成通道队列已满，请稍后重试")
	errRHInsufficientBalance = errors.New("当前生成通道额度不足，请稍后重试")
)

// rhEnvelope is the common {code,msg,data} wrapper of upstream OpenAPI responses.
type rhEnvelope struct {
	Code int             `json:"code"`
	Msg  string          `json:"msg"`
	Data json.RawMessage `json:"data"`
}

// RunningHubUpstreamError carries a non-zero business code from upstream.
type RunningHubUpstreamError struct {
	Code int
	Msg  string
}

func (e *RunningHubUpstreamError) Error() string {
	msg := cleanRHDescription(e.Msg)
	if msg == "" {
		return fmt.Sprintf("生成服务调用异常 (%d)", e.Code)
	}
	return fmt.Sprintf("生成服务调用异常 (%d): %s", e.Code, msg)
}

func (s *RunningHubService) decodeEnvelope(res *http.Response) (rhEnvelope, error) {
	defer res.Body.Close()
	raw, _ := io.ReadAll(io.LimitReader(res.Body, 16<<20))
	var env rhEnvelope
	if err := json.Unmarshal(raw, &env); err != nil {
		if res.StatusCode < 200 || res.StatusCode >= 300 {
			return env, fmt.Errorf("生成服务响应状态异常 (%d)", res.StatusCode)
		}
		return env, fmt.Errorf("生成服务返回格式异常: %w", err)
	}
	if env.Code == rhCodeQueueMaxed {
		return env, errRHQueueMaxed
	}
	if env.Code == rhCodeInsufficientBalance {
		return env, fmt.Errorf("%w: %w", errRHInsufficientBalance, &RunningHubUpstreamError{Code: env.Code, Msg: env.Msg})
	}
	if env.Code != 0 {
		return env, &RunningHubUpstreamError{Code: env.Code, Msg: env.Msg}
	}
	if res.StatusCode < 200 || res.StatusCode >= 300 {
		return env, fmt.Errorf("生成服务响应状态异常 (%d)", res.StatusCode)
	}
	return env, nil
}

func (s *RunningHubService) upstreamPost(ctx context.Context, path, key string, body any) (rhEnvelope, error) {
	b, _ := json.Marshal(body)
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, s.baseURL+path, bytes.NewReader(b))
	if err != nil {
		return rhEnvelope{}, err
	}
	req.Header.Set("Content-Type", "application/json")
	if strings.TrimSpace(key) != "" {
		req.Header.Set("Authorization", "Bearer "+key)
	}
	res, err := s.httpClient.Do(req)
	if err != nil {
		return rhEnvelope{}, fmt.Errorf("%s", redactRHString(err.Error(), key))
	}
	return s.decodeEnvelope(res)
}

func (s *RunningHubService) publicPost(ctx context.Context, path string, body any) (rhEnvelope, error) {
	b, _ := json.Marshal(body)
	base := s.baseURL
	if base == "" {
		base = "https://www.runninghub.cn"
	}
	client := s.httpClient
	if client == nil {
		client = http.DefaultClient
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, base+path, bytes.NewReader(b))
	if err != nil {
		return rhEnvelope{}, err
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Accept-Language", "zh-CN,zh;q=0.9")
	req.Header.Set("User-Agent", "Mozilla/5.0")
	res, err := client.Do(req)
	if err != nil {
		return rhEnvelope{}, err
	}
	return s.decodeEnvelope(res)
}

// rhFlexInt unmarshals JSON numbers (114) and numeric strings ("114") interchangeably.
type rhFlexInt int

func (fi *rhFlexInt) UnmarshalJSON(data []byte) error {
	s := strings.TrimSpace(string(data))
	if s == "" || s == "null" {
		*fi = 0
		return nil
	}
	s = strings.Trim(s, `"`)
	if s == "" {
		*fi = 0
		return nil
	}
	if n, err := strconv.Atoi(s); err == nil {
		*fi = rhFlexInt(n)
		return nil
	}
	if f, err := strconv.ParseFloat(s, 64); err == nil && !math.IsNaN(f) && !math.IsInf(f, 0) {
		*fi = rhFlexInt(math.Round(f))
		return nil
	}
	*fi = 0
	return nil
}

// rhNode is one entry of a webapp's nodeInfoList.
type rhNode = map[string]any

type rhOfficialTag struct {
	ID     string `json:"id"`
	Name   string `json:"name"`
	NameEn string `json:"nameEn"`
	Labels string `json:"labels"`
}

// rhAppDetail holds the fields we care about from /api/webapp/detail.
type rhAppDetail struct {
	ID                 string          `json:"id"`
	Name               string          `json:"name"`
	Description        string          `json:"description"`
	Covers             []rhCover       `json:"covers"`
	Preview            *rhCover        `json:"preview"`
	Tags               []rhOfficialTag `json:"tags"`
	InputNodes         []rhNode        `json:"inputNodes"`
	InstanceType       string          `json:"instanceType"`
	AvgRunningSeconds  rhFlexInt       `json:"avgRunningSeconds"`
	RunningSuccessRate rhFlexInt       `json:"runningSuccessRate"`
}

type rhCover struct {
	URL          string `json:"url"`
	ThumbnailURI string `json:"thumbnailUri"`
}

func isRHVideoURL(u string) bool {
	lower := strings.ToLower(strings.SplitN(strings.TrimSpace(u), "?", 2)[0])
	return strings.HasSuffix(lower, ".mp4") || strings.HasSuffix(lower, ".webm") || strings.HasSuffix(lower, ".mov")
}

func toStaticRHCoverURL(raw string) string {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return ""
	}
	base := strings.SplitN(trimmed, "?", 2)[0]
	if isRHVideoURL(base) {
		if strings.Contains(base, "rh-images.xiaoyaoyou.com") {
			return base + "?x-oss-process=video/snapshot,t_500,f_jpg,m_fast"
		}
		return ""
	}
	return trimmed
}

// coverURL returns a static image thumbnail URI of the first cover image.
func (d rhAppDetail) coverURL() string {
	for _, c := range d.Covers {
		if u := toStaticRHCoverURL(c.ThumbnailURI); u != "" {
			return u
		}
		if u := toStaticRHCoverURL(c.URL); u != "" {
			return u
		}
	}
	if d.Preview != nil {
		if u := toStaticRHCoverURL(d.Preview.ThumbnailURI); u != "" {
			return u
		}
		if u := toStaticRHCoverURL(d.Preview.URL); u != "" {
			return u
		}
	}
	return ""
}

// previewVideoURL returns the first video cover URL if the app uses a video cover.
func (d rhAppDetail) previewVideoURL() string {
	for _, c := range d.Covers {
		if isRHVideoURL(c.URL) {
			return c.URL
		}
	}
	return ""
}

// fetchAppDetail calls /api/webapp/detail and returns the subset of fields we use.
func (s *RunningHubService) fetchAppDetail(ctx context.Context, key, webappID string) (rhAppDetail, error) {
	payload := map[string]any{
		"webappId": webappID,
		"id":       webappID,
	}
	if strings.TrimSpace(key) != "" {
		payload["apiKey"] = key
	}
	var env rhEnvelope
	var err error
	if strings.TrimSpace(key) != "" {
		env, err = s.upstreamPost(ctx, "/api/webapp/detail", key, payload)
	} else {
		env, err = s.publicPost(ctx, "/api/webapp/detail", payload)
	}
	if err != nil {
		return rhAppDetail{}, fmt.Errorf("fetch webapp detail: %w", err)
	}
	var d rhAppDetail
	if err := json.Unmarshal(env.Data, &d); err != nil {
		return d, fmt.Errorf("parse webapp detail: %w", err)
	}
	return d, nil
}

// rhAppDemo captures additional metadata returned by /api/webapp/apiCallDemo.
type rhAppDemo struct {
	WebappName      string   `json:"webappName"`
	Description     string   `json:"description"`
	AccessEncrypted bool     `json:"accessEncrypted"`
	Curl            string   `json:"curl"`
	NodeInfoList    []rhNode `json:"nodeInfoList"`
}

func (d rhAppDemo) instanceTypeFromCurl() string {
	idx := strings.Index(d.Curl, `"instanceType"`)
	if idx < 0 {
		return ""
	}
	rest := d.Curl[idx+len(`"instanceType"`):]
	colon := strings.IndexByte(rest, ':')
	if colon < 0 {
		return ""
	}
	rest = strings.TrimSpace(rest[colon+1:])
	if len(rest) < 2 || rest[0] != '"' {
		return ""
	}
	end := strings.IndexByte(rest[1:], '"')
	if end < 0 {
		return ""
	}
	return strings.TrimSpace(rest[1 : 1+end])
}

func (s *RunningHubService) fetchAppDemo(ctx context.Context, key, webappID string) (rhAppDemo, error) {
	q := url.Values{"apiKey": {key}, "webappId": {webappID}}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, s.baseURL+"/api/webapp/apiCallDemo?"+q.Encode(), nil)
	if err != nil {
		return rhAppDemo{}, err
	}
	res, err := s.httpClient.Do(req)
	if err != nil {
		return rhAppDemo{}, fmt.Errorf("%s", redactRHString(err.Error(), key))
	}
	env, err := s.decodeEnvelope(res)
	if err != nil {
		return rhAppDemo{}, err
	}
	var data rhAppDemo
	if err := json.Unmarshal(env.Data, &data); err != nil {
		return rhAppDemo{}, fmt.Errorf("RunningHub apiCallDemo: %w", err)
	}
	if data.NodeInfoList == nil {
		data.NodeInfoList = []rhNode{}
	}
	return data, nil
}

// fetchAppNodes reads the default nodeInfoList of a webapp via apiCallDemo.
func (s *RunningHubService) fetchAppNodes(ctx context.Context, key, webappID string) ([]rhNode, error) {
	demo, err := s.fetchAppDemo(ctx, key, webappID)
	if err != nil {
		return nil, err
	}
	return demo.NodeInfoList, nil
}

// rhAccountStatus holds /uc/openapi/accountStatus fields (§2.1).
type rhAccountStatus struct {
	APIType           string  `json:"apiType"`
	RemainPoint       float64 `json:"remainPoint"`
	CurrentTaskCounts int     `json:"currentTaskCounts"`
}

func (s *RunningHubService) fetchAccountStatus(ctx context.Context, key string) (rhAccountStatus, error) {
	// Live RunningHub /uc/openapi/accountStatus reads lowercase "apikey"; send both for compatibility.
	env, err := s.upstreamPost(ctx, "/uc/openapi/accountStatus", key, map[string]any{"apikey": key, "apiKey": key})
	if err != nil {
		return rhAccountStatus{}, err
	}
	var raw map[string]any
	if err := json.Unmarshal(env.Data, &raw); err != nil {
		return rhAccountStatus{}, fmt.Errorf("parse accountStatus: %w", err)
	}
	var st rhAccountStatus
	st.APIType, _ = raw["apiType"].(string)
	if p := rhNumber(raw["remainPoint"]); p != nil {
		st.RemainPoint = *p
	} else if p := rhNumber(raw["remainCoins"]); p != nil {
		st.RemainPoint = *p
	}
	if c := rhInt(raw["currentTaskCounts"]); c != nil {
		st.CurrentTaskCounts = *c
	}
	return st, nil
}

// uploadFile pushes a file to the given account and returns the upstream fileName.
func (s *RunningHubService) uploadFile(ctx context.Context, key, fileType, filename string, r io.Reader) (string, error) {
	var buf bytes.Buffer
	mw := multipart.NewWriter(&buf)
	_ = mw.WriteField("apiKey", key)
	_ = mw.WriteField("fileType", fileType)
	part, err := mw.CreateFormFile("file", filename)
	if err != nil {
		return "", err
	}
	if _, err := io.Copy(part, r); err != nil {
		return "", err
	}
	if err := mw.Close(); err != nil {
		return "", err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, s.baseURL+"/task/openapi/upload", &buf)
	if err != nil {
		return "", err
	}
	req.Header.Set("Content-Type", mw.FormDataContentType())
	res, err := s.httpClient.Do(req)
	if err != nil {
		return "", fmt.Errorf("%s", redactRHString(err.Error(), key))
	}
	env, err := s.decodeEnvelope(res)
	if err != nil {
		return "", err
	}
	var data struct {
		FileName string `json:"fileName"`
	}
	_ = json.Unmarshal(env.Data, &data)
	if data.FileName == "" {
		return "", errors.New("RunningHub upload returned no fileName")
	}
	return data.FileName, nil
}

// rhOutputs is the parsed /task/openapi/outputs payload.
// Consumer point-plan keys return settleMode="POINT" and chargedPoint;
// legacy member keys return consumeCoins; enterprise keys return consumeMoney.
type rhOutputs struct {
	Files        []RunningHubOutputFile
	SettleMode   string
	ChargedPoint *float64
	CostSeconds  *int
	Coins        *float64
	Money        *float64
	Raw          json.RawMessage
}

type RunningHubOutputFile struct {
	Index           int      `json:"index"`
	URL             string   `json:"url,omitempty"`
	DownloadURL     string   `json:"download_url,omitempty"`
	FileType        string   `json:"file_type"`
	MimeType        string   `json:"mime_type,omitempty"`
	NodeID          string   `json:"node_id,omitempty"`
	ObjectKey       string   `json:"object_key,omitempty"`
	SizeBytes       int64    `json:"size_bytes,omitempty"`
	SHA256          string   `json:"sha256,omitempty"`
	DurationSeconds *float64 `json:"duration_seconds,omitempty"`
	Width           *int     `json:"width,omitempty"`
	Height          *int     `json:"height,omitempty"`
}

func parseRHOutputs(data json.RawMessage) rhOutputs {
	out := rhOutputs{Raw: data}
	absorb := func(it map[string]any) {
		if it == nil {
			return
		}
		if u, _ := it["fileUrl"].(string); u != "" {
			ft, _ := it["fileType"].(string)
			nid, _ := it["nodeId"].(string)
			out.Files = append(out.Files, RunningHubOutputFile{URL: u, FileType: ft, NodeID: nid})
		}
		if sm, _ := it["settleMode"].(string); strings.TrimSpace(sm) != "" && out.SettleMode == "" {
			out.SettleMode = strings.TrimSpace(sm)
		}
		// Each output item repeats the task-level cost, so take the max rather than summing.
		out.ChargedPoint = maxPtr(out.ChargedPoint, rhNumber(it["chargedPoint"]))
		out.Coins = maxPtr(out.Coins, rhNumber(it["consumeCoins"]))
		out.Money = maxPtr(out.Money, rhNumber(it["consumeMoney"]))
		out.CostSeconds = maxIntPtr(out.CostSeconds, rhInt(it["taskCostTime"]))
	}

	var items []map[string]any
	if err := json.Unmarshal(data, &items); err == nil {
		for _, it := range items {
			absorb(it)
		}
		return out
	}

	var obj map[string]any
	if err := json.Unmarshal(data, &obj); err == nil && obj != nil {
		absorb(obj)
		for _, listKey := range []string{"outputs", "fileList", "items"} {
			if arr, ok := obj[listKey].([]any); ok {
				for _, elem := range arr {
					if m, ok := elem.(map[string]any); ok {
						absorb(m)
					}
				}
			}
		}
	}
	return out
}

func rhNumber(v any) *float64 {
	switch x := v.(type) {
	case float64:
		if math.IsNaN(x) || math.IsInf(x, 0) {
			return nil
		}
		return &x
	case string:
		s := strings.TrimSpace(x)
		if s == "" {
			return nil
		}
		if f, err := strconv.ParseFloat(s, 64); err == nil && !math.IsNaN(f) && !math.IsInf(f, 0) {
			return &f
		}
	}
	return nil
}

func rhInt(v any) *int {
	if f := rhNumber(v); f != nil {
		n := int(math.Round(*f))
		return &n
	}
	return nil
}

func maxPtr(a, b *float64) *float64 {
	if a == nil {
		return b
	}
	if b == nil || *a >= *b {
		return a
	}
	return b
}

func maxIntPtr(a, b *int) *int {
	if a == nil {
		return b
	}
	if b == nil || *a >= *b {
		return a
	}
	return b
}
