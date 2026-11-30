package service

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"strings"
	"testing"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
)

func TestParseRHOutputs_PointMemberSettleMode(t *testing.T) {
	// Captured shape from InfiniteTalk consumer point-plan member key (§9.1).
	raw := json.RawMessage(`[{"fileUrl":"https://rh-images.xiaoyaoyou.com/out/talk.mp4","fileType":"mp4",
		"taskCostTime":"1010","nodeId":"131","settleMode":"POINT","chargedPoint":"232.3",
		"thirdPartyConsumeMoney":null,"consumeMoney":null,"consumeCoins":null}]`)
	out := parseRHOutputs(raw)
	require.Len(t, out.Files, 1)
	require.Equal(t, "https://rh-images.xiaoyaoyou.com/out/talk.mp4", out.Files[0].URL)
	require.Equal(t, "POINT", out.SettleMode)
	require.NotNil(t, out.ChargedPoint)
	require.InDelta(t, 232.3, *out.ChargedPoint, 1e-9)
	require.NotNil(t, out.CostSeconds)
	require.Equal(t, 1010, *out.CostSeconds)
	require.Nil(t, out.Coins)
	require.Nil(t, out.Money)

	s := &RunningHubService{}
	pts, err := s.costInPoints(context.Background(), out)
	require.NoError(t, err)
	require.NotNil(t, pts)
	require.InDelta(t, 232.3, *pts, 1e-9)
}

func TestCostInPoints_PriorityOrder(t *testing.T) {
	// If chargedPoint, consumeCoins, and consumeMoney are all present, chargedPoint wins,
	// then consumeCoins, then consumeMoney * yuan_to_coin.
	s := &RunningHubService{}
	p := 88.5
	c := 120.0
	m := 3.5

	pts, err := s.costInPoints(context.Background(), rhOutputs{ChargedPoint: &p, Coins: &c, Money: &m})
	require.NoError(t, err)
	require.InDelta(t, 88.5, *pts, 1e-9)

	pts, err = s.costInPoints(context.Background(), rhOutputs{Coins: &c, Money: &m})
	require.NoError(t, err)
	require.InDelta(t, 120.0, *pts, 1e-9)

	// Point-mode failure with nil chargedPoint resolves to 0.
	pts, err = s.costInPoints(context.Background(), rhOutputs{SettleMode: "POINT"})
	require.NoError(t, err)
	require.NotNil(t, pts)
	require.Zero(t, *pts)
}

func TestParseRHOutputs_EnterpriseMoneyAndObjectShape(t *testing.T) {
	raw := json.RawMessage(`[{"fileUrl":"https://x/a.mp4","fileType":"mp4","taskCostTime":"1452","nodeId":"131",
		"thirdPartyConsumeMoney":null,"consumeMoney":"2.421","consumeCoins":null}]`)
	out := parseRHOutputs(raw)
	require.Len(t, out.Files, 1)
	require.Equal(t, "https://x/a.mp4", out.Files[0].URL)
	require.Equal(t, "131", out.Files[0].NodeID)
	require.Nil(t, out.Coins)
	require.NotNil(t, out.Money)
	require.InDelta(t, 2.421, *out.Money, 1e-9)

	// Object failure payload with cost field is also parsed cleanly.
	failRaw := json.RawMessage(`{"failedReason":{"exception_message":"CUDA out of memory"},"settleMode":"POINT","chargedPoint":"0","consumeMoney":"0.3"}`)
	failOut := parseRHOutputs(failRaw)
	require.Equal(t, "POINT", failOut.SettleMode)
	require.NotNil(t, failOut.ChargedPoint)
	require.Zero(t, *failOut.ChargedPoint)
	require.NotNil(t, failOut.Money)
	require.InDelta(t, 0.3, *failOut.Money, 1e-9)
}

func TestParseRHOutputs_MultiFileTakesMaxNotSum(t *testing.T) {
	raw := json.RawMessage(`[{"fileUrl":"a","chargedPoint":"232.3","consumeCoins":"120"},{"fileUrl":"b","chargedPoint":232.3,"consumeCoins":120}]`)
	out := parseRHOutputs(raw)
	require.Len(t, out.Files, 2)
	require.InDelta(t, 232.3, *out.ChargedPoint, 1e-9)
	require.InDelta(t, 120, *out.Coins, 1e-9)
}

func TestMergeRHNodes_FormWhitelistAndFixedNodes(t *testing.T) {
	mediaID := uuid.NewString()
	base := []rhNode{
		{"nodeId": "284", "fieldName": "image", "fieldValue": "default.jpg", "fieldType": "IMAGE"},
		{"nodeId": "314", "fieldName": "prompt", "fieldValue": "orig", "fieldType": "STRING"},
		{"nodeId": "312", "fieldName": "value", "fieldValue": "832", "fieldType": "LIST"},
	}
	fixed := []RunningHubNodeOverride{
		{NodeID: "312", FieldName: "value", FieldValue: "832"},
	}
	schema := RHFormSchema{
		Version: 1,
		Fields: []RHFormField{
			{Key: "portrait", Node: "284", Field: "image", Type: "image", Label: "人像照片", Required: true},
			{Key: "prompt", Node: "314", Field: "prompt", Type: "text", Label: "动作描述", Default: "默认提示词", Limits: &RHFormFieldLimits{MaxLength: 20}},
		},
	}

	// Valid submission populates open fields, applies default for omitted text field, and locks fixed node 312 to 832.
	out, err := mergeRHNodes(base, schema, fixed, map[string]any{
		"portrait": "media:" + mediaID,
	}, nil)
	require.NoError(t, err)
	require.Equal(t, "media:"+mediaID, out[0]["fieldValue"])
	require.Equal(t, "默认提示词", out[1]["fieldValue"])
	require.Equal(t, "832", out[2]["fieldValue"])
	require.Equal(t, "default.jpg", base[0]["fieldValue"], "base must not be mutated")

	// Attempting to override non-open resolution node 312 via node_info_list is rejected!
	_, err = mergeRHNodes(base, schema, fixed, nil, []RunningHubNodeOverride{
		{NodeID: "312", FieldName: "value", FieldValue: "1280"},
	})
	require.ErrorIs(t, err, ErrRunningHubInvalidInput)

	// Attempting to pass unknown input key is rejected!
	_, err = mergeRHNodes(base, schema, fixed, map[string]any{
		"portrait": "media:" + mediaID,
		"size":     "1280",
	}, nil)
	require.ErrorIs(t, err, ErrRunningHubInvalidInput)

	// Upload field rejects non-media URLs/filenames!
	_, err = mergeRHNodes(base, schema, fixed, map[string]any{
		"portrait": "https://evil.example/a.png",
	}, nil)
	require.ErrorIs(t, err, ErrRunningHubInvalidInput)

	// Text maxLength limit is enforced!
	_, err = mergeRHNodes(base, schema, fixed, map[string]any{
		"portrait": "media:" + mediaID,
		"prompt":   strings.Repeat("字", 25),
	}, nil)
	require.ErrorIs(t, err, ErrRunningHubInvalidInput)
}

func TestRHCipher_EncryptDecryptAndRedaction(t *testing.T) {
	key := make([]byte, 32)
	for i := range key {
		key[i] = byte(i + 1)
	}
	c, err := newRHCipher(key)
	require.NoError(t, err)

	enc1, err := c.Encrypt("rh-secret-key-9876")
	require.NoError(t, err)
	enc2, err := c.Encrypt("rh-secret-key-9876")
	require.NoError(t, err)
	require.NotEqual(t, enc1, enc2, "random nonce must produce distinct ciphertexts")
	require.NotContains(t, string(enc1), "rh-secret-key")

	dec, err := c.Decrypt(enc1)
	require.NoError(t, err)
	require.Equal(t, "rh-secret-key-9876", dec)
	require.Equal(t, "9876", rhKeyLast4(dec))

	// Tampered ciphertext must fail authentication.
	enc1[len(enc1)-1] ^= 0xff
	_, err = c.Decrypt(enc1)
	require.Error(t, err)

	// Redaction strips raw keys, query secrets, and bearer tokens.
	dirty := `GET https://www.runninghub.cn/api?apiKey=secretkey1234&s=whsec999 Authorization: Bearer tok_abcdef12345 raw=myrawsecret`
	clean := redactRHString(dirty, "myrawsecret")
	require.NotContains(t, clean, "secretkey1234")
	require.NotContains(t, clean, "whsec999")
	require.NotContains(t, clean, "tok_abcdef12345")
	require.NotContains(t, clean, "myrawsecret")
}

func TestUpstreamPost_QueueMaxedAndInsufficientBalanceSentinels(t *testing.T) {
	srv421 := stubRH(func(r *http.Request) string {
		return `{"code":421,"msg":"TASK_QUEUE_MAXED","data":null}`
	})
	s := &RunningHubService{baseURL: "http://rh.test", httpClient: srv421}
	_, err := s.upstreamPost(context.Background(), "/task/openapi/ai-app/run", "k", map[string]any{})
	require.ErrorIs(t, err, errRHQueueMaxed)

	srv605 := stubRH(func(r *http.Request) string {
		return `{"code":605,"msg":"NOT_ENOUGH_BALANCE","data":null}`
	})
	s.httpClient = srv605
	_, err = s.upstreamPost(context.Background(), "/task/openapi/ai-app/run", "k", map[string]any{})
	require.ErrorIs(t, err, errRHInsufficientBalance)
}

func TestUpstreamPost_BusinessError(t *testing.T) {
	srv := stubRH(func(r *http.Request) string {
		return `{"code":803,"msg":"APIKEY_INVALID","data":null}`
	})
	s := &RunningHubService{baseURL: "http://rh.test", httpClient: srv}
	_, err := s.upstreamPost(context.Background(), "/x", "k", nil)
	var ue *RunningHubUpstreamError
	require.True(t, errors.As(err, &ue))
	require.Equal(t, 803, ue.Code)
}

func TestFetchAppNodes(t *testing.T) {
	srv := stubRH(func(r *http.Request) string {
		require.Equal(t, "/api/webapp/apiCallDemo", r.URL.Path)
		require.Equal(t, "app1", r.URL.Query().Get("webappId"))
		return `{"code":0,"msg":"success","data":{"nodeInfoList":[{"nodeId":"1","fieldName":"image","fieldValue":"a.png"}]}}`
	})
	s := &RunningHubService{baseURL: "http://rh.test", httpClient: srv}
	nodes, err := s.fetchAppNodes(context.Background(), "k", "app1")
	require.NoError(t, err)
	require.Len(t, nodes, 1)
	require.Equal(t, "a.png", nodes[0]["fieldValue"])
}

func TestRHFileType(t *testing.T) {
	require.Equal(t, "image", rhFileType("a.JPG", ""))
	require.Equal(t, "audio", rhFileType("x", "audio/mpeg"))
	require.Equal(t, "video", rhFileType("clip.mp4", ""))
}

type rhStubTransport func(*http.Request) string

func (f rhStubTransport) RoundTrip(r *http.Request) (*http.Response, error) {
	return &http.Response{StatusCode: 200, Body: io.NopCloser(strings.NewReader(f(r))), Header: http.Header{}}, nil
}

func stubRH(body func(*http.Request) string) *http.Client {
	return &http.Client{Transport: rhStubTransport(body)}
}

func TestFetchAppDetail(t *testing.T) {
	srv := stubRH(func(r *http.Request) string {
		require.Equal(t, "/api/webapp/detail", r.URL.Path)
		require.Equal(t, http.MethodPost, r.Method)
		return `{"code":0,"msg":"success","data":{"name":"InfiniteTalk","instanceType":"plus","avgRunningSeconds":1403,"runningSuccessRate":94}}`
	})
	s := &RunningHubService{baseURL: "http://rh.test", httpClient: srv}
	d, err := s.fetchAppDetail(context.Background(), "k", "app1")
	require.NoError(t, err)
	require.Equal(t, "InfiniteTalk", d.Name)
	require.EqualValues(t, 1403, d.AvgRunningSeconds)
	require.EqualValues(t, 94, d.RunningSuccessRate)
}

func TestRHEstimateCoinsAndDriftHash(t *testing.T) {
	// Matches §2.2 consumer point-plan rate card (0.03 / 0.17 / 0.23 / 0.45 pts/sec).
	require.InDelta(t, 3.0, rhEstimateCoins(100, "lite"), 1e-6)
	require.InDelta(t, 17.0, rhEstimateCoins(100, "standard"), 1e-6)
	require.InDelta(t, 232.3, rhEstimateCoins(1010, "Plus"), 1e-6)
	require.InDelta(t, 45.0, rhEstimateCoins(100, "ultra"), 1e-6)
	require.InDelta(t, 17.0, rhEstimateCoins(100, ""), 1e-6)
	require.Zero(t, rhEstimateCoins(0, "plus"))

	// Description-only changes do not alter upstream_hash or mark workflow broken (§3.2).
	n1 := []rhNode{
		{"nodeId": "284", "fieldName": "image", "fieldType": "IMAGE", "description": "上传人像"},
		{"nodeId": "312", "fieldName": "value", "fieldType": "INT", "description": "最长边"},
	}
	n2 := []rhNode{
		{"nodeId": "284", "fieldName": "image", "fieldType": "IMAGE", "description": "请上传清晰正面人像"},
		{"nodeId": "312", "fieldName": "value", "fieldType": "INT", "description": "分辨率最长边"},
	}
	require.Equal(t, computeRHUpstreamHash(n1), computeRHUpstreamHash(n2))
}

func TestRHFailedReasonFromData(t *testing.T) {
	require.Equal(t, "CUDA out of memory", rhFailedReasonFromData(json.RawMessage(`{"failedReason":{"exception_message":"CUDA out of memory"}}`)))
	require.Equal(t, "节点 N1：boom", rhFailedReasonFromData(json.RawMessage(`{"failedReason":{"exception_message":"boom","node_name":"N1"}}`)))
	require.Equal(t, "H3ContractError", rhFailedReasonFromData(json.RawMessage(`{"failedReason":{"exception_type":"pkg/contracts/_impl.H3ContractError"}}`)))
	require.Equal(t, "plain text", rhFailedReasonFromData(json.RawMessage(`{"failedReason":"plain text"}`)))
	require.Empty(t, rhFailedReasonFromData(nil))
	require.Equal(t, "load … failed", rhUserFailureReason("load  /workspace/ComfyUI/models/x.safetensors\n failed"))
	require.Equal(t, rhFailureReasonRunes+1, len([]rune(rhUserFailureReason(strings.Repeat("长", 500)))))
}

func TestModelUsagePointsConversion(t *testing.T) {
	require.Equal(t, 1.0, ModelUsagePoints(0.0125/7.2, 7.2, 80))
	require.Equal(t, 0.0, ModelUsagePoints(0.000008, 7.2, 80), "sub-0.005-point calls are free")
	require.Equal(t, 0.01, ModelUsagePoints(0.0000087, 7.2, 80), "rounds half up to 2 decimals")
	require.Equal(t, 576.0, ModelUsagePoints(1, 7.2, 80))
	require.Equal(t, 0.0, ModelUsagePoints(-1, 7.2, 80))
	require.Equal(t, "图片生成：gpt-image-2 · 2 张", ModelUsagePointsNote("gpt-image-2", 0, 0, 2))
}
