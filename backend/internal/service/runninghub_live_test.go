//go:build rhlive

package service

// Live end-to-end test against the real RunningHub API. Costs real credits.
// Needs RH_TEST_DSN plus RH_LIVE_KEY (and RH_LIVE_TIER: consumer|enterprise),
// RH_LIVE_APP, RH_LIVE_IMAGE, RH_LIVE_AUDIO. Uses a throwaway schema like the
// integration tests.

import (
	"encoding/json"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestRHLive_FullFlow(t *testing.T) {
	key := os.Getenv("RH_LIVE_KEY")
	if key == "" {
		t.Skip("RH_LIVE_KEY not set")
	}
	tier := os.Getenv("RH_LIVE_TIER")
	if tier == "" {
		tier = RunningHubTierConsumer
	}
	e := newRHEnv(t)
	real := NewRunningHubService(nil)
	e.s.baseURL, e.s.httpClient = real.baseURL, real.httpClient
	e.s.allowLoopbackOutputs = false
	e.settings(tier == RunningHubTierConsumer, tier == RunningHubTierEnterprise, 10)
	e.user(1, 100000)
	_, err := e.s.AddAccount(e.ctx, "live", tier, key, 3)
	require.NoError(t, err)

	w, err := e.s.CreateWorkflow(e.ctx, RunningHubWorkflowCreate{WebappID: os.Getenv("RH_LIVE_APP"), InstanceType: "plus"})
	require.NoError(t, err)
	t.Logf("工作流节点数: %d 开放字段数: %d", len(w.NodeInfoList), len(w.FormSchema.Fields))
	on := true
	w, err = e.s.UpdateWorkflow(e.ctx, w.ID, RunningHubWorkflowUpdate{Enabled: &on})
	require.NoError(t, err)

	inputs := map[string]any{}
	for _, f := range w.FormSchema.Fields {
		var path string
		switch f.Type {
		case "image":
			path = os.Getenv("RH_LIVE_IMAGE")
		case "audio":
			path = os.Getenv("RH_LIVE_AUDIO")
		default:
			continue
		}
		if path == "" {
			continue
		}
		file, err := os.Open(path)
		require.NoError(t, err)
		m, err := e.s.StageMedia(e.ctx, 1, false, file, filepath.Base(path), "")
		_ = file.Close()
		require.NoError(t, err)
		inputs[f.Key] = m.Ref
	}
	require.NotEmpty(t, inputs)

	task, err := e.s.Submit(e.ctx, 1, w.WebappID, RunningHubSubmitRequest{Inputs: inputs, RateMultiplier: 1})
	require.NoError(t, err)
	t.Logf("提交成功 task=%s 上游=%s 预扣=%.2f", task.ID, e.upstreamID(task.ID), task.ReservedRH)

	start := time.Now()
	for {
		time.Sleep(10 * time.Second)
		got, err := e.s.Query(e.ctx, 1, task.ID)
		require.NoError(t, err)
		if got.SettledAt != nil {
			b, _ := json.MarshalIndent(got, "", "  ")
			t.Logf("耗时 %s 最终结果:\n%s", time.Since(start).Round(time.Second), b)
			t.Logf("用户余额: %.4f (初始 100000)", e.credits(1))
			require.Equal(t, rhStatusSuccess, got.Status)
			return
		}
		if time.Since(start) > 45*time.Minute {
			t.Fatalf("超时，最后状态 %s", got.Status)
		}
		t.Logf("%s 状态=%s", time.Since(start).Round(time.Second), got.Status)
	}
}
