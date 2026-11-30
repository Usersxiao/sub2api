package service

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestFetchAppDetail_StringNumericFieldsAndCoverVideo(t *testing.T) {
	srv := stubRH(func(r *http.Request) string {
		return `{"code":0,"msg":"success","data":{
			"id":"2061787954460323842",
			"name":"全能视频X-图生视频",
			"description":"<p>支持 <b>高清</b> 图生视频</p>",
			"instanceType":"lite",
			"avgRunningSeconds":"114",
			"runningSuccessRate":"86",
			"covers":[{"url":"https://rh-images.xiaoyaoyou.com/demo.mp4","thumbnailUri":"https://rh-images.xiaoyaoyou.com/demo.mp4?imageMogr2/format/jpeg/ignore-error/1"}],
			"tags":[{"id":"1871151815242543199","name":"图生视频"}]
		}}`
	})
	s := &RunningHubService{baseURL: "http://rh.test", httpClient: srv}
	d, err := s.fetchAppDetail(context.Background(), "", "2061787954460323842")
	require.NoError(t, err)
	require.EqualValues(t, 114, d.AvgRunningSeconds)
	require.EqualValues(t, 86, d.RunningSuccessRate)
	require.Equal(t, "https://rh-images.xiaoyaoyou.com/demo.mp4", d.previewVideoURL())
	require.Contains(t, d.coverURL(), "x-oss-process=video/snapshot")
	require.Equal(t, "支持 高清 图生视频", cleanRHDescription(d.Description))
}

func TestGenerateOfficialFormAndFixed_ParsesSwitchListNumberAndLocksUnboundedEdge(t *testing.T) {
	nodes := []rhNode{
		{
			"nodeId":        "3",
			"fieldName":     "image",
			"fieldType":     "IMAGE",
			"fieldValue":    "sample.png",
			"fieldData":     `[["example.png"], {"image_upload": true}]`,
			"descriptionCn": "上传图像",
		},
		{
			"nodeId":        "887",
			"fieldName":     "select",
			"fieldType":     "SWITCH",
			"fieldValue":    "5",
			"fieldData":     `[{"name":"input5","index":5,"description":"图像比例 16:9"},{"name":"input4","index":4,"description":"图像比例 9:16"}]`,
			"descriptionCn": "比例调整",
		},
		{
			"nodeId":        "1",
			"fieldName":     "duration",
			"fieldType":     "INT",
			"fieldValue":    "6",
			"fieldData":     `["INT", {"min": 1, "max": 15, "step": 1, "default": 6}]`,
			"descriptionCn": "时长（秒）",
		},
		{
			"nodeId":        "312",
			"fieldName":     "value",
			"fieldType":     "INT",
			"fieldValue":    "1280",
			"fieldData":     `["INT", {"max": 18446744073709551615, "min": -1.8446744073709552e19}]`,
			"descriptionCn": "最长边尺寸",
		},
		{
			"nodeId":        "16",
			"fieldName":     "prompt",
			"fieldType":     "STRING",
			"fieldValue":    "电影质感镜头推进",
			"fieldData":     `["STRING", {"multiline": true}]`,
			"descriptionCn": "输入文本",
		},
	}

	schema, fixed := generateOfficialFormAndFixed(nodes, "视频生成")
	require.Equal(t, "video", schema.Output.Kind)
	require.Len(t, fixed, 1, "unbounded 最长边尺寸 should stay server-fixed")
	require.Equal(t, "312", fixed[0].NodeID)

	require.Len(t, schema.Fields, 4)
	require.Equal(t, "image", schema.Fields[0].Type)
	require.True(t, schema.Fields[0].Required)

	require.Equal(t, "select", schema.Fields[1].Type)
	require.Len(t, schema.Fields[1].Options, 2)
	require.Equal(t, "5", schema.Fields[1].Options[0].Value)
	require.Equal(t, "图像比例 16:9", schema.Fields[1].Options[0].Label)

	require.Equal(t, "number", schema.Fields[2].Type)
	require.NotNil(t, schema.Fields[2].Min)
	require.NotNil(t, schema.Fields[2].Max)
	require.InDelta(t, 1, *schema.Fields[2].Min, 1e-6)
	require.InDelta(t, 15, *schema.Fields[2].Max, 1e-6)

	require.Equal(t, "text", schema.Fields[3].Type)
	require.Equal(t, "电影质感镜头推进", schema.Fields[3].Default)
}

func TestBrowseOfficialCatalog_CategoryFilterAndPagination(t *testing.T) {
	var capturedListBody map[string]any
	srv := stubRH(func(r *http.Request) string {
		switch r.URL.Path {
		case "/api/portal/tag/tree":
			return `{"code":0,"msg":"success","data":[
				{"id":"1671123934319734091","name":"视频生成","nameEn":"Video Gen","childTags":[
					{"id":"1871151815242543200","name":"文生视频"},
					{"id":"1871151815242543199","name":"图生视频"}
				]}
			]}`
		case "/api/webapp/list":
			raw, _ := io.ReadAll(r.Body)
			_ = json.Unmarshal(raw, &capturedListBody)
			return `{"code":0,"msg":"success","data":{
				"total":27080,"size":20,"pages":1354,
				"records":[{
					"id":"2061787954460323842",
					"name":"全能视频X-图生视频",
					"intro":"一键图生视频",
					"covers":[{"url":"https://rh-images.xiaoyaoyou.com/v.mp4","thumbnailUri":"https://rh-images.xiaoyaoyou.com/v.jpg"}],
					"tags":[{"id":"1871151815242543199","name":"图生视频"}],
					"statisticsInfo":{"useCount":"8295","likeCount":"75"}
				}]
			}}`
		default:
			return `{"code":0,"msg":"success","data":[]}`
		}
	})

	s := &RunningHubService{baseURL: "http://rh.test", httpClient: srv}
	page, err := s.BrowseOfficialCatalog(context.Background(), 0, RunningHubCatalogQuery{
		Category: "1671123934319734091",
		Sort:     "HOTTEST",
		Page:     1,
		PageSize: 20,
		Refresh:  true,
	})
	require.NoError(t, err)
	require.EqualValues(t, 27080, page.Total)
	require.True(t, page.HasMore)
	require.Len(t, page.Items, 1)
	require.Equal(t, "视频生成", page.Items[0].Category)
	require.Equal(t, "图生视频", page.Items[0].SubCategory)
	require.EqualValues(t, 8295, page.Items[0].UseCount)
	require.Equal(t, "https://rh-images.xiaoyaoyou.com/v.mp4", page.Items[0].ExampleMedia.PreviewVideoURL)
	require.Equal(t, "HOTTEST", capturedListBody["sort"])
	tagsSent, _ := capturedListBody["tags"].([]any)
	require.Len(t, tagsSent, 2)
}
