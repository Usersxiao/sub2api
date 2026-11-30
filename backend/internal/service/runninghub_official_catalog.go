package service

import (
	"context"
	"encoding/json"
	"fmt"
	"html"
	"math"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"time"
)

// RunningHubSubCategory represents an official 2nd-level tag under a RunningHub AI App category.
type RunningHubSubCategory struct {
	ID     string `json:"id"`
	Name   string `json:"name"`
	NameEn string `json:"name_en,omitempty"`
}

// RunningHubCategory represents an official 1st-level category from /api/portal/tag/tree (rang="WEBAPP").
type RunningHubCategory struct {
	ID       string                  `json:"id"`
	Name     string                  `json:"name"`
	NameEn   string                  `json:"name_en,omitempty"`
	Children []RunningHubSubCategory `json:"children"`
}

type RunningHubCatalogQuery struct {
	Category    string
	SubCategory string
	Sort        string // RECOMMEND | HOTTEST | REPUTATION | NEWEST
	Search      string
	Page        int
	PageSize    int
	Refresh     bool
}

type RunningHubCatalogPage struct {
	Items      []RunningHubUserApp  `json:"items"`
	Categories []RunningHubCategory `json:"categories"`
	Total      int64                `json:"total"`
	Page       int                  `json:"page"`
	PageSize   int                  `json:"page_size"`
	HasMore    bool                 `json:"has_more"`
}

type RunningHubSyncOfficialRequest struct {
	Category   string `json:"category"`     // optional top-level category ID or name; empty = featured + all categories
	PerCat     int    `json:"per_category"` // default 6 when syncing all categories
	Limit      int    `json:"limit"`        // max total apps to sync in one batch (default 60, max 200)
	AutoEnable *bool  `json:"auto_enable"`  // default true
}

type RunningHubSyncOfficialResult struct {
	SyncedCount  int `json:"synced_count"`
	CreatedCount int `json:"created_count"`
	UpdatedCount int `json:"updated_count"`
	FailedCount  int `json:"failed_count"`
}

type rhPortalTagNode struct {
	ID        string            `json:"id"`
	Name      string            `json:"name"`
	NameEn    string            `json:"nameEn"`
	ChildTags []rhPortalTagNode `json:"childTags"`
}

type rhWebappListRecord struct {
	ID              string          `json:"id"`
	Name            string          `json:"name"`
	Intro           string          `json:"intro"`
	CarefullyChosen bool            `json:"carefullyChosen"`
	Labels          string          `json:"labels"`
	Covers          []rhCover       `json:"covers"`
	Preview         *rhCover        `json:"preview"`
	Tags            []rhOfficialTag `json:"tags"`
	Owner           *struct {
		ID     string `json:"id"`
		Name   string `json:"name"`
		Avatar string `json:"avatar"`
	} `json:"owner"`
	StatisticsInfo *struct {
		LikeCount    string `json:"likeCount"`
		UseCount     string `json:"useCount"`
		CollectCount string `json:"collectCount"`
	} `json:"statisticsInfo"`
}

type rhWebappListData struct {
	Records []rhWebappListRecord `json:"records"`
	Total   rhFlexInt            `json:"total"`
	Size    rhFlexInt            `json:"size"`
	Pages   rhFlexInt            `json:"pages"`
}

var (
	rhCategoryCacheMu sync.RWMutex
	rhCategoryCache   []RunningHubCategory
	rhCategoryAt      time.Time
	rhHTMLTagRe       = regexp.MustCompile(`<[^>]+>`)
	rhMultiSpaceRe    = regexp.MustCompile(`[ \t]+`)
)

// defaultOfficialRHCategories mirrors RunningHub's 21 official WEBAPP categories & sub-categories
// so category filtering works reliably even offline or in air-gapped tests.
var defaultOfficialRHCategories = []RunningHubCategory{
	{ID: "1671123934319734000", Name: "数字人", NameEn: "D-Human", Children: []RunningHubSubCategory{{ID: "1875941016195784706", Name: "数字人", NameEn: "Digital Human"}}},
	{ID: "1671123934319734090", Name: "图片生成", NameEn: "Image Gen", Children: []RunningHubSubCategory{
		{ID: "1871151815242543197", Name: "文生图", NameEn: "Text-to-Image"},
		{ID: "1871151815242543198", Name: "图生图", NameEn: "Image-to-Image"},
		{ID: "1871151815242543203", Name: "反推提示词", NameEn: "Image-to-Prompt"},
	}},
	{ID: "1671123934319734091", Name: "视频生成", NameEn: "Video Gen", Children: []RunningHubSubCategory{
		{ID: "1871151815242543200", Name: "文生视频", NameEn: "Text-to-Video"},
		{ID: "1871151815242543199", Name: "图生视频", NameEn: "Image-to-Video"},
		{ID: "1871151815242543201", Name: "视频生视频", NameEn: "Video-to-Video"},
	}},
	{ID: "1671123934319734093", Name: "视频特效", NameEn: "Video Effects", Children: []RunningHubSubCategory{
		{ID: "1871151815242543272", Name: "人物类特效"},
		{ID: "1875941016195787300", Name: "场景类特效"},
		{ID: "1875941016195787301", Name: "战斗特效"},
		{ID: "1875941016195787302", Name: "滤镜特效"},
		{ID: "1875941016195787303", Name: "转场特效"},
		{ID: "1875941016195789708", Name: "视频运镜"},
	}},
	{ID: "1871151815242543115", Name: "图片处理", NameEn: "Image Editing", Children: []RunningHubSubCategory{
		{ID: "1871151815242543257", Name: "抠图"},
		{ID: "1871151815242543258", Name: "去水印"},
		{ID: "1871151815242543259", Name: "扩图"},
		{ID: "1871151815242543260", Name: "高清放大"},
		{ID: "1871151815242543261", Name: "滤镜"},
		{ID: "1871151815242543262", Name: "局部重绘"},
		{ID: "1871151815242543263", Name: "精修"},
		{ID: "1871151815242543264", Name: "擦除"},
		{ID: "1871151815242543265", Name: "风格化"},
		{ID: "1871151815242543266", Name: "打光"},
		{ID: "1871151815242543267", Name: "提取线稿"},
		{ID: "1871151815242543268", Name: "线稿上色"},
		{ID: "1871151815242543269", Name: "老照片修复"},
		{ID: "1871151815242543270", Name: "图片换背景"},
	}},
	{ID: "1871151815242543116", Name: "视频处理", NameEn: "Video Editing", Children: []RunningHubSubCategory{
		{ID: "1871151815242543273", Name: "动作迁移"},
		{ID: "1871151815242543274", Name: "视频风格转换"},
		{ID: "1871151815242543275", Name: "视频超分"},
		{ID: "1871151815242543276", Name: "移除视频元素"},
		{ID: "1871151815242543277", Name: "去水印"},
		{ID: "1871151815242543278", Name: "视频换脸"},
		{ID: "1871151815242543279", Name: "视频换背景"},
	}},
	{ID: "1871151815242543107", Name: "摄影", NameEn: "Photography", Children: []RunningHubSubCategory{
		{ID: "1871151815242543205", Name: "人像写真"},
		{ID: "1871151815242543206", Name: "证件照"},
		{ID: "1871151815242543207", Name: "物品摄影"},
		{ID: "1871151815242543208", Name: "换脸"},
		{ID: "1871151815242543209", Name: "宠物摄影"},
		{ID: "1871151815242543210", Name: "妆容"},
		{ID: "1871151815242543211", Name: "换装"},
	}},
	{ID: "1871151815242543111", Name: "电商产品", NameEn: "E-Commerce", Children: []RunningHubSubCategory{
		{ID: "1871151815242543231", Name: "商品换背景"},
		{ID: "1871151815242543232", Name: "商品换包装"},
		{ID: "1871151815242543233", Name: "模特产品展示"},
		{ID: "1871151815242543234", Name: "图案迁移"},
		{ID: "1871151815242543235", Name: "重新打光"},
		{ID: "1871151815242543236", Name: "服装展示"},
		{ID: "1871151815242543237", Name: "商品替换"},
	}},
	{ID: "1671123934319734092", Name: "音频生成", NameEn: "Audio Gen", Children: []RunningHubSubCategory{{ID: "1871151815242543202", Name: "音频生成"}}},
	{ID: "1671123934319734094", Name: "二次元", NameEn: "Anime", Children: []RunningHubSubCategory{
		{ID: "1875941016195787304", Name: "动漫角色"},
		{ID: "1875941016195787309", Name: "游戏角色"},
		{ID: "1875941016195787307", Name: "美少女"},
		{ID: "1875941016195787315", Name: "Q版/萌系"},
		{ID: "1875941016195787313", Name: "赛博朋克"},
	}},
	{ID: "1875941016195789655", Name: "AI漫剧", NameEn: "AI Motion Comic", Children: []RunningHubSubCategory{
		{ID: "1875941016195789660", Name: "脚本梳理"},
		{ID: "1875941016195789661", Name: "资产创建"},
		{ID: "1875941016195789662", Name: "分镜图制作"},
		{ID: "1875941016195789663", Name: "视频生成"},
	}},
	{ID: "1871151815242543118", Name: "风格转换", NameEn: "Style Conversion", Children: []RunningHubSubCategory{
		{ID: "1875941016195787100", Name: "经典绘画"},
		{ID: "1875941016195787110", Name: "扁平插画"},
		{ID: "1875941016195787150", Name: "毛毡风格"},
		{ID: "1875941016195787230", Name: "黏土手办"},
	}},
	{ID: "1871151815242543119", Name: "海报", NameEn: "Poster", Children: []RunningHubSubCategory{
		{ID: "1871151815242543225", Name: "海报制作"},
		{ID: "1871151815242543227", Name: "字体"},
	}},
	{ID: "1871151815242543108", Name: "影视游戏", NameEn: "Film & Game", Children: []RunningHubSubCategory{
		{ID: "1871151815242543213", Name: "角色设计"},
		{ID: "1871151815242543214", Name: "角色一致性"},
		{ID: "1871151815242543215", Name: "分镜生成出图"},
		{ID: "1871151815242543216", Name: "角色表演"},
	}},
	{ID: "1671123934319734095", Name: "3D模型", NameEn: "3D Models", Children: []RunningHubSubCategory{
		{ID: "1875941016195786717", Name: "人物角色"},
		{ID: "1875941016195786718", Name: "场景环境"},
		{ID: "1875941016195786719", Name: "道具物件"},
	}},
	{ID: "1871151815242543109", Name: "创意玩法", NameEn: "Creative", Children: []RunningHubSubCategory{
		{ID: "1871151815242543220", Name: "风格迁移"},
		{ID: "1871151815242543221", Name: "创意形象"},
		{ID: "1871151815242543223", Name: "盲盒手办"},
	}},
	{ID: "1871151815242543110", Name: "平面设计", NameEn: "Graphic Design", Children: []RunningHubSubCategory{
		{ID: "1871151815242543226", Name: "logo"},
		{ID: "1871151815242543228", Name: "节日"},
		{ID: "1871151815242543229", Name: "服饰"},
	}},
	{ID: "1871151815242543112", Name: "室内外设计", NameEn: "Space Design", Children: []RunningHubSubCategory{
		{ID: "1871151815242543240", Name: "毛坯房一键改造"},
		{ID: "1871151815242543241", Name: "装修风格变换"},
		{ID: "1871151815242543243", Name: "手稿到渲染图"},
	}},
	{ID: "1871151815242543113", Name: "风格画作", NameEn: "Stylized Art", Children: []RunningHubSubCategory{
		{ID: "1871151815242543245", Name: "经典绘画风"},
		{ID: "1871151815242543250", Name: "中国风"},
		{ID: "1871151815242543254", Name: "3D卡通"},
	}},
	{ID: "1871151815242543114", Name: "API", NameEn: "API", Children: []RunningHubSubCategory{
		{ID: "1875941016195786636", Name: "全能图片"},
		{ID: "1875941016195789335", Name: "全能视频X"},
		{ID: "1875941016195786648", Name: "全能视频S"},
		{ID: "1875941016195786633", Name: "Kling"},
		{ID: "1875941016195786642", Name: "Wan"},
		{ID: "1875941016195786651", Name: "Vidu"},
	}},
	{ID: "1871151815242543117", Name: "其他", NameEn: "Other", Children: []RunningHubSubCategory{
		{ID: "1871151815242543281", Name: "其他"},
	}},
}

var (
	rhProviderURLRe  = regexp.MustCompile(`(?i)https?://[^\s，。；)"']*runninghub\.(?:cn|ai|com)[^\s，。；)"']*`)
	rhProviderCoinRe = regexp.MustCompile(`(?i)\bRH\s*(?:币|积分|点)\b`)
	rhProviderWordRe = regexp.MustCompile(`(?i)running\s*hub`)
)

func cleanRHDescription(raw string) string {
	if strings.TrimSpace(raw) == "" {
		return ""
	}
	s := strings.ReplaceAll(raw, "</p>", "\n")
	s = strings.ReplaceAll(s, "<br>", "\n")
	s = strings.ReplaceAll(s, "<br/>", "\n")
	s = strings.ReplaceAll(s, "<br />", "\n")
	s = rhHTMLTagRe.ReplaceAllString(s, "")
	s = html.UnescapeString(s)
	s = rhProviderURLRe.ReplaceAllString(s, "")
	s = rhProviderCoinRe.ReplaceAllString(s, "积分")
	s = rhProviderWordRe.ReplaceAllString(s, "平台")
	lines := strings.Split(s, "\n")
	cleaned := make([]string, 0, len(lines))
	for _, ln := range lines {
		ln = strings.TrimSpace(rhMultiSpaceRe.ReplaceAllString(ln, " "))
		if ln != "" {
			cleaned = append(cleaned, ln)
		}
	}
	return strings.Join(cleaned, " ")
}

func isNumericRHWebappID(s string) bool {
	s = strings.TrimSpace(s)
	if len(s) < 12 || len(s) > 24 {
		return false
	}
	for _, r := range s {
		if r < '0' || r > '9' {
			return false
		}
	}
	return true
}

// ListOfficialCategories returns RunningHub's official 2-level AI App category tree.
func (s *RunningHubService) ListOfficialCategories(ctx context.Context, forceRefresh bool) ([]RunningHubCategory, error) {
	if !forceRefresh {
		rhCategoryCacheMu.RLock()
		if len(rhCategoryCache) > 0 && time.Since(rhCategoryAt) < 15*time.Minute {
			cached := rhCategoryCache
			rhCategoryCacheMu.RUnlock()
			return cached, nil
		}
		rhCategoryCacheMu.RUnlock()
	}

	cctx, cancel := context.WithTimeout(ctx, 12*time.Second)
	defer cancel()

	env, err := s.publicPost(cctx, "/api/portal/tag/tree", map[string]any{"rang": "WEBAPP"})
	if err != nil {
		return defaultOfficialRHCategories, nil
	}
	var nodes []rhPortalTagNode
	if err := json.Unmarshal(env.Data, &nodes); err != nil || len(nodes) == 0 {
		return defaultOfficialRHCategories, nil
	}

	cats := make([]RunningHubCategory, 0, len(nodes))
	for _, n := range nodes {
		if strings.TrimSpace(n.ID) == "" || strings.TrimSpace(n.Name) == "" {
			continue
		}
		children := make([]RunningHubSubCategory, 0, len(n.ChildTags))
		for _, ch := range n.ChildTags {
			if strings.TrimSpace(ch.ID) == "" || strings.TrimSpace(ch.Name) == "" {
				continue
			}
			children = append(children, RunningHubSubCategory{
				ID:     strings.TrimSpace(ch.ID),
				Name:   strings.TrimSpace(ch.Name),
				NameEn: strings.TrimSpace(ch.NameEn),
			})
		}
		cats = append(cats, RunningHubCategory{
			ID:       strings.TrimSpace(n.ID),
			Name:     strings.TrimSpace(n.Name),
			NameEn:   strings.TrimSpace(n.NameEn),
			Children: children,
		})
	}
	if len(cats) == 0 {
		return defaultOfficialRHCategories, nil
	}

	rhCategoryCacheMu.Lock()
	rhCategoryCache = cats
	rhCategoryAt = time.Now()
	rhCategoryCacheMu.Unlock()
	return cats, nil
}

func (s *RunningHubService) resolveOfficialCategoryFromTags(ctx context.Context, tags []rhOfficialTag) (category string, subCategory string) {
	if len(tags) == 0 {
		return "图片生成", ""
	}
	cats, _ := s.ListOfficialCategories(ctx, false)
	childToParent := make(map[string]string, 256)
	childName := make(map[string]string, 256)
	parentByID := make(map[string]string, len(cats))
	for _, c := range cats {
		parentByID[c.ID] = c.Name
		for _, ch := range c.Children {
			childToParent[ch.ID] = c.Name
			childName[ch.ID] = ch.Name
		}
	}
	for _, t := range tags {
		tid := strings.TrimSpace(t.ID)
		if p, ok := childToParent[tid]; ok {
			return p, childName[tid]
		}
		if p, ok := parentByID[tid]; ok {
			return p, strings.TrimSpace(t.Name)
		}
	}
	return strings.TrimSpace(tags[0].Name), ""
}

func (r rhWebappListRecord) coverAndPreview() (coverURL, previewVideoURL string) {
	for _, c := range r.Covers {
		if isRHVideoURL(c.URL) && previewVideoURL == "" {
			previewVideoURL = c.URL
		}
		if coverURL == "" {
			if u := toStaticRHCoverURL(c.ThumbnailURI); u != "" {
				coverURL = u
			} else if u := toStaticRHCoverURL(c.URL); u != "" {
				coverURL = u
			}
		}
	}
	if coverURL == "" && r.Preview != nil {
		if u := toStaticRHCoverURL(r.Preview.ThumbnailURI); u != "" {
			coverURL = u
		} else {
			coverURL = toStaticRHCoverURL(r.Preview.URL)
		}
	}
	return coverURL, previewVideoURL
}

func normalizeRHSort(raw string) string {
	switch strings.ToUpper(strings.TrimSpace(raw)) {
	case "HOTTEST", "REPUTATION", "NEWEST", "RECOMMEND":
		return strings.ToUpper(strings.TrimSpace(raw))
	default:
		return "RECOMMEND"
	}
}

func (s *RunningHubService) resolveFilterTagIDs(cats []RunningHubCategory, category, subCategory string) []string {
	sub := strings.TrimSpace(subCategory)
	if sub != "" && sub != "all" {
		return []string{sub}
	}
	cat := strings.TrimSpace(category)
	if cat == "" || cat == "all" || cat == "featured" {
		return nil
	}
	for _, c := range cats {
		if c.ID == cat || strings.EqualFold(c.Name, cat) || strings.EqualFold(c.NameEn, cat) {
			ids := make([]string, 0, len(c.Children)+1)
			for _, ch := range c.Children {
				ids = append(ids, ch.ID)
			}
			if len(ids) == 0 {
				ids = append(ids, c.ID)
			}
			return ids
		}
	}
	for _, c := range cats {
		for _, ch := range c.Children {
			if ch.ID == cat || strings.EqualFold(ch.Name, cat) {
				return []string{ch.ID}
			}
		}
	}
	return nil
}

// BrowseOfficialCatalog returns a paginated, category-filtered view of RunningHub's official AI Apps plaza.
func (s *RunningHubService) BrowseOfficialCatalog(ctx context.Context, userID int64, q RunningHubCatalogQuery) (RunningHubCatalogPage, error) {
	page := q.Page
	if page < 1 {
		page = 1
	}
	pageSize := q.PageSize
	if pageSize <= 0 {
		pageSize = 36
	}
	if pageSize > 60 {
		pageSize = 60
	}
	cats, _ := s.ListOfficialCategories(ctx, q.Refresh)
	sortMode := normalizeRHSort(q.Sort)
	search := strings.TrimSpace(q.Search)
	catFilter := strings.TrimSpace(q.Category)

	localByWebapp := map[string]RunningHubUserApp{}
	if s.db != nil && userID > 0 {
		if localApps, err := s.ListUserApps(ctx, userID); err == nil {
			for _, la := range localApps {
				localByWebapp[la.ID] = la
			}
		}
	}

	toUserApp := func(rec rhWebappListRecord, featured bool) RunningHubUserApp {
		catName, subName := s.resolveOfficialCategoryFromTags(ctx, rec.Tags)
		coverURL, previewVideo := rec.coverAndPreview()
		tagNames := make([]string, 0, len(rec.Tags))
		for _, t := range rec.Tags {
			if tn := strings.TrimSpace(t.Name); tn != "" {
				tagNames = append(tagNames, tn)
			}
		}
		var useCnt, likeCnt int64
		if rec.StatisticsInfo != nil {
			useCnt, _ = strconv.ParseInt(strings.TrimSpace(rec.StatisticsInfo.UseCount), 10, 64)
			likeCnt, _ = strconv.ParseInt(strings.TrimSpace(rec.StatisticsInfo.LikeCount), 10, 64)
		}
		ownerName := ""
		if rec.Owner != nil {
			ownerName = strings.TrimSpace(rec.Owner.Name)
		}
		desc := cleanRHDescription(rec.Intro)
		if existing, ok := localByWebapp[rec.ID]; ok {
			if existing.Category == "" || existing.Category == "general" {
				existing.Category = catName
			}
			if existing.SubCategory == "" {
				existing.SubCategory = subName
			}
			existing.Tags = tagNames
			existing.UseCount = useCnt
			existing.LikeCount = likeCnt
			existing.OwnerName = ownerName
			existing.Featured = featured || rec.CarefullyChosen
			if existing.CoverURL == "" {
				existing.CoverURL = coverURL
			}
			if existing.ExampleMedia.PreviewVideoURL == "" && previewVideo != "" {
				existing.ExampleMedia.PreviewVideoURL = previewVideo
			}
			if existing.Description == "" {
				existing.Description = desc
			}
			return existing
		}
		return RunningHubUserApp{
			ID:          rec.ID,
			Name:        strings.TrimSpace(rec.Name),
			Description: desc,
			CoverURL:    coverURL,
			Category:    catName,
			SubCategory: subName,
			Tags:        tagNames,
			UseCount:    useCnt,
			LikeCount:   likeCnt,
			OwnerName:   ownerName,
			Featured:    featured || rec.CarefullyChosen || strings.EqualFold(rec.Labels, "RECOMMEND"),
			FormSchema:  RHFormSchema{Version: 1, Fields: []RHFormField{}},
			ExampleMedia: RHExampleMedia{
				CoverURL:        coverURL,
				PreviewVideoURL: previewVideo,
			},
			EstimatedPoints:   25,
			HoldFactor:        1.2,
			AvgRunningSeconds: 90,
		}
	}

	// Special "featured" tab: combine carefullyChosenList + customMadeWebappList.
	if strings.EqualFold(catFilter, "featured") {
		records := s.fetchFeaturedOfficialRecords(ctx)
		items := make([]RunningHubUserApp, 0, len(records))
		seen := map[string]bool{}
		lowerQ := strings.ToLower(search)
		for _, r := range records {
			if r.ID == "" || seen[r.ID] {
				continue
			}
			seen[r.ID] = true
			app := toUserApp(r, true)
			if lowerQ != "" && !strings.Contains(strings.ToLower(app.Name+" "+app.Description+" "+app.Category), lowerQ) {
				continue
			}
			items = append(items, app)
		}
		return RunningHubCatalogPage{
			Items:      items,
			Categories: cats,
			Total:      int64(len(items)),
			Page:       1,
			PageSize:   len(items),
			HasMore:    false,
		}, nil
	}

	tagIDs := s.resolveFilterTagIDs(cats, catFilter, q.SubCategory)
	body := map[string]any{
		"current": page,
		"size":    pageSize,
		"sort":    sortMode,
	}
	if search != "" {
		body["search"] = search
	}
	if len(tagIDs) > 0 {
		body["tags"] = tagIDs
	}

	env, err := s.publicPost(ctx, "/api/webapp/list", body)
	if err != nil {
		return RunningHubCatalogPage{}, err
	}
	var listData rhWebappListData
	if err := json.Unmarshal(env.Data, &listData); err != nil {
		return RunningHubCatalogPage{}, fmt.Errorf("parse webapp/list: %w", err)
	}

	items := make([]RunningHubUserApp, 0, len(listData.Records)+16)
	seen := map[string]bool{}

	// Prepend featured official apps on page 1 when browsing "all" in RECOMMEND mode with no search.
	if page == 1 && (catFilter == "" || catFilter == "all") && q.SubCategory == "" && search == "" && sortMode == "RECOMMEND" {
		for _, r := range s.fetchFeaturedOfficialRecords(ctx) {
			if r.ID == "" || seen[r.ID] {
				continue
			}
			seen[r.ID] = true
			items = append(items, toUserApp(r, true))
		}
	}

	for _, r := range listData.Records {
		if r.ID == "" || seen[r.ID] {
			continue
		}
		seen[r.ID] = true
		items = append(items, toUserApp(r, false))
	}

	total := int64(listData.Total)
	if total < int64(len(items)) {
		total = int64(len(items))
	}
	hasMore := int(listData.Pages) > page
	return RunningHubCatalogPage{
		Items:      items,
		Categories: cats,
		Total:      total,
		Page:       page,
		PageSize:   pageSize,
		HasMore:    hasMore,
	}, nil
}

func (s *RunningHubService) fetchFeaturedOfficialRecords(ctx context.Context) []rhWebappListRecord {
	cctx, cancel := context.WithTimeout(ctx, 8*time.Second)
	defer cancel()
	type res struct{ items []rhWebappListRecord }
	ch1 := make(chan res, 1)
	ch2 := make(chan res, 1)
	go func() {
		var out []rhWebappListRecord
		if env, err := s.publicPost(cctx, "/api/webapp/carefullyChosenList", map[string]any{}); err == nil {
			_ = json.Unmarshal(env.Data, &out)
		}
		ch1 <- res{out}
	}()
	go func() {
		var out []rhWebappListRecord
		if env, err := s.publicPost(cctx, "/api/webapp/customMadeWebappList", map[string]any{}); err == nil {
			_ = json.Unmarshal(env.Data, &out)
		}
		ch2 <- res{out}
	}()
	r1 := <-ch1
	r2 := <-ch2
	combined := make([]rhWebappListRecord, 0, len(r1.items)+len(r2.items))
	combined = append(combined, r1.items...)
	combined = append(combined, r2.items...)
	return combined
}

// parseRHNodeFieldData extracts select options and numeric min/max/step from RunningHub's fieldData JSON string.
func parseRHNodeFieldData(rawFT string, fieldDataRaw any) (options []RHFormSelectOption, min, max, step *float64, isUpload bool) {
	s, ok := fieldDataRaw.(string)
	if !ok || strings.TrimSpace(s) == "" {
		return nil, nil, nil, nil, false
	}
	ftUpper := strings.ToUpper(strings.TrimSpace(rawFT))

	// Case 1: SWITCH fieldData is [{"name":"input1","index":1,"description":"图像比例 1:1"}, ...]
	if ftUpper == "SWITCH" {
		var switchItems []map[string]any
		if json.Unmarshal([]byte(s), &switchItems) == nil && len(switchItems) > 0 {
			for _, it := range switchItems {
				val := strings.TrimSpace(fmt.Sprint(it["index"]))
				if val == "" || val == "<nil>" {
					val = strings.TrimSpace(fmt.Sprint(it["fastIndex"]))
				}
				if val == "" || val == "<nil>" {
					val = strings.TrimSpace(fmt.Sprint(it["name"]))
				}
				if val == "" || val == "<nil>" {
					continue
				}
				lbl, _ := it["description"].(string)
				if strings.TrimSpace(lbl) == "" {
					lbl, _ = it["name"].(string)
				}
				options = append(options, RHFormSelectOption{
					Value: val,
					Label: strings.TrimSpace(lbl),
				})
			}
			return options, nil, nil, nil, false
		}
	}

	// Case 2: ComfyUI tuple ["INT", {"min":1,"max":15,"step":1}] or [["480p","720p"], {"default":"720p"}]
	var tuple []any
	if json.Unmarshal([]byte(s), &tuple) != nil || len(tuple) == 0 {
		return nil, nil, nil, nil, false
	}
	if len(tuple) >= 2 {
		if meta, ok := tuple[1].(map[string]any); ok {
			if b, _ := meta["image_upload"].(bool); b {
				isUpload = true
			}
			if b, _ := meta["audio_upload"].(bool); b {
				isUpload = true
			}
			if b, _ := meta["video_upload"].(bool); b {
				isUpload = true
			}
			if opts, ok := meta["options"].([]any); ok && !isUpload {
				for _, o := range opts {
					vs := strings.TrimSpace(fmt.Sprint(o))
					if vs != "" && vs != "None" && vs != "keep_this_dic" {
						options = append(options, RHFormSelectOption{Value: vs, Label: vs})
					}
				}
			}
			clampBound := func(v *float64) *float64 {
				if v == nil || math.Abs(*v) > 1_000_000 {
					return nil
				}
				return v
			}
			min = clampBound(rhNumber(meta["min"]))
			max = clampBound(rhNumber(meta["max"]))
			if st := rhNumber(meta["step"]); st != nil && *st > 0 && *st <= 10_000 {
				step = st
			}
		}
	}
	if arr, ok := tuple[0].([]any); ok && !isUpload {
		for _, o := range arr {
			vs := strings.TrimSpace(fmt.Sprint(o))
			if vs != "" && vs != "keep_this_dic" {
				options = append(options, RHFormSelectOption{Value: vs, Label: vs})
			}
		}
	}
	return options, min, max, step, isUpload
}

// generateOfficialFormAndFixed builds a rich user-facing form_schema from official webapp inputNodes.
// WebApp authors on RunningHub explicitly curate inputNodes as the public WebApp form (uploads, prompts,
// aspect-ratio/style switches, and duration controls), while keeping dangerous raw resolution multipliers bounded.
func generateOfficialFormAndFixed(nodes []rhNode, category string) (RHFormSchema, []RunningHubNodeOverride) {
	outKind := "video"
	catLower := strings.ToLower(category)
	if strings.Contains(catLower, "图") || strings.Contains(catLower, "海报") || strings.Contains(catLower, "摄影") || strings.Contains(catLower, "电商") || strings.Contains(catLower, "二次元") || strings.Contains(catLower, "设计") || strings.Contains(catLower, "画作") {
		outKind = "image"
	} else if strings.Contains(catLower, "音频") || strings.Contains(catLower, "voice") || strings.Contains(catLower, "audio") {
		outKind = "audio"
	}

	schema := RHFormSchema{
		Version: 1,
		Fields:  []RHFormField{},
		Output:  &RHFormOutput{Kind: outKind},
	}
	fixed := []RunningHubNodeOverride{}
	usedKeys := map[string]bool{}

	for _, n := range nodes {
		nodeID := strings.TrimSpace(fmt.Sprint(n["nodeId"]))
		fieldName := strings.TrimSpace(fmt.Sprint(n["fieldName"]))
		if nodeID == "" || fieldName == "" || nodeID == "<nil>" || fieldName == "<nil>" {
			continue
		}
		rawFT, _ := n["fieldType"].(string)
		ftUpper := strings.ToUpper(strings.TrimSpace(rawFT))
		mappedType := normalizeRHFieldType(rawFT)
		if ftUpper == "SWITCH" {
			mappedType = "select"
		}

		options, minVal, maxVal, stepVal, uploadFlag := parseRHNodeFieldData(rawFT, n["fieldData"])
		if uploadFlag && mappedType == "select" {
			switch {
			case strings.Contains(strings.ToLower(fieldName), "audio"):
				mappedType = "audio"
			case strings.Contains(strings.ToLower(fieldName), "video"):
				mappedType = "video"
			default:
				mappedType = "image"
			}
		}

		label := ""
		for _, k := range []string{"descriptionCn", "description", "nodeName", "fieldName"} {
			if s, _ := n[k].(string); strings.TrimSpace(s) != "" {
				label = strings.TrimSpace(s)
				break
			}
		}
		if label == "" {
			label = fieldName
		}

		// Fix unbounded raw pixel edge parameters (e.g. "最长边尺寸" with no safe upper bound) on server side.
		if mappedType == "number" && maxVal == nil && (strings.Contains(label, "最长边") || strings.Contains(label, "分辨率")) {
			fixed = append(fixed, RunningHubNodeOverride{
				NodeID:     nodeID,
				FieldName:  fieldName,
				FieldValue: n["fieldValue"],
			})
			continue
		}

		baseKey := sanitizeFormKey(fieldName)
		if mappedType == "image" || mappedType == "audio" || mappedType == "video" {
			baseKey = sanitizeFormKey(mappedType)
		}
		key := baseKey
		if usedKeys[key] {
			key = fmt.Sprintf("%s_%s", baseKey, sanitizeFormKey(nodeID))
		}
		for seq := 2; usedKeys[key]; seq++ {
			key = fmt.Sprintf("%s_%s_%d", baseKey, sanitizeFormKey(nodeID), seq)
		}
		usedKeys[key] = true

		field := RHFormField{
			Key:     key,
			Node:    nodeID,
			Field:   fieldName,
			Type:    mappedType,
			Label:   label,
			Default: n["fieldValue"],
		}
		switch mappedType {
		case "image":
			field.Required = true
			field.Default = nil
			field.Limits = &RHFormFieldLimits{MaxBytes: 20 << 20}
		case "audio":
			field.Required = true
			field.Default = nil
			field.Limits = &RHFormFieldLimits{MaxBytes: 50 << 20, MaxSeconds: 50}
		case "video":
			field.Required = true
			field.Default = nil
			field.Limits = &RHFormFieldLimits{MaxBytes: 200 << 20}
		case "select":
			if len(options) == 0 && n["fieldValue"] != nil {
				vs := strings.TrimSpace(fmt.Sprint(n["fieldValue"]))
				if vs != "" {
					options = []RHFormSelectOption{{Value: vs, Label: vs}}
				}
			}
			field.Options = options
			field.Required = len(options) > 0
		case "number":
			field.Min = minVal
			field.Max = maxVal
			field.Step = stepVal
		case "text":
			defStr := strings.TrimSpace(fmt.Sprint(n["fieldValue"]))
			field.Required = defStr == ""
			field.Limits = &RHFormFieldLimits{MaxLength: 4000}
		}
		schema.Fields = append(schema.Fields, field)
	}
	return schema, fixed
}

// ensureOfficialWorkflow auto-onboards an official RunningHub webappId into runninghub_workflows on demand.
func (s *RunningHubService) ensureOfficialWorkflow(ctx context.Context, webappID string) (RunningHubWorkflow, error) {
	if s == nil || s.db == nil {
		return RunningHubWorkflow{}, ErrRunningHubNoDB
	}
	if !isNumericRHWebappID(webappID) {
		return RunningHubWorkflow{}, ErrRunningHubNotFound
	}
	return s.upsertOfficialWorkflowByID(ctx, webappID, "", true, 100)
}

func (s *RunningHubService) upsertOfficialWorkflowByID(
	ctx context.Context,
	webappID string,
	categoryOverride string,
	autoEnable bool,
	sortOrder int,
) (RunningHubWorkflow, error) {
	key := ""
	if acc, err := s.anyAccount(ctx); err == nil {
		key = acc.APIKey
	}

	detail, err := s.fetchAppDetail(ctx, key, webappID)
	if err != nil || strings.TrimSpace(detail.Name) == "" {
		if err != nil {
			return RunningHubWorkflow{}, err
		}
		return RunningHubWorkflow{}, ErrRunningHubNotFound
	}

	nodes := detail.InputNodes
	instType := strings.TrimSpace(detail.InstanceType)
	if key != "" {
		if demo, derr := s.fetchAppDemo(ctx, key, webappID); derr == nil && len(demo.NodeInfoList) > 0 {
			// Merge fieldData from detail.InputNodes into demo.NodeInfoList so options/bounds are preserved!
			fieldDataByKey := map[string]any{}
			descCnByKey := map[string]any{}
			for _, inNode := range detail.InputNodes {
				nk := rhNodeKey(inNode)
				if fd, ok := inNode["fieldData"]; ok {
					fieldDataByKey[nk] = fd
				}
				if dc, ok := inNode["descriptionCn"]; ok {
					descCnByKey[nk] = dc
				}
			}
			for i := range demo.NodeInfoList {
				nk := rhNodeKey(demo.NodeInfoList[i])
				if fd, ok := fieldDataByKey[nk]; ok && demo.NodeInfoList[i]["fieldData"] == nil {
					demo.NodeInfoList[i]["fieldData"] = fd
				}
				if dc, ok := descCnByKey[nk]; ok && demo.NodeInfoList[i]["descriptionCn"] == nil {
					demo.NodeInfoList[i]["descriptionCn"] = dc
				}
			}
			nodes = demo.NodeInfoList
			if instType == "" {
				instType = demo.instanceTypeFromCurl()
			}
		}
	}
	if nodes == nil {
		nodes = []rhNode{}
	}
	if instType == "" {
		instType = rhDefaultInstance
	}

	category := strings.TrimSpace(categoryOverride)
	if category == "" {
		category, _ = s.resolveOfficialCategoryFromTags(ctx, detail.Tags)
	}
	avgSec := int(detail.AvgRunningSeconds)
	estRH := rhEstimateCoins(avgSec, instType)
	if estRH <= 0 {
		estRH = 25
	}
	coverURL := detail.coverURL()
	exMedia := RHExampleMedia{
		CoverURL:        coverURL,
		PreviewVideoURL: detail.previewVideoURL(),
	}
	formSchema, fixedNodes := generateOfficialFormAndFixed(nodes, category)
	upstreamHash := computeRHUpstreamHash(nodes)
	status := RHWorkflowStatusDraft
	if autoEnable {
		status = RHWorkflowStatusEnabled
	}
	desc := cleanRHDescription(detail.Description)

	w, err := scanRHWorkflow(s.db.QueryRowContext(ctx,
		`INSERT INTO runninghub_workflows
		   (webapp_id, name, description, cover_url, instance_type, estimated_rh, hold_factor, avg_running_seconds,
		    node_info_list, form_schema, fixed_nodes, upstream_hash, status, enabled, sort_order, example_media, category)
		 VALUES($1,$2,$3,$4,$5,$6,1.2,$7,$8::jsonb,$9::jsonb,$10::jsonb,$11,$12,$13,$14,$15::jsonb,$16)
		 ON CONFLICT (webapp_id) DO UPDATE SET
		    name                = EXCLUDED.name,
		    description         = CASE WHEN runninghub_workflows.description = '' THEN EXCLUDED.description ELSE runninghub_workflows.description END,
		    cover_url           = CASE WHEN EXCLUDED.cover_url <> '' THEN EXCLUDED.cover_url ELSE runninghub_workflows.cover_url END,
		    avg_running_seconds = CASE WHEN EXCLUDED.avg_running_seconds > 0 THEN EXCLUDED.avg_running_seconds ELSE runninghub_workflows.avg_running_seconds END,
		    category            = CASE WHEN runninghub_workflows.category = '' THEN EXCLUDED.category ELSE runninghub_workflows.category END,
		    example_media       = EXCLUDED.example_media,
		    updated_at          = NOW()
		 RETURNING `+rhWorkflowCols,
		webappID, strings.TrimSpace(detail.Name), desc, coverURL, instType, estRH, avgSec,
		string(mustRHJSON(nodes)), string(mustRHJSON(formSchema)), string(mustRHJSON(fixedNodes)),
		upstreamHash, status, autoEnable, sortOrder, string(mustRHJSON(exMedia)), category))
	if err != nil {
		return w, err
	}
	list := []RunningHubWorkflow{w}
	s.hydrateWorkflowGroupIDs(ctx, list)
	return list[0], nil
}

// SyncOfficialWorkflows batch-pulls official RunningHub AI Apps across categories into runninghub_workflows.
func (s *RunningHubService) SyncOfficialWorkflows(ctx context.Context, req RunningHubSyncOfficialRequest) (RunningHubSyncOfficialResult, error) {
	if s.db == nil {
		return RunningHubSyncOfficialResult{}, ErrRunningHubNoDB
	}
	autoEnable := true
	if req.AutoEnable != nil {
		autoEnable = *req.AutoEnable
	}
	limit := req.Limit
	if limit <= 0 {
		limit = 60
	}
	if limit > 200 {
		limit = 200
	}
	perCat := req.PerCat
	if perCat <= 0 {
		perCat = 4
	}

	existingWfs, _ := s.ListWorkflows(ctx, false)
	existingMap := make(map[string]bool, len(existingWfs))
	for _, w := range existingWfs {
		existingMap[w.WebappID] = true
	}

	type candidate struct {
		id       string
		category string
	}
	candidates := make([]candidate, 0, limit)
	seen := map[string]bool{}
	addCandidate := func(id, cat string) {
		id = strings.TrimSpace(id)
		if id == "" || seen[id] || len(candidates) >= limit {
			return
		}
		seen[id] = true
		candidates = append(candidates, candidate{id: id, category: cat})
	}

	cats, _ := s.ListOfficialCategories(ctx, false)
	if strings.TrimSpace(req.Category) != "" && req.Category != "all" {
		if strings.EqualFold(req.Category, "featured") {
			for _, r := range s.fetchFeaturedOfficialRecords(ctx) {
				cat, _ := s.resolveOfficialCategoryFromTags(ctx, r.Tags)
				addCandidate(r.ID, cat)
			}
		} else {
			tagIDs := s.resolveFilterTagIDs(cats, req.Category, "")
			catLabel := req.Category
			for _, c := range cats {
				if c.ID == req.Category || c.Name == req.Category {
					catLabel = c.Name
					break
				}
			}
			env, err := s.publicPost(ctx, "/api/webapp/list", map[string]any{
				"current": 1,
				"size":    limit,
				"sort":    "RECOMMEND",
				"tags":    tagIDs,
			})
			if err == nil {
				var ld rhWebappListData
				if json.Unmarshal(env.Data, &ld) == nil {
					for _, r := range ld.Records {
						addCandidate(r.ID, catLabel)
					}
				}
			}
		}
	} else {
		for _, r := range s.fetchFeaturedOfficialRecords(ctx) {
			cat, _ := s.resolveOfficialCategoryFromTags(ctx, r.Tags)
			addCandidate(r.ID, cat)
		}
		for _, c := range cats {
			if len(candidates) >= limit {
				break
			}
			tagIDs := s.resolveFilterTagIDs(cats, c.ID, "")
			if len(tagIDs) == 0 {
				continue
			}
			env, err := s.publicPost(ctx, "/api/webapp/list", map[string]any{
				"current": 1,
				"size":    perCat,
				"sort":    "RECOMMEND",
				"tags":    tagIDs,
			})
			if err != nil {
				continue
			}
			var ld rhWebappListData
			if json.Unmarshal(env.Data, &ld) == nil {
				for _, r := range ld.Records {
					addCandidate(r.ID, c.Name)
				}
			}
		}
	}

	var out RunningHubSyncOfficialResult
	for idx, cand := range candidates {
		wasExisting := existingMap[cand.id]
		if _, err := s.upsertOfficialWorkflowByID(ctx, cand.id, cand.category, autoEnable, idx+1); err != nil {
			out.FailedCount++
			continue
		}
		out.SyncedCount++
		if wasExisting {
			out.UpdatedCount++
		} else {
			out.CreatedCount++
		}
	}
	return out, nil
}
