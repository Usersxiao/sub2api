package service

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"sort"
	"strconv"
	"strings"

	"github.com/google/uuid"
)

// RHFormSchema defines the user-facing form fields exposed for an AI app (§3.4).
type RHFormSchema struct {
	Version int           `json:"version"`
	Fields  []RHFormField `json:"fields"`
	Output  *RHFormOutput `json:"output,omitempty"`
}

type RHFormOutput struct {
	Kind      string `json:"kind"`                // "video" | "image" | "audio"
	Watermark string `json:"watermark,omitempty"` // optional badge position, default "bottom_right"
}

type RHFormSelectOption struct {
	Value string `json:"value"`
	Label string `json:"label"`
}

type RHFormFieldLimits struct {
	MaxBytes   int64   `json:"maxBytes,omitempty"`
	MaxSeconds float64 `json:"maxSeconds,omitempty"`
	MinEdge    int     `json:"minEdge,omitempty"`
	MaxEdge    int     `json:"maxEdge,omitempty"`
	MaxLength  int     `json:"maxLength,omitempty"`
}

type RHFormField struct {
	Key         string               `json:"key"`
	Node        string               `json:"node"`
	Field       string               `json:"field"`
	Type        string               `json:"type"` // image | audio | video | text | number | select
	Label       string               `json:"label"`
	Description string               `json:"description,omitempty"`
	Required    bool                 `json:"required,omitempty"`
	Default     any                  `json:"default,omitempty"`
	Min         *float64             `json:"min,omitempty"`
	Max         *float64             `json:"max,omitempty"`
	Step        *float64             `json:"step,omitempty"`
	Options     []RHFormSelectOption `json:"options,omitempty"`
	Limits      *RHFormFieldLimits   `json:"limits,omitempty"`
}

type RHWorkflowLimits struct {
	MaxAudioSeconds float64 `json:"maxAudioSeconds,omitempty"`
	MaxVideoSeconds float64 `json:"maxVideoSeconds,omitempty"`
	MaxResolution   int     `json:"maxResolution,omitempty"`
	MaxFileBytes    int64   `json:"maxFileBytes,omitempty"`
}

type RHWorkflowStats struct {
	SampleCount         int     `json:"sampleCount,omitempty"`
	CostTimeP50         float64 `json:"costTimeP50,omitempty"`
	CostTimeP90         float64 `json:"costTimeP90,omitempty"`
	PointsP50           float64 `json:"pointsP50,omitempty"`
	PointsP90           float64 `json:"pointsP90,omitempty"`
	PointsPerInputSecP50 float64 `json:"pointsPerInputSecP50,omitempty"`
	PointsPerInputSecP90 float64 `json:"pointsPerInputSecP90,omitempty"`
	CostSecPerInputSecP50 float64 `json:"costSecPerInputSecP50,omitempty"`
}

type RHExampleMedia struct {
	CoverURL        string `json:"coverUrl,omitempty"`
	PreviewVideoURL string `json:"previewVideoUrl,omitempty"`
	SampleImageURL  string `json:"sampleImageUrl,omitempty"`
	SampleAudioURL  string `json:"sampleAudioUrl,omitempty"`
}

// RunningHubWorkflow is a webapp the admin has added to the catalog.
type RunningHubWorkflow struct {
	ID                int64                    `json:"id"`
	WebappID          string                   `json:"webapp_id"`
	Name              string                   `json:"name"`
	Description       string                   `json:"description"`
	CoverURL          string                   `json:"cover_url"`
	InstanceType      string                   `json:"instance_type"`
	EstimatedRH       float64                  `json:"estimated_rh"`
	HoldFactor        float64                  `json:"hold_factor"`
	AvgRunningSeconds int                      `json:"avg_running_seconds"`
	NodeInfoList      []rhNode                 `json:"node_info_list"`
	FormSchema        RHFormSchema             `json:"form_schema"`
	FixedNodes        []RunningHubNodeOverride `json:"fixed_nodes"`
	UpstreamHash      string                   `json:"upstream_hash"`
	Status            string                   `json:"status"`
	HasAccessPassword bool                     `json:"has_access_password"`
	Limits            RHWorkflowLimits         `json:"limits"`
	Stats             RHWorkflowStats          `json:"stats"`
	ExampleMedia      RHExampleMedia           `json:"example_media"`
	Enabled           bool                     `json:"enabled"`
	SortOrder         int                      `json:"sort_order"`
	Category          string                   `json:"category"`
	GroupIDs          []int64                  `json:"group_ids"`

	accessPasswordEnc []byte
}

// RunningHubUserApp is the sanitized user-facing AI App DTO (§3.7, §4.1).
// Internal node_info_list, fixed_nodes, and upstream_hash are never sent to clients.
type RunningHubUserApp struct {
	ID                string           `json:"id"` // webapp_id
	CatalogID         int64            `json:"catalog_id"`
	Name              string           `json:"name"`
	Description       string           `json:"description"`
	CoverURL          string           `json:"cover_url"`
	Category          string           `json:"category"`
	SubCategory       string           `json:"sub_category,omitempty"`
	Tags              []string         `json:"tags,omitempty"`
	UseCount          int64            `json:"use_count,omitempty"`
	LikeCount         int64            `json:"like_count,omitempty"`
	OwnerName         string           `json:"owner_name,omitempty"`
	Featured          bool             `json:"featured,omitempty"`
	FormSchema        RHFormSchema     `json:"form_schema"`
	Limits            RHWorkflowLimits `json:"limits"`
	Stats             RHWorkflowStats  `json:"stats"`
	ExampleMedia      RHExampleMedia   `json:"example_media"`
	EstimatedPoints   float64          `json:"estimated_points"`
	HoldFactor        float64          `json:"hold_factor"`
	AvgRunningSeconds int              `json:"avg_running_seconds"`
}

func toRunningHubUserApp(w RunningHubWorkflow) RunningHubUserApp {
	est := w.EstimatedRH
	if w.Stats.PointsP50 > 0 {
		est = w.Stats.PointsP50
	}
	avg := w.AvgRunningSeconds
	if w.Stats.CostTimeP50 > 0 {
		avg = int(w.Stats.CostTimeP50 + 0.5)
	}
	return RunningHubUserApp{
		ID:                w.WebappID,
		CatalogID:         w.ID,
		Name:              w.Name,
		Description:       w.Description,
		CoverURL:          w.CoverURL,
		Category:          w.Category,
		FormSchema:        w.FormSchema,
		Limits:            w.Limits,
		Stats:             w.Stats,
		ExampleMedia:      w.ExampleMedia,
		EstimatedPoints:   est,
		HoldFactor:        w.HoldFactor,
		AvgRunningSeconds: avg,
	}
}

type RunningHubWorkflowCreate struct {
	WebappID       string  `json:"webapp_id"`
	Name           string  `json:"name"`
	Description    string  `json:"description"`
	InstanceType   string  `json:"instance_type"`
	EstimatedRH    float64 `json:"estimated_rh"`
	HoldFactor     float64 `json:"hold_factor"`
	Category       string  `json:"category"`
	AccessPassword string  `json:"access_password,omitempty"`
	GroupIDs       []int64 `json:"group_ids,omitempty"`
}

type RunningHubWorkflowUpdate struct {
	Name           *string                   `json:"name"`
	Description    *string                   `json:"description"`
	CoverURL       *string                   `json:"cover_url"`
	InstanceType   *string                   `json:"instance_type"`
	EstimatedRH    *float64                  `json:"estimated_rh"`
	HoldFactor     *float64                  `json:"hold_factor"`
	Enabled        *bool                     `json:"enabled"`
	Status         *string                   `json:"status"`
	SortOrder      *int                      `json:"sort_order"`
	NodeInfoList   *[]rhNode                 `json:"node_info_list"`
	FormSchema     *RHFormSchema             `json:"form_schema"`
	FixedNodes     *[]RunningHubNodeOverride `json:"fixed_nodes"`
	Limits         *RHWorkflowLimits         `json:"limits"`
	Stats          *RHWorkflowStats          `json:"stats"`
	ExampleMedia   *RHExampleMedia           `json:"example_media"`
	Category       *string                   `json:"category"`
	AccessPassword *string                   `json:"access_password,omitempty"`
	GroupIDs       *[]int64                  `json:"group_ids,omitempty"`
}

// RunningHubNodeOverride is a value for one node field.
type RunningHubNodeOverride struct {
	NodeID     string `json:"nodeId"`
	FieldName  string `json:"fieldName"`
	FieldValue any    `json:"fieldValue"`
}

const (
	RHWorkflowStatusDraft    = "draft"
	RHWorkflowStatusEnabled  = "enabled"
	RHWorkflowStatusDisabled = "disabled"
	RHWorkflowStatusBroken   = "broken"
)

const rhWorkflowCols = `id, webapp_id, name, description, cover_url, instance_type, estimated_rh, hold_factor, avg_running_seconds,
	node_info_list, form_schema, fixed_nodes, COALESCE(upstream_hash,''), COALESCE(status,'draft'), access_password_enc,
	limits, stats, example_media, enabled, sort_order, COALESCE(category,'')`

func scanRHWorkflow(row interface{ Scan(...any) error }) (RunningHubWorkflow, error) {
	var w RunningHubWorkflow
	var nodes, formBytes, fixedBytes, limitsBytes, statsBytes, exampleBytes []byte
	err := row.Scan(
		&w.ID, &w.WebappID, &w.Name, &w.Description, &w.CoverURL, &w.InstanceType,
		&w.EstimatedRH, &w.HoldFactor, &w.AvgRunningSeconds,
		&nodes, &formBytes, &fixedBytes, &w.UpstreamHash, &w.Status, &w.accessPasswordEnc,
		&limitsBytes, &statsBytes, &exampleBytes, &w.Enabled, &w.SortOrder, &w.Category,
	)
	if err != nil {
		return w, err
	}
	if err := json.Unmarshal(nodes, &w.NodeInfoList); err != nil || w.NodeInfoList == nil {
		w.NodeInfoList = []rhNode{}
	}
	if len(formBytes) > 0 {
		_ = json.Unmarshal(formBytes, &w.FormSchema)
	}
	if w.FormSchema.Version == 0 {
		w.FormSchema.Version = 1
	}
	if w.FormSchema.Fields == nil {
		w.FormSchema.Fields = []RHFormField{}
	}
	if len(fixedBytes) > 0 {
		_ = json.Unmarshal(fixedBytes, &w.FixedNodes)
	}
	if w.FixedNodes == nil {
		w.FixedNodes = []RunningHubNodeOverride{}
	}
	if len(limitsBytes) > 0 {
		_ = json.Unmarshal(limitsBytes, &w.Limits)
	}
	if len(statsBytes) > 0 {
		_ = json.Unmarshal(statsBytes, &w.Stats)
	}
	if len(exampleBytes) > 0 {
		_ = json.Unmarshal(exampleBytes, &w.ExampleMedia)
	}
	if w.HoldFactor <= 0 {
		w.HoldFactor = 1.2
	}
	if w.GroupIDs == nil {
		w.GroupIDs = []int64{}
	}
	w.HasAccessPassword = len(w.accessPasswordEnc) > 0
	return w, nil
}

func (s *RunningHubService) hydrateWorkflowGroupIDs(ctx context.Context, list []RunningHubWorkflow) {
	if s == nil || s.db == nil || len(list) == 0 {
		return
	}
	byID := make(map[int64]int, len(list))
	for i := range list {
		list[i].GroupIDs = []int64{}
		byID[list[i].ID] = i
	}
	rows, err := s.db.QueryContext(ctx, `SELECT app_id, group_id FROM runninghub_app_grants ORDER BY app_id, group_id`)
	if err != nil {
		return
	}
	defer rows.Close()
	for rows.Next() {
		var appID, gid int64
		if rows.Scan(&appID, &gid) == nil {
			if idx, ok := byID[appID]; ok {
				list[idx].GroupIDs = append(list[idx].GroupIDs, gid)
			}
		}
	}
}

func (s *RunningHubService) saveWorkflowGroupIDs(ctx context.Context, appID int64, groupIDs []int64) error {
	if s.db == nil {
		return ErrRunningHubNoDB
	}
	if _, err := s.db.ExecContext(ctx, `DELETE FROM runninghub_app_grants WHERE app_id = $1`, appID); err != nil {
		return err
	}
	seen := map[int64]bool{}
	for _, gid := range groupIDs {
		if gid <= 0 || seen[gid] {
			continue
		}
		seen[gid] = true
		if _, err := s.db.ExecContext(ctx,
			`INSERT INTO runninghub_app_grants(app_id, group_id) VALUES($1, $2) ON CONFLICT DO NOTHING`,
			appID, gid); err != nil {
			return err
		}
	}
	return nil
}

func (s *RunningHubService) userAuthorizedForWorkflow(ctx context.Context, userID int64, w RunningHubWorkflow) bool {
	if len(w.GroupIDs) == 0 {
		return true
	}
	uGroups := s.userGroupIDs(ctx, userID)
	for _, g := range w.GroupIDs {
		for _, ug := range uGroups {
			if g == ug {
				return true
			}
		}
	}
	return false
}

func (s *RunningHubService) decryptWorkflowPassword(w RunningHubWorkflow) (string, error) {
	if len(w.accessPasswordEnc) == 0 {
		return "", nil
	}
	if s.cipher == nil {
		return "", errRHCipherKeyInvalid
	}
	return s.cipher.Decrypt(w.accessPasswordEnc)
}

func (s *RunningHubService) ListWorkflows(ctx context.Context, onlyEnabled bool) ([]RunningHubWorkflow, error) {
	if s.db == nil {
		return nil, ErrRunningHubNoDB
	}
	q := `SELECT ` + rhWorkflowCols + ` FROM runninghub_workflows`
	if onlyEnabled {
		q += ` WHERE enabled AND status = 'enabled'`
	}
	rows, err := s.db.QueryContext(ctx, q+` ORDER BY sort_order, id`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := []RunningHubWorkflow{}
	for rows.Next() {
		w, err := scanRHWorkflow(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, w)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	s.hydrateWorkflowGroupIDs(ctx, out)
	return out, nil
}

func (s *RunningHubService) ListUserApps(ctx context.Context, userID int64) ([]RunningHubUserApp, error) {
	wfs, err := s.ListWorkflows(ctx, true)
	if err != nil {
		return nil, err
	}
	out := make([]RunningHubUserApp, 0, len(wfs))
	for _, w := range wfs {
		if s.userAuthorizedForWorkflow(ctx, userID, w) {
			out = append(out, toRunningHubUserApp(w))
		}
	}
	return out, nil
}

func (s *RunningHubService) GetUserApp(ctx context.Context, userID int64, webappID string) (RunningHubUserApp, error) {
	w, err := s.getEnabledWorkflowByWebappID(ctx, webappID)
	if err != nil {
		return RunningHubUserApp{}, err
	}
	if !s.userAuthorizedForWorkflow(ctx, userID, w) {
		return RunningHubUserApp{}, ErrRunningHubAppUnavailable
	}
	return toRunningHubUserApp(w), nil
}

func (s *RunningHubService) getEnabledWorkflowByWebappID(ctx context.Context, webappID string) (RunningHubWorkflow, error) {
	if s.db == nil {
		return RunningHubWorkflow{}, ErrRunningHubNoDB
	}
	trimmed := strings.TrimSpace(webappID)
	w, err := scanRHWorkflow(s.db.QueryRowContext(ctx,
		`SELECT `+rhWorkflowCols+` FROM runninghub_workflows WHERE webapp_id = $1`, trimmed))
	if errors.Is(err, sql.ErrNoRows) {
		if onboarded, oerr := s.ensureOfficialWorkflow(ctx, trimmed); oerr == nil {
			return onboarded, nil
		}
		return w, ErrRunningHubNotFound
	}
	if err != nil {
		return w, err
	}
	if !w.Enabled || w.Status != RHWorkflowStatusEnabled {
		return w, ErrRunningHubAppUnavailable
	}
	list := []RunningHubWorkflow{w}
	s.hydrateWorkflowGroupIDs(ctx, list)
	return list[0], nil
}

func (s *RunningHubService) GetWorkflow(ctx context.Context, id int64) (RunningHubWorkflow, error) {
	if s.db == nil {
		return RunningHubWorkflow{}, ErrRunningHubNoDB
	}
	w, err := scanRHWorkflow(s.db.QueryRowContext(ctx,
		`SELECT `+rhWorkflowCols+` FROM runninghub_workflows WHERE id=$1`, id))
	if errors.Is(err, sql.ErrNoRows) {
		return w, ErrRunningHubNotFound
	}
	if err != nil {
		return w, err
	}
	list := []RunningHubWorkflow{w}
	s.hydrateWorkflowGroupIDs(ctx, list)
	return list[0], nil
}

// rhPointsPerSecond is RunningHub's published per-second point rate for consumer
// member keys (§2.2). Used as fallback estimate before stats are recorded.
var rhPointsPerSecond = map[string]float64{
	"lite":     0.03,
	"default":  0.17,
	"standard": 0.17,
	"plus":     0.23,
	"ultra":    0.45,
}

const rhDefaultInstance = "standard"

func rhEstimateCoins(avgSeconds int, instanceType string) float64 {
	if avgSeconds <= 0 {
		return 0
	}
	tier := strings.ToLower(strings.TrimSpace(instanceType))
	rate, ok := rhPointsPerSecond[tier]
	if !ok {
		rate = rhPointsPerSecond[rhDefaultInstance]
	}
	return rhRound6(float64(avgSeconds) * rate)
}

func normalizeRHFieldType(raw string) string {
	ft := strings.ToUpper(strings.TrimSpace(raw))
	switch {
	case strings.Contains(ft, "IMAGE"):
		return "image"
	case strings.Contains(ft, "AUDIO"):
		return "audio"
	case strings.Contains(ft, "VIDEO"):
		return "video"
	case ft == "LIST" || ft == "COMBO" || ft == "SELECT":
		return "select"
	case ft == "INT" || ft == "INTEGER" || ft == "FLOAT" || ft == "NUMBER":
		return "number"
	default:
		return "text"
	}
}

func sanitizeFormKey(raw string) string {
	var b strings.Builder
	for _, r := range strings.ToLower(strings.TrimSpace(raw)) {
		if (r >= 'a' && r <= 'z') || (r >= '0' && r <= '9') || r == '_' {
			b.WriteRune(r)
		} else if r == '-' || r == ' ' || r == '.' {
			b.WriteByte('_')
		}
	}
	out := strings.Trim(b.String(), "_")
	if out == "" {
		return "field"
	}
	return out
}

// generateDraftFormAndFixed builds the initial draft form_schema and fixed_nodes
// from upstream apiCallDemo nodes (§3.2): upload fields are exposed by default;
// all non-upload fields are fixed on the server so clients cannot alter cost-bearing
// parameters like resolution unless an admin explicitly opens them.
func generateDraftFormAndFixed(nodes []rhNode) (RHFormSchema, []RunningHubNodeOverride) {
	schema := RHFormSchema{
		Version: 1,
		Fields:  []RHFormField{},
		Output:  &RHFormOutput{Kind: "video"},
	}
	fixed := []RunningHubNodeOverride{}
	usedKeys := map[string]bool{}

	for _, n := range nodes {
		nodeID := strings.TrimSpace(fmt.Sprint(n["nodeId"]))
		fieldName := strings.TrimSpace(fmt.Sprint(n["fieldName"]))
		if nodeID == "" || fieldName == "" {
			continue
		}
		rawFT, _ := n["fieldType"].(string)
		mappedType := normalizeRHFieldType(rawFT)

		label := ""
		for _, k := range []string{"description", "nodeName", "fieldName"} {
			if s, _ := n[k].(string); strings.TrimSpace(s) != "" {
				label = strings.TrimSpace(s)
				break
			}
		}
		if label == "" {
			label = fieldName
		}

		if mappedType == "image" || mappedType == "audio" || mappedType == "video" {
			baseKey := sanitizeFormKey(mappedType)
			key := baseKey
			if usedKeys[key] {
				key = fmt.Sprintf("%s_%s", baseKey, sanitizeFormKey(nodeID))
			}
			for seq := 2; usedKeys[key]; seq++ {
				key = fmt.Sprintf("%s_%s_%d", baseKey, sanitizeFormKey(nodeID), seq)
			}
			usedKeys[key] = true

			var limits *RHFormFieldLimits
			switch mappedType {
			case "image":
				limits = &RHFormFieldLimits{MaxBytes: 20 << 20}
			case "audio":
				limits = &RHFormFieldLimits{MaxBytes: 50 << 20, MaxSeconds: 50}
			case "video":
				limits = &RHFormFieldLimits{MaxBytes: 200 << 20}
			}

			schema.Fields = append(schema.Fields, RHFormField{
				Key:      key,
				Node:     nodeID,
				Field:    fieldName,
				Type:     mappedType,
				Label:    label,
				Required: true,
				Default:  n["fieldValue"],
				Limits:   limits,
			})
		} else {
			fixed = append(fixed, RunningHubNodeOverride{
				NodeID:     nodeID,
				FieldName:  fieldName,
				FieldValue: n["fieldValue"],
			})
		}
	}
	return schema, fixed
}

// computeRHUpstreamHash computes a canonical digest over (nodeId, fieldName, normalizedFieldType).
// Description-only edits upstream do not change the hash (§3.2).
func computeRHUpstreamHash(nodes []rhNode) string {
	entries := make([]string, 0, len(nodes))
	for _, n := range nodes {
		nodeID := strings.TrimSpace(fmt.Sprint(n["nodeId"]))
		fieldName := strings.TrimSpace(fmt.Sprint(n["fieldName"]))
		rawFT, _ := n["fieldType"].(string)
		entries = append(entries, nodeID+"\x00"+fieldName+"\x00"+normalizeRHFieldType(rawFT))
	}
	sort.Strings(entries)
	sum := sha256.Sum256([]byte(strings.Join(entries, "\n")))
	return hex.EncodeToString(sum[:16])
}

// checkWorkflowDrift checks whether fresh upstream nodes still satisfy every
// field referenced in form_schema and fixed_nodes with matching types (§3.2).
func checkWorkflowDrift(w RunningHubWorkflow, fresh []rhNode) (broken bool, reason string) {
	byKey := make(map[string]string, len(fresh))
	for _, n := range fresh {
		rawFT, _ := n["fieldType"].(string)
		byKey[rhNodeKey(n)] = normalizeRHFieldType(rawFT)
	}
	for _, f := range w.FormSchema.Fields {
		gotType, ok := byKey[f.Node+"\x00"+f.Field]
		if !ok {
			return true, fmt.Sprintf("open form field %s (%s/%s) missing upstream", f.Key, f.Node, f.Field)
		}
		if isUploadType(f.Type) != isUploadType(gotType) {
			return true, fmt.Sprintf("open form field %s (%s/%s) changed type to %s", f.Key, f.Node, f.Field, gotType)
		}
	}
	for _, fn := range w.FixedNodes {
		if _, ok := byKey[fn.NodeID+"\x00"+fn.FieldName]; !ok {
			return true, fmt.Sprintf("fixed node %s/%s missing upstream", fn.NodeID, fn.FieldName)
		}
	}
	return false, ""
}

func isUploadType(t string) bool {
	switch strings.ToLower(strings.TrimSpace(t)) {
	case "image", "audio", "video":
		return true
	default:
		return false
	}
}

// CreateWorkflow adds a webapp to the catalog, pulling its node list and app
// detail from RunningHub and generating a draft form_schema and fixed_nodes.
func (s *RunningHubService) CreateWorkflow(ctx context.Context, in RunningHubWorkflowCreate) (RunningHubWorkflow, error) {
	if s.db == nil {
		return RunningHubWorkflow{}, ErrRunningHubNoDB
	}
	in.WebappID = strings.TrimSpace(in.WebappID)
	if in.WebappID == "" {
		return RunningHubWorkflow{}, errors.New("webapp_id is required")
	}

	a, err := s.anyAccount(ctx)
	if err != nil {
		return RunningHubWorkflow{}, err
	}

	type detailResult struct {
		d   rhAppDetail
		err error
	}
	type demoResult struct {
		d   rhAppDemo
		err error
	}
	detailCh := make(chan detailResult, 1)
	demoCh := make(chan demoResult, 1)
	go func() {
		d, err := s.fetchAppDetail(ctx, a.APIKey, in.WebappID)
		detailCh <- detailResult{d, err}
	}()
	go func() {
		d, err := s.fetchAppDemo(ctx, a.APIKey, in.WebappID)
		demoCh <- demoResult{d, err}
	}()
	dr := <-detailCh
	dmr := <-demoCh
	if dmr.err != nil {
		return RunningHubWorkflow{}, fmt.Errorf("fetch webapp nodes: %w", dmr.err)
	}
	detail, demo, nodes := dr.d, dmr.d, dmr.d.NodeInfoList
	if dr.err != nil {
		detail = rhAppDetail{}
	}

	if strings.TrimSpace(in.Name) == "" {
		switch {
		case strings.TrimSpace(detail.Name) != "":
			in.Name = strings.TrimSpace(detail.Name)
		case strings.TrimSpace(demo.WebappName) != "":
			in.Name = strings.TrimSpace(demo.WebappName)
		default:
			in.Name = in.WebappID
		}
	}
	if in.Description == "" {
		if detail.Description != "" {
			in.Description = detail.Description
		} else {
			in.Description = demo.Description
		}
	}
	if strings.TrimSpace(in.InstanceType) == "" {
		switch {
		case strings.TrimSpace(detail.InstanceType) != "":
			in.InstanceType = strings.TrimSpace(detail.InstanceType)
		case demo.instanceTypeFromCurl() != "":
			in.InstanceType = demo.instanceTypeFromCurl()
		default:
			in.InstanceType = rhDefaultInstance
		}
	}
	coverURL := detail.coverURL()

	avgSec := int(detail.AvgRunningSeconds)
	if in.EstimatedRH <= 0 {
		if est := rhEstimateCoins(avgSec, in.InstanceType); est > 0 {
			in.EstimatedRH = est
		} else {
			in.EstimatedRH = 60
		}
	}
	holdFactor := in.HoldFactor
	if holdFactor <= 0 {
		holdFactor = 1.2
	}

	formSchema, fixedNodes := generateDraftFormAndFixed(nodes)
	upstreamHash := computeRHUpstreamHash(nodes)

	var accessPwdEnc []byte
	if strings.TrimSpace(in.AccessPassword) != "" {
		if s.cipher == nil {
			return RunningHubWorkflow{}, errRHCipherKeyInvalid
		}
		enc, err := s.cipher.Encrypt(strings.TrimSpace(in.AccessPassword))
		if err != nil {
			return RunningHubWorkflow{}, err
		}
		accessPwdEnc = enc
	}

	exMedia := RHExampleMedia{CoverURL: coverURL, PreviewVideoURL: detail.previewVideoURL()}
	if strings.TrimSpace(in.Category) == "" && len(detail.Tags) > 0 {
		cat, _ := s.resolveOfficialCategoryFromTags(ctx, detail.Tags)
		in.Category = cat
	}
	in.Description = cleanRHDescription(in.Description)

	created, err := scanRHWorkflow(s.db.QueryRowContext(ctx,
		`INSERT INTO runninghub_workflows
		    (webapp_id, name, description, cover_url, instance_type, estimated_rh, hold_factor, avg_running_seconds,
		     node_info_list, form_schema, fixed_nodes, upstream_hash, status, access_password_enc, example_media, category)
		 VALUES($1,$2,$3,$4,$5,$6,$7,$8,$9::jsonb,$10::jsonb,$11::jsonb,$12,'draft',$13,$14::jsonb,$15)
		 RETURNING `+rhWorkflowCols,
		in.WebappID, strings.TrimSpace(in.Name), in.Description, coverURL, in.InstanceType,
		in.EstimatedRH, holdFactor, avgSec,
		string(mustRHJSON(nodes)), string(mustRHJSON(formSchema)), string(mustRHJSON(fixedNodes)),
		upstreamHash, accessPwdEnc, string(mustRHJSON(exMedia)), strings.TrimSpace(in.Category)))
	if err != nil {
		return created, err
	}
	if len(in.GroupIDs) > 0 {
		if err := s.saveWorkflowGroupIDs(ctx, created.ID, in.GroupIDs); err != nil {
			return created, err
		}
		created.GroupIDs = in.GroupIDs
	}
	return created, nil
}

// RefreshWorkflowNodes re-pulls the node list from RunningHub, checks drift against
// configured form_schema/fixed_nodes, and marks enabled apps broken if incompatible (§3.2).
func (s *RunningHubService) RefreshWorkflowNodes(ctx context.Context, id int64) (RunningHubWorkflow, error) {
	w, err := s.GetWorkflow(ctx, id)
	if err != nil {
		return w, err
	}
	a, err := s.anyAccount(ctx)
	if err != nil {
		return w, err
	}
	fresh, err := s.fetchAppNodes(ctx, a.APIKey, w.WebappID)
	if err != nil {
		// If an enabled app disappears or becomes encrypted/inaccessible upstream, transition to broken.
		var ue *RunningHubUpstreamError
		if w.Enabled && errors.As(err, &ue) {
			_, _ = s.db.ExecContext(ctx,
				`UPDATE runninghub_workflows SET status = 'broken', enabled = FALSE, updated_at = NOW() WHERE id = $1`, id)
		}
		return w, fmt.Errorf("fetch webapp nodes: %w", err)
	}

	avgSec := w.AvgRunningSeconds
	coverURL := w.CoverURL
	if d, derr := s.fetchAppDetail(ctx, a.APIKey, w.WebappID); derr == nil {
		if d.AvgRunningSeconds > 0 {
			avgSec = int(d.AvgRunningSeconds)
		}
		if d.coverURL() != "" {
			coverURL = d.coverURL()
		}
	}

	newHash := computeRHUpstreamHash(fresh)
	newStatus := w.Status
	newEnabled := w.Enabled
	formSchema := w.FormSchema
	fixedNodes := w.FixedNodes

	if w.Status == RHWorkflowStatusDraft {
		// In draft status, regenerate draft schema/fixed nodes to match fresh upstream nodes.
		formSchema, fixedNodes = generateDraftFormAndFixed(fresh)
	} else if broken, _ := checkWorkflowDrift(w, fresh); broken {
		newStatus = RHWorkflowStatusBroken
		newEnabled = false
	}

	w, err = scanRHWorkflow(s.db.QueryRowContext(ctx,
		`UPDATE runninghub_workflows
		    SET node_info_list = $2::jsonb,
		        form_schema = $3::jsonb,
		        fixed_nodes = $4::jsonb,
		        upstream_hash = $5,
		        status = $6,
		        enabled = $7,
		        avg_running_seconds = $8,
		        cover_url = $9,
		        updated_at = NOW()
		 WHERE id = $1 RETURNING `+rhWorkflowCols,
		id, string(mustRHJSON(fresh)), string(mustRHJSON(formSchema)), string(mustRHJSON(fixedNodes)),
		newHash, newStatus, newEnabled, avgSec, coverURL))
	if errors.Is(err, sql.ErrNoRows) {
		return w, ErrRunningHubNotFound
	}
	if err != nil {
		return w, err
	}
	list := []RunningHubWorkflow{w}
	s.hydrateWorkflowGroupIDs(ctx, list)
	return list[0], nil
}

func (s *RunningHubService) UpdateWorkflow(ctx context.Context, id int64, u RunningHubWorkflowUpdate) (RunningHubWorkflow, error) {
	if s.db == nil {
		return RunningHubWorkflow{}, ErrRunningHubNoDB
	}
	if u.EstimatedRH != nil && *u.EstimatedRH <= 0 {
		return RunningHubWorkflow{}, errors.New("estimated_rh must be positive")
	}
	if u.HoldFactor != nil && *u.HoldFactor < 1.0 {
		return RunningHubWorkflow{}, errors.New("hold_factor must be >= 1.0")
	}
	if u.InstanceType != nil && strings.TrimSpace(*u.InstanceType) == "" {
		return RunningHubWorkflow{}, errors.New("instance_type is required")
	}
	cur, err := s.GetWorkflow(ctx, id)
	if err != nil {
		return cur, err
	}

	var nodes []byte
	if u.NodeInfoList != nil {
		merged, err := adminMergeRHNodes(cur.NodeInfoList, overridesFromNodes(*u.NodeInfoList))
		if err != nil {
			return cur, err
		}
		nodes = mustRHJSON(merged)
	}

	var formBytes, fixedBytes, limitsBytes, statsBytes, exampleBytes []byte
	if u.FormSchema != nil {
		fs := *u.FormSchema
		if fs.Version == 0 {
			fs.Version = 1
		}
		formBytes = mustRHJSON(fs)
	}
	if u.FixedNodes != nil {
		fixedBytes = mustRHJSON(*u.FixedNodes)
	}
	if u.Limits != nil {
		limitsBytes = mustRHJSON(*u.Limits)
	}
	if u.Stats != nil {
		statsBytes = mustRHJSON(*u.Stats)
	}
	if u.ExampleMedia != nil {
		exampleBytes = mustRHJSON(*u.ExampleMedia)
	}

	// Synchronize enabled boolean and status enum consistently.
	status := cur.Status
	enabled := cur.Enabled
	if u.Status != nil {
		switch *u.Status {
		case RHWorkflowStatusDraft, RHWorkflowStatusEnabled, RHWorkflowStatusDisabled, RHWorkflowStatusBroken:
			status = *u.Status
			enabled = (status == RHWorkflowStatusEnabled)
		default:
			return cur, fmt.Errorf("invalid workflow status %q", *u.Status)
		}
	}
	if u.Enabled != nil {
		enabled = *u.Enabled
		if enabled {
			status = RHWorkflowStatusEnabled
		} else if status == RHWorkflowStatusEnabled {
			status = RHWorkflowStatusDisabled
		}
	}

	var accessPwdEnc []byte
	updatePwd := false
	if u.AccessPassword != nil {
		updatePwd = true
		trimmed := strings.TrimSpace(*u.AccessPassword)
		if trimmed != "" {
			if s.cipher == nil {
				return cur, errRHCipherKeyInvalid
			}
			enc, err := s.cipher.Encrypt(trimmed)
			if err != nil {
				return cur, err
			}
			accessPwdEnc = enc
		}
	}

	w, err := scanRHWorkflow(s.db.QueryRowContext(ctx,
		`UPDATE runninghub_workflows SET
		   name                = COALESCE($2, name),
		   description         = COALESCE($3, description),
		   cover_url           = COALESCE($4, cover_url),
		   instance_type       = COALESCE($5, instance_type),
		   estimated_rh        = COALESCE($6, estimated_rh),
		   hold_factor         = COALESCE($7, hold_factor),
		   enabled             = $8,
		   status              = $9,
		   sort_order          = COALESCE($10, sort_order),
		   node_info_list      = COALESCE($11::jsonb, node_info_list),
		   form_schema         = COALESCE($12::jsonb, form_schema),
		   fixed_nodes         = COALESCE($13::jsonb, fixed_nodes),
		   limits              = COALESCE($14::jsonb, limits),
		   stats               = COALESCE($15::jsonb, stats),
		   example_media       = COALESCE($16::jsonb, example_media),
		   category            = COALESCE($17, category),
		   access_password_enc = CASE WHEN $18 THEN $19 ELSE access_password_enc END,
		   updated_at          = NOW()
		 WHERE id = $1 RETURNING `+rhWorkflowCols,
		id, u.Name, u.Description, u.CoverURL, u.InstanceType, u.EstimatedRH, u.HoldFactor,
		enabled, status, u.SortOrder,
		nullableJSON(nodes), nullableJSON(formBytes), nullableJSON(fixedBytes),
		nullableJSON(limitsBytes), nullableJSON(statsBytes), nullableJSON(exampleBytes),
		u.Category, updatePwd, accessPwdEnc))
	if errors.Is(err, sql.ErrNoRows) {
		return w, ErrRunningHubNotFound
	}
	if err != nil {
		return w, err
	}
	if u.GroupIDs != nil {
		if err := s.saveWorkflowGroupIDs(ctx, id, *u.GroupIDs); err != nil {
			return w, err
		}
	}
	list := []RunningHubWorkflow{w}
	s.hydrateWorkflowGroupIDs(ctx, list)
	return list[0], nil
}

// CheckAllWorkflowsDrift inspects all enabled workflows against upstream RunningHub
// and flips incompatible ones to status='broken' (§3.2).
func (s *RunningHubService) CheckAllWorkflowsDrift(ctx context.Context) (int, error) {
	wfs, err := s.ListWorkflows(ctx, true)
	if err != nil {
		return 0, err
	}
	brokenCount := 0
	for _, wf := range wfs {
		refreshed, rerr := s.RefreshWorkflowNodes(ctx, wf.ID)
		if rerr != nil {
			if wf.Enabled {
				brokenCount++
			}
			continue
		}
		if refreshed.Status == RHWorkflowStatusBroken {
			brokenCount++
		}
	}
	return brokenCount, nil
}

func (s *RunningHubService) DeleteWorkflow(ctx context.Context, id int64) error {
	if s.db == nil {
		return ErrRunningHubNoDB
	}
	res, err := s.db.ExecContext(ctx, `DELETE FROM runninghub_workflows WHERE id=$1`, id)
	if err != nil {
		return err
	}
	if n, _ := res.RowsAffected(); n == 0 {
		return ErrRunningHubNotFound
	}
	return nil
}

// ── node helpers & strict form_schema whitelist (§3.4) ───────────────────────

func rhNodeKey(n rhNode) string {
	return fmt.Sprint(n["nodeId"]) + "\x00" + fmt.Sprint(n["fieldName"])
}

func cloneRHNodes(base []rhNode) []rhNode {
	out := make([]rhNode, len(base))
	for i, n := range base {
		cp := make(rhNode, len(n))
		for k, v := range n {
			cp[k] = v
		}
		out[i] = cp
	}
	return out
}

func overridesFromNodes(nodes []rhNode) []RunningHubNodeOverride {
	out := make([]RunningHubNodeOverride, 0, len(nodes))
	for _, n := range nodes {
		out = append(out, RunningHubNodeOverride{
			NodeID: fmt.Sprint(n["nodeId"]), FieldName: fmt.Sprint(n["fieldName"]), FieldValue: n["fieldValue"],
		})
	}
	return out
}

// adminMergeRHNodes allows administrators to update default fieldValue on any
// existing upstream node when configuring the workflow catalog.
func adminMergeRHNodes(base []rhNode, overrides []RunningHubNodeOverride) ([]rhNode, error) {
	out := cloneRHNodes(base)
	idx := make(map[string]int, len(out))
	for i, n := range out {
		idx[rhNodeKey(n)] = i
	}
	for _, o := range overrides {
		i, ok := idx[o.NodeID+"\x00"+o.FieldName]
		if !ok {
			return nil, fmt.Errorf("unknown node field %s/%s", o.NodeID, o.FieldName)
		}
		out[i]["fieldValue"] = o.FieldValue
	}
	return out, nil
}

// mergeRHNodes enforces the §3.4 form_schema whitelist for user submissions:
//   - Starts from base node_info_list;
//   - Applies server-side fixed_nodes (never overridable by clients);
//   - Applies form_schema field defaults;
//   - Accepts client overrides ONLY for fields declared in form_schema.fields;
//   - Validates field types, select options, bounds, length, and media:<uuid> references.
func mergeRHNodes(base []rhNode, schema RHFormSchema, fixed []RunningHubNodeOverride, inputs map[string]any, overrides []RunningHubNodeOverride) ([]rhNode, error) {
	out := cloneRHNodes(base)
	nodeIdx := make(map[string]int, len(out))
	for i, n := range out {
		nodeIdx[rhNodeKey(n)] = i
	}

	// 1. Server-fixed nodes always populate non-exposed fields.
	for _, fn := range fixed {
		if i, ok := nodeIdx[fn.NodeID+"\x00"+fn.FieldName]; ok {
			out[i]["fieldValue"] = fn.FieldValue
		}
	}

	// 2. Index whitelisted form_schema fields and apply their configured defaults.
	byKey := make(map[string]RHFormField, len(schema.Fields))
	byNodeField := make(map[string]RHFormField, len(schema.Fields))
	for _, f := range schema.Fields {
		nf := f.Node + "\x00" + f.Field
		i, ok := nodeIdx[nf]
		if !ok {
			return nil, fmt.Errorf("%w: form field %q maps to missing node %s/%s", ErrRunningHubInvalidInput, f.Key, f.Node, f.Field)
		}
		byKey[f.Key] = f
		byNodeField[nf] = f
		if f.Default != nil && fmt.Sprint(f.Default) != "" {
			out[i]["fieldValue"] = f.Default
		}
	}

	supplied := map[string]bool{}

	// 3. Validate node-style overrides against the whitelist.
	for _, o := range overrides {
		nf := o.NodeID + "\x00" + o.FieldName
		f, allowed := byNodeField[nf]
		if !allowed {
			return nil, fmt.Errorf("%w: field %s/%s is not open in form_schema", ErrRunningHubInvalidInput, o.NodeID, o.FieldName)
		}
		normalized, err := validateRHFormFieldValue(f, o.FieldValue)
		if err != nil {
			return nil, err
		}
		out[nodeIdx[nf]]["fieldValue"] = normalized
		supplied[f.Key] = true
	}

	// 4. Validate form key-value inputs against the whitelist.
	for k, v := range inputs {
		f, allowed := byKey[k]
		if !allowed {
			return nil, fmt.Errorf("%w: unknown form field %q", ErrRunningHubInvalidInput, k)
		}
		if v == nil || (isStringEmpty(v) && !f.Required) {
			continue
		}
		normalized, err := validateRHFormFieldValue(f, v)
		if err != nil {
			return nil, err
		}
		nf := f.Node + "\x00" + f.Field
		out[nodeIdx[nf]]["fieldValue"] = normalized
		supplied[f.Key] = true
	}

	// 5. Enforce required fields: when inputs map is explicitly provided (client form submit),
	//    every required field without a valid non-empty value must be present.
	for _, f := range schema.Fields {
		if !f.Required {
			continue
		}
		nf := f.Node + "\x00" + f.Field
		curVal := out[nodeIdx[nf]]["fieldValue"]
		if inputs != nil && !supplied[f.Key] && isUploadType(f.Type) {
			// Upload fields in form mode require the user's own uploaded media unless default is public media:<uuid>.
			sVal, _ := curVal.(string)
			if !strings.HasPrefix(sVal, rhMediaPrefix) {
				return nil, fmt.Errorf("%w: required field %q is missing", ErrRunningHubInvalidInput, f.Key)
			}
		}
		if curVal == nil || strings.TrimSpace(fmt.Sprint(curVal)) == "" {
			return nil, fmt.Errorf("%w: required field %q is empty", ErrRunningHubInvalidInput, f.Key)
		}
	}

	return out, nil
}

func isStringEmpty(v any) bool {
	s, ok := v.(string)
	return ok && strings.TrimSpace(s) == ""
}

func validateRHFormFieldValue(f RHFormField, raw any) (any, error) {
	ft := strings.ToLower(strings.TrimSpace(f.Type))
	switch ft {
	case "image", "audio", "video":
		s, ok := raw.(string)
		if !ok {
			return nil, fmt.Errorf("%w: field %q requires a media reference", ErrRunningHubInvalidInput, f.Key)
		}
		s = strings.TrimSpace(s)
		if strings.HasPrefix(s, rhMediaPrefix) {
			id := strings.TrimPrefix(s, rhMediaPrefix)
			if _, err := uuid.Parse(id); err != nil {
				return nil, fmt.Errorf("%w: invalid media reference for %q", ErrRunningHubInvalidInput, f.Key)
			}
			return rhMediaPrefix + id, nil
		}
		// Allow bare UUID from form inputs and normalize to media:<uuid>.
		if _, err := uuid.Parse(s); err == nil {
			return rhMediaPrefix + s, nil
		}
		return nil, fmt.Errorf("%w: field %q only accepts uploaded media IDs", ErrRunningHubInvalidInput, f.Key)

	case "select":
		valStr := strings.TrimSpace(fmt.Sprint(raw))
		if len(f.Options) > 0 {
			matched := false
			for _, opt := range f.Options {
				if opt.Value == valStr {
					matched = true
					break
				}
			}
			if !matched {
				return nil, fmt.Errorf("%w: invalid option %q for field %q", ErrRunningHubInvalidInput, valStr, f.Key)
			}
		}
		return valStr, nil

	case "number":
		num := rhNumber(raw)
		if num == nil {
			return nil, fmt.Errorf("%w: field %q must be numeric", ErrRunningHubInvalidInput, f.Key)
		}
		if f.Min != nil && *num < *f.Min {
			return nil, fmt.Errorf("%w: field %q below minimum %v", ErrRunningHubInvalidInput, f.Key, *f.Min)
		}
		if f.Max != nil && *num > *f.Max {
			return nil, fmt.Errorf("%w: field %q exceeds maximum %v", ErrRunningHubInvalidInput, f.Key, *f.Max)
		}
		if _, isStr := raw.(string); isStr {
			return strconv.FormatFloat(*num, 'f', -1, 64), nil
		}
		return *num, nil

	default: // "text"
		s := fmt.Sprint(raw)
		if f.Limits != nil && f.Limits.MaxLength > 0 && len([]rune(s)) > f.Limits.MaxLength {
			return nil, fmt.Errorf("%w: field %q exceeds maxLength %d", ErrRunningHubInvalidInput, f.Key, f.Limits.MaxLength)
		}
		return s, nil
	}
}

func nullableJSON(b []byte) any {
	if b == nil {
		return nil
	}
	return string(b)
}

func mustRHJSON(v any) []byte { b, _ := json.Marshal(v); return b }
