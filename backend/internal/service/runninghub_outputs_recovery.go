package service

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"regexp"
	"strings"
	"time"
	"unicode/utf8"
)

// Storage outages are our side of the bill: RunningHub finished the job and
// charged the pool, so the user is charged too and gets the RunningHub URL
// while the copy into our storage is retried in the background.

// errRHOutputStore marks a mirror failure in our own storage, as opposed to the
// result being unreachable upstream.
var errRHOutputStore = errors.New("output storage unavailable")

const (
	rhRemirrorBatch      = 5
	rhRemirrorBaseDelay  = time.Minute
	rhRemirrorMaxDelay   = time.Hour
	rhRemirrorGiveUpAge  = 72 * time.Hour
	rhFailureReasonRunes = 200
)

// rhOutputsDeliverable reports whether every file can be served straight from
// its upstream URL (all URLs pass the output-domain allowlist).
func (s *RunningHubService) rhOutputsDeliverable(files []RunningHubOutputFile) bool {
	if len(files) == 0 {
		return false
	}
	for _, f := range files {
		if strings.TrimSpace(f.ObjectKey) != "" {
			continue
		}
		if _, err := s.validateOutputSourceURL(f.URL); err != nil {
			return false
		}
	}
	return true
}

func (s *RunningHubService) markOutputsMirrorPending(ctx context.Context, taskID string, cause error) {
	next := s.nowUTC().Add(rhRemirrorBaseDelay)
	if _, err := s.db.ExecContext(context.WithoutCancel(ctx),
		`UPDATE runninghub_tasks SET mirror_pending = true, retry_count = 0, next_attempt_at = $2, updated_at = NOW() WHERE id = $1`,
		taskID, next); err != nil {
		log.Printf("[RunningHub] mark %s mirror pending: %v", taskID, err)
		return
	}
	log.Printf("[RunningHub] task %s settled with upstream output URLs; mirror pending: %v", taskID, cause)
}

func rhRemirrorDelay(attempt int) time.Duration {
	d := rhRemirrorBaseDelay
	for i := 0; i < attempt && d < rhRemirrorMaxDelay; i++ {
		d *= 2
	}
	if d > rhRemirrorMaxDelay {
		d = rhRemirrorMaxDelay
	}
	return d
}

// remirrorPendingOutputs copies settled results that are still served from
// upstream URLs into our storage, backing off between attempts.
func (s *RunningHubService) remirrorPendingOutputs(ctx context.Context) {
	now := s.nowUTC()
	rows, err := s.db.QueryContext(ctx,
		`SELECT id, outputs_json, COALESCE(retry_count, 0), settled_at
		   FROM runninghub_tasks
		  WHERE mirror_pending AND (next_attempt_at IS NULL OR next_attempt_at <= $1)
		  ORDER BY next_attempt_at NULLS FIRST
		  LIMIT $2`, now, rhRemirrorBatch)
	if err != nil {
		log.Printf("[RunningHub] remirror query: %v", err)
		return
	}
	type pending struct {
		id      string
		raw     []byte
		attempt int
		settled *time.Time
	}
	var list []pending
	for rows.Next() {
		var p pending
		var settled sql.NullTime
		if err := rows.Scan(&p.id, &p.raw, &p.attempt, &settled); err != nil {
			continue
		}
		if settled.Valid {
			p.settled = &settled.Time
		}
		list = append(list, p)
	}
	_ = rows.Close()

	for _, p := range list {
		var files []RunningHubOutputFile
		_ = json.Unmarshal(p.raw, &files)
		mirrored, merr := s.mirrorTaskOutputs(ctx, p.id, files)
		if merr == nil && len(mirrored) > 0 {
			if _, err := s.db.ExecContext(ctx,
				`UPDATE runninghub_tasks SET outputs_json = $2::jsonb, mirror_pending = false, next_attempt_at = NULL, updated_at = NOW() WHERE id = $1`,
				p.id, string(mustRHJSON(mirrored))); err != nil {
				log.Printf("[RunningHub] remirror %s save: %v", p.id, err)
			}
			continue
		}
		s.metrics.mirrorFailures.Add(1)
		if p.settled != nil && now.Sub(*p.settled) > rhRemirrorGiveUpAge {
			log.Printf("[RunningHub] remirror %s: giving up after %s, keeping upstream URLs: %v", p.id, rhRemirrorGiveUpAge, merr)
			_, _ = s.db.ExecContext(ctx,
				`UPDATE runninghub_tasks SET mirror_pending = false, next_attempt_at = NULL, updated_at = NOW() WHERE id = $1`, p.id)
			continue
		}
		_, _ = s.db.ExecContext(ctx,
			`UPDATE runninghub_tasks SET retry_count = $2, next_attempt_at = $3, updated_at = NOW() WHERE id = $1`,
			p.id, p.attempt+1, now.Add(rhRemirrorDelay(p.attempt)))
	}
}

// rhFailedReasonFromData pulls a readable reason out of an /outputs payload of
// a failed task. RunningHub sends failedReason either as text or as an object
// carrying the ComfyUI exception (exception_message, node_name, traceback).
func rhFailedReasonFromData(raw json.RawMessage) string {
	if len(raw) == 0 {
		return ""
	}
	var obj map[string]any
	if json.Unmarshal(raw, &obj) != nil {
		return ""
	}
	for _, k := range []string{"failedReason", "errorMessage", "msg", "reason"} {
		switch v := obj[k].(type) {
		case string:
			if s := strings.TrimSpace(v); s != "" {
				return s
			}
		case map[string]any:
			msg, _ := v["exception_message"].(string)
			if strings.TrimSpace(msg) == "" {
				msg, _ = v["message"].(string)
			}
			msg = strings.TrimSpace(msg)
			if msg == "" {
				if et, _ := v["exception_type"].(string); et != "" {
					msg = et[strings.LastIndexAny(et, "./")+1:]
				}
			}
			if msg == "" {
				continue
			}
			if node, _ := v["node_name"].(string); strings.TrimSpace(node) != "" {
				return fmt.Sprintf("节点 %s：%s", strings.TrimSpace(node), msg)
			}
			return msg
		}
	}
	return ""
}

var rhReasonPathRe = regexp.MustCompile(`(?:/[\w.\-]+){2,}`)

// rhUserFailureReason trims an upstream reason for display: no file paths, one
// line, bounded length.
func rhUserFailureReason(reason string) string {
	r := strings.Join(strings.Fields(reason), " ")
	r = rhReasonPathRe.ReplaceAllString(r, "…")
	if utf8.RuneCountInString(r) > rhFailureReasonRunes {
		r = string([]rune(r)[:rhFailureReasonRunes]) + "…"
	}
	return r
}
