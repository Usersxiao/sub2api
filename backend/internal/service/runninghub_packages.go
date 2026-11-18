package service

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"strings"
	"time"
)

type RunningHubPointPackage struct {
	ID           int64     `json:"id"`
	Name         string    `json:"name"`
	Description  string    `json:"description"`
	Points       float64   `json:"points"`
	BonusPoints  float64   `json:"bonus_points"`
	TotalPoints  float64   `json:"total_points"`
	PriceCNY     float64   `json:"price_cny"`
	ValidityDays int       `json:"validity_days"`
	Enabled      bool      `json:"enabled"`
	SalePaused   bool      `json:"sale_paused"`
	SortOrder    int       `json:"sort_order"`
	CreatedAt    time.Time `json:"created_at"`
	UpdatedAt    time.Time `json:"updated_at"`
}

type RunningHubPointPackageInput struct {
	Name         string  `json:"name"`
	Description  string  `json:"description"`
	Points       float64 `json:"points"`
	BonusPoints  float64 `json:"bonus_points"`
	PriceCNY     float64 `json:"price_cny"`
	ValidityDays int     `json:"validity_days"`
	Enabled      *bool   `json:"enabled,omitempty"`
	SalePaused   *bool   `json:"sale_paused,omitempty"`
	SortOrder    int     `json:"sort_order"`
}

const rhPointPackageCols = `id, name, description, points, bonus_points, price_cny, validity_days, enabled, sale_paused, sort_order, created_at, updated_at`

func scanRHPointPackage(row interface{ Scan(...any) error }) (RunningHubPointPackage, error) {
	var p RunningHubPointPackage
	err := row.Scan(
		&p.ID, &p.Name, &p.Description, &p.Points, &p.BonusPoints, &p.PriceCNY,
		&p.ValidityDays, &p.Enabled, &p.SalePaused, &p.SortOrder, &p.CreatedAt, &p.UpdatedAt,
	)
	if err != nil {
		return p, err
	}
	p.TotalPoints = rhRound6(p.Points + p.BonusPoints)
	return p, nil
}

func (s *RunningHubService) ListPointPackages(ctx context.Context, onlyForSale bool) ([]RunningHubPointPackage, error) {
	if s.db == nil {
		return nil, ErrRunningHubNoDB
	}
	q := `SELECT ` + rhPointPackageCols + ` FROM runninghub_point_packages`
	if onlyForSale {
		q += ` WHERE enabled = TRUE`
	}
	q += ` ORDER BY sort_order ASC, id ASC`
	rows, err := s.db.QueryContext(ctx, q)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := []RunningHubPointPackage{}
	for rows.Next() {
		p, err := scanRHPointPackage(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, p)
	}
	return out, rows.Err()
}

func (s *RunningHubService) GetPointPackage(ctx context.Context, id int64) (RunningHubPointPackage, error) {
	if s.db == nil {
		return RunningHubPointPackage{}, ErrRunningHubNoDB
	}
	p, err := scanRHPointPackage(s.db.QueryRowContext(ctx,
		`SELECT `+rhPointPackageCols+` FROM runninghub_point_packages WHERE id = $1`, id))
	if errors.Is(err, sql.ErrNoRows) {
		return p, ErrRunningHubNotFound
	}
	return p, err
}

func (s *RunningHubService) CreatePointPackage(ctx context.Context, in RunningHubPointPackageInput) (RunningHubPointPackage, error) {
	if s.db == nil {
		return RunningHubPointPackage{}, ErrRunningHubNoDB
	}
	name := strings.TrimSpace(in.Name)
	if name == "" || in.Points <= 0 || in.BonusPoints < 0 {
		return RunningHubPointPackage{}, fmt.Errorf("%w: invalid point package parameters", ErrRunningHubInvalidInput)
	}
	price := in.PriceCNY
	if price <= 0 {
		st, _ := s.GetSettings(ctx)
		price = rhRound2(in.Points * st.SuggestedPricePerPointCNY())
	}
	if price <= 0 {
		return RunningHubPointPackage{}, fmt.Errorf("%w: price_cny must be positive", ErrRunningHubInvalidInput)
	}
	validity := in.ValidityDays
	if validity <= 0 {
		validity = RunningHubCreditValidityDays
	}
	enabled := true
	if in.Enabled != nil {
		enabled = *in.Enabled
	}
	salePaused := false
	if in.SalePaused != nil {
		salePaused = *in.SalePaused
	}
	return scanRHPointPackage(s.db.QueryRowContext(ctx,
		`INSERT INTO runninghub_point_packages(
		   name, description, points, bonus_points, price_cny, validity_days, enabled, sale_paused, sort_order
		 ) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9)
		 RETURNING `+rhPointPackageCols,
		name, strings.TrimSpace(in.Description), in.Points, in.BonusPoints, price, validity, enabled, salePaused, in.SortOrder,
	))
}

type RunningHubPointPackageUpdate struct {
	Name         *string  `json:"name"`
	Description  *string  `json:"description"`
	Points       *float64 `json:"points"`
	BonusPoints  *float64 `json:"bonus_points"`
	PriceCNY     *float64 `json:"price_cny"`
	ValidityDays *int     `json:"validity_days"`
	Enabled      *bool    `json:"enabled"`
	SalePaused   *bool    `json:"sale_paused"`
	SortOrder    *int     `json:"sort_order"`
}

func (s *RunningHubService) UpdatePointPackage(ctx context.Context, id int64, u RunningHubPointPackageUpdate) (RunningHubPointPackage, error) {
	if s.db == nil {
		return RunningHubPointPackage{}, ErrRunningHubNoDB
	}
	if u.Points != nil && *u.Points <= 0 {
		return RunningHubPointPackage{}, fmt.Errorf("%w: points must be positive", ErrRunningHubInvalidInput)
	}
	if u.BonusPoints != nil && *u.BonusPoints < 0 {
		return RunningHubPointPackage{}, fmt.Errorf("%w: bonus_points cannot be negative", ErrRunningHubInvalidInput)
	}
	if u.PriceCNY != nil && *u.PriceCNY <= 0 {
		return RunningHubPointPackage{}, fmt.Errorf("%w: price_cny must be positive", ErrRunningHubInvalidInput)
	}
	if u.ValidityDays != nil && *u.ValidityDays <= 0 {
		return RunningHubPointPackage{}, fmt.Errorf("%w: validity_days must be positive", ErrRunningHubInvalidInput)
	}
	p, err := scanRHPointPackage(s.db.QueryRowContext(ctx,
		`UPDATE runninghub_point_packages SET
		   name          = COALESCE($2, name),
		   description   = COALESCE($3, description),
		   points        = COALESCE($4, points),
		   bonus_points  = COALESCE($5, bonus_points),
		   price_cny     = COALESCE($6, price_cny),
		   validity_days = COALESCE($7, validity_days),
		   enabled       = COALESCE($8, enabled),
		   sale_paused   = COALESCE($9, sale_paused),
		   sort_order    = COALESCE($10, sort_order),
		   updated_at    = NOW()
		 WHERE id = $1
		 RETURNING `+rhPointPackageCols,
		id, u.Name, u.Description, u.Points, u.BonusPoints, u.PriceCNY, u.ValidityDays, u.Enabled, u.SalePaused, u.SortOrder,
	))
	if errors.Is(err, sql.ErrNoRows) {
		return p, ErrRunningHubNotFound
	}
	return p, err
}

func (s *RunningHubService) DeletePointPackage(ctx context.Context, id int64) error {
	if s.db == nil {
		return ErrRunningHubNoDB
	}
	res, err := s.db.ExecContext(ctx, `DELETE FROM runninghub_point_packages WHERE id = $1`, id)
	if err != nil {
		return err
	}
	if n, _ := res.RowsAffected(); n == 0 {
		return ErrRunningHubNotFound
	}
	return nil
}

func rhRound2(v float64) float64 {
	return float64(int64(v*100+0.5)) / 100
}
