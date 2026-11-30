package metadata

import (
	"context"
	"database/sql"
	"errors"
	"math"
	"math/big"
	"time"
)

var ErrTierRateRequired = errors.New("configure bucket tier rates")

type TierRateInput struct {
	Currency  string  `json:"currency"`
	Hot       float64 `json:"hot_per_gib_day"`
	Cold      float64 `json:"cold_per_gib_day"`
	Restore   float64 `json:"restore_per_gib_day"`
	Migration float64 `json:"migration_per_gib"`
}

type TierRates struct {
	TierRateInput
	ID        uint64    `json:"rate_id"`
	Effective time.Time `json:"effective_at"`
}

func (r TierRates) layer(layer string) float64 {
	if layer == "cold" {
		return r.Cold
	}
	return r.Hot
}

func (r TierRateInput) valid() bool {
	if !validTierCurrency(r.Currency) {
		return false
	}
	for _, n := range []float64{r.Hot, r.Cold, r.Restore, r.Migration} {
		if math.IsNaN(n) || math.IsInf(n, 0) || n < 0 || n > 999999999 {
			return false
		}
	}
	return true
}

func currentTierRate(ctx context.Context, tx *sql.Tx, bucket uint64) (TierRates, error) {
	var r TierRates
	err := tx.QueryRowContext(ctx, `SELECT id,currency,hot_rate,cold_rate,restore_rate,migration_rate,effective_at
		FROM storage_tier_rates WHERE bucket_id=? AND effective_at<=UTC_TIMESTAMP(6) ORDER BY effective_at DESC,id DESC LIMIT 1`, bucket).
		Scan(&r.ID, &r.Currency, &r.Hot, &r.Cold, &r.Restore, &r.Migration, &r.Effective)
	if errors.Is(err, sql.ErrNoRows) {
		return r, ErrTierRateRequired
	}
	return r, err
}

func (s *Store) TierRates(ctx context.Context, principal Principal, name string, input *TierRateInput) (TierRates, error) {
	if input != nil && !input.valid() {
		return TierRates{}, ErrInvalid
	}
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return TierRates{}, err
	}
	defer tx.Rollback()
	bucket, _, err := scopedBucket(ctx, tx, principal, name)
	if err != nil {
		return TierRates{}, err
	}
	if err := authorizeWrite(ctx, tx, principal, bucket, Admin); err != nil {
		return TierRates{}, err
	}
	if input != nil {
		if _, err := guardBucketWriter(ctx, tx, bucket, requestWriteEpoch(ctx), false); err != nil {
			return TierRates{}, err
		}
		if _, err := tx.ExecContext(ctx, `INSERT INTO storage_tier_rates (bucket_id,currency,hot_rate,cold_rate,restore_rate,migration_rate)
			VALUES (?,?,?,?,?,?)`, bucket, input.Currency, input.Hot, input.Cold, input.Restore, input.Migration); err != nil {
			return TierRates{}, err
		}
	}
	r, err := currentTierRate(ctx, tx, bucket)
	if err != nil {
		return r, err
	}
	if input != nil {
		if err := writeAudit(ctx, tx, principal.tenant, &principal.credential, "tier_rate_published", r.ID, r); err != nil {
			return r, err
		}
	}
	return r, tx.Commit()
}

const gib = 1 << 30
const microsPerDay = 86400000000

func tierEstimate(bytes int64, rate float64) string {
	quantity := big.NewRat(bytes, gib)
	return quantity.Mul(quantity, new(big.Rat).SetFloat64(rate)).FloatString(6)
}

type TierCostRow struct {
	RateID    uint64    `json:"rate_id"`
	Effective time.Time `json:"effective_at"`
	Currency  string    `json:"currency"`
	Metric    string    `json:"metric"`
	Quantity  string    `json:"quantity"`
	Unit      string    `json:"unit"`
	Rate      string    `json:"rate"`
	Amount    string    `json:"amount"`
}

type TierCostReport struct {
	Bucket string            `json:"bucket"`
	Site   string            `json:"site"`
	From   time.Time         `json:"from"`
	To     time.Time         `json:"to"`
	Rows   []TierCostRow     `json:"rows"`
	Totals map[string]string `json:"totals"`
}

func (s *Store) TierCosts(ctx context.Context, principal Principal, name string, from, to time.Time, currency string) (TierCostReport, error) {
	if from.Year() < 1000 || to.Year() > 9999 || !from.Before(to) || to.Sub(from) > 366*24*time.Hour ||
		(currency != "" && !validTierCurrency(currency)) {
		return TierCostReport{}, ErrInvalid
	}
	tx, err := s.db.BeginTx(ctx, &sql.TxOptions{ReadOnly: true, Isolation: sql.LevelRepeatableRead})
	if err != nil {
		return TierCostReport{}, err
	}
	defer tx.Rollback()
	bucket, _, err := scopedBucket(ctx, tx, principal, name)
	if err != nil {
		return TierCostReport{}, err
	}
	if err := authorizeWrite(ctx, tx, principal, bucket, Admin); err != nil {
		return TierCostReport{}, err
	}
	out := TierCostReport{Bucket: name, From: from.UTC(), To: to.UTC(), Rows: []TierCostRow{}, Totals: map[string]string{}}
	var now time.Time
	if err := tx.QueryRowContext(ctx, `SELECT COALESCE((SELECT site_id FROM storage_site WHERE singleton=1),'local'),UTC_TIMESTAMP(6)`).
		Scan(&out.Site, &now); err != nil {
		return out, err
	}
	meteredTo := minTierTime(out.To, now)
	rows, err := tx.QueryContext(ctx, `WITH rate_windows AS (
		SELECT id,effective_at,LEAD(effective_at) OVER (ORDER BY effective_at,id) AS next_at,
			currency,hot_rate,cold_rate,restore_rate,migration_rate
		FROM storage_tier_rates WHERE bucket_id=?
	), usage_intervals AS (
		SELECT 'hot' AS metric,v.bytes,v.created_at AS start_at,
			LEAST(COALESCE(v.pruned_at,?),COALESCE(v.quarantined_at,?),COALESCE(
				(SELECT MIN(i.start_at) FROM storage_tier_usage i WHERE i.version_id=v.id AND i.metric='migration'),?)) AS end_at
		FROM object_versions v WHERE v.bucket_id=? AND v.kind='object' AND v.created_at<?
		UNION ALL
		SELECT i.metric,i.bytes,i.start_at,
			LEAST(COALESCE(i.end_at,?),COALESCE(v.pruned_at,?),COALESCE(v.quarantined_at,?))
		FROM storage_tier_usage i JOIN object_versions v ON v.id=i.version_id WHERE i.bucket_id=? AND i.start_at<?
	)
	SELECT r.id,r.effective_at,r.currency,u.metric,
		CAST(SUM(CAST(u.bytes AS DECIMAL(30,0))* IF(u.metric='migration',1,GREATEST(0,TIMESTAMPDIFF(MICROSECOND,
			GREATEST(u.start_at,r.effective_at,?),LEAST(u.end_at,COALESCE(r.next_at,?),?))))) AS CHAR),
		CAST(CASE u.metric WHEN 'hot' THEN r.hot_rate WHEN 'cold' THEN r.cold_rate
			WHEN 'restore' THEN r.restore_rate ELSE r.migration_rate END AS CHAR)
	FROM rate_windows r JOIN usage_intervals u ON u.start_at<LEAST(COALESCE(r.next_at,?),?)
		AND ((u.metric='migration' AND u.start_at>=GREATEST(?,r.effective_at))
			OR (u.metric<>'migration' AND u.end_at>GREATEST(?,r.effective_at)))
	WHERE (?='' OR r.currency=?) AND r.effective_at<? AND COALESCE(r.next_at,?)>?
	GROUP BY r.id,r.effective_at,r.currency,u.metric,r.hot_rate,r.cold_rate,r.restore_rate,r.migration_rate
	ORDER BY r.id,u.metric`,
		bucket, meteredTo, meteredTo, meteredTo, bucket, meteredTo, meteredTo, meteredTo, meteredTo, bucket, meteredTo,
		out.From, meteredTo, meteredTo, meteredTo, meteredTo, out.From, out.From, currency, currency, meteredTo, meteredTo, out.From)
	if err != nil {
		return out, err
	}
	defer rows.Close()
	totals := map[string]*big.Rat{}
	for rows.Next() {
		var row TierCostRow
		var measured string
		if err := rows.Scan(&row.RateID, &row.Effective, &row.Currency, &row.Metric, &measured, &row.Rate); err != nil {
			return out, err
		}
		if err := appendTierCost(&out, totals, row, measured); err != nil {
			return out, err
		}
	}
	if err := rows.Err(); err != nil {
		return out, err
	}
	if err := rows.Close(); err != nil {
		return out, err
	}
	for currency, amount := range totals {
		out.Totals[currency] = amount.FloatString(6)
	}
	return out, tx.Commit()
}

func appendTierCost(out *TierCostReport, totals map[string]*big.Rat, row TierCostRow, measured string) error {
	quantity, ok := new(big.Rat).SetString(measured)
	rate, rateOK := new(big.Rat).SetString(row.Rate)
	if !ok || !rateOK {
		return errors.New("invalid tier cost measurement")
	}
	divisor := big.NewInt(gib)
	row.Unit = "GiB"
	if row.Metric != "migration" {
		divisor.Mul(divisor, big.NewInt(microsPerDay))
		row.Unit = "GiB-day"
	}
	quantity.Quo(quantity, new(big.Rat).SetInt(divisor))
	row.Quantity = quantity.FloatString(9)
	amount := new(big.Rat).Mul(quantity, rate)
	row.Amount = amount.FloatString(6)
	if totals[row.Currency] == nil {
		totals[row.Currency] = new(big.Rat)
	}
	totals[row.Currency].Add(totals[row.Currency], amount)
	out.Rows = append(out.Rows, row)
	return nil
}

func minTierTime(a, b time.Time) time.Time {
	if a.Before(b) {
		return a
	}
	return b
}
