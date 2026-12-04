package main

import (
	"context"
	"strconv"
	"strings"
)

// Slowly changing dimension, type 2: every version of every station, with the interval it was
// valid for. Each refresh compares the new snapshot (the rows this run wrote) with the open
// versions by a hash of the attributes drivers care about:
//
//   - an open version whose (id, hash) is not in the snapshot is closed (valid_to = run time),
//     and marked 'removed' if the id has disappeared altogether;
//   - a snapshot row whose (id, hash) has no open version opens a new one: 'added' if the id is
//     new, 'changed' otherwise.
//
// Both steps are idempotent: re-running the same refresh finds nothing to do. Closing writes a
// new row with the same (id, valid_from) and a later updated_at, which ReplacingMergeTree keeps.
// All of it runs inside ClickHouse; nothing is pulled into this process.

const farFuture = "toDateTime64('2100-01-01 00:00:00', 3, 'Asia/Kolkata')"

const hashExpr = `cityHash64(name, operator, round(lat, 5), round(lon, 5), connectors, max_power_kw, points, dc,
	opening_hours, fee, access, status)`

func historyQueries(runMs int64) []string {
	run := "fromUnixTimestamp64Milli(toInt64(" + strconv.FormatInt(runMs, 10) + "), 'Asia/Kolkata')"
	snap := `(SELECT id, ` + hashExpr + ` AS row_hash, name, operator, lat, lon, state, max_power_kw, dc, connectors, points
	           FROM tarang.public_chargers FINAL WHERE updated_at = ` + run + `)`
	open := `(SELECT * FROM tarang.public_chargers_history FINAL WHERE valid_to = ` + farFuture + ` AND change != 'removed')`
	closeQ := `INSERT INTO tarang.public_chargers_history
	SELECT o.id, o.valid_from, ` + run + `, o.row_hash, o.name, o.operator, o.lat, o.lon, o.state, o.max_power_kw, o.dc,
	       o.connectors, o.points, o.change, ` + run + `
	FROM ` + open + ` AS o
	LEFT ANTI JOIN ` + snap + ` AS s ON o.id = s.id AND o.row_hash = s.row_hash`
	// Ids that vanished entirely get a zero-length 'removed' marker at the run time.
	removedQ := `INSERT INTO tarang.public_chargers_history
	SELECT o.id, ` + run + `, ` + farFuture + `, o.row_hash, o.name, o.operator, o.lat, o.lon, o.state, o.max_power_kw, o.dc,
	       o.connectors, o.points, 'removed', ` + run + `
	FROM (SELECT * FROM tarang.public_chargers_history FINAL WHERE valid_to = ` + run + ` AND change != 'removed') AS o
	LEFT ANTI JOIN ` + snap + ` AS s ON o.id = s.id
	LEFT ANTI JOIN (SELECT id FROM tarang.public_chargers_history FINAL WHERE valid_from = ` + run + `) AS d ON o.id = d.id`
	openQ := `INSERT INTO tarang.public_chargers_history
	SELECT s.id, ` + run + `, ` + farFuture + `, s.row_hash, s.name, s.operator, s.lat, s.lon, s.state, s.max_power_kw, s.dc,
	       s.connectors, s.points,
	       if(s.id IN (SELECT id FROM tarang.public_chargers_history), 'changed', 'added'), ` + run + `
	FROM ` + snap + ` AS s
	LEFT ANTI JOIN ` + open + ` AS o ON o.id = s.id AND o.row_hash = s.row_hash`
	// Order matters: open new versions before closing, so "changed" vs "added" sees the old row,
	// and close before marking removals.
	return []string{openQ, closeQ, removedQ}
}

func (c *client) history(ctx context.Context, runMs int64) {
	for _, q := range historyQueries(runMs) {
		if _, err := c.chPost(ctx, q, strings.NewReader("")); err != nil {
			c.log.Warn("history", "err", err)
			return
		}
	}
	c.log.Info("station history updated")
}
