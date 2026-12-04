package main

import (
	"context"
	"encoding/json"
	"net/http"
	"time"
)

// checkpointHealth asks Flink when its last checkpoint completed. A job can keep "running" and
// the map keep updating while every checkpoint fails (docs/INCIDENTS.md #12); this makes that
// visible on the control room instead of only in Flink's own UI.
func (s *server) checkpointHealth(ctx context.Context) map[string]any {
	out := map[string]any{"available": false}
	get := func(path string, v any) error {
		ctx, cancel := context.WithTimeout(ctx, 2*time.Second)
		defer cancel()
		req, _ := http.NewRequestWithContext(ctx, http.MethodGet, s.flink+path, nil)
		resp, err := s.http.Do(req)
		if err != nil {
			return err
		}
		defer resp.Body.Close()
		return json.NewDecoder(resp.Body).Decode(v)
	}
	var jobs struct {
		Jobs []struct {
			ID    string `json:"jid"`
			State string `json:"state"`
		} `json:"jobs"`
	}
	if err := get("/jobs/overview", &jobs); err != nil {
		return out
	}
	for _, j := range jobs.Jobs {
		if j.State != "RUNNING" {
			continue
		}
		var cp struct {
			Counts struct {
				Completed int `json:"completed"`
				Failed    int `json:"failed"`
			} `json:"counts"`
			Latest struct {
				Completed *struct {
					LatestAck int64 `json:"latest_ack_timestamp"`
					Duration  int64 `json:"end_to_end_duration"`
				} `json:"completed"`
			} `json:"latest"`
		}
		if err := get("/jobs/"+j.ID+"/checkpoints", &cp); err != nil {
			return out
		}
		out = map[string]any{"available": true, "job_state": j.State, "completed": cp.Counts.Completed, "failed": cp.Counts.Failed}
		if c := cp.Latest.Completed; c != nil {
			out["last_age_s"] = time.Since(time.UnixMilli(c.LatestAck)).Seconds()
			out["last_duration_ms"] = c.Duration
		}
		return out
	}
	out["job_state"] = "NOT_RUNNING"
	return out
}
