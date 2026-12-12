package devhost

import (
	"encoding/json/jsontext"
	json "encoding/json/v2"
	"time"

	"github.com/lqepoch/nexvox/internal/realtime/centrifuge"
)

func loadOperationBudget(raw jsontext.Value, historyEnabled bool) (*centrifuge.OperationBudgetConfig, error) {
	if len(raw) == 0 {
		return nil, nil
	}
	var input struct {
		Subscribe    jsontext.Value `json:"subscribe"`
		TradeHistory jsontext.Value `json:"tradeHistory"`
	}
	if json.Unmarshal(raw, &input, json.RejectUnknownMembers(true)) != nil {
		return nil, errFixture
	}
	decode := func(value jsontext.Value) (centrifuge.OperationLimit, error) {
		if len(value) == 0 {
			return centrifuge.OperationLimit{}, nil
		}
		var limit struct {
			Rate       int `json:"rate"`
			IntervalMS int `json:"intervalMs"`
		}
		if json.Unmarshal(value, &limit, json.RejectUnknownMembers(true)) != nil ||
			limit.IntervalMS < 100 || limit.IntervalMS > 60_000 {
			return centrifuge.OperationLimit{}, errFixture
		}
		out := centrifuge.OperationLimit{Rate: limit.Rate, Interval: time.Duration(limit.IntervalMS) * time.Millisecond}
		if !out.Valid() {
			return centrifuge.OperationLimit{}, errFixture
		}
		return out, nil
	}
	sub, err := decode(input.Subscribe)
	if err != nil {
		return nil, errFixture
	}
	history, err := decode(input.TradeHistory)
	if err != nil || !historyEnabled && len(input.TradeHistory) != 0 {
		return nil, errFixture
	}
	cfg := &centrifuge.OperationBudgetConfig{Subscribe: sub, TradeHistory: history}
	if !cfg.Valid() {
		return nil, errFixture
	}
	return cfg, nil
}
