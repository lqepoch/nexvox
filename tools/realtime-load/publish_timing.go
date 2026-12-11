package main

import "time"

// publishTiming measures a local trusted publish call, not a durable acceptance
// acknowledgement, broker receipt, or subscriber delivery.
// publishTiming 测量本地可信发布调用，不代表持久接收确认、中间件回执或订阅投递。
type publishTiming struct {
	Samples int `json:"samples"`
	latencyReport
}

func summarizePublishTiming(samples []time.Duration) *publishTiming {
	if len(samples) == 0 {
		return nil
	}
	return &publishTiming{Samples: len(samples), latencyReport: latencies(samples)}
}
