package model

type MyEvent struct {
	EventType string `json:"event_type"`
	Hvt       int    `json:"hvt"`
	BatchID   int    `json:"batchId"`
}
