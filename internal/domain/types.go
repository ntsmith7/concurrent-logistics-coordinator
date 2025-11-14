// Enhanced domain types with richer action context
package domain

import "time"

type Order struct {
	ID          string
	Name        string
	Price       float64
	Temperature string
	Freshness   int
	PlacedAt    time.Time
}

type Action struct {
	OrderId    string
	Timestamp  time.Time
	ActionType string
	Target     string
	// Enhanced fields for better logging
	OrderName   string  `json:"order_name,omitempty"`
	OrderPrice  float64 `json:"order_price,omitempty"`
	OrderTemp   string  `json:"order_temp,omitempty"`
	Freshness   int     `json:"freshness,omitempty"`
	Reason      string  `json:"reason,omitempty"`
	FromTarget  string  `json:"from_target,omitempty"`  // For move operations
	ElapsedTime string  `json:"elapsed_time,omitempty"` // For pickup/discard
}
