package storage

import (
	"challenge/internal/domain"
)

type NewOrderCmd struct {
	Order     domain.Order
	ReplyChan chan NewOrderResult
}

type PickupCmd struct {
	OrderID   string
	ReplyChan chan PickupResult
}

type AddCmd struct {
	Order     domain.Order
	ReplyChan chan AddResult
}

type RemoveCmd struct {
	OrderID   string
	ReplyChan chan RemoveResult
}

type HasSpaceCmd struct {
	ReplyChan chan bool
}

type EvictCandidateCmd struct {
	Policy    string
	ReplyChan chan EvictResult
}

type NewOrderResult struct {
	Success bool
	Actions []domain.Action
	Error   error
}

type AddResult struct {
	Success bool
	Error   error
}

type RemoveResult struct {
	Order domain.Order
	Found bool
	Error error
}

type PickupResult struct {
	Success bool
	Order   domain.Order
	Actions []domain.Action
	Error   error
}
type EvictResult struct {
	Order domain.Order
	Found bool
	Error error
}

type GetEvictionCandidateCmd struct {
	ReplyChan chan GetEvictionCandidateResult
}

type GetEvictionCandidateResult struct {
	Order domain.Order
	Found bool
	Error error
}

type GetMoveableOrdersCmd struct {
	TargetTemp string
	ReplyChan  chan GetMoveableOrdersResult
}

type GetMoveableOrdersResult struct {
	OrderIDs []string
	Error    error
}
