package coordinator

import (
	"challenge/internal/domain"
)

type PlaceOrderCmd struct {
	Order     domain.Order
	ReplyChan chan PlaceOrderResult
}

type PlaceOrderResult struct {
	Success bool
	Actions []domain.Action
	Error   error
}

type PickupOrderCmd struct {
	OrderID   string
	ReplyChan chan PickupOrderResult
}

type PickupOrderResult struct {
	Order   domain.Order
	Found   bool
	Actions []domain.Action
	Error   error
}
