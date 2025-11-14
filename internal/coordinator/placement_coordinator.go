package coordinator

import (
	"challenge/internal/domain"
	"challenge/internal/ledger"
	"challenge/internal/storage"
	"context"
	"errors"
	"fmt"
	"log"
	"sync/atomic"
	"time"

	css "challenge/client"
)

type PlacementCoordinator struct {
	cooler *storage.Storage
	heater *storage.Storage
	shelf  *storage.Storage
	ledger ledger.IActionLedger

	orderLocations  map[string]string
	orderCache      map[string]domain.Order // Cache for order details
	placeOrderChan  chan PlaceOrderCmd
	pickupOrderChan chan PickupOrderCmd
	shutdownChan    chan chan struct{}
	isShutdown      atomic.Bool
}

func NewPlacementCoordinator(
	cooler, heater, shelf *storage.Storage,
	ledger ledger.IActionLedger,
) *PlacementCoordinator {
	pc := &PlacementCoordinator{
		cooler:          cooler,
		heater:          heater,
		shelf:           shelf,
		ledger:          ledger,
		orderLocations:  make(map[string]string),
		orderCache:      make(map[string]domain.Order),
		placeOrderChan:  make(chan PlaceOrderCmd, 10),
		pickupOrderChan: make(chan PickupOrderCmd, 10),
		shutdownChan:    make(chan chan struct{}, 1),
	}

	go pc.run()
	return pc
}

func (pc *PlacementCoordinator) run() {
	for {
		select {
		case cmd := <-pc.placeOrderChan:
			pc.handlePlaceOrder(context.Background(), cmd)
		case cmd := <-pc.pickupOrderChan:
			pc.handlePickupOrder(context.Background(), cmd)
		case replyChan := <-pc.shutdownChan:
			pc.isShutdown.Store(true)
			close(pc.placeOrderChan)
			close(pc.pickupOrderChan)
			close(pc.shutdownChan)
			replyChan <- struct{}{}
			return
		}
	}
}

func (pc *PlacementCoordinator) PlaceOrder(ctx context.Context, order domain.Order) ([]domain.Action, error) {
	if pc.isShutdown.Load() {
		return nil, errors.New("coordinator is shutdown")
	}

	replyChan := make(chan PlaceOrderResult, 1)
	cmd := PlaceOrderCmd{
		Order:     order,
		ReplyChan: replyChan,
	}

	select {
	case <-ctx.Done():
		return nil, ctx.Err()
	case pc.placeOrderChan <- cmd:
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case result := <-replyChan:
			if result.Error != nil {
				return result.Actions, result.Error
			}
			return result.Actions, nil
		}
	}
}

func (pc *PlacementCoordinator) PickupOrder(ctx context.Context, orderID string) (domain.Order, []domain.Action, error) {
	if pc.isShutdown.Load() {
		return domain.Order{}, nil, errors.New("coordinator is shutdown")
	}

	replyChan := make(chan PickupOrderResult, 1)
	cmd := PickupOrderCmd{
		OrderID:   orderID,
		ReplyChan: replyChan,
	}

	select {
	case <-ctx.Done():
		return domain.Order{}, nil, ctx.Err()
	case pc.pickupOrderChan <- cmd:
		select {
		case <-ctx.Done():
			return domain.Order{}, nil, ctx.Err()
		case result := <-replyChan:
			if result.Error != nil {
				return domain.Order{}, result.Actions, result.Error
			}
			return result.Order, result.Actions, nil
		}
	}
}

func (pc *PlacementCoordinator) Shutdown(ctx context.Context) error {
	if pc.isShutdown.Load() {
		return errors.New("coordinator already shutdown")
	}

	replyChan := make(chan struct{}, 1)

	select {
	case <-ctx.Done():
		return ctx.Err()
	case pc.shutdownChan <- replyChan:
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-replyChan:
			return nil
		}
	}
}

func (pc *PlacementCoordinator) recordAction(ctx context.Context, order domain.Order, actionType, target string, reason string) domain.Action {
	action := domain.Action{
		OrderId:    order.ID,
		ActionType: actionType,
		Target:     target,
		// Enhanced fields
		OrderName:  order.Name,
		OrderPrice: order.Price,
		OrderTemp:  order.Temperature,
		Freshness:  order.Freshness,
		Reason:     reason,
	}

	// Calculate elapsed time for pickup/discard
	if actionType == css.Pickup || actionType == css.Discard {
		elapsed := time.Since(order.PlacedAt)
		action.ElapsedTime = fmt.Sprintf("%.1fs", elapsed.Seconds())
	}

	actionWithTimestamp, err := pc.ledger.RecordAction(ctx, action)
	if err != nil {
		action.Timestamp = time.Now()
		pc.logAction(action)
		return action
	}

	// Log with full information
	pc.logAction(actionWithTimestamp)
	return actionWithTimestamp
}

func (pc *PlacementCoordinator) logAction(action domain.Action) {
	timestamp := action.Timestamp.Format("15:04:05.000")

	switch action.ActionType {
	case css.Place:
		log.Printf("[%s] PLACE order %s (%s, $%.0f, %s temp, %ds fresh) on %s%s",
			timestamp, action.OrderId, action.OrderName, action.OrderPrice,
			action.OrderTemp, action.Freshness, action.Target,
			func() string {
				if action.Reason != "" {
					return fmt.Sprintf(" - %s", action.Reason)
				}
				return ""
			}())

	case css.Move:
		log.Printf("[%s] MOVE order %s (%s) from %s to %s - %s",
			timestamp, action.OrderId, action.OrderName,
			action.FromTarget, action.Target, action.Reason)

	case css.Pickup:
		log.Printf("[%s] PICKUP order %s (%s, $%.0f) from %s after %s",
			timestamp, action.OrderId, action.OrderName, action.OrderPrice,
			action.Target, action.ElapsedTime)

	case css.Discard:
		log.Printf("[%s] DISCARD order %s (%s, $%.0f) from %s after %s - %s",
			timestamp, action.OrderId, action.OrderName, action.OrderPrice,
			action.Target, action.ElapsedTime, action.Reason)
	}
}
