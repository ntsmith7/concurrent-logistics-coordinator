package coordinator

import (
	"context"
	"errors"
	"fmt"
	"time"

	css "challenge/client"
	"challenge/internal/domain"
	"challenge/internal/storage"
)

func (pc *PlacementCoordinator) handlePlaceOrder(ctx context.Context, cmd PlaceOrderCmd) {
	result := PlaceOrderResult{Actions: []domain.Action{}}
	order := cmd.Order
	order.PlacedAt = time.Now()


	placed, location := pc.tryIdealPlacement(ctx, order)
	if placed {
		reason := "ideal storage available"
		if order.Temperature == "room" {
			reason = "placed on shelf (room temp order)"
		}
		action := pc.recordAction(ctx, order, css.Place, location, reason)
		result.Actions = append(result.Actions, action)
		pc.orderLocations[order.ID] = location
		pc.orderCache[order.ID] = order // Cache for later use
		result.Success = true
		cmd.ReplyChan <- result
		return
	}

	// Try shelf (for all orders when ideal storage is full)
	if pc.tryPlaceOnShelf(ctx, order) {
		reason := "ideal storage full, using shelf as overflow"
		action := pc.recordAction(ctx, order, css.Place, css.Shelf, reason)
		result.Actions = append(result.Actions, action)
		pc.orderLocations[order.ID] = css.Shelf
		pc.orderCache[order.ID] = order
		result.Success = true
		cmd.ReplyChan <- result
		return
	}

	// Shelf is FULL and we need to make space
	// Try to move shelf orders to their ideal storage
	movedOrderID, moveTarget := pc.tryMakeSpaceByMoving(ctx)
	if movedOrderID != "" {
		// Get the moved order details from cache
		movedOrder := pc.orderCache[movedOrderID]
		moveAction := pc.recordAction(ctx, movedOrder, css.Move, moveTarget,
			fmt.Sprintf("making room for new order %s", order.ID))
		moveAction.FromTarget = css.Shelf
		result.Actions = append(result.Actions, moveAction)
		pc.orderLocations[movedOrderID] = moveTarget

		// place on shelf as there is free space
		_ = pc.shelf.Add(ctx, order)
		placeAction := pc.recordAction(ctx, order, css.Place, css.Shelf,
			"placed after moving order to ideal storage")
		result.Actions = append(result.Actions, placeAction)
		pc.orderLocations[order.ID] = css.Shelf
		pc.orderCache[order.ID] = order
		result.Success = true
		cmd.ReplyChan <- result
		return
	}

	//  evict from shelf as last resort
	evictedID := pc.evictFromShelf(ctx)
	if evictedID != "" {
		evictedOrder := pc.orderCache[evictedID]
		discardAction := pc.recordAction(ctx, evictedOrder, css.Discard, css.Shelf,
			fmt.Sprintf("evicted to make room for new order %s", order.ID))
		result.Actions = append(result.Actions, discardAction)
		delete(pc.orderLocations, evictedID)
		delete(pc.orderCache, evictedID)

		_ = pc.shelf.Add(ctx, order)
		placeAction := pc.recordAction(ctx, order, css.Place, css.Shelf,
			"placed after evicting lowest-value order")
		result.Actions = append(result.Actions, placeAction)
		pc.orderLocations[order.ID] = css.Shelf
		pc.orderCache[order.ID] = order
		result.Success = true
		cmd.ReplyChan <- result
		return
	}

	// Failed to place order anywhere
	result.Error = errors.New("unable to place order: all storage locations exhausted")
	cmd.ReplyChan <- result
}

func (pc *PlacementCoordinator) handlePickupOrder(ctx context.Context, cmd PickupOrderCmd) {
	result := PickupOrderResult{Actions: []domain.Action{}}

	location, found := pc.orderLocations[cmd.OrderID]
	if !found {
		result.Found = false
		result.Error = errors.New("order not found")
		cmd.ReplyChan <- result
		return
	}


	cachedOrder, hasCached := pc.orderCache[cmd.OrderID]
	if !hasCached {
		cachedOrder = domain.Order{ID: cmd.OrderID}
	}

	var orderStorage *storage.Storage
	switch location {
	case css.Cooler:
		orderStorage = pc.cooler
	case css.Heater:
		orderStorage = pc.heater
	case css.Shelf:
		orderStorage = pc.shelf
	default:
		result.Found = false
		result.Error = errors.New("invalid location")
		cmd.ReplyChan <- result
		return
	}

	order, err := orderStorage.Remove(ctx, cmd.OrderID)
	if err != nil {
		if err.Error() == "order expired" {
			action := pc.recordAction(ctx, cachedOrder, css.Discard, location, "expired")
			result.Actions = append(result.Actions, action)
			delete(pc.orderLocations, cmd.OrderID)
			delete(pc.orderCache, cmd.OrderID)
			result.Found = false
			result.Error = err
		} else if err.Error() == "order not found" {
			delete(pc.orderLocations, cmd.OrderID)
			delete(pc.orderCache, cmd.OrderID)
			result.Found = false
			result.Error = errors.New("order not found in storage")
		} else {
			// Other errors
			result.Found = false
			result.Error = err
		}
		cmd.ReplyChan <- result
		return
	}

	// successful pickup
	action := pc.recordAction(ctx, order, css.Pickup, location, "successful pickup")
	result.Actions = append(result.Actions, action)
	result.Order = order
	result.Found = true

	delete(pc.orderLocations, cmd.OrderID)
	delete(pc.orderCache, cmd.OrderID)
	cmd.ReplyChan <- result
}

func (pc *PlacementCoordinator) tryIdealPlacement(ctx context.Context, order domain.Order) (bool, string) {
	switch order.Temperature {
	case "hot":
		if hasSpace, _ := pc.heater.HasSpace(ctx); hasSpace {
			if err := pc.heater.Add(ctx, order); err == nil {
				return true, css.Heater
			}
		}
	case "cold":
		if hasSpace, _ := pc.cooler.HasSpace(ctx); hasSpace {
			if err := pc.cooler.Add(ctx, order); err == nil {
				return true, css.Cooler
			}
		}
	case "room":
		if hasSpace, _ := pc.shelf.HasSpace(ctx); hasSpace {
			if err := pc.shelf.Add(ctx, order); err == nil {
				return true, css.Shelf
			}
		}
	}
	return false, ""
}

func (pc *PlacementCoordinator) tryPlaceOnShelf(ctx context.Context, order domain.Order) bool {
	hasSpace, _ := pc.shelf.HasSpace(ctx)
	if hasSpace {
		return pc.shelf.Add(ctx, order) == nil
	}
	return false
}

func (pc *PlacementCoordinator) tryMakeSpaceByMoving(ctx context.Context) (string, string) {
	coldOrders, _ := pc.shelf.GetMoveableOrders(ctx, "cold")

	// If we have cold orders on shelf, check if cooler has space
	if len(coldOrders) > 0 {
		if hasSpace, _ := pc.cooler.HasSpace(ctx); hasSpace {
			// Try to move the first cold order we can
			for _, orderID := range coldOrders {
				order, err := pc.shelf.Remove(ctx, orderID)
				if err == nil {
					if pc.cooler.Add(ctx, order) == nil {
						return orderID, css.Cooler
					}
					// Failed to add, put back on shelf
					pc.shelf.Add(ctx, order)
				}
			}
		}
	}

	hotOrders, _ := pc.shelf.GetMoveableOrders(ctx, "hot")

	if len(hotOrders) > 0 {
		if hasSpace, _ := pc.heater.HasSpace(ctx); hasSpace {
			// Try to move the first hot order we can
			for _, orderID := range hotOrders {
				order, err := pc.shelf.Remove(ctx, orderID)
				if err == nil {
					if pc.heater.Add(ctx, order) == nil {
						return orderID, css.Heater
					}
					// Failed to add, put back on shelf
					pc.shelf.Add(ctx, order)
				}
			}
		}
	}

	return "", ""
}

func (pc *PlacementCoordinator) evictFromShelf(ctx context.Context) string {
	candidate, err := pc.shelf.GetEvictionCandidate(ctx)
	if err != nil {
		// No orders available to evict (shelf is empty)
		return ""
	}

	// Attempt to remove the candidate
	_, err = pc.shelf.Remove(ctx, candidate.ID)
	if err != nil {
		// If removal fails (order expired/picked up concurrently), try again
		// This handles race conditions gracefully
		return pc.evictFromShelf(ctx)
	}

	return candidate.ID
}
