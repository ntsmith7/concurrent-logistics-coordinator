package storage

import (
	"challenge/internal/domain"
	"container/heap"
	"errors"
	"time"
)

// Calculate current freshness of an order
func (s *Storage) calculateCurrentFreshness(order domain.Order) float64 {
	elapsed := time.Since(order.PlacedAt)
	decayRate := 1.0

	// Double decay rate if not at ideal temperature
	if order.Temperature != s.temperature {
		decayRate = 2.0
	}

	remainingFreshness := float64(order.Freshness) - (elapsed.Seconds() * decayRate)
	if remainingFreshness < 0 {
		return 0
	}
	return remainingFreshness
}

func (s *Storage) handleAdd(cmd AddCmd) {
	result := AddResult{}

	if len(s.orders) >= s.capacity {
		result.Success = false
		result.Error = errors.New("storage at capacity")
	} else {
		s.orders[cmd.Order.ID] = cmd.Order

		// If shelf, add to heap with correct decay-aware timing
		if s.temperature == "room" && s.evictionHeap != nil {
			// Calculate decay rate for this order on the shelf
			decayRate := 1.0
			if cmd.Order.Temperature != s.temperature {
				decayRate = 2.0
			}

			// Calculate estimated lifetime based on actual decay rate
			estimatedLifetime := float64(cmd.Order.Freshness) / decayRate

			heapItem := &HeapItem{
				OrderID:    cmd.Order.ID,
				ExpiryTime: cmd.Order.PlacedAt.Add(time.Duration(estimatedLifetime) * time.Second),
			}
			heap.Push(s.evictionHeap, heapItem)
			s.heapIndex[cmd.Order.ID] = heapItem
		}

		result.Success = true
	}

	cmd.ReplyChan <- result
}

func (s *Storage) handleRemove(cmd RemoveCmd) {
	result := RemoveResult{}

	if order, exists := s.orders[cmd.OrderID]; exists {
		// Check if order is still fresh
		currentFreshness := s.calculateCurrentFreshness(order)
		if currentFreshness <= 0 {
			result.Found = false
			result.Error = errors.New("order expired")
		} else {
			result.Order = order
			result.Found = true
		}

		delete(s.orders, cmd.OrderID)

		if s.temperature == "room" && s.heapIndex != nil {
			if heapItem, exists := s.heapIndex[cmd.OrderID]; exists {
				if heapItem.Index >= 0 {
					heap.Remove(s.evictionHeap, heapItem.Index)
				}
				delete(s.heapIndex, cmd.OrderID)
			}
		}
	} else {
		result.Found = false
		result.Error = errors.New("order not found")
	}

	cmd.ReplyChan <- result
}

func (s *Storage) handleGetEvictionCandidate(cmd GetEvictionCandidateCmd) {
	result := GetEvictionCandidateResult{}

	if s.temperature != "room" || s.evictionHeap == nil || s.evictionHeap.Len() == 0 {
		result.Found = false
		result.Error = errors.New("no orders to evict")
		cmd.ReplyChan <- result
		return
	}

	for s.evictionHeap.Len() > 0 {
		heapItem := (*s.evictionHeap)[0]

		order, exists := s.orders[heapItem.OrderID]
		if !exists {
			heap.Pop(s.evictionHeap)
			delete(s.heapIndex, heapItem.OrderID)
			continue
		}

		currentFreshness := s.calculateCurrentFreshness(order)
		if currentFreshness <= 0 {
			heap.Pop(s.evictionHeap)
			delete(s.heapIndex, heapItem.OrderID)
			delete(s.orders, heapItem.OrderID)
			continue
		}

		result.Order = order
		result.Found = true
		break
	}

	if !result.Found {
		result.Error = errors.New("all orders expired or no orders available")
	}

	cmd.ReplyChan <- result
}

func (s *Storage) handleGetMoveableOrders(cmd GetMoveableOrdersCmd) {
	result := GetMoveableOrdersResult{}
	result.OrderIDs = []string{}

	if s.temperature != "room" {
		result.Error = errors.New("only shelf orders can be moved")
		cmd.ReplyChan <- result
		return
	}

	for id, order := range s.orders {
		if order.Temperature == cmd.TargetTemp {
			currentFreshness := s.calculateCurrentFreshness(order)
			if currentFreshness > 0 {
				result.OrderIDs = append(result.OrderIDs, id)
			}
		}
	}

	cmd.ReplyChan <- result
}

func (s *Storage) handleHasSpace(cmd HasSpaceCmd) {
	hasSpace := len(s.orders) < s.capacity
	cmd.ReplyChan <- hasSpace
}
