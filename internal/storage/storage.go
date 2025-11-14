package storage

import (
	"challenge/internal/domain"
	"container/heap"
	"context"
	"errors"
	"sync/atomic"
)

type Storage struct {
	orders                   map[string]domain.Order
	capacity                 int
	temperature              string
	addChan                  chan AddCmd
	removeChan               chan RemoveCmd
	hasSpaceChan             chan HasSpaceCmd
	shutdownChan             chan chan struct{}
	evictionHeap             *OrderHeap
	heapIndex                map[string]*HeapItem
	isShutdown               atomic.Bool
	getEvictionCandidateChan chan GetEvictionCandidateCmd
	getMoveableOrdersChan    chan GetMoveableOrdersCmd
}

func NewStorage(capacity int, temp string) *Storage {
	s := &Storage{
		orders:                   make(map[string]domain.Order),
		capacity:                 capacity,
		temperature:              temp,
		addChan:                  make(chan AddCmd, 5),
		removeChan:               make(chan RemoveCmd, 5),
		hasSpaceChan:             make(chan HasSpaceCmd, 5),
		shutdownChan:             make(chan chan struct{}, 1),
		evictionHeap:             nil,
		heapIndex:                nil,
		getMoveableOrdersChan:    make(chan GetMoveableOrdersCmd, 5),
		getEvictionCandidateChan: make(chan GetEvictionCandidateCmd, 5),
	}

	if temp == "room" {
		s.evictionHeap = &OrderHeap{}
		s.heapIndex = make(map[string]*HeapItem)
		heap.Init(s.evictionHeap)
	}

	go s.run()
	return s
}

func (s *Storage) Add(ctx context.Context, order domain.Order) error {
	if s.isShutdown.Load() {
		return errors.New("storage is shutdown")
	}

	replyChan := make(chan AddResult, 1)
	cmd := AddCmd{Order: order, ReplyChan: replyChan}

	select {
	case <-ctx.Done():
		return ctx.Err()
	case s.addChan <- cmd:
		select {
		case <-ctx.Done():
			return ctx.Err()
		case result := <-replyChan:
			if !result.Success {
				return result.Error
			}
			return nil
		}
	}
}

func (s *Storage) Remove(ctx context.Context, orderID string) (domain.Order, error) {
	if s.isShutdown.Load() {
		return domain.Order{}, errors.New("storage is shutdown")
	}

	replyChan := make(chan RemoveResult, 1)
	cmd := RemoveCmd{OrderID: orderID, ReplyChan: replyChan}

	select {
	case <-ctx.Done():
		return domain.Order{}, ctx.Err()
	case s.removeChan <- cmd:

		select {
		case <-ctx.Done():
			return domain.Order{}, ctx.Err()
		case result := <-replyChan:
			if !result.Found {
				return domain.Order{}, result.Error
			}
			return result.Order, nil
		}
	}
}

func (s *Storage) HasSpace(ctx context.Context) (bool, error) {
	if s.isShutdown.Load() {
		return false, errors.New("storage is shutdown")
	}

	replyChan := make(chan bool, 1)
	cmd := HasSpaceCmd{ReplyChan: replyChan}

	select {
	case <-ctx.Done():
		return false, ctx.Err()
	case s.hasSpaceChan <- cmd:
		select {
		case <-ctx.Done():
			return false, ctx.Err()
		case hasSpace := <-replyChan:
			return hasSpace, nil
		}
	}
}

func (s *Storage) GetEvictionCandidate(ctx context.Context) (domain.Order, error) {
	if s.isShutdown.Load() {
		return domain.Order{}, errors.New("storage is shutdown")
	}

	// Only shelf can evict
	if s.temperature != "room" {
		return domain.Order{}, errors.New("only shelf storage can evict orders")
	}

	replyChan := make(chan GetEvictionCandidateResult, 1)
	cmd := GetEvictionCandidateCmd{ReplyChan: replyChan}

	select {
	case <-ctx.Done():
		return domain.Order{}, ctx.Err()
	case s.getEvictionCandidateChan <- cmd:
		select {
		case <-ctx.Done():
			return domain.Order{}, ctx.Err()
		case result := <-replyChan:
			if !result.Found {
				return domain.Order{}, result.Error
			}
			return result.Order, nil
		}
	}
}

func (s *Storage) GetMoveableOrders(ctx context.Context, targetTemp string) ([]string, error) {
	if s.isShutdown.Load() {
		return nil, errors.New("storage is shutdown")
	}

	// Only shelf has moveable orders
	if s.temperature != "room" {
		return nil, errors.New("only shelf orders can be moved")
	}

	replyChan := make(chan GetMoveableOrdersResult, 1)
	cmd := GetMoveableOrdersCmd{
		TargetTemp: targetTemp,
		ReplyChan:  replyChan,
	}

	select {
	case <-ctx.Done():
		return nil, ctx.Err()
	case s.getMoveableOrdersChan <- cmd:
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case result := <-replyChan:
			return result.OrderIDs, result.Error
		}
	}
}

func (s *Storage) Shutdown(ctx context.Context) error {
	if s.isShutdown.Load() {
		return errors.New("storage already shutdown")
	}

	replyChan := make(chan struct{}, 1)

	select {
	case <-ctx.Done():
		return ctx.Err()
	case s.shutdownChan <- replyChan:
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-replyChan:
			return nil
		}
	}
}

func (s *Storage) run() {
	for {
		select {
		case cmd := <-s.addChan:
			s.handleAdd(cmd)
		case cmd := <-s.removeChan:
			s.handleRemove(cmd)
		case cmd := <-s.hasSpaceChan:
			s.handleHasSpace(cmd)
		case cmd := <-s.getEvictionCandidateChan:
			s.handleGetEvictionCandidate(cmd)
		case cmd := <-s.getMoveableOrdersChan:
			s.handleGetMoveableOrders(cmd)
		case replyChan := <-s.shutdownChan:
			s.isShutdown.Store(true)
			close(s.addChan)
			close(s.removeChan)
			close(s.hasSpaceChan)
			close(s.shutdownChan)
			close(s.getEvictionCandidateChan)
			close(s.getMoveableOrdersChan)
			replyChan <- struct{}{}
			return
		}
	}
}
