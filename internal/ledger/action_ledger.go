package ledger

import (
	"challenge/internal/domain"
	"context"
	"errors"
	"sync/atomic"
	"time"
)

var (
	ErrLedgerShutdown = errors.New("ledger is shutdown")
	ErrBufferFull     = errors.New("action buffer is full")
)

type IActionLedger interface {
	RecordAction(ctx context.Context, action domain.Action) (domain.Action, error)
	GetActions(ctx context.Context) ([]domain.Action, error)
	Shutdown(ctx context.Context) error
}

type recordActionCmd struct {
	action    domain.Action
	replyChan chan domain.Action // Returns the action with assigned timestamp
}

type ActionLedger struct {
	recordChan    chan recordActionCmd
	retrieveChan  chan chan []domain.Action
	shutdownChan  chan chan struct{}
	isShutdown    atomic.Bool
	lastTimestamp int64
}

func CreateActionLedger() *ActionLedger {
	recordChan := make(chan recordActionCmd, 5000)
	retrieveChan := make(chan chan []domain.Action, 10)
	shutdownChan := make(chan chan struct{}, 1)

	ledger := &ActionLedger{
		recordChan:    recordChan,
		retrieveChan:  retrieveChan,
		shutdownChan:  shutdownChan,
		lastTimestamp: 0,
	}

	go ledger.run()
	return ledger
}

func (al *ActionLedger) run() {
	actions := make([]domain.Action, 0)

	for {
		select {
		case cmd := <-al.recordChan:
			// Assign monotonic timestamp
			now := time.Now().UnixMicro()
			if now <= al.lastTimestamp {
				now = al.lastTimestamp + 1
			}
			al.lastTimestamp = now

			// Update the action with the assigned timestamp
			cmd.action.Timestamp = time.UnixMicro(now)
			actions = append(actions, cmd.action)

			cmd.replyChan <- cmd.action

		case replyChan := <-al.retrieveChan:
			actionsCopy := make([]domain.Action, len(actions))
			copy(actionsCopy, actions)
			replyChan <- actionsCopy

		case replyChan := <-al.shutdownChan:
			al.isShutdown.Store(true)
			close(al.recordChan)
			close(al.retrieveChan)
			close(al.shutdownChan)
			replyChan <- struct{}{}
			return
		}
	}
}

func (al *ActionLedger) RecordAction(ctx context.Context, action domain.Action) (domain.Action, error) {
	if al.isShutdown.Load() {
		return domain.Action{}, ErrLedgerShutdown
	}

	replyChan := make(chan domain.Action, 1)
	cmd := recordActionCmd{
		action:    action,
		replyChan: replyChan,
	}

	select {
	case <-ctx.Done():
		return domain.Action{}, ctx.Err()
	case al.recordChan <- cmd:
		select {
		case <-ctx.Done():
			return domain.Action{}, ctx.Err()
		case actionWithTimestamp := <-replyChan:
			return actionWithTimestamp, nil // Return the action with assigned timestamp
		}
	default:
		return domain.Action{}, ErrBufferFull
	}
}

func (al *ActionLedger) GetActions(ctx context.Context) ([]domain.Action, error) {
	if al.isShutdown.Load() {
		return nil, ErrLedgerShutdown
	}

	replyChan := make(chan []domain.Action, 1)

	select {
	case <-ctx.Done():
		return nil, ctx.Err()
	case al.retrieveChan <- replyChan:
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case actions := <-replyChan:
			return actions, nil
		}
	}
}

func (al *ActionLedger) Shutdown(ctx context.Context) error {
	if al.isShutdown.Load() {
		return ErrLedgerShutdown
	}

	replyChan := make(chan struct{}, 1)

	select {
	case <-ctx.Done():
		return ctx.Err()
	case al.shutdownChan <- replyChan:
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-replyChan:
			return nil
		}
	}
}
