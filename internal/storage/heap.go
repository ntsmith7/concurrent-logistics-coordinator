package storage

import "time"

type HeapItem struct {
	OrderID    string
	ExpiryTime time.Time
	Index      int
}

type OrderHeap []*HeapItem

func (h OrderHeap) Len() int { return len(h) }

func (h OrderHeap) Less(i, j int) bool {
	return h[i].ExpiryTime.Before(h[j].ExpiryTime)
}

func (h OrderHeap) Swap(i, j int) {
	h[i], h[j] = h[j], h[i]
	h[i].Index = i
	h[j].Index = j
}

func (h *OrderHeap) Push(x interface{}) {
	n := len(*h)
	item := x.(*HeapItem)
	item.Index = n
	*h = append(*h, item)
}

func (h *OrderHeap) Pop() interface{} {
	old := *h
	n := len(old)
	item := old[n-1]
	old[n-1] = nil
	item.Index = -1
	*h = old[:n-1]
	return item
}
