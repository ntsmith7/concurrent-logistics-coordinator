package main

import (
	"context"
	"flag"
	"fmt"
	"log"
	"math/rand"
	"sync"
	"time"

	css "challenge/client"
	"challenge/internal/coordinator"
	"challenge/internal/domain"
	"challenge/internal/ledger"
	"challenge/internal/storage"
)

var (
	endpoint = flag.String("endpoint", "https://api.cloudkitchens.com", "Problem server endpoint")
	auth     = flag.String("auth", "", "Authentication token (required)")
	name     = flag.String("name", "", "Problem name. Leave blank (optional)")
	seed     = flag.Int64("seed", 0, "Problem seed (random if zero)")

	rate = flag.Duration("rate", 500*time.Millisecond, "Inverse order rate")
	min  = flag.Duration("min", 4*time.Second, "Minimum pickup time")
	max  = flag.Duration("max", 8*time.Second, "Maximum pickup time")
)

func main() {
	flag.Parse()

	client := css.NewClient(*endpoint, *auth)
	id, orders, err := client.New(*name, *seed)
	if err != nil {
		log.Fatalf("Failed to fetch test problem: %v", err)
	}

	log.Printf("Starting order processing for test %s with %d orders", id, len(orders))
	log.Printf("Configuration: rate=%v, pickup=%v-%v", *rate, *min, *max)
	log.Println("=" + fmt.Sprintf("%80s", "")[0:80])

	ctx := context.Background()
	actionLedger := ledger.CreateActionLedger()
	cooler := storage.NewStorage(6, "cold")
	heater := storage.NewStorage(6, "hot")
	shelf := storage.NewStorage(12, "room")
	coord := coordinator.NewPlacementCoordinator(cooler, heater, shelf, actionLedger)

	var allActions []css.Action
	var actionsMutex sync.Mutex
	var wg sync.WaitGroup

	for _, clientOrder := range orders {

		domainOrder := domain.Order{
			ID:          clientOrder.ID,
			Name:        clientOrder.Name,
			Temperature: clientOrder.Temp,
			Price:       float64(clientOrder.Price),
			Freshness:   clientOrder.Freshness,
		}

		actions, err := coord.PlaceOrder(ctx, domainOrder)
		if err != nil {
			log.Printf("ERROR: Failed to place order %s: %v", clientOrder.ID, err)
			continue
		}

		actionsMutex.Lock()
		for _, action := range actions {
			cssAction := css.Action{
				Timestamp: action.Timestamp.UnixMicro(),
				ID:        action.OrderId,
				Action:    action.ActionType,
				Target:    action.Target,
			}
			allActions = append(allActions, cssAction)
		}
		actionsMutex.Unlock()

		wg.Add(1)
		go func(orderID string) {
			defer wg.Done()

			delay := *min
			if *max > *min {
				delay = *min + time.Duration(rand.Int63n(int64(*max-*min)))
			}
			time.Sleep(delay)

			_, pickupActions, err := coord.PickupOrder(ctx, orderID)
			if err != nil {
				// Error already logged in coordinator if it's an expiry
				if err.Error() != "order expired" {
					log.Printf("ERROR: Failed to pickup order %s: %v", orderID, err)
				}
			}

			actionsMutex.Lock()
			for _, action := range pickupActions {
				cssAction := css.Action{
					Timestamp: action.Timestamp.UnixMicro(),
					ID:        action.OrderId,
					Action:    action.ActionType,
					Target:    action.Target,
				}
				allActions = append(allActions, cssAction)
			}
			actionsMutex.Unlock()
		}(clientOrder.ID)

		time.Sleep(*rate)
	}

	wg.Wait()

	log.Println("=" + fmt.Sprintf("%80s", "")[0:80])
	log.Printf("All orders processed. Total actions: %d", len(allActions))

	coord.Shutdown(ctx)
	actionLedger.Shutdown(ctx)
	cooler.Shutdown(ctx)
	heater.Shutdown(ctx)
	shelf.Shutdown(ctx)

	result, err := client.Solve(id, *rate, *min, *max, allActions)
	if err != nil {
		log.Fatalf("Failed to submit test solution: %v", err)
	}

	fmt.Printf("\n=== RESULT ===\n")
	log.Printf("Test result: %v", result)
	log.Printf("Total actions: %d", len(allActions))
}
