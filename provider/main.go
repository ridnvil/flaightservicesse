package main

import (
	"context"
	"flightsearchsse/provider/data"
	"flightsearchsse/provider/services"
	"flightsearchsse/provider/utils"
	"log"
	"os"
	"os/signal"
	"syscall"
	"time"
)

func main() {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	signalChan := make(chan os.Signal, 1)
	signal.Notify(signalChan, os.Interrupt, syscall.SIGTERM)

	streamName := "flight.search.requested"
	groupName := "XREADGROUP"
	consumerName := "provider_1"

	redisInit := utils.NewRedisConnection("localhost:6379")
	client, err := redisInit.Connect()
	if err != nil {
		log.Fatal(err)
	}

	defer func() {
		log.Println("Closing Redis connection...")
		if err := client.Close(); err != nil {
			log.Printf("Error closing Redis connection: %v", err)
		}
	}()

	dataProv := data.NewProviderData()
	provService := services.NewProviderFlightService(client, dataProv)

	if err = provService.CreateCoonsumerGroup(streamName, groupName); err != nil {
		log.Fatal(err)
	}

	done := make(chan struct{})

	go func() {
		provService.ProccessFlightSearchRequest(ctx, groupName, consumerName, streamName)
		close(done)
	}()

	log.Println("Consumer Listener started. Press Ctrl+C to shutdown gracefully...")

	select {
	case sig := <-signalChan:
		log.Printf("Received signal: %v. Initiating graceful shutdown...", sig)

		cancel()

		shutdownCtx, shutdownCancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer shutdownCancel()

		select {
		case <-done:
			log.Println("All operations completed successfully")
		case <-shutdownCtx.Done():
			log.Println("Shutdown timeout reached, forcing exit")
		}
	}

	log.Println("Provider service shutdown complete")
}
