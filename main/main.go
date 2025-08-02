package main

import (
	"context"
	"flightsearchsse/main/handlers"
	"flightsearchsse/main/services"
	"flightsearchsse/main/utils"
	"github.com/gofiber/fiber/v2"
	"github.com/gofiber/fiber/v2/log"
	"github.com/gofiber/fiber/v2/middleware/cors"
	"github.com/gofiber/fiber/v2/middleware/logger"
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

	app := fiber.New()
	app.Use(logger.New())
	app.Use(cors.New(cors.Config{
		AllowOrigins: "*",
		AllowMethods: "GET,POST",
		AllowHeaders: "Origin, Content-Type, Accept",
	}))

	app.Static("/", "./main/static")

	api := app.Group("/api")
	redisInit := utils.NewRedisConnection("localhost:6379")
	client, err := redisInit.Connect()
	if err != nil {
		log.Fatal(err)
	}

	defer func() {
		log.Fatal("Closing Redis connection...")
		if err := client.Close(); err != nil {
			log.Fatal("Error closing Redis connection: %v", err)
		}
	}()

	flightService := services.NewFlightService(client)
	flightHandler := handlers.NewFlighHandlers(flightService)

	flightHandler.Route(api)

	done := make(chan struct{})

	go func() {
		if err := app.Listen(":3000"); err != nil {
			log.Fatal(err)
		}
	}()

	groupName := "XREADGROUP"
	consumerName := "main_consumer_1"
	streamName := "flight.search.results"
	if err := flightService.CreateConsumerGroup(streamName, groupName); err != nil {
		log.Fatal(err)
	}

	go flightService.SendFlightSearchResultResponse(ctx, groupName, consumerName, streamName)

	select {
	case sig := <-signalChan:
		log.Fatal("Received signal: %v. Initiating graceful shutdown...", sig)

		cancel()

		shutdownCtx, shutdownCancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer shutdownCancel()

		select {
		case <-done:
			log.Fatal("All operations completed successfully")
		case <-shutdownCtx.Done():
			log.Fatal("Shutdown timeout reached, forcing exit")
		}
	}
}
