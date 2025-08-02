package handlers

import (
	"encoding/json"
	"flightsearchsse/main/dto"
	"flightsearchsse/main/services"
	"fmt"
	"github.com/gofiber/fiber/v2"
	"github.com/gofiber/fiber/v2/log"
	"github.com/google/uuid"
	"time"
)

type FlightHandler struct {
	FlightService *services.FlightService
}

func NewFlighHandlers(serv *services.FlightService) *FlightHandler {
	return &FlightHandler{FlightService: serv}
}

func (h *FlightHandler) Route(api fiber.Router) {
	api.Post("/flight/search", h.Search)
	api.Get("/flight/results/:search_id/stream", h.StreamFlightResults)
}

func (h *FlightHandler) Search(c *fiber.Ctx) error {
	var flight dto.FlightSearch
	if err := c.BodyParser(&flight); err != nil {
		return c.Status(fiber.StatusBadRequest).JSON(fiber.Map{
			"error": err,
		})
	}

	newUUID := uuid.New()
	streamName := "flight.search.requested"
	flight.ID = newUUID.String()

	if err := h.FlightService.SendFlightSearchRequest(streamName, flight); err != nil {
		return c.Status(fiber.StatusBadRequest).JSON(fiber.Map{
			"error": err.Error(),
		})
	}

	return c.Status(fiber.StatusOK).JSON(fiber.Map{
		"success":    true,
		"message":    "Search request data",
		"seacrch_id": newUUID,
		"status":     "processing",
	})
}

func (h *FlightHandler) StreamFlightResults(c *fiber.Ctx) error {
	searchID := c.Params("search_id")
	if searchID == "" {
		return c.Status(fiber.StatusBadRequest).JSON(fiber.Map{
			"error": "search_id is required",
		})
	}

	c.Set("Content-Type", "text/event-stream")
	c.Set("Cache-Control", "no-cache")
	c.Set("Connection", "keep-alive")

	c.Set("X-Accel-Buffering", "no")

	c.Context().Response.ImmediateHeaderFlush = true

	c.Write([]byte(fmt.Sprintf("event: connected\ndata: Connection established for search_id %s\n\n", searchID)))

	clientID, clientChan := h.FlightService.RegisterClient(searchID)

	defer h.FlightService.RemoveClient(clientID)

	clientGone := make(chan bool)

	go func() {
		<-c.Context().Done()
		clientGone <- true
	}()

	ticker := time.NewTicker(1 * time.Second)
	defer ticker.Stop()

	heartbeat := time.NewTicker(15 * time.Second)
	defer heartbeat.Stop()

	for {
		select {
		case <-clientGone:
			log.Infof("Client %s disconnected", clientID)
			return nil

		case flight := <-clientChan:
			data := fiber.Map{
				"success": true,
				"type":    "update",
				"flight":  flight,
			}

			jsonData, err := json.Marshal(data)
			if err != nil {
				log.Error("Error marshaling JSON:", err)
				continue
			}

			eventData := fmt.Sprintf("event: flightUpdate\ndata: %s\n\n", jsonData)

			if _, err := c.Write([]byte(eventData)); err != nil {
				log.Error("Error writing to response:", err)
				return err
			}
			return nil
		case <-ticker.C:
			flights := h.FlightService.GetLatestFlightsBySearchID(searchID)

			data := fiber.Map{
				"success":   true,
				"type":      "full",
				"search_id": searchID,
				"count":     len(flights),
				"flights":   flights,
			}

			jsonData, err := json.Marshal(data)
			if err != nil {
				log.Error("Error marshaling JSON:", err)
				continue
			}

			eventData := fmt.Sprintf("event: flightList\ndata: %s\n\n", jsonData)

			if _, err := c.Write([]byte(eventData)); err != nil {
				log.Error("Error writing to response:", err)
				return err
			}

			return nil

		case <-heartbeat.C:
			if _, err := c.Write([]byte("event: heartbeat\ndata: ping\n\n")); err != nil {
				log.Error("Error writing heartbeat:", err)
				return err
			}
			return nil
		}
	}
}
