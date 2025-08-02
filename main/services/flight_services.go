package services

import (
	"context"
	"errors"
	"flightsearchsse/main/dto"
	"fmt"
	"github.com/gofiber/fiber/v2/log"
	"github.com/redis/go-redis/v9"
	"strconv"
	"sync"
	"time"
)

type FlightService struct {
	Client *redis.Client

	FlightResultsChan chan dto.Flight
	LatestFlights     []dto.Flight
	flightSearchIDs   map[string]string
	clients           map[string]chan dto.Flight
	clientsMux        *sync.Mutex
	clientSearchIDs   map[string]string
}

func NewFlightService(client *redis.Client) *FlightService {
	return &FlightService{
		Client:            client,
		FlightResultsChan: make(chan dto.Flight, 100),
		LatestFlights:     make([]dto.Flight, 0, 50),
		flightSearchIDs:   make(map[string]string),
		clients:           make(map[string]chan dto.Flight),
		clientsMux:        &sync.Mutex{},
		clientSearchIDs:   make(map[string]string),
	}
}

func (s *FlightService) RegisterClient(searchID string) (string, chan dto.Flight) {
	s.clientsMux.Lock()
	defer s.clientsMux.Unlock()

	clientID := fmt.Sprintf("client-%d", time.Now().UnixNano())
	clientChan := make(chan dto.Flight, 100)
	s.clients[clientID] = clientChan
	s.clientSearchIDs[clientID] = searchID

	log.Info("New SSE client registered: ", clientID, " for search ID: ", searchID)
	return clientID, clientChan
}

func (s *FlightService) RemoveClient(clientID string) {
	s.clientsMux.Lock()
	defer s.clientsMux.Unlock()

	if ch, exists := s.clients[clientID]; exists {
		close(ch)
		delete(s.clients, clientID)
		delete(s.clientSearchIDs, clientID)
		log.Info("SSE client removed: ", clientID)
	}
}

func (s *FlightService) BroadcastFlight(flight dto.Flight) dto.Flight {
	s.clientsMux.Lock()
	clientCount := len(s.clients)
	s.clientsMux.Unlock()

	if clientCount == 0 {
		return dto.Flight{}
	}

	s.LatestFlights = append(s.LatestFlights, flight)
	if len(s.LatestFlights) > 50 {
		s.LatestFlights = s.LatestFlights[len(s.LatestFlights)-50:]
	}

	select {
	case s.FlightResultsChan <- flight:
	default:
		log.Warn("Old FlightResultsChan buffer full, skipping")
	}

	var flightSearchID string
	if flight.SearchID != "" {
		flightSearchID = flight.SearchID
	} else {
		var exists bool
		flightSearchID, exists = s.flightSearchIDs[flight.FlightNumber]
		if !exists {
			flightSearchID = flight.ID
		}
	}

	s.clientsMux.Lock()
	defer s.clientsMux.Unlock()

	for clientID, clientChan := range s.clients {
		if clientSearchID, exists := s.clientSearchIDs[clientID]; exists && clientSearchID == flightSearchID {
			select {
			case clientChan <- flight:
				log.Infof("Flight sent to client %s with matching search_id %s", clientID, clientSearchID)
			default:
				log.Warnf("Client %s channel buffer full, skipping", clientID)
			}
		}
	}

	return flight
}

func (s *FlightService) CreateConsumerGroup(stream string, groupName string) error {
	log.Info("Create coonsumer group stream")
	_, err := s.Client.XGroupCreateMkStream(context.Background(), stream, groupName, "$").Result()
	if err != nil {
		if err.Error() == "BUSYGROUP Consumer Group name already exists" {
			log.Info("Consumer group already exists. Skipping group creation.", groupName)
			return nil
		}

		return fmt.Errorf("failed to create consumer group: %v", err)
	}
	return nil
}

func (s *FlightService) SendFlightSearchRequest(streamName string, flightSearch dto.FlightSearch) error {
	log.Info("Send flight search request")
	data := map[string]interface{}{
		"id":         flightSearch.ID,
		"from":       flightSearch.From,
		"to":         flightSearch.To,
		"date":       flightSearch.Date,
		"passengers": strconv.Itoa(flightSearch.Passengers),
	}
	_, err := s.Client.XAdd(context.Background(), &redis.XAddArgs{
		Stream: streamName,
		Values: data,
	}).Result()
	return err
}

func (s *FlightService) GetLatestFlights() []dto.Flight {
	result := make([]dto.Flight, len(s.LatestFlights))
	copy(result, s.LatestFlights)
	return result
}

func (s *FlightService) GetLatestFlightsBySearchID(searchID string) []dto.Flight {
	var result []dto.Flight
	for _, flight := range s.LatestFlights {
		if flight.SearchID == searchID {
			result = append(result, flight)
		} else if flight.ID == searchID {
			result = append(result, flight)
		}
	}
	return result
}

func (s *FlightService) SendFlightSearchResultResponse(ctx context.Context, groupName string, consumerName string, streamName string) {
	log.Info("Send flight search result response")

	done := make(chan struct{})
	go func() {
		<-ctx.Done()
		log.Info("Stopping flight search request processing...")
		close(done)
	}()

	for {
		select {
		case <-done:
			log.Info("Flight search request processing stopped")
			return
		default:
		}

		readCtx, readCancel := context.WithTimeout(ctx, 1*time.Second)
		stream, err := s.Client.XReadGroup(readCtx, &redis.XReadGroupArgs{
			Group:    groupName,
			Consumer: consumerName,
			Streams:  []string{streamName, ">"},
			Block:    500 * time.Millisecond,
			Count:    1,
		}).Result()
		readCancel()

		if err != nil {
			if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
				log.Info("Context canceled or timed out, stopping processing")
				return
			}

			if !errors.Is(err, redis.Nil) {
				log.Error("Process Flight Search request error: ", err)
			}
			continue
		}

		for _, record := range stream {
			for _, msg := range record.Messages {
				log.Info("Processing Flight Search result msg: ", msg.ID)

				flight := dto.Flight{}
				var searchID string

				if id, ok := msg.Values["id"].(string); ok {
					flight.ID = id
				}
				if airlane, ok := msg.Values["airlane"].(string); ok {
					flight.Airlane = airlane
				}

				if searchId, ok := msg.Values["search_id"].(string); ok {
					flight.SearchID = searchId
					searchID = searchId
				}

				if flightNumber, ok := msg.Values["flight_number"].(string); ok {
					flight.FlightNumber = flightNumber
					if searchID != "" {
						s.flightSearchIDs[flightNumber] = searchID
					}
				}
				if from, ok := msg.Values["from"].(string); ok {
					flight.From = from
				}
				if to, ok := msg.Values["to"].(string); ok {
					flight.To = to
				}
				if departureTime, ok := msg.Values["departur_time"].(string); ok {
					flight.DepartureTime = departureTime
				}
				if arrivalTime, ok := msg.Values["arrival_time"].(string); ok {
					flight.ArrivalTime = arrivalTime
				}

				if priceVal, ok := msg.Values["price"]; ok {
					switch v := priceVal.(type) {
					case int64:
						flight.Price = v
					case float64:
						flight.Price = int64(v)
					case string:
						if p, err := strconv.ParseInt(v, 10, 64); err == nil {
							flight.Price = p
						} else {
							log.Error("Failed to parse price from string: ", err)
						}
					default:
						log.Error("Unexpected price type: ", priceVal)
					}
				}
				if currency, ok := msg.Values["currency"].(string); ok {
					flight.Currency = currency
				}

				if availableVal, ok := msg.Values["available"]; ok {
					switch v := availableVal.(type) {
					case bool:
						flight.Available = v
					case string:
						if v == "true" || v == "1" {
							flight.Available = true
						} else if v == "false" || v == "0" {
							flight.Available = false
						} else {
							log.Error("Unexpected available string value: ", v)
						}
					case int64:
						flight.Available = v != 0
					case float64:
						flight.Available = v != 0
					default:
						log.Error("Unexpected available type: ", availableVal)
					}
				}

				broadcastedFlight := s.BroadcastFlight(flight)
				log.Info("Flight data broadcasted to all SSE clients: ", broadcastedFlight.ID)

				if err := s.Client.XAck(ctx, streamName, groupName, msg.ID).Err(); err != nil {
					log.Error("Failed to acknowledge message: ", err)
				}
			}
		}
	}
}
