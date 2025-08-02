package services

import (
	"context"
	"errors"
	"flightsearchsse/provider/data"
	"flightsearchsse/provider/dto"
	"fmt"
	"github.com/gofiber/fiber/v2/log"
	"github.com/redis/go-redis/v9"
	"strconv"
	"strings"
	"time"
)

type ProviderFlightService struct {
	ProviderData *data.ProviderData
	Client       *redis.Client
}

func NewProviderFlightService(client *redis.Client, data *data.ProviderData) *ProviderFlightService {
	return &ProviderFlightService{Client: client, ProviderData: data}
}

func (s *ProviderFlightService) CreateCoonsumerGroup(stream string, groupName string) error {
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

func (s *ProviderFlightService) ProccessFlightSearchRequest(ctx context.Context, groupName string, consumerName string, streamName string) {
	log.Info("Proccess Flight Search request")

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
				log.Error("Proccess Flight Search request error: ", err)
			}
			continue
		}

		for _, record := range stream {
			for _, msg := range record.Messages {
				log.Info("Proccess Flight Search msg: ", msg.ID)
				var flaight dto.FlightSearchProvider
				flaight.ID = msg.Values["id"].(string)
				flaight.From = msg.Values["from"].(string)
				flaight.To = msg.Values["to"].(string)
				flaight.Date = msg.Values["date"].(string)
				passenger, err := strconv.Atoi(msg.Values["passengers"].(string))
				if err != nil {
					log.Error("Proccess Flight Search request error: ", err)
				}
				flaight.Passengers = passenger
				listData := s.ProviderData.AllFlight()
				var dataFix []dto.Flight
				for _, flight := range listData {
					if flight.From == flaight.From && flight.To == flaight.To && strings.Contains(flight.DepartureTime, flaight.Date) {
						flight.SearchID = flaight.ID
						dataFix = append(dataFix, flight)
					}
				}
				fmt.Println(dataFix)
				if err := s.SendFlightSearchToResult("flight.search.results", dataFix); err != nil {
					log.Error("Proccess Flight Search request error: ", err)
				}
			}
		}
	}
}

func (s *ProviderFlightService) SendFlightSearchToResult(streamName string, flaights []dto.Flight) error {
	log.Info("Send flight search request")
	for _, flaigth := range flaights {
		dataFlaight := map[string]interface{}{
			"search_id":     flaigth.SearchID,
			"id":            flaigth.ID,
			"airlane":       flaigth.Airlane,
			"flight_number": flaigth.FlightNumber,
			"from":          flaigth.From,
			"to":            flaigth.To,
			"departur_time": flaigth.DepartureTime,
			"arrival_time":  flaigth.ArrivalTime,
			"price":         flaigth.Price,
			"currency":      flaigth.Currency,
			"available":     flaigth.Available,
		}

		_, err := s.Client.XAdd(context.Background(), &redis.XAddArgs{
			Stream: streamName,
			Values: dataFlaight,
		}).Result()
		if err != nil {
			return err
		}
	}

	return nil
}
