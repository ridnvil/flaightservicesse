package data

import (
	"encoding/json"
	"flightsearchsse/provider/dto"
	"log"
	"os"
)

type ProviderData struct{}

func NewProviderData() *ProviderData {
	return &ProviderData{}
}

func (pd *ProviderData) AllFlight() []dto.Flight {
	file, err := os.Open("./provider/data/sample.json")
	if err != nil {
		log.Fatal(err)
	}
	defer file.Close()
	var flight []dto.Flight
	decoder := json.NewDecoder(file)
	err = decoder.Decode(&flight)
	if err != nil {
		log.Fatal(err)
	}
	return flight
}
