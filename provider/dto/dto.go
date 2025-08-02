package dto

type FlightSearchProvider struct {
	ID         string `redis:"id"`
	From       string `json:"from"`
	To         string `json:"to"`
	Date       string `json:"date"`
	Passengers int    `json:"passengers"`
}

type Flight struct {
	SearchID      string `json:"search_id"`
	ID            string `json:"id"`
	Airlane       string `json:"airlane"`
	FlightNumber  string `json:"flight_number"`
	From          string `json:"from"`
	To            string `json:"to"`
	DepartureTime string `json:"departure_time"`
	ArrivalTime   string `json:"arrival_time"`
	Price         int64  `json:"price"`
	Currency      string `json:"currency"`
	Available     bool   `json:"available"`
}
