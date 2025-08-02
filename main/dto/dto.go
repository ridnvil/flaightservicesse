package dto

type FlightSearch struct {
	ID         string `json:"id"`
	From       string `json:"from"`
	To         string `json:"to"`
	Date       string `json:"date"`
	Passengers int    `json:"passengers"`
}

type Flight struct {
	ID            string `json:"id"`
	SearchID      string `json:"search_id"`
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
