package shared

import (
	"sync"
	"time"
)

type RvConeDataMu struct {
	IsActive bool
	Contract string
	Category string
	Interval string
	Limit    int

	ConeLines    ConeLines
	ForecastLine ForcastLine

	Ts time.Time
	sync.RWMutex
}
type RvConeDataToSave struct {
	IsActive     bool
	Contract     string
	Category     string
	Interval     string
	Limit        int
	ConeLines    ConeLines
	ForecastLine ForcastLine
}

type ConeLines struct {
	DTE     []int     `json:"dte"`
	Min     []float64 `json:"min"`
	P10     []float64 `json:"p10"`
	P25     []float64 `json:"p25"`
	Median  []float64 `json:"median"`
	P75     []float64 `json:"p75"`
	P90     []float64 `json:"p90"`
	Max     []float64 `json:"max"`
	Current []float64 `json:"current"`
}

type ForcastLine struct {
	DTE      []int     `json:"dte"`
	Forecast []float64 `json:"forecast"`
}
