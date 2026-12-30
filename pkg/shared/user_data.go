package shared

import (
	"sync"
	"time"
)

type AllUsersDataMu struct {
	UsersData       map[string]*UserData
	DeleteTimeDelta time.Duration
	sync.RWMutex
}

type UserData struct {
	Login    string `json:"login"`
	PassHash string `json:"-"`

	FeeRates map[string]FeeRates `json:"fee_rates"`
	ApiKeys  map[string]ApiKeys  `json:"api_keys"`

	DeleteTime time.Time
}
