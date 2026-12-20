package shared

import "sync"

type AllUsersDataMu struct {
	UsersData map[string]*UserData
	sync.RWMutex
}

type UserData struct {
	Login    string `json:"login"`
	PassHash string `json:"-"`

	BybitApiKey             string `json:"bybit_api_key"`
	BybitApiSecretEncrypted []byte `json:"-"` // Никогда не попадет в JSON при отправке клиенту

	FeeRates map[string]FeeRates `json:"fee_rates"`
}
