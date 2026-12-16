package shared

type UserData struct {
	Login    string              `json:"name"`
	Jwt      string              `json:"role"`
	FeeRates map[string]FeeRates `json:"fee_rates"`
}

// создает и инициализирует нового пользователя
func NewUserData(allExchanges map[string]*ExchangeData, login string, jwt string) *UserData {

	// Выделяем память сразу под количество бирж
	feeRates := make(map[string]FeeRates, len(allExchanges))

	for key := range allExchanges {
		// Проверяем, что указатель на биржу не nil, чтобы избежать паники
		if allExchanges[key] != nil {
			feeRates[key] = allExchanges[key].FeeRates
		}
	}

	return &UserData{
		Login:    login,
		Jwt:      jwt,
		FeeRates: feeRates,
	}
}
