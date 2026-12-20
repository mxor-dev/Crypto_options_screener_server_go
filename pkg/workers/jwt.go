package workers

import (
	"os"
	"time"

	"github.com/golang-jwt/jwt/v5"
)

func GenerateJWT(login string) (string, error) {
	// Читаем секрет из .env
	secretKey := []byte(os.Getenv("JWT_SECRET"))

	// Создаем полезную нагрузку (claims)
	claims := jwt.MapClaims{
		"sub": login,                                 // Идентификатор/логин пользователя
		"iat": time.Now().Unix(),                     // Время выдачи
		"exp": time.Now().Add(24 * time.Hour).Unix(), // Срок жизни (24 часа)
	}

	// Создаем токен с алгоритмом подписи HS256
	token := jwt.NewWithClaims(jwt.SigningMethodHS256, claims)

	// Подписываем токен секретным ключом
	tokenString, err := token.SignedString(secretKey)
	if err != nil {
		return "", err
	}

	return tokenString, nil
}
