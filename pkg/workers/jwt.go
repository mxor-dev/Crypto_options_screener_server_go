package workers

import (
	"fmt"
	"os"
	"time"

	"github.com/golang-jwt/jwt/v5"
)

// генерирует jwt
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

// проверяет jwt
func CheckJwt(tokenString string) (string, error) {

	token, err := jwt.Parse(tokenString, func(token *jwt.Token) (any, error) {
		if _, ok := token.Method.(*jwt.SigningMethodHMAC); !ok {
			return nil, fmt.Errorf("неверный алгоритм подписи: %v", token.Header["alg"])
		}
		return []byte(os.Getenv("JWT_SECRET")), nil // подставьте ваш секретный ключ
	})
	if err != nil {
		return "", err
	}

	if !token.Valid {
		return "", fmt.Errorf("токен невалиден")
	}

	login, err := token.Claims.GetSubject()
	if err != nil || login == "" {
		return "", fmt.Errorf("в токене отсутствует логин")
	}

	return login, nil
}
