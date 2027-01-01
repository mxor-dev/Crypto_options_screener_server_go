package middleware

import (
	"crypto_options_screener/pkg/shared"
	"crypto_options_screener/pkg/workers"
	"fmt"
	"log/slog"
	"net/http"
	"strings"

	"github.com/gin-gonic/gin"
	"github.com/jackc/pgx/v5/pgxpool"
)

// многошаговая аутентификация
func AuthCheck(pool *pgxpool.Pool, allUsers *shared.AllUsersDataMu) gin.HandlerFunc {
	return func(c *gin.Context) {
		authHeader := c.GetHeader("Authorization")
		if authHeader == "" {
			slog.Error("Пустой заголовок запроса")
			c.AbortWithStatusJSON(http.StatusBadRequest, gin.H{"error": "Пустой заголовок запроса"})
			return
		}

		tokenString, found := strings.CutPrefix(authHeader, "Bearer ")
		if !found || tokenString == "" {
			slog.Error("Заголовок пустой или передан в неверном формате")
			c.AbortWithStatusJSON(http.StatusBadRequest, gin.H{"error": "Заголовок пустой или передан в неверном формате"})
			return
		}

		// Получим логин из JWT
		login, err := workers.CheckJwt(tokenString)
		if err != nil {
			slog.Error("Ошибка при расшифровке jwt", "err", err)
			c.AbortWithStatus(http.StatusInternalServerError)
			return
		}
		if login == "" {
			c.AbortWithStatusJSON(http.StatusUnauthorized, gin.H{"error": fmt.Sprintf("Пользователь %s не найден", login)})
			return
		}

		// Найдем пользователя по login (передаем контекст HTTP-запроса c.Request.Context())
		user, err := workers.GetUserData(c.Request.Context(), pool, allUsers, login)
		if err != nil {
			slog.Warn("Ошибка при поиске пользователя", "login", login, "err", err)
			c.AbortWithStatus(http.StatusInternalServerError)
			return
		}
		if user == nil {
			slog.Warn("Пользователь не найден", "login", login)
			c.AbortWithStatusJSON(http.StatusUnauthorized, gin.H{"error": fmt.Sprintf("Пользователь %s не найден", login)})
			return
		}

		slog.Warn("Пользователь найден", "login", user.Login)

		// Сохраняем пользователя в контекст запроса
		c.Set("user", user)

		// Пропускаем запрос дальше в роут
		c.Next()
	}
}

// получает пользователя из контекста gin
func GetUser(c *gin.Context) (*shared.UserData, bool) {

	//получим пользователя
	val, exists := c.Get("user")
	if !exists {
		return nil, false
	}

	//приведем тип val к типу пользователя
	user, ok := val.(*shared.UserData)
	if !ok || user == nil {
		return nil, false
	}

	return user, true
}
