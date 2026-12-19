package main

import (
	"context"
	"fmt"
	"log/slog"
	"net/url"
	"os"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/joho/godotenv"
	"golang.org/x/crypto/bcrypt"
)

func main() {
	if len(os.Args) < 3 {
		slog.Error("Использование: go run <путь>create_user <логин> <пароль>")
		os.Exit(1)
	}

	if err := godotenv.Load(); err != nil {
		slog.Warn("Файл .env не найден, читаем системные переменные окружения")
	}

	// Переводим логин в нижний регистр и убираем пробелы по краям
	login := strings.ToLower(strings.TrimSpace(os.Args[1]))
	password := os.Args[2]

	hash, err := bcrypt.GenerateFromPassword([]byte(password), bcrypt.DefaultCost)
	if err != nil {
		slog.Error("Ошибка хеширования", "err", err)
		os.Exit(1)
	}

	u := &url.URL{
		Scheme: "postgres",
		User:   url.UserPassword(os.Getenv("DB_USER"), os.Getenv("DB_PASSWORD")),
		Host:   fmt.Sprintf("%s:%s", os.Getenv("DB_HOST"), os.Getenv("DB_PORT")),
		Path:   os.Getenv("DB_NAME"),
	}

	ctx := context.Background()
	conn, err := pgx.Connect(ctx, u.String())
	if err != nil {
		slog.Error("Ошибка подключения к БД", "err", err)
		os.Exit(1)
	}
	defer conn.Close(ctx)

	query := `INSERT INTO all_users_data (login, pass_hash, registry_time) VALUES ($1, $2, $3)`
	_, err = conn.Exec(ctx, query, login, string(hash), time.Now().UnixMilli())
	if err != nil {
		slog.Error("Ошибка создания пользователя", "err", err)
		os.Exit(1)
	}

	slog.Info("Пользователь успешно создан", "login", login)
}
