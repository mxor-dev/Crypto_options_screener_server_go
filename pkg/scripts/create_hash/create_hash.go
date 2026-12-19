package main

import (
	"fmt"
	"log/slog"
	"os"

	"golang.org/x/crypto/bcrypt"
)

func main() {
	if len(os.Args) < 2 {
		slog.Error("Укажи пароль: go run main.go <пароль>")
	}

	hash, err := bcrypt.GenerateFromPassword([]byte(os.Args[1]), bcrypt.DefaultCost)
	if err != nil {
		slog.Error("Ошибка при создании ключа", "err", err)
	}

	fmt.Println(string(hash))
}
