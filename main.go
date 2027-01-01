package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"net/url"
	"os"
	"os/signal"
	"path/filepath"
	"slices"
	"strings"
	"syscall"
	"time"

	"crypto_options_screener/pkg/exchanges/bybit"
	"crypto_options_screener/pkg/middleware"
	"crypto_options_screener/pkg/shared"
	"crypto_options_screener/pkg/workers"

	"github.com/gin-contrib/cors"
	"github.com/gin-gonic/gin"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/joho/godotenv"
	"github.com/lmittmann/tint"
	"golang.org/x/crypto/bcrypt"
)

func main() {

	//------- ЛОГГЕР

	// Обработчик текста логов
	handler := tint.NewTextHandler(os.Stdout, &tint.Options{
		Level:      slog.LevelDebug, // Уровень логирования
		TimeFormat: time.Kitchen,    // Короткое время (например, 15:04)
		AddSource:  true,            // Имя файла модуля и номер строки!

		//фоорматтер для вывода атрибутов - выводим "имя_файла:номер_строки имя_функции"
		ReplaceAttr: func(groups []string, a slog.Attr) slog.Attr {
			// Проверяем, что обрабатываем системное поле источника (source)
			if a.Key == slog.SourceKey {
				if source, ok := a.Value.Any().(*slog.Source); ok {
					// Получаем только чистое имя функции без пути к пакету
					funcName := source.Function
					if idx := strings.LastIndex(funcName, "."); idx != -1 {
						funcName = funcName[idx+1:]
					}
					// Форматируем вывод в виде: [функция -> файл:строка]
					a.Value = slog.StringValue(fmt.Sprintf("%s:%d %s", filepath.Base(source.File), source.Line, funcName))
				}
			}
			return a
		},
	})

	//логгер
	logger := slog.New(handler)

	//установим логгер по умолчанию
	slog.SetDefault(logger)

	slog.Info("Старт приложения")

	//------- ГЛАВНЫЙ КОНТЕКСТ

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	//------- ПЕРЕМЕННЫЕ ОКРУЖЕНИЯ

	//загрузим переменные окружения
	if err := godotenv.Load(); err != nil {
		slog.Error("Ошибка при загрузке файла .env")
	}

	//------- БАЗА ДАННЫХ

	//сформируем url для подключения к бд - поскольку в пароле могут быть @ и другие символы, формировать нужно именно так
	u := &url.URL{
		Scheme: "postgres",
		User:   url.UserPassword(os.Getenv("DB_USER"), os.Getenv("DB_PASSWORD")),
		Host:   fmt.Sprintf("%s:%s", os.Getenv("DB_HOST"), os.Getenv("DB_PORT")),
		Path:   os.Getenv("DB_NAME"),
	}

	//сформируем строку для подключения к БД
	dbUrl := u.String()

	pool, err := pgxpool.New(context.Background(), dbUrl)
	if err != nil {
		slog.Error("Не удалось создать пул соединений для базы данных", "error", err)
		os.Exit(1)
	}
	defer pool.Close()

	//тест соединение с бд
	err = pool.Ping(context.Background())
	if err != nil {
		slog.Error("Не удалось подключиться к базе данных", "error", err)
		os.Exit(1)
	}

	slog.Info("Соединение с базой данных установлено.")

	//------ ГЛОБАЛЬНЫЕ ПЕРЕМЕННЫЕ ------------------

	//настройки для всех бирж в виде хеш-таблицы
	allExchanges := map[string]*shared.ExchangeData{
		"Bybit": {
			IsActive:     true,
			ExchangeName: "Bybit",
			AllSymbols: map[string]*shared.SymbolData{
				"BTC":  {Symbol: "BTC", FetchFilter: []string{"spot", "linear", "option"}, RvConeData: shared.RvConeDataMu{IsActive: true, Contract: "BTCUSDT", Category: "perpetual", Interval: "15m", Limit: 35000}},
				"DOGE": {Symbol: "DOGE", FetchFilter: []string{"spot", "linear", "option"}},
				"ETH":  {Symbol: "ETH", FetchFilter: []string{"spot", "linear", "option"}},
				// "HYPE": {Symbol: "HYPE", FetchFilter: []string{"linear", "option"}},
				// "MNT":  {Symbol: "MNT", FetchFilter: []string{"linear", "option"}},
				// "MU":   {Symbol: "MU", FetchFilter: []string{"linear", "option"}},
				"NVDA": {Symbol: "NVDA", FetchFilter: []string{"linear", "option"}}, //*
				// "QQQ":  {Symbol: "QQQ", FetchFilter: []string{"linear", "option"}},
				// "SKHY": {Symbol: "SKHY", FetchFilter: []string{"linear", "option"}},
				// "SNDK": {Symbol: "SNDK", FetchFilter: []string{"linear", "option"}},
				// "SOL":  {Symbol: "SOL", FetchFilter: []string{"linear", "option"}},
				// "SOXL": {Symbol: "SOXL", FetchFilter: []string{"linear", "option"}},
				"SPCX": {Symbol: "SPCX", FetchFilter: []string{"linear", "option"}}, //*
				// "TSLA": {Symbol: "TSLA", FetchFilter: []string{"linear", "option"}},
				// "XAUT": {Symbol: "XAUT", FetchFilter: []string{"linear", "option"}},
				// "XRP":  {Symbol: "XRP", FetchFilter: []string{"linear", "option"}},
			},
			FetchIntervals: shared.FetchIntervals{
				RestDataGetInterval:          50 * time.Millisecond,
				HistoryKlinesDataGetInterval: 1 * time.Second,
				TickersDataGetInterval:       10 * time.Second,

				// KlineDeleteDeltaTime : 30 * time.Second,
				// KlineDeleteDeltaTime: 2 * time.Minute,
				KlineDeleteDeltaTime: 1 * time.Hour,

				WsDeadLineDelta:     30 * time.Second,
				WsCmdMsgDeleteDelta: 30 * time.Second, //дальше уже вебсокет отключается
			},
			KlineLimit: "1000",
			FeeRates: shared.FeeRates{
				Spot: shared.FeeRatesSpot{
					MakerFeeRate: 0.1,
					TakerFeeRate: 0.31,
				},
				Futures: shared.FeeRatesFutures{
					MakerFeeRate: 0.02,
					TakerFeeRate: 0.055,
				},
				Options: shared.FeeRatesOptions{
					MaxPartRate:        7,
					LiquidationFeeRate: 0.2,
					MakerFeeRate:       0.02,
					TakerFeeRate:       0.03,
					ExpirationFeeRate:  0.015,
				},
			},
			ApiKeys: []shared.ApiKey{
				{Type: "api_key", Value: ""},
				{Type: "api_secret", Value: ""},
			},
		},
		"Mexc": {
			IsActive:     true,
			ExchangeName: "Mexc",
			AllSymbols:   map[string]*shared.SymbolData{},
			FetchIntervals: shared.FetchIntervals{
				RestDataGetInterval:    200 * time.Millisecond,
				TickersDataGetInterval: 10 * time.Second,
			},
			KlineLimit: "1000",
			FeeRates: shared.FeeRates{
				Spot: shared.FeeRatesSpot{
					MakerFeeRate: 0,
					TakerFeeRate: 0,
				},
				Futures: shared.FeeRatesFutures{
					MakerFeeRate: 0,
					TakerFeeRate: 0,
				},
				Options: shared.FeeRatesOptions{
					MaxPartRate:        0,
					LiquidationFeeRate: 0,
					MakerFeeRate:       0,
					TakerFeeRate:       0,
					ExpirationFeeRate:  0,
				},
			},
			ApiKeys: []shared.ApiKey{
				{Type: "api_key", Value: ""},
				{Type: "api_secret", Value: ""},
			},
		},
	}

	//выделим комиссии по дефолту
	feeRatesDefault := make(map[string]shared.FeeRates, len(allExchanges))

	for key := range allExchanges {
		//запишем данные по комиссиям
		feeRatesDefault[key] = allExchanges[key].FeeRates
	}

	//выделим api_keys по дефолту
	apiKeysDefault := make(map[string]shared.ApiKeys, len(allExchanges))

	for key := range allExchanges {
		//запишем данные api_keys
		apiKeysDefault[key] = allExchanges[key].ApiKeys
	}

	// для каждой биржи - ЗАПОЛНИМ НАЧАЛЬНЫЕ ДАННЫЕ СТРУКТУР
	for exchangeName := range allExchanges {

		// Перебираем символы внутри конкретной биржи по ключу (symbolName)
		for symbolName := range allExchanges[exchangeName].AllSymbols {

			// Получаем ПРЯМОЙ указатель на объект в мапе, чтобы менять оригинал
			symbolData := allExchanges[exchangeName].AllSymbols[symbolName]

			// Инициализируем пустую структуру для тикеров
			symbolData.TickersData = shared.TickersDataMu{}

		}

		// Инициализируем мапу клайнов (Мьютексы на старте лочить НЕ НУЖНО)
		allExchanges[exchangeName].AllKlineData = shared.KlineDataMapMu{
			KlineDataMap: make(map[string]*shared.KlineDataMu),
		}

		allExchanges[exchangeName].Ws = map[string]*shared.WsData{}

		//счетчик ID
		allExchanges[exchangeName].GenID = &shared.GenIDMu{}

	}

	//--------- ЗАГРУЗКА ДАННЫХ ПОЛЬЗОВАТЕЛЕЙ ------------------

	allUsers := shared.AllUsersDataMu{
		UsersData:       make(map[string]*shared.UserData),
		DeleteTimeDelta: 15 * time.Minute,
	}

	//****** ОСНОВНОЙ ЦИКЛ - ОБРАБОТКА ДАННЫХ СО ВСЕХ БИРЖ *********************************************************************

	//для каждой биржи
	for exKey := range allExchanges {

		slog.Info("Состояние биржи", "exchangeName", allExchanges[exKey].ExchangeName, "IsActive", allExchanges[exKey].IsActive)

		//если биржа активна
		if allExchanges[exKey].IsActive {

			//выберем имя биржи
			switch exKey {
			case "Bybit":
				//создадим клиента
				allExchanges[exKey].Client = bybit.New("public_data", "public_data")

				slog.Info("Создан клиент для биржи", "exchangeName", exKey)
			case "Mexc":
				slog.Info("Создание клиента для биржи будет реализовано позднее", "exchangeName", exKey)
			default:
				slog.Warn("Неизвестная биржа", "exchangeName", exKey)
			}

			//если клиент для биржи создан
			if allExchanges[exKey].Client != nil {
				//тесты

				//просчет волатильности
				// err = volatility.RunExample(ctx, pool)
				// if err != nil {
				// 	slog.Error("Ошибка при определении волатильности", "err", err)
				// }

				// workers.GetKlineDataHistory(pool, "kline_data_15m", allExchanges["Bybit"], "BTCUSDT", "perpetual", "15m", 35000)

				// os.Exit(0)
				//запускаем воркеры

				//получим информацию для всех монет на бирже
				workers.GetAllSymbolsInfo(pool, allExchanges[exKey])

				//запускаем горутину воркера для получения обновления данных TickersData по таймеру
				go workers.GetTickersDataSequentialTimer(ctx, pool, allExchanges[exKey])

				//запускаем горутину воркера для получения обновления данных KlineData по таймеру
				go workers.GetKlineDataSequentialTimer(ctx, pool, allExchanges[exKey])

				//в зависимости от биржи для получения последней свечи могут использоваться один или два ws воркера
				switch exKey {
				case "Bybit":
					//запускаем ws воркера для получения данных по spot
					err = workers.StartWebSocket(ctx, allExchanges[exKey], "spot", allExchanges[exKey].Client.GetBaseEndpointSpot())
					if err != nil {
						slog.Error("Ошибка при старте ws worker", "exchangeName", allExchanges[exKey], "baseEndPoint", allExchanges[exKey].Client.GetBaseEndpointSpot())
					}

					//запускаем ws воркера для получения данных по linear
					err = workers.StartWebSocket(ctx, allExchanges[exKey], "linear", allExchanges[exKey].Client.GetBaseEndpointLinear())
					if err != nil {
						slog.Error("Ошибка при старте ws worker", "exchangeName", allExchanges[exKey], "baseEndPoint", allExchanges[exKey].Client.GetBaseEndpointLinear())
					}

				case "Mexc":
					slog.Info("Запуск ws worker для биржи будет реализовано позднее", "exchangeName", exKey)
				}

				//запуск воркера для получения данных конуса волатильности
				go workers.GetRvConeDataSequentialTimer(ctx, pool, allExchanges[exKey])

				//запускаем воркера для получения данных по опционам по таймеру - нужно ли это???????
				// go workers.GetOptionsDataTimer(ctx, pool, exchangeVal)

				//запуск воркера для сохранения данных - нужно ли это???????
				// go workers.SaveSymbolDataToDbTimer(ctx, pool, exchangeVal)

				//запуск воркера для очистки klineData
				go workers.ExpiredDataDeleteTimer(ctx, allExchanges[exKey], 10*time.Second)

				// запуск воркера для отображения основных параметров сервера
				go workers.GetExchangeStateTimer(ctx, allExchanges[exKey], 10*time.Second)

			}
		}
	}

	//запустим таймер удаления просроченных пользователей
	go workers.UserDeleteTimer(ctx, &allUsers)

	//запуск воркера для получения статистики сервера
	go workers.GetMemStatsTimer(ctx, 60*time.Second)

	//------- HTTP СЕРВЕР

	//порт http сервера
	httpServerPort := os.Getenv("HTTP_SERVER_PORT")

	//переведем gin в режим релиза
	gin.SetMode(gin.ReleaseMode)

	//создадим роутер
	r := gin.New()

	//разрешаем и конфигурируем cors на основе дефолтных настроек
	corsConfig := cors.DefaultConfig()
	corsConfig.AllowAllOrigins = true
	corsConfig.AllowHeaders = []string{"Origin", "Content-Length", "Content-Type", "Authorization"}
	r.Use(cors.New(corsConfig))

	//главная страница
	r.GET("/ping", func(c *gin.Context) {
		c.String(200, "ok")
	})
	//логин и получение jwt
	r.POST("/api/login", func(c *gin.Context) {

		type LoginRequest struct {
			Login    string `json:"login"`
			Password string `json:"password"`
		}

		var req LoginRequest

		//получим данные данные запроса
		if err := c.ShouldBindJSON(&req); err != nil {

			slog.Error("Ошибка в запросе: неверный формат данных", "url", "/api/Login", "req", req)

			// Если прислали невалидный JSON или типы данных не совпали, возвращаем ошибку 400
			c.JSON(400, gin.H{"error": "Ошибка в запросе: неверный формат данных"})
			return
		}

		//найдем пользователя по login
		user, err := workers.GetUserData(ctx, pool, &allUsers, req.Login)
		if err != nil {
			slog.Warn("Ошибка при поиске пользователя", "login", req.Login, "err", err)
			c.JSON(400, gin.H{"error": "Пользователь не найден"})
			return
		}

		//проверим пароль
		err = bcrypt.CompareHashAndPassword([]byte(user.PassHash), []byte(req.Password))
		if err != nil {

			slog.Error("Ошибка в запросе: неверный пароль", "url", "/api/Login", "err", err.Error(), "req", req, "user.PassHash", user.PassHash)

			c.JSON(400, gin.H{"error": "Неверный пароль"})
			return
		}

		//выпишем пользователю jwt
		tokenString, err := workers.GenerateJWT(user.Login)
		if err != nil {
			c.JSON(500, gin.H{"error": "Внутренняя ошибка сервера"})
			return
		}

		// Отправляем токен в JSON
		c.JSON(http.StatusOK, gin.H{
			"login":     user.Login,
			"jwt":       tokenString,
			"fee_rates": user.FeeRates,
		})

	})
	//данные пользователя
	r.GET("/api/user_data", func(c *gin.Context) {

		type UserDataResponse struct {
			Login    string                     `json:"login"`
			Jwt      string                     `json:"jwt"`
			FeeRates map[string]shared.FeeRates `json:"fee_rates"`
		}

		//пустой пользователь с базовыми комиссиями
		response := UserDataResponse{
			Login:    "default_user",
			Jwt:      "",
			FeeRates: feeRatesDefault,
		}

		authHeader := c.GetHeader("Authorization")

		slog.Warn("Заголовок авторизации", "authHeader", authHeader)

		//если заголовок пустой
		if authHeader == "" {

			slog.Warn("Отправлены базовые комиссии", "feeRatesDefault", feeRatesDefault)

			//отправим ответ неавторизованный пользователь с базовыми комиссиями
			c.JSON(200, response)
			return
		}

		tokenString, found := strings.CutPrefix(authHeader, "Bearer ")
		if !found || tokenString == "" {
			// Заголовок пустой или передан в неверном формате (без Bearer)
			//отправим ответ неавторизованный пользователь с базовыми комиссиями
			c.JSON(200, response)
			return
		}

		//получим логин из jwt
		login, err := workers.CheckJwt(tokenString)
		if err != nil {

			slog.Warn("Получена ошибка при расшифровке jwt", "err", err)

			//отправим ответ неавторизованный пользователь с базовыми комиссиями
			c.JSON(200, response)
			return
		}
		if login == "" {
			c.JSON(401, gin.H{"error": fmt.Sprintf("Пользователь %s не найден", login)})
			return
		}

		//найдем пользователя по login
		user, err := workers.GetUserData(ctx, pool, &allUsers, login)
		if err != nil {
			slog.Warn("Ошибка при поиске пользователя", "login", login, "err", err)
			c.JSON(200, response)
			return
		}
		if user == nil {
			slog.Warn("Пользователь не найден", "login", login)
			c.JSON(401, gin.H{"error": fmt.Sprintf("Пользователь %s не найден", login)})
			return
		}

		//заполним данные пользователя
		response = UserDataResponse{
			Login:    login,
			Jwt:      tokenString,
			FeeRates: user.FeeRates,
		}

		c.JSON(200, response)
	})
	//комиссии по умолчанию
	r.GET("/api/fee_rates_default", func(c *gin.Context) {

		type FeeRatesDefaultResponse struct {
			FeeRatesDefault map[string]shared.FeeRates `json:"fee_rates_default"`
		}

		//пустой пользователь с базовыми комиссиями
		response := FeeRatesDefaultResponse{
			FeeRatesDefault: feeRatesDefault,
		}

		c.JSON(200, response)

	})
	//сохранение комиссий
	r.POST("/api/fee_rates_save", func(c *gin.Context) {

		type FeeRatesSaveRequest struct {
			Jwt      string                     `json:"jwt"`
			FeeRates map[string]shared.FeeRates `json:"fee_rates"`
		}

		var req FeeRatesSaveRequest

		//получим данные данные запроса
		if err := c.ShouldBindJSON(&req); err != nil {

			slog.Error("Ошибка в запросе: неверный формат данных", "url", "/api/fee_rates_save", "req", req)

			// Если прислали невалидный JSON или типы данных не совпали, возвращаем ошибку 400
			c.JSON(400, gin.H{"error": "Ошибка в запросе: неверный формат данных"})
			return
		}

		authHeader := c.GetHeader("Authorization")

		// slog.Warn("Заголовок авторизации", "authHeader", authHeader)

		//если заголовок пустой
		if authHeader == "" {

			slog.Error("Пустой заголовок запроса", "feeRatesDefault", feeRatesDefault)

			c.JSON(400, gin.H{"error": "Пустой заголовок запроса"})
			return
		}

		tokenString, found := strings.CutPrefix(authHeader, "Bearer ")
		if !found || tokenString == "" {

			slog.Error("Заголовок пустой или передан в неверном формате (без Bearer)", "feeRatesDefault", feeRatesDefault)

			c.JSON(400, gin.H{"error": "Заголовок пустой или передан в неверном формате (без Bearer)"})
			return
		}

		//получим логин из jwt
		login, err := workers.CheckJwt(tokenString)
		if err != nil {

			slog.Error("Ошибка при расшифровке jwt", "err", err)

			c.Status(500)
			return
		}
		if login == "" {
			c.JSON(401, gin.H{"error": fmt.Sprintf("Пользователь %s не найден", login)})
			return
		}

		//найдем пользователя по login
		user, err := workers.GetUserData(ctx, pool, &allUsers, login)
		if err != nil {
			slog.Warn("Ошибка при поиске пользователя", "login", login, "err", err)
			c.Status(500)
			return
		}
		if user == nil {
			slog.Warn("Пользователь не найден", "login", login)
			c.JSON(401, gin.H{"error": fmt.Sprintf("Пользователь %s не найден", login)})
			return
		}

		//изменим комиссии пользователя
		user.FeeRates = req.FeeRates

		//сохраним комиссии в базе данных
		err = workers.SaveFeeRateToDB(ctx, pool, user)
		if err != nil {
			slog.Error("Ошибка при сохранении FeeRates", "err", err)

			c.Status(500)
			return
		}

		c.Status(200)

	})
	//получение api_keys
	r.GET("/api/api_keys", func(c *gin.Context) {

		authHeader := c.GetHeader("Authorization")

		// slog.Warn("Заголовок авторизации", "authHeader", authHeader)

		//если заголовок пустой
		if authHeader == "" {

			slog.Error("Пустой заголовок запроса", "api_keys_default", feeRatesDefault)

			c.JSON(400, gin.H{"error": "Пустой заголовок запроса"})
			return
		}

		tokenString, found := strings.CutPrefix(authHeader, "Bearer ")
		if !found || tokenString == "" {

			slog.Error("Заголовок пустой или передан в неверном формате (без Bearer)", "api_keys_default", feeRatesDefault)

			c.JSON(400, gin.H{"error": "Заголовок пустой или передан в неверном формате (без Bearer)"})
			return
		}

		//получим логин из jwt
		login, err := workers.CheckJwt(tokenString)
		if err != nil {

			slog.Error("Ошибка при расшифровке jwt", "err", err)

			c.Status(500)
			return
		}
		if login == "" {
			c.JSON(401, gin.H{"error": fmt.Sprintf("Пользователь %s не найден", login)})
			return
		}

		//найдем пользователя по login
		user, err := workers.GetUserData(ctx, pool, &allUsers, login)
		if err != nil {
			slog.Warn("Ошибка при поиске пользователя", "login", login, "err", err)
			c.Status(500)
			return
		}
		if user == nil {
			slog.Warn("Пользователь не найден", "login", login)
			c.JSON(401, gin.H{"error": fmt.Sprintf("Пользователь %s не найден", login)})
			return
		}

		slog.Warn("Пользователь найден", "login", user.Login)

		//сформируем map для ключей пользователя
		securedApiKeys := make(map[string]shared.ApiKeys, len(user.ApiKeys))

		//заблокируем всех пользователей для изменения
		allUsers.Lock()
		//для каждой биржи
		for exchangeKey := range user.ApiKeys {

			//создадим новый набор ключей
			securedApiKeys[exchangeKey] = []shared.ApiKey{}

			//для каждого ключа и каждой биржи
			for apiKey := range user.ApiKeys[exchangeKey] {

				//если ключ имеет пустое значение
				if user.ApiKeys[exchangeKey][apiKey].Value == "" {
					//копируем ключ
					securedApiKeys[exchangeKey] = append(securedApiKeys[exchangeKey], user.ApiKeys[exchangeKey][apiKey])

					continue
				}

				//если это определенная биржи и определенный ключ и ключ не ""
				if exchangeKey == "Bybit" && user.ApiKeys[exchangeKey][apiKey].Type == "api_secret" {

					//скрытый ключ
					hiddenKey := shared.ApiKey{
						Type:  user.ApiKeys[exchangeKey][apiKey].Type,
						Value: "***...***",
					}
					//добавим скрытый ключ
					securedApiKeys[exchangeKey] = append(securedApiKeys[exchangeKey], hiddenKey)

					continue
				}
				//если это определенная биржи и определенный ключ и ключ не ""
				if exchangeKey == "Mexc" && user.ApiKeys[exchangeKey][apiKey].Type == "api_secret" {

					//скрытый ключ
					hiddenKey := shared.ApiKey{
						Type:  user.ApiKeys[exchangeKey][apiKey].Type,
						Value: "***...***",
					}
					//добавим скрытый ключ
					securedApiKeys[exchangeKey] = append(securedApiKeys[exchangeKey], hiddenKey)

					continue
				}

				//замаскированный ключ
				maskedKey := shared.ApiKey{
					Type:  user.ApiKeys[exchangeKey][apiKey].Type,
					Value: workers.MaskApiKey(user.ApiKeys[exchangeKey][apiKey].Value),
				}

				//копируем элемент в массив
				securedApiKeys[exchangeKey] = append(securedApiKeys[exchangeKey], maskedKey)
			}
		}
		//отодвинем время удаления пользователя
		user.DeleteTime = time.Now().UTC().Add(allUsers.DeleteTimeDelta)
		allUsers.Unlock()

		//отправим защищенные ключи
		c.JSON(200, gin.H{
			"api_keys": securedApiKeys,
		})

	})
	//получение api_keys
	r.POST("/api/api_keys_save", middleware.AuthCheck(pool, &allUsers), func(c *gin.Context) {

		type ApiKEysSaveRequest struct {
			ApiKeys map[string]shared.ApiKeys `json:"api_keys"`
		}

		var req ApiKEysSaveRequest

		//получим данные данные запроса
		if err := c.ShouldBindJSON(&req); err != nil {

			slog.Error("Ошибка в запросе: неверный формат данных", "url", "/api/api_keys_save", "err", err, "req", req)
			c.JSON(http.StatusBadRequest, gin.H{"error": "Ошибка в запросе: неверный формат данных"})
			return
		}

		//получим пользователя
		user, ok := middleware.GetUser(c)
		if !ok {
			slog.Error("Пользователь не найден в контексте Gin")
			c.JSON(http.StatusUnauthorized, gin.H{"error": "Пользователь не авторизован"})
			return
		}

		//переведем map в JSON-байты для колонки JSONB
		apiKeysJSON, err := json.Marshal(req.ApiKeys)
		if err != nil {
			slog.Error("Ошибка сериализации api_keys в JSON", "err", err)
			c.Status(http.StatusInternalServerError)
			return
		}

		//запрос
		query := `
			UPDATE all_users_data
			SET api_keys = $1::jsonb
			WHERE login = $2
		`

		//выполним запрос к бд
		cmdTag, err := pool.Exec(ctx, query, apiKeysJSON, user.Login)
		if err != nil {
			slog.Error("Ошибка выполнения UPDATE в бд", "err", err)
			c.Status(http.StatusInternalServerError)
			return
		}

		// Проверяем, что строка с таким пользователем действительно обновилась
		if cmdTag.RowsAffected() == 0 {
			slog.Error("Пользователь не найден в бд", "user.Login", user.Login)
			c.Status(http.StatusInternalServerError)
			return
		}

		//заблокируем всех пользователей для изменения
		allUsers.Lock()

		//изменим данные пользователя в памяти
		user.ApiKeys = req.ApiKeys

		//отодвинем время удаления пользователя
		user.DeleteTime = time.Now().UTC().Add(allUsers.DeleteTimeDelta)

		allUsers.Unlock()

		//запрос выполнен успешно
		c.Status(http.StatusOK)
	})
	//информация по всем биржам и символам
	r.GET("/api/all_exchanges_info", func(c *gin.Context) {

		slog.Debug("Получен запрос GET", "url", "/api/all_exchanges_info")

		//локальный тип для ExchangeInfo - в него может быть придется положить еще что то
		type LocalExchangeInfo struct {
			AllSymbolsInfo map[string]shared.SymbolInfo `json:"all_symbols_info"`
		}

		//инициализируем ответ в виде хеш таблицы
		exchangesData := make(map[string]LocalExchangeInfo)

		for exchangeKey := range allExchanges {

			//локальные данные по символу
			localAllSymbolsInfo := make(map[string]shared.SymbolInfo)

			//для каждого символа
			for symbolKey := range allExchanges[exchangeKey].AllSymbols {
				//запишем данные по символу в хеш таблицу
				localAllSymbolsInfo[symbolKey] = allExchanges[exchangeKey].AllSymbols[symbolKey].Info.GetInfo()
			}

			//создадим экземпляр
			var exchangeInfo LocalExchangeInfo
			exchangeInfo.AllSymbolsInfo = localAllSymbolsInfo

			//запишем в хеш таблицу биржи хеш таблицу с данные по символам
			exchangesData[exchangeKey] = exchangeInfo
		}
		c.JSON(200, exchangesData)
	})
	//информация по свечам kline
	r.POST("/api/kline_data", func(c *gin.Context) {

		//структура данных запроса
		type KlineRequest struct {
			ExchangeName string `json:"exchange_name"`
			Symbol       string `json:"symbol"`
			Contract     string `json:"contract"`
			Category     string `json:"category"`
			Interval     string `json:"interval"`
		}

		//переменная для запроса
		var req KlineRequest

		//структура данных ответа
		type KlineResponse struct {
			ExchangeName string     `json:"exchange_name"`
			Symbol       string     `json:"symbol"`
			Contract     string     `json:"contract"`
			Category     string     `json:"category"`
			Interval     string     `json:"interval"`
			Klines       [][]string `json:"klines"`
			Ts           int64      `json:"ts"`
		}

		// парсим данные
		if err := c.ShouldBindJSON(&req); err != nil {

			slog.Error("Ошибка в запросе: неверный формат данных", "url", "/api/kline_data", "req", req)

			// Если прислали невалидный JSON или типы данных не совпали, возвращаем ошибку 400
			c.JSON(http.StatusBadRequest, gin.H{"error": "Ошибка в запросе: неверный формат данных"})
			return
		}

		slog.Debug("Получен запрос POST", "url", "/api/kline_data", "req", req)

		//проверим есть ли такая биржа
		exchange, ok := allExchanges[req.ExchangeName]
		if !ok {
			slog.Error("Ошибка в запросе: такой биржи не существует", "url", "/api/kline_data", "req", req)

			// Если прислали невалидный JSON или типы данных не совпали, возвращаем ошибку 400
			c.JSON(http.StatusBadRequest, gin.H{"error": "Ошибка в запросе: такой биржи не существует"})
			return
		}
		//проверим есть ли такой символ
		_, ok = exchange.AllSymbols[req.Symbol]
		if !ok {
			slog.Error("Ошибка в запросе: такого символа не существует", "url", "/api/kline_data", "req", req)

			// Если прислали невалидный JSON или типы данных не совпали, возвращаем ошибку 400
			c.JSON(http.StatusBadRequest, gin.H{"error": "Ошибка в запросе: такой символ не существует"})
			return
		}

		//составим начальный ответ
		response := KlineResponse{
			ExchangeName: req.ExchangeName,
			Symbol:       req.Symbol,
			Contract:     "",
			Category:     "",
			Interval:     "",
			Klines:       [][]string{},
		}

		//получим ключ
		key, err := exchange.Client.MakeKlineKey(req.Contract, req.Category, req.Interval)
		if err != nil {
			slog.Error("Ошибка при получении ключа", "url", "/api/kline_data", "req", req)
			return
		}
		exchange.AllKlineData.RLock()
		KlineDataMu, ok := exchange.AllKlineData.KlineDataMap[key]
		exchange.AllKlineData.RUnlock()

		//если данные не найдены
		if !ok {

			slog.Warn("Данные по запросу kline не найдены", "url", "/api/kline_data", "req", req)

			//запустим получение данных kline для текущего запроса
			workers.GetKlineData(exchange, req.Symbol, req.Contract, req.Category, req.Interval)

			//запустим получение данных last_candle
			exchange.Client.WsSubscribeLastCandle(exchange, req.Contract, req.Category, req.Interval)

			//еще раз обратимя к данным они уже должны быть - предыдущая функция синхранная
			exchange.AllKlineData.RLock()
			KlineDataMu, ok := exchange.AllKlineData.KlineDataMap[key]
			exchange.AllKlineData.RUnlock()

			if !ok {
				slog.Error("Ошибка в запросе: после получения начальных данных, данные kline не находяться", "url", "/api/kline_data", "req", req)

				// Если прислали невалидный JSON или типы данных не совпали, возвращаем ошибку 400
				c.JSON(http.StatusBadRequest, gin.H{"error": "Ошибка в запросе: после получения начальных данных, данные kline не находяться"})
				return

			}

			KlineDataMu.Lock()
			//заполним недостающие поля
			response.Contract = KlineDataMu.Contract
			response.Category = KlineDataMu.Category
			response.Interval = KlineDataMu.Interval

			response.Klines = KlineDataMu.Klines

			response.Ts = KlineDataMu.Ts.UnixMilli()

			//отодвинем время  удаления
			// KlineDataMu.DeleteTime = time.Now().Add(exchange.FetchIntervals.KlineDeleteDeltaTime)
			KlineDataMu.Unlock()

			//дадим ответ
			c.JSON(http.StatusOK, gin.H{
				"status": "success",
				"data":   response,
			})

		} else {
			slog.Info("Данные по запросу kline найдены", "url", "/api/kline_data", "req", req)

			KlineDataMu.Lock()

			//заполним недостающие поля
			response.Contract = KlineDataMu.Contract
			response.Category = KlineDataMu.Category
			response.Interval = KlineDataMu.Interval
			response.Klines = KlineDataMu.Klines

			response.Ts = KlineDataMu.Ts.UnixMilli()

			//отодвинем время  удаления
			// KlineDataMu.DeleteTime = time.Now().Add(exchange.FetchIntervals.KlineDeleteDeltaTime)

			KlineDataMu.Unlock()

			//дадим ответ
			c.JSON(http.StatusOK, gin.H{
				"status": "success",
				"data":   response,
			})
		}

	})
	//информация по последней свече kline
	r.POST("/api/last_candle", func(c *gin.Context) {

		//структура данных запроса
		type LastCandleRequest struct {
			ExchangeName string `json:"exchange_name"`
			Symbol       string `json:"symbol"`
			Contract     string `json:"contract"`
			Category     string `json:"category"`
			Interval     string `json:"interval"`
		}

		var req LastCandleRequest

		//структура даннх ответа
		type LastCandleResponse struct {
			LastCandle []string `json:"last_candle"`
			Ts         string   `json:"ts"`
		}

		// парсим данные
		if err := c.ShouldBindJSON(&req); err != nil {

			slog.Error("Ошибка в запросе: неверный формат данных", "url", "/api/last_candle", "req", req)

			// Если прислали невалидный JSON или типы данных не совпали, возвращаем ошибку 400
			c.JSON(http.StatusBadRequest, gin.H{"error": "Ошибка в запросе: неверный формат данных"})
			return
		}

		// slog.Debug("Получен запрос POST", "url", "/api/last_candle", "req", req)

		//проверим есть ли такая биржа
		exchange, ok := allExchanges[req.ExchangeName]
		if !ok {
			slog.Error("Ошибка в запросе: такой биржи не существует", "url", "/api/last_candle", "req", req)

			// Если прислали невалидный JSON или типы данных не совпали, возвращаем ошибку 400
			c.JSON(http.StatusBadRequest, gin.H{"error": "Ошибка в запросе: такой биржи не существует"})
			return
		}

		//получим ключ данных kline
		key, err := exchange.Client.MakeKlineKey(req.Contract, req.Category, req.Interval)
		if err != nil {
			slog.Error("Ошибка при получении ключа", "url", "/api/last_candle", "req", req)
			return
		}

		exchange.AllKlineData.RLock()
		KlineDataMu, ok := exchange.AllKlineData.KlineDataMap[key]
		exchange.AllKlineData.RUnlock()
		if !ok {
			slog.Error("Ошибка при получении данных по ключу", "url", "/api/last_candle", "req", req, "key", key)

			//дадим ответ и статус noKlineData
			c.JSON(http.StatusOK, gin.H{
				"status":        "noKlineData",
				"exchange_name": req.ExchangeName,
				"symbol":        req.Symbol,
				"contract":      req.Contract,
				"category":      req.Category,
				"interval":      req.Interval,
				"last_candle":   "",
				"ts":            "",
			})
			return
		}

		KlineDataMu.Lock()
		//получим данные последней свечки
		lastCandle := KlineDataMu.Klines[len(KlineDataMu.Klines)-1]
		ts := KlineDataMu.Ts
		//продлим время жизни данным
		KlineDataMu.DeleteTime = time.Now().Add(exchange.FetchIntervals.KlineDeleteDeltaTime)
		KlineDataMu.Unlock()

		//дадим ответ
		c.JSON(http.StatusOK, gin.H{
			"status":        "success",
			"exchange_name": req.ExchangeName,
			"symbol":        req.Symbol,
			"contract":      req.Contract,
			"category":      req.Category,
			"interval":      req.Interval,
			"last_candle":   lastCandle,
			"ts":            ts.UnixMilli(),
		})

		// slog.Warn("Отправлена последняя свеча", "url", "/api/last_candle", "req", req, "lastCandle", lastCandle)

	})
	//текущая информация по тикерам spot, perpetual. futures. options
	r.POST("/api/tickers_data", func(c *gin.Context) {
		type TickersRequest struct {
			ExchangeName string   `json:"exchange_name" binding:"required"`
			Symbol       string   `json:"symbol" binding:"required"`
			LinesToFetch []string `json:"lines_to_fetch"`
			Ts           int64    `json:"ts"`
		}

		var req TickersRequest

		// парсим данные
		if err := c.ShouldBindJSON(&req); err != nil {

			slog.Error("Ошибка в запросе: неверный формат данных", "url", "/api/tickers_data", "req", req)

			c.JSON(http.StatusBadRequest, gin.H{"error": "Ошибка в запросе: неверный формат данных"})
			return
		}

		// slog.Debug("Получен запрос POST", "url", "/api/tickers_data", "req", req)

		//проверим есть ли такая биржа
		exchange, ok := allExchanges[req.ExchangeName]
		if !ok {
			slog.Error("Ошибка в запросе: такой биржи не существует", "url", "/api/tickers_data", "req", req)

			// Если прислали невалидный JSON или типы данных не совпали, возвращаем ошибку 400
			c.JSON(http.StatusBadRequest, gin.H{"error": "Ошибка в запросе: такой биржи не существует"})
			return
		}
		//проверим есть ли такой символ
		_, ok = exchange.AllSymbols[req.Symbol]
		if !ok {
			slog.Error("Ошибка в запросе: такого символа не существует", "url", "/api/tickers_data", "req", req)

			// Если прислали невалидный JSON или типы данных не совпали, возвращаем ошибку 400
			c.JSON(http.StatusBadRequest, gin.H{"error": "Ошибка в запросе: такой символ не существует"})
			return
		}

		type TickersResponse struct {
			Spot       shared.TickersDataSpot      `json:"spot"`
			Perpetual  shared.TickersDataPerpetual `json:"perpetual"`
			Futures    []shared.TickersDataFutures `json:"futures"`
			Options    []shared.TickersDataOptions `json:"options"`
			IndexPrice string                      `json:"index_price"`
			Ts         int64                       `json:"ts"`
		}

		var spot shared.TickersDataSpot
		var perpetual shared.TickersDataPerpetual
		var futures []shared.TickersDataFutures
		var options []shared.TickersDataOptions
		var indexPrice string
		var ts int64

		//если нужны текущие данные
		if req.Ts == 0 {
			//получим текущие данные тикеров
			allExchanges[req.ExchangeName].AllSymbols[req.Symbol].TickersData.Lock()
			spot = allExchanges[req.ExchangeName].AllSymbols[req.Symbol].TickersData.Spot
			perpetual = allExchanges[req.ExchangeName].AllSymbols[req.Symbol].TickersData.Perpetual
			futures = allExchanges[req.ExchangeName].AllSymbols[req.Symbol].TickersData.Futures
			options = allExchanges[req.ExchangeName].AllSymbols[req.Symbol].TickersData.Options
			indexPrice = allExchanges[req.ExchangeName].AllSymbols[req.Symbol].TickersData.IndexPrice
			ts = allExchanges[req.ExchangeName].AllSymbols[req.Symbol].TickersData.Ts.UnixMilli()
			allExchanges[req.ExchangeName].AllSymbols[req.Symbol].TickersData.Unlock()
		} else {

			//получим исторические данные
			historyTickerData, err := workers.GetTickerDataFromDb(ctx, pool, req.ExchangeName, req.Symbol, req.Ts)
			if err != nil {

				if errors.Is(err, pgx.ErrNoRows) {
					// Данных за этот ts в базе просто нет (это не сбой БД)

					slog.Warn("Историчесие данные tickers не найдены", "req", req, "err", err)
					c.JSON(http.StatusBadRequest, gin.H{
						"error": "Исторические данные tickers не найдены",
						"msg":   "no_history_data",
					})
					return
				}
				// Реальная ошибка подключения к PostgreSQL или битый JSON
				slog.Error("Ошибка БД при получении тикера", "req", req, "err", err)

				c.JSON(http.StatusInternalServerError, gin.H{"error": "Внутренняя ошибка сервера"})
				return
			}

			//заполним данные из истории
			spot = historyTickerData.Spot
			perpetual = historyTickerData.Perpetual
			futures = historyTickerData.Futures
			options = historyTickerData.Options
			indexPrice = historyTickerData.IndexPrice
			ts = req.Ts

		}

		newOptionsArr := []shared.TickersDataOptions{}

		//для каждого опциона
		for i := range options {

			//доступные данные по опционным линиям
			availableOptionsLines := options[i].OptionsLines

			//текущий набор
			newOptionsLines := shared.OptionsLines{
				Strikes: availableOptionsLines.Strikes,

				Cmark: []string{},
				Pmark: []string{},
				Cask:  []string{},
				Pask:  []string{},
				Cbid:  []string{},
				Pbid:  []string{},

				// Cspread: []string{},
				// Pspread: []string{},

				Cdelta: []string{},
				Pdelta: []string{},
				Cgamma: []string{},
				Pgamma: []string{},
				Cvega:  []string{},
				Pvega:  []string{},
				Ctheta: []string{},
				Ptheta: []string{},

				Coi:   []string{},
				Poi:   []string{},
				Ctv:   []string{},
				Ptv:   []string{},
				Cv24h: []string{},
				Pv24h: []string{},

				CaskIv: []string{},
				PaskIv: []string{},
				CbidIv: []string{},
				PbidIv: []string{},
				MarkIv: []string{},

				// Cgex:   []string{},
				// Pgex:   []string{},
				// Netgex: []string{},

				// CFeeM: []string{},
				// PFeeM: []string{},
				// CFeeT: []string{},
				// PFeeT: []string{},
			}

			//для каждой линии
			for j := range req.LinesToFetch {

				switch req.LinesToFetch[j] {
				case "c_mark":
					newOptionsLines.Cmark = availableOptionsLines.Cmark
				case "p_mark":
					newOptionsLines.Pmark = availableOptionsLines.Pmark
				case "c_ask":
					newOptionsLines.Cask = availableOptionsLines.Cask
				case "p_ask":
					newOptionsLines.Pask = availableOptionsLines.Pask
				case "c_bid":
					newOptionsLines.Cbid = availableOptionsLines.Cbid
				case "p_bid":
					newOptionsLines.Pbid = availableOptionsLines.Pbid

				// case "c_spread": //счтиаем на клиенте
				// 	// newOptionsLines.Cspread = availableOptionsLines.Cspread
				// 	newOptionsLines.Cask = availableOptionsLines.Cask
				// 	newOptionsLines.Cbid = availableOptionsLines.Cbid
				// case "p_spread": //счтиаем на клиенте
				// 	// newOptionsLines.Pspread = availableOptionsLines.Pspread
				// 	newOptionsLines.Pask = availableOptionsLines.Pask
				// 	newOptionsLines.Pbid = availableOptionsLines.Pbid

				case "c_delta":
					newOptionsLines.Cdelta = availableOptionsLines.Cdelta
				case "p_delta":
					newOptionsLines.Pdelta = availableOptionsLines.Pdelta
				case "c_gamma":
					newOptionsLines.Cgamma = availableOptionsLines.Cgamma
				case "p_gamma":
					newOptionsLines.Pgamma = availableOptionsLines.Pgamma
				case "c_vega":
					newOptionsLines.Cvega = availableOptionsLines.Cvega
				case "p_vega":
					newOptionsLines.Pvega = availableOptionsLines.Pvega
				case "c_theta":
					newOptionsLines.Ctheta = availableOptionsLines.Ctheta
				case "p_theta":
					newOptionsLines.Ptheta = availableOptionsLines.Ptheta

				case "c_oi":
					newOptionsLines.Coi = availableOptionsLines.Coi
				case "p_oi":
					newOptionsLines.Poi = availableOptionsLines.Poi
				case "c_tv":
					newOptionsLines.Ctv = availableOptionsLines.Ctv
				case "p_tv":
					newOptionsLines.Ptv = availableOptionsLines.Ptv
				case "c_v24h":
					newOptionsLines.Cv24h = availableOptionsLines.Cv24h
				case "p_v24h":
					newOptionsLines.Pv24h = availableOptionsLines.Pv24h

				case "c_ask_iv":
					newOptionsLines.CaskIv = availableOptionsLines.CaskIv
				case "p_ask_iv":
					newOptionsLines.PaskIv = availableOptionsLines.PaskIv
				case "c_bid_iv":
					newOptionsLines.CbidIv = availableOptionsLines.CbidIv
				case "p_bid_iv":
					newOptionsLines.PbidIv = availableOptionsLines.PbidIv
				case "mark_iv":
					newOptionsLines.MarkIv = availableOptionsLines.MarkIv

					// case "c_gex":
					// 	// newOptionsLines.Cgex = availableOptionsLines.Cgex
					// 	newOptionsLines.Coi = availableOptionsLines.Coi
					// 	newOptionsLines.Cgamma = availableOptionsLines.Cgamma
					// case "p_gex":
					// 	// newOptionsLines.Pgex = availableOptionsLines.Pgex
					// 	newOptionsLines.Coi = availableOptionsLines.Coi
					// 	newOptionsLines.Pgamma = availableOptionsLines.Pgamma
					// case "net_gex":
					// 	// newOptionsLines.Netgex = availableOptionsLines.Netgex
					// 	newOptionsLines.Coi = availableOptionsLines.Coi
					// 	newOptionsLines.Cgamma = availableOptionsLines.Cgamma
					// 	newOptionsLines.Coi = availableOptionsLines.Coi
					// 	newOptionsLines.Pgamma = availableOptionsLines.Pgamma

					// case "c_fee_m":
					// 	// newOptionsLines.CFeeM = availableOptionsLines.CFeeM
					// case "p_fee_m":
					// 	// newOptionsLines.PFeeM = availableOptionsLines.PFeeM
					// case "c_fee_t":
					// 	// newOptionsLines.CFeeT = availableOptionsLines.CFeeT
					// case "p_fee_t":
					// 	// newOptionsLines.PFeeT = availableOptionsLines.PFeeT
				}
			}

			//сформируем данные опционов с неообходимыми линиями
			new_options := shared.TickersDataOptions{
				Symbol:     options[i].Symbol,
				Series:     options[i].Series,
				ExpiryTime: options[i].ExpiryTime,

				ForwardPrice: options[i].ForwardPrice,

				MinMarkIv:     options[i].MinMarkIv,
				IndexPriceIv:  options[i].IndexPriceIv,
				CallIv25Delta: options[i].CallIv25Delta,
				PutIv25Delta:  options[i].PutIv25Delta,
				SkewIv25Delta: options[i].SkewIv25Delta,

				OptionsLines: newOptionsLines,
			}

			//добавим данные опционов в общий массив
			newOptionsArr = append(newOptionsArr, new_options)
		}

		tickersResponse := TickersResponse{
			Spot:       spot,
			Perpetual:  perpetual,
			Futures:    futures,
			Options:    newOptionsArr,
			IndexPrice: indexPrice,
			Ts:         ts,
		}

		//дадим ответ
		c.JSON(http.StatusOK, gin.H{
			"status":        "success",
			"exchange_name": req.ExchangeName,
			"symbol":        req.Symbol,
			"tickers_data":  tickersResponse,
		})

		// slog.Warn("Отправлены tickers_data", "url", "/api/last_candle", "req", req, "tickers_data", tickersResponse)

	})
	//информация по RV cone
	r.POST("/api/rv_cone_data", func(c *gin.Context) {
		type RvConeRequest struct {
			ExchangeName string `json:"exchange_name" binding:"required"`
			Symbol       string `json:"symbol" binding:"required"`
			Ts           int64  `json:"ts"`
		}

		var req RvConeRequest

		// парсим данные
		if err := c.ShouldBindJSON(&req); err != nil {

			slog.Error("Ошибка в запросе: неверный формат данных", "url", "/api/rv_cone_data", "req", req)

			c.JSON(http.StatusBadRequest, gin.H{"error": "Ошибка в запросе: неверный формат данных"})
			return
		}

		slog.Debug("Получен запрос POST", "url", "/api/rv_cone_data", "req", req)

		//проверим есть ли такая биржа
		exchange, ok := allExchanges[req.ExchangeName]
		if !ok {
			slog.Error("Ошибка в запросе: такой биржи не существует", "url", "/api/kline_data", "req", req)

			// Если прислали невалидный JSON или типы данных не совпали, возвращаем ошибку 400
			c.JSON(http.StatusBadRequest, gin.H{"error": "Ошибка в запросе: такой биржи не существует"})
			return
		}

		//проверим есть ли такой символ
		symbolData, ok := exchange.AllSymbols[req.Symbol]
		if !ok {
			slog.Error("Ошибка в запросе: такого символа не существует", "url", "/api/kline_data", "req", req)

			// Если прислали невалидный JSON или типы данных не совпали, возвращаем ошибку 400
			c.JSON(http.StatusBadRequest, gin.H{"error": "Ошибка в запросе: такой символ не существует"})
			return
		}

		type RvConeResponse struct {
			Contract     string             `json:"contract"`
			Category     string             `json:"category"`
			Interval     string             `json:"interval"`
			Limit        int                `json:"limit"`
			ConeLines    shared.ConeLines   `json:"cone_lines"`
			ForecastLine shared.ForcastLine `json:"forecast_line"`
			// SeriesMap  map[int][]float64  `json:"series_map"`
			Ts int64 `json:"ts"`
		}

		var contract string
		var category string
		var interval string
		var limit int
		var ts int64
		var coneLines shared.ConeLines
		var forecastLine shared.ForcastLine

		//если нужны текущие данные
		if req.Ts == 0 {

			// Запросим необходимые данные
			symbolData.RvConeData.RLock()
			contract = symbolData.RvConeData.Contract
			category = symbolData.RvConeData.Category
			interval = symbolData.RvConeData.Interval
			limit = symbolData.RvConeData.Limit
			ts = symbolData.RvConeData.Ts.UnixMilli()

			// Копируем все слайсы внутри структуры ConeLines, чтобы безопасно использовать их после RUnlock()
			src := symbolData.RvConeData.ConeLines
			coneLines = shared.ConeLines{
				DTE:     slices.Clone(src.DTE),
				Min:     slices.Clone(src.Min),
				P10:     slices.Clone(src.P10),
				P25:     slices.Clone(src.P25),
				Median:  slices.Clone(src.Median),
				P75:     slices.Clone(src.P75),
				P90:     slices.Clone(src.P90),
				Max:     slices.Clone(src.Max),
				Current: slices.Clone(src.Current),
			}

			forecastLine = symbolData.RvConeData.ForecastLine
			symbolData.RvConeData.RUnlock()
		} else {

			//получим исторические данные
			historyRvConeData, err := workers.GetRvConeDataFromDb(ctx, pool, req.ExchangeName, req.Symbol, req.Ts)
			if err != nil {

				if errors.Is(err, pgx.ErrNoRows) {
					// Данных за этот ts в базе просто нет (это не сбой БД)

					slog.Warn("Историчесие данные RvCone не найдены", "req", req, "err", err)
					c.JSON(http.StatusBadRequest, gin.H{
						"error": "Исторические данные RvCone не найдены",
						"msg":   "no_history_data",
					})
					return
				}
				// Реальная ошибка подключения к PostgreSQL или битый JSON
				slog.Error("Ошибка БД при получении RvCone", "req", req, "err", err)

				c.JSON(http.StatusInternalServerError, gin.H{"error": "Внутренняя ошибка сервера"})
				return
			}

			//заполним данные историческими
			contract = historyRvConeData.Contract
			category = historyRvConeData.Category
			interval = historyRvConeData.Interval
			limit = historyRvConeData.Limit
			coneLines = historyRvConeData.ConeLines
			forecastLine = historyRvConeData.ForecastLine
			ts = req.Ts
		}

		// Собираем итоговую структуру ответа
		rvConeResponse := RvConeResponse{
			Contract:     contract,
			Category:     category,
			Interval:     interval,
			Limit:        limit,
			ConeLines:    coneLines,
			ForecastLine: forecastLine,
			Ts:           ts,
		}

		// Отдаем ответ
		c.JSON(http.StatusOK, gin.H{
			"status":        "success",
			"exchange_name": req.ExchangeName,
			"symbol":        req.Symbol,
			"rv_cone_data":  rvConeResponse,
		})

	})

	server := &http.Server{
		Addr:    "127.0.0.1:" + httpServerPort,
		Handler: r,
	}

	//запуск сервера
	// r.Run("127.0.0.1:" + httpServerPort)

	// Запуск сервера в горутине
	go func() {

		slog.Info("Запуск локального сервера", "server", "http://localhost:"+httpServerPort)

		if err := server.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {

			slog.Error("Критическая ошибка сервера", "err", err)
		}
	}()

	//обработка сигналов выхода
	<-ctx.Done()

	slog.Warn("Получен сигнал выключения! Начинаем контролируемую остановку...")

	slog.Info("Ожидаем отключение http-сервера...")

	// таймер для отключения http сервера
	shutdownCtx, shutdownCancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer shutdownCancel()

	//остановка сервера
	if err := server.Shutdown(shutdownCtx); err != nil {
		slog.Error("Ошибка при остановке HTTP-сервера", "err", err)
	}
	slog.Info("http-сервер отключен")

	slog.Info("Ожидаем отключение фоновых задач...")
	time.Sleep(3 * time.Second)

	slog.Info("Работа программы завершена")
}
