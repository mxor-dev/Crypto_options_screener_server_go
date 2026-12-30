package workers

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"maps"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"crypto_options_screener/pkg/shared"
	"crypto_options_screener/pkg/volatility"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

//------- РАЗОВЫЕ ФУНКЦИИ

// получает данные по всем монеткам для конкретной биржи и сохраняет ее в БД
func GetAllSymbolsInfo(pool *pgxpool.Pool, exchange *shared.ExchangeData) {

	//для каждого символа для текущей биржи
	for symbolKey, symbolVal := range exchange.AllSymbols {

		//получим данные для текущей монетки
		symbolInfo, err := exchange.Client.GetSymbolInfo(symbolKey, exchange.FetchIntervals.RestDataGetInterval)
		if err != nil {
			slog.Error("Ошибка при получении", "exchangeName", exchange.ExchangeName, "symbol", symbolKey)
		}

		// slog.Info("Получены данные SymbolInfo", "exchangeName", exchange.ExchangeName, "symbol", symbolKey, "symbolInfo", symbolInfo)
		slog.Info("Получены данные SymbolInfo",
			"exchangeName", exchange.ExchangeName,
			"symbol", symbolKey,
			"IsSpotAvailable", symbolInfo.IsSpotAvailable,
			"IsPerpetualAvailable", symbolInfo.IsPerpetualAvailable,
			"IsFuturesAvailable", symbolInfo.IsFuturesAvailable,
			"IsOptionsAvailable", symbolInfo.IsOptionsAvailable,
		)

		//запишем данные в общую структуру
		symbolVal.Info.SaveInfo(symbolInfo)

		//запишем данные в бд
		// query := `
		// 	INSERT INTO all_symbols_info_new (
		// 		exchange_name, symbol,
		// 		spot_min_order_qty, spot_tick_size,
		// 		linear_min_order_qty, linear_tick_size,
		// 		option_min_order_qty, option_tick_size
		// 	)
		// 	VALUES ($1, $2, $3, $4, $5, $6, $7, $8)
		// 	ON CONFLICT (exchange_name, symbol)
		// 	DO UPDATE SET
		// 		spot_min_order_qty = EXCLUDED.spot_min_order_qty,
		// 		spot_tick_size = EXCLUDED.spot_tick_size,
		// 		linear_min_order_qty = EXCLUDED.linear_min_order_qty,
		// 		linear_tick_size = EXCLUDED.linear_tick_size,
		// 		option_min_order_qty = EXCLUDED.option_min_order_qty,
		// 		option_tick_size = EXCLUDED.option_tick_size;
		// `

		// // 2. Безопасное выполнение запроса через пул соединений
		// _, err = pool.Exec(
		// 	context.Background(),
		// 	query,
		// 	symbolInfo.ExchangeName,
		// 	symbolInfo.Symbol,
		// 	symbolInfo.SpotMinOrderQty,
		// 	symbolInfo.SpotTickSize,
		// 	symbolInfo.LinearMinOrderQty,
		// 	symbolInfo.LinearTickSize,
		// 	symbolInfo.OptionMinOrderQty,
		// 	symbolInfo.OptionTickSize,
		// )
		// if err != nil {
		// 	slog.Error("Ошибка при сохранении данных в БД", "func", "GetAllSymbolsInfo", "exchangeName", exchange.ExchangeName, "symbol", exchange.AllSymbols[i].Symbol)
		// }

		//сделаем паузу между запросами
		time.Sleep(exchange.FetchIntervals.RestDataGetInterval)
	}
}

// получает данные kline и сохраняет их в общем объекте
func GetKlineData(exchange *shared.ExchangeData, symbol string, contract string, category string, interval string) {

	//получим данные
	klines, err := exchange.Client.GetKline(contract, category, interval, "", "", exchange.KlineLimit)
	if err != nil {
		slog.Error("Ошибка при получении kline", "exchangeName", exchange.ExchangeName, "symbol", symbol, "contract", contract, "category", category, "interval", interval, "err", err)
		return
	}

	//если длина массива данных нулевая
	if len(klines) == 0 {
		slog.Warn("Длина данных len(klineData.Klines) == 0", "exchangeName", exchange.ExchangeName, "symbol", symbol, "contract", contract, "category", category, "interval", interval)
		return
	}

	//размернем данные klines - делаем жто сдеь чтобы в других функциях иметь возможность наккапливать исторические данные
	slices.Reverse(klines)

	//получим ключ
	key, err := exchange.Client.MakeKlineKey(contract, category, interval)
	if err != nil {
		slog.Error("Ошибка при получении ключа", exchange.ExchangeName, "symbol", symbol, "contract", contract, "category", category, "interval", interval, "err", err)
		return
	}
	exchange.AllKlineData.RLock()
	KlineData, ok := exchange.AllKlineData.KlineDataMap[key]
	exchange.AllKlineData.RUnlock()

	//если запись не существует
	if !ok {
		slog.Warn("Записи exchange.KlineData.KlineDataMap[key] не существует", "exchangeName", exchange.ExchangeName, "key", key)

		//создадим данные с таким ключом
		exchange.AllKlineData.Lock()

		//сделаем пустой объект с мьютексом
		exchange.AllKlineData.KlineDataMap[key] = &shared.KlineDataMu{}

		//заполним внутренний объект начальными значениями
		exchange.AllKlineData.KlineDataMap[key] = &shared.KlineDataMu{
			Symbol:   symbol,
			Contract: contract,
			Category: category,
			Interval: interval,

			Klines: [][]string{},
			// LastCandle: []string{},

			Ts: time.Now(), //запишем время получения

			DeleteTime: time.Now().Add(exchange.FetchIntervals.KlineDeleteDeltaTime),
		}
		exchange.AllKlineData.Unlock()

		// slog.Error("Текущее время", "time.Now()", time.Now())
		// slog.Error("Время удаления kline", "DeleteTime", time.Now().Add(exchange.FetchIntervals.KlineDeleteDeltaTime))

		slog.Info("Создана запись exchange.KlineData.KlineDataMap[key]", "exchangeName", exchange.ExchangeName, "key", key)

	}

	//еще раз получим уже существующие данные
	exchange.AllKlineData.RLock()
	KlineData, ok = exchange.AllKlineData.KlineDataMap[key]
	exchange.AllKlineData.RUnlock()

	//если не удалось получить данные
	if !ok {
		slog.Warn("Не удалось создать запись exchange.KlineData.KlineDataMap[key]", "exchangeName", exchange.ExchangeName, "key", key)
		return
	}

	//сохраним данные
	KlineData.Lock()
	//коопируем kline даже нулевой массив
	KlineData.Klines = klines

	//если есть что копировать
	// if len(klines) > 0 {
	// 	//копируем последнюю свечу
	// 	KlineData.LastCandle = klines[len(klines)-1]
	// }
	KlineData.Ts = time.Now() //запишем время получения
	// KlineData.KlineData.DeleteTime = time.Now().Add(exchange.FetchIntervals.KlineDeleteDeltaTime) //обновляеться в другом месте - когда пользователь запрошивает данные klines и видно что они нужны
	KlineData.Unlock()

	slog.Info("Данные klines записаны в общий объект", "exchangeName", exchange.ExchangeName, "key", key, "len(klines)", len(klines))
}

// GetKlineDataHistory получает длинные данные kline и сохраняет их в БД.
func GetKlineDataHistory(ctx context.Context, pool *pgxpool.Pool, exchange *shared.ExchangeData, contract string, category string, interval string, totalLength int) error {
	var allKlines [][]string
	var currentEnd string

	tableName := "kline_data_" + interval

	for len(allKlines) < totalLength {

		// Проверяем, не отменен ли контекст перед очередным сетевым запросом
		if err := ctx.Err(); err != nil {
			return fmt.Errorf("Контекст отменен при получении kline (%s, %s): %w", exchange.ExchangeName, contract, err)
		}

		klines, err := exchange.Client.GetKline(contract, category, interval, "", currentEnd, exchange.KlineLimit)
		if err != nil {
			return fmt.Errorf("Ошибка при получении kline (%s, %s, %s, %s): %w", exchange.ExchangeName, contract, category, interval, err)
		}

		if len(klines) == 0 {
			slog.Info("Достигнут конец доступной истории свечей", "exchangeName", exchange.ExchangeName, "contract", contract, "fetched", len(allKlines))
			break
		}

		// Самая старая свеча в пачке (последний индекс)
		oldestCandle := klines[len(klines)-1]
		if len(oldestCandle) == 0 {
			return fmt.Errorf("Некорректный формат свечи от биржи (%s, %s): пустой массив", exchange.ExchangeName, contract)
		}

		oldestTimestamp, err := strconv.ParseInt(oldestCandle[0], 10, 64)
		if err != nil {
			return fmt.Errorf("Ошибка парсинга timestamp свечи (%s, %s, val=%q): %w", exchange.ExchangeName, contract, oldestCandle[0], err)
		}

		allKlines = append(allKlines, klines...)
		currentEnd = strconv.FormatInt(oldestTimestamp-1, 10)
		time.Sleep(exchange.FetchIntervals.HistoryKlinesDataGetInterval)
	}

	if len(allKlines) > totalLength {
		allKlines = allKlines[:totalLength]
	}

	if len(allKlines) == 0 {
		return nil
	}

	// Разворачиваем стандартным пакетом slices (от старых к новым)
	slices.Reverse(allKlines)

	type klineRecord struct {
		tsMs     int64
		openTime time.Time
		open     float64
		high     float64
		low      float64
		close    float64
	}

	parsedKlines := make([]klineRecord, 0, len(allKlines))

	for i, k := range allKlines {
		if len(k) < 5 {
			return fmt.Errorf("Некорректная длина массива свечи (%s, %s, index=%d): ожидалось >= 5, получено %d", exchange.ExchangeName, contract, i, len(k))
		}

		tsMs, err := strconv.ParseInt(k[0], 10, 64)
		if err != nil {
			return fmt.Errorf("Ошибка парсинга open_time (%s, %s, index=%d, val=%q): %w", exchange.ExchangeName, contract, i, k[0], err)
		}

		openPrice, err := strconv.ParseFloat(k[1], 64)
		if err != nil {
			return fmt.Errorf("Ошибка парсинга open (%s, %s, index=%d, val=%q): %w", exchange.ExchangeName, contract, i, k[1], err)
		}

		highPrice, err := strconv.ParseFloat(k[2], 64)
		if err != nil {
			return fmt.Errorf("Ошибка парсинга high (%s, %s, index=%d, val=%q): %w", exchange.ExchangeName, contract, i, k[2], err)
		}

		lowPrice, err := strconv.ParseFloat(k[3], 64)
		if err != nil {
			return fmt.Errorf("Ошибка парсинга low (%s, %s, index=%d, val=%q): %w", exchange.ExchangeName, contract, i, k[3], err)
		}

		closePrice, err := strconv.ParseFloat(k[4], 64)
		if err != nil {
			return fmt.Errorf("Ошибка парсинга close (%s, %s, index=%d, val=%q): %w", exchange.ExchangeName, contract, i, k[4], err)
		}

		parsedKlines = append(parsedKlines, klineRecord{
			tsMs:     tsMs,
			openTime: time.UnixMilli(tsMs),
			open:     openPrice,
			high:     highPrice,
			low:      lowPrice,
			close:    closePrice,
		})
	}

	// Проверяем массив свечей на гладкость и отсутствие разрывов
	if len(parsedKlines) >= 2 {
		expectedDelta := parsedKlines[1].tsMs - parsedKlines[0].tsMs
		if expectedDelta <= 0 {
			return fmt.Errorf("Некорректный порядок или дубликат времени в первых свечах (%s, %s): ts0=%d, ts1=%d",
				exchange.ExchangeName, contract, parsedKlines[0].tsMs, parsedKlines[1].tsMs)
		}

		for i := 1; i < len(parsedKlines); i++ {
			actualDelta := parsedKlines[i].tsMs - parsedKlines[i-1].tsMs
			if actualDelta != expectedDelta {
				return fmt.Errorf("Обнаружен разрыв в данных свечей (%s, %s, index=%d): prev=%s, curr=%s, expectedDeltaMs=%d, actualDeltaMs=%d",
					exchange.ExchangeName, contract, i, parsedKlines[i-1].openTime, parsedKlines[i].openTime, expectedDelta, actualDelta)
			}
		}
	}

	// Составляем батч из проверенного числового массива и отправляем в БД
	dbCtx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()

	query := fmt.Sprintf(`
		INSERT INTO %s (exchange, contract, open_time, open, high, low, close)
		VALUES ($1, $2, $3, $4, $5, $6, $7)
		ON CONFLICT (exchange, contract, open_time) DO NOTHING
	`, pgx.Identifier{tableName}.Sanitize())

	batch := &pgx.Batch{}
	for _, rec := range parsedKlines {
		batch.Queue(query, exchange.ExchangeName, contract, rec.openTime, rec.open, rec.high, rec.low, rec.close)
	}

	br := pool.SendBatch(dbCtx, batch)
	defer br.Close()

	for i := 0; i < batch.Len(); i++ {
		if _, err := br.Exec(); err != nil {
			return fmt.Errorf("Ошибка при вставке свечи в БД (%s, %s, table=%s, index=%d): %w", exchange.ExchangeName, contract, tableName, i, err)
		}
	}

	slog.Info("Успешно загружена и сохранена история свечей", "exchangeName", exchange.ExchangeName, "contract", contract, "table", tableName, "count", len(parsedKlines))
	return nil
}

//------- работа с БД------

// сохраняет данные тикеров для всех монет указанной биржи
func SaveAllTickersDataToDb(ctx context.Context, pool *pgxpool.Pool, exchange *shared.ExchangeData) {

	//переменная для сохранения
	var tickerDataToSave shared.TickersDataToSave

	// Берем текущее время и отбрасываем лишние минуты, секунды и наносекунды до 15 минут
	ts := time.Now().Truncate(15 * time.Minute).UnixMilli()

	//для каждого символа для данной биржи
	for i := range exchange.AllSymbols {

		//получим данные для текущего символа
		exchange.AllSymbols[i].TickersData.Lock()
		tickerDataToSave.Spot = exchange.AllSymbols[i].TickersData.Spot
		tickerDataToSave.Perpetual = exchange.AllSymbols[i].TickersData.Perpetual
		tickerDataToSave.Futures = exchange.AllSymbols[i].TickersData.Futures
		tickerDataToSave.Options = exchange.AllSymbols[i].TickersData.Options
		tickerDataToSave.IndexPrice = exchange.AllSymbols[i].TickersData.IndexPrice
		// Преобразуем структуру TickersData в JSON ([]byte) для колонки JSONB - делаем внутри lock/unlock
		tickersJSON, err := json.Marshal(tickerDataToSave)
		if err != nil {
			slog.Error("Ошибка сериализации TickersData в JSON", "exchangeName", exchange.ExchangeName, "symbol", exchange.AllSymbols[i].Symbol, "err", err)
			exchange.AllSymbols[i].TickersData.Unlock()
			return
		}
		exchange.AllSymbols[i].TickersData.Unlock()

		query := `
			INSERT INTO all_tickers_data (
				exchange_name, symbol, tickers_data, ts
			)
			VALUES ($1, $2, $3, $4)
			ON CONFLICT (exchange_name, symbol, ts)
			DO UPDATE SET
				tickers_data = EXCLUDED.tickers_data;
		`

		_, err = pool.Exec(
			ctx,
			query,
			exchange.ExchangeName,
			exchange.AllSymbols[i].Symbol,
			tickersJSON,
			ts, // int64, полученный через .UnixMilli()
		)
		if err != nil {
			slog.Error("Ошибка при сохранении тикера в БД", "exchangeName", exchange.ExchangeName, "symbol", exchange.AllSymbols[i].Symbol, "err", err)
			return
		}

		slog.Info("Данные тикера сохранены в БД", "exchangeName", exchange.ExchangeName, "symbol", exchange.AllSymbols[i].Symbol)
	}
}

// сохраняет данные RvCone для всех монет указанной биржи
func SaveAllRvConesDataToDb(ctx context.Context, pool *pgxpool.Pool, exchange *shared.ExchangeData) {

	//переменная для сохранения
	var rvConeDataToSave shared.RvConeDataToSave

	// Берем текущее время и отбрасываем лишние минуты, секунды и наносекунды до 15 минут
	ts := time.Now().Truncate(15 * time.Minute).UnixMilli()

	//для каждого символа для данной биржи
	for i := range exchange.AllSymbols {

		//найдем активен ли конус
		exchange.AllSymbols[i].RvConeData.Lock()
		isActive := exchange.AllSymbols[i].RvConeData.IsActive
		exchange.AllSymbols[i].RvConeData.Unlock()

		//если конус активен
		if isActive {

			//получим данные для текущего символа
			exchange.AllSymbols[i].RvConeData.Lock()
			rvConeDataToSave.Contract = exchange.AllSymbols[i].RvConeData.Contract
			rvConeDataToSave.Category = exchange.AllSymbols[i].RvConeData.Category
			rvConeDataToSave.Interval = exchange.AllSymbols[i].RvConeData.Interval
			rvConeDataToSave.Limit = exchange.AllSymbols[i].RvConeData.Limit
			rvConeDataToSave.ConeLines = exchange.AllSymbols[i].RvConeData.ConeLines
			rvConeDataToSave.ForecastLine = exchange.AllSymbols[i].RvConeData.ForecastLine

			// Преобразуем структуру TickersData в JSON ([]byte) для колонки JSONB - делаем внутри lock/unlock
			rvConeJSON, err := json.Marshal(rvConeDataToSave)
			if err != nil {
				slog.Error("Ошибка сериализации rvConeData в JSON", "exchangeName", exchange.ExchangeName, "symbol", exchange.AllSymbols[i].Symbol, "err", err)
				exchange.AllSymbols[i].RvConeData.Unlock()
				return
			}
			exchange.AllSymbols[i].RvConeData.Unlock()

			query := `
				INSERT INTO all_rv_cone_data (
					exchange_name, symbol, rv_cone_data, ts
				)
				VALUES ($1, $2, $3, $4)
				ON CONFLICT (exchange_name, symbol, ts)
				DO UPDATE SET
					rv_cone_data = EXCLUDED.rv_cone_data;
			`

			_, err = pool.Exec(
				ctx,
				query,
				exchange.ExchangeName,
				exchange.AllSymbols[i].Symbol,
				rvConeJSON,
				ts, // int64, полученный через .UnixMilli()
			)
			if err != nil {
				slog.Error("Ошибка при сохранении rv_cone в БД", "exchangeName", exchange.ExchangeName, "symbol", exchange.AllSymbols[i].Symbol, "err", err)
				return
			}

			slog.Info("Данные rv_cone сохранены в БД", "exchangeName", exchange.ExchangeName, "symbol", exchange.AllSymbols[i].Symbol)
		}
	}
}

// получение записи из таблицы бд tickersData
func GetTickerDataFromDb(ctx context.Context, pool *pgxpool.Pool, exchangeName, symbol string, ts int64) (*shared.TickersDataToSave, error) {

	//выход
	var output shared.TickersDataToSave

	query := `
		SELECT tickers_data
		FROM all_tickers_data
		WHERE exchange_name = $1 AND symbol = $2 AND ts = $3;
	`

	var rawJSON []byte

	err := pool.QueryRow(ctx, query, exchangeName, symbol, ts).Scan(&rawJSON)
	if err != nil {
		// Если запись не найдена, pgx вернет pgx.ErrNoRows
		return nil, err
	}

	// Распаковываем JSONB обратно в Go-структуру
	if err := json.Unmarshal(rawJSON, &output); err != nil {
		return nil, err
	}

	return &output, nil
}

// получение записи из таблицы бд RvConeData
func GetRvConeDataFromDb(ctx context.Context, pool *pgxpool.Pool, exchangeName, symbol string, ts int64) (*shared.RvConeDataToSave, error) {

	//выход
	var output shared.RvConeDataToSave

	query := `
		SELECT rv_cone_data
		FROM all_rv_cone_data
		WHERE exchange_name = $1 AND symbol = $2 AND ts = $3;
	`

	var rawJSON []byte

	err := pool.QueryRow(ctx, query, exchangeName, symbol, ts).Scan(&rawJSON)
	if err != nil {
		// Если запись не найдена, pgx вернет pgx.ErrNoRows
		return nil, err
	}

	// Распаковываем JSONB обратно в Go-структуру
	if err := json.Unmarshal(rawJSON, &output); err != nil {
		return nil, err
	}

	return &output, nil
}

// получение данных конкретного пользователя из массива а если его нет в массиве то из бд
func GetUserData(ctx context.Context, pool *pgxpool.Pool, allUsers *shared.AllUsersDataMu, login string) (*shared.UserData, error) {

	//проверим есть ли пользователь в allUsers
	allUsers.RLock()
	user, ok := allUsers.UsersData[login]
	allUsers.RUnlock()

	//если пользователь найден
	if ok {
		return user, nil
	}

	//текст запроса
	query := `
		SELECT 
			pass_hash,
			fee_rates,
			api_keys
		FROM all_users_data
		WHERE login = $1
	`

	//отправим запрос в бд
	rows, err := pool.Query(ctx, query, login)
	if err != nil {
		return nil, fmt.Errorf("Ошибка запроса пользователей из БД: %w", err)
	}
	defer rows.Close()

	//если пользователь найден в бд
	if rows.Next() {

		//создадим нового пользователя
		user = &shared.UserData{
			Login:      login,
			DeleteTime: time.Now().UTC().Add(allUsers.DeleteTimeDelta), //данные пользователя живут 15 мин а далее удаляются
		}
		if err := rows.Scan(&user.PassHash, &user.FeeRates, &user.ApiKeys); err != nil {
			return nil, fmt.Errorf("Ошибка чтения данных пользователя из БД: %w", err)
		}

		//запишем пользователя в allUsers
		allUsers.Lock()
		allUsers.UsersData[login] = user
		allUsers.Unlock()

		//передадим ссылку на пользователя наружу
		return user, nil
	}

	//стандартная проверка на ошибку rows.Next()
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("Ошибка итерации строк БД: %w", err)
	}

	return nil, nil
}

// получение записей всех пользователей
func GetAllUsersData(ctx context.Context, pool *pgxpool.Pool, defaultFeeRates map[string]shared.FeeRates) (map[string]*shared.UserData, error) {

	//выход
	output := make(map[string]*shared.UserData)

	//текст запроса
	query := `
		SELECT 
			login, 
			pass_hash,
			fee_rates,
			api_keys,
		FROM all_users_data
	`

	//отправим запрос
	rows, err := pool.Query(ctx, query)
	if err != nil {
		return nil, fmt.Errorf("Ошибка запроса пользователей из БД: %w", err)
	}
	defer rows.Close()

	//для каждой строки
	for rows.Next() {
		//создадим пользователя
		user := &shared.UserData{}

		//выделим поля из ряда юзеру
		err := rows.Scan(
			&user.Login,
			&user.PassHash,
			&user.FeeRates,
			&user.ApiKeys,
		)
		if err != nil {
			return nil, fmt.Errorf("Ошибка сканирования строки: %w", err)
		}

		//если у пользователя пустой объект с комиссиями
		if len(user.FeeRates) == 0 {
			//передадим базовые настройки
			user.FeeRates = maps.Clone(defaultFeeRates)
		}

		//запишем юзера в мап по логину
		output[user.Login] = user
	}

	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("Ошибка при чтении строки: %w", err)
	}

	return output, nil

}

// сохраняет данные комиссий в бд для конкретного пользователя
func SaveFeeRateToDB(ctx context.Context, pool *pgxpool.Pool, user *shared.UserData) error {

	//запрос
	query := `UPDATE all_users_data SET fee_rates = $1 WHERE login = $2`

	// выполним запрос
	cmdTag, err := pool.Exec(ctx, query, user.FeeRates, user.Login)
	if err != nil {
		return fmt.Errorf("Ошибка при обновлении FeeRates в бд: %w", err)
	}

	// Проверяем, была ли найдена и обновлена строка в PostgreSQL
	if cmdTag.RowsAffected() == 0 {
		return fmt.Errorf("Пользователь %q не найден в базе данных", user.Login)
	}

	return nil
}

// ------- REST ВОРКЕРЫ ТАЙМЕРЫ------

// получает данные с определенным интервалом и записывает их в бд
func GetKlineDataSequentialTimer(ctx context.Context, pool *pgxpool.Pool, exchange *shared.ExchangeData) {

	slog.Info("Запуск воркера", "exchangeName", exchange.ExchangeName)

	//создадим тикер который каждые 1 секунду будет срабатывать
	ticker := time.NewTicker(1 * time.Second)
	defer func() {
		ticker.Stop()
		slog.Info("Таймер остановлен", "exchangeName", exchange.ExchangeName)
	}()

	//переменная для остановке

	for {
		select {
		//если тикер дал тик
		case <-ticker.C:

			//потокобезопасно получим ссылку на мап с данными kline
			exchange.AllKlineData.RLock()
			KlineDataMap := slices.Collect(maps.Values(exchange.AllKlineData.KlineDataMap))
			exchange.AllKlineData.RUnlock()

			//для каждой записи kline
			for j := range KlineDataMap {

				//получим флаг о необходимости обновить данные
				KlineDataMap[j].Lock()
				isKlinesNeedsUpdate := KlineDataMap[j].IsKlinesNeedsUpdate
				KlineDataMap[j].Unlock()

				//если стоит флаг обновления данных kline
				if isKlinesNeedsUpdate == true {

					//получим данные для запроса
					KlineDataMap[j].Lock()
					symbol := KlineDataMap[j].Symbol
					contract := KlineDataMap[j].Contract
					category := KlineDataMap[j].Category
					interval := KlineDataMap[j].Interval
					KlineDataMap[j].Unlock()

					//получим и сохраним в общий объект
					GetKlineData(
						exchange,
						symbol,
						contract,
						category,
						interval,
					)

					//снимем флаг о необходимости обновить данные
					KlineDataMap[j].Lock()
					KlineDataMap[j].IsKlinesNeedsUpdate = false
					KlineDataMap[j].Unlock()

					//сделаем паузу между запросами
					time.Sleep(exchange.FetchIntervals.RestDataGetInterval)
				}
			}

		//если работа программы остановлены
		case <-ctx.Done():
			// Завершаем работу функции по контексту - все defer отрабатают автоматически
			slog.Info("Воркер остановлен", "exchangeName", exchange.ExchangeName)
			return
		}
	}
}

// получает данные с определенным интервалом и записывает их в бд
func GetTickersDataSequentialTimer(ctx context.Context, pool *pgxpool.Pool, exchange *shared.ExchangeData) {

	slog.Info("Запуск воркера", "exchangeName", exchange.ExchangeName)

	// Общий мьютекс на REST-запросы
	var restMu sync.Mutex

	//создадим тикер который каждые 1 секунду будет срабатывать
	ticker := time.NewTicker(1 * time.Second)
	defer func() {
		ticker.Stop()
		slog.Info("Таймер остановлен", "exchangeName", exchange.ExchangeName)
	}()

	//переменная для остановке

	for {
		select {
		//если тикер дал тик
		case <-ticker.C:

			// fmt.Print("тик\n")

			//получим текущее время
			now := time.Now()

			//отбросим все до секунды
			now = now.Truncate(time.Second)

			//получим секунды
			seconds := now.Second()

			//получим минуты
			minutes := now.Minute()

			// на каждой 15 минуте и 10 секунде
			if minutes%15 == 0 && seconds == int(exchange.FetchIntervals.TickersDataGetInterval.Seconds()) {

				go func() {
					//соохраним данные тикеров для всех монет в бд
					SaveAllTickersDataToDb(ctx, pool, exchange)
				}()

				go func() {
					//соохраним данные rv_cone для всех монет в бд
					SaveAllRvConesDataToDb(ctx, pool, exchange)
				}()

			}
			//на каждой 10 секунде
			if seconds%int(exchange.FetchIntervals.TickersDataGetInterval.Seconds()) == 0 {

				//делаем только если мьютекс не заблокирован
				if restMu.TryLock() {
					go func() {
						//разблокируем мьютек при выходе из горутины
						defer restMu.Unlock()

						//получим данные тикеров
						exchange.Client.GetTickersDataSequental(exchange)

					}()
				}

			}

		//если работа программы остановлены
		case <-ctx.Done():
			// Завершаем работу функции по контексту - все defer отрабатают автоматически
			slog.Info("Воркер остановлен", "exchangeName", exchange.ExchangeName)
			return
		}
	}
}

// воркер для сохранения данных в бд по таймеру
func SaveSymbolDataToDbTimer(ctx context.Context, pool *pgxpool.Pool, exchange *shared.ExchangeData) {

	// slog.Info("Запуск воркера", "exchangeName", exchange.ExchangeName)

	// //создадим тикер который будет срабатывать каждые 1 секунду
	// ticker := time.NewTicker(1 * time.Second)
	// defer func() {
	// 	ticker.Stop()
	// 	slog.Info("Таймер остановлен", "exchangeName", exchange.ExchangeName)
	// }()

	// for {
	// 	select {
	// 	//если тикер дал тик
	// 	case <-ticker.C:

	// 		//получим текущее время
	// 		now := time.Now()

	// 		//отбросим все до секунды
	// 		now = now.Truncate(time.Second)

	// 		//получим секунды
	// 		seconds := now.Second()

	// 		//получим минуты
	// 		minutes := now.Minute()

	// 		//если мы прошли отметку кратную 15 мин
	// 		if minutes%15 == 0 && seconds == 10 {

	// 			//для каждого символа - через индекс потому что внутри мьютексы
	// 			for symbolKey, symbolVal := range exchange.AllSymbols {

	// 				//сдвигаем время на 15 минут назад
	// 				fifteenMinutesAgo := now.Add(-15 * time.Minute)

	// 				//получаем миллисекунды (тип int64)
	// 				timeMs := fifteenMinutesAgo.UnixMilli()

	// 				//последняя цена спота
	// 				lastPriceSpot := "0"
	// 				if symbolVal.KlineSpot["15m"] != nil {
	// 					lastPriceSpot = symbolVal.KlineSpot["15m"].GetKlineLastCandleClosePrice()
	// 				}
	// 				//последняя цена фьючерса
	// 				lastPriceLinear := "0"
	// 				if symbolVal.KlineLinear["15m"] != nil {
	// 					lastPriceLinear = symbolVal.KlineLinear["15m"].GetKlineLastCandleClosePrice()
	// 				}

	// 				//сформируем объект для записи
	// 				symbolData := shared.SymbolData{
	// 					ExchangeName:    exchange.ExchangeName,
	// 					Symbol:          symbolVal.Symbol,
	// 					LastPriceSpot:   lastPriceSpot,
	// 					LastPriceLinear: lastPriceLinear,
	// 					LinearData:      []shared.LinearData{},
	// 					OptionsData:     symbolVal.OptionsData,
	// 					TimeMs:          strconv.FormatInt(timeMs, 10),
	// 				}

	// 				// 4. Обязательно переводим структуру Go в JSON-строку перед отправкой в БД
	// 				jsonData, err := json.Marshal(symbolData)
	// 				if err != nil {
	// 					slog.Error("Ошибка при создании json из symbolData", "exchangeName", exchange.ExchangeName, "symbol", symbolKey, "err", err)
	// 					return
	// 				}

	// 				// SQL-запрос для PostgreSQL (плейсхолдеры \$1, \$2...)
	// 				query := `
	// 					INSERT INTO all_symbol_data_new (exchange_name, symbol, symbol_data, time_ms)
	// 					VALUES ($1, $2, $3, $4);
	// 				`

	// 				// Создаем таймаут НА ОСНОВЕ переданного ctx. Если сработает сигнал остановки приложения ИЛИ пройдет 3 секунды — контекст закроется и pool выдаст ошибку
	// 				dbCtx, cancel := context.WithTimeout(ctx, 3*time.Second)
	// 				defer cancel()

	// 				// Выполняем запрос через пул соединений
	// 				_, err = pool.Exec(dbCtx, query, exchange.ExchangeName, symbolKey, string(jsonData), timeMs)
	// 				if err != nil {
	// 					slog.Error("Ошибка при сохранении SymbolData", "exchangeName", exchange.ExchangeName, "symbol", symbolKey, "timeMs", timeMs, "err", err)
	// 					return
	// 				}

	// 				slog.Info("Данные SymbolData сохранены в бд", "exchangeName", exchange.ExchangeName, "symbol", symbolKey, "timeMs", timeMs)
	// 			}
	// 		}

	// 	case <-ctx.Done():
	// 		// Завершаем работу функции по контексту - все defer отрабатают автоматически
	// 		slog.Info("Воркер остановлен", "exchangeName", exchange.ExchangeName)
	// 		return
	// 	}
	// }
}

// Получение и расчет данных RV cone и сохранение их в общий объект
func GetRvConeDataSequentialTimer(ctx context.Context, pool *pgxpool.Pool, exchange *shared.ExchangeData) {
	slog.Info("Запуск воркера", "exchangeName", exchange.ExchangeName)

	const (
		candleInterval   = 15 * time.Minute
		candleCloseDelay = 10 * time.Second
	)

	processSymbols := func() {
		nowUTC := time.Now().UTC()

		for i := range exchange.AllSymbols {
			if ctx.Err() != nil {
				return
			}

			exchange.AllSymbols[i].RvConeData.RLock()

			isActive := exchange.AllSymbols[i].RvConeData.IsActive
			contract := exchange.AllSymbols[i].RvConeData.Contract
			category := exchange.AllSymbols[i].RvConeData.Category
			interval := exchange.AllSymbols[i].RvConeData.Interval
			limit := exchange.AllSymbols[i].RvConeData.Limit
			ts := exchange.AllSymbols[i].RvConeData.Ts
			hasData := len(exchange.AllSymbols[i].RvConeData.ConeLines.DTE) > 0
			exchange.AllSymbols[i].RvConeData.RUnlock()

			//если конус не активен или отсутствуют необходимые поля
			if isActive == false || contract == "" || category == "" || interval == "" {
				continue
			}

			// Если конус уже посчитан в текущем 15-минутном окне — пропускаем
			isUpdatedInCurrentSlot := ts.UTC().Truncate(candleInterval).Equal(nowUTC.Truncate(candleInterval))
			if hasData && isUpdatedInCurrentSlot {
				continue
			}

			// Получаем данные для построения конуса из БД
			candles, err := volatility.LoadCandles(ctx, pool, exchange.ExchangeName, contract, limit)
			if err != nil {
				slog.Error("Ошибка при получении истории свечей", "exchangeName", exchange.ExchangeName, "contract", contract, "err", err)
				continue
			}

			// Если данных по свечам вообще нет (первый холодный старт)
			if len(candles) == 0 {
				if err := GetKlineDataHistory(ctx, pool, exchange, contract, category, interval, limit); err != nil {
					slog.Error("Ошибка при загрузке истории свечей", "exchangeName", exchange.ExchangeName, "contract", contract, "err", err)
					continue
				}

				candles, err = volatility.LoadCandles(ctx, pool, exchange.ExchangeName, contract, limit)
				if err != nil {
					slog.Error("Ошибка при повторном получении истории свечей", "exchangeName", exchange.ExchangeName, "contract", contract, "err", err)
					continue
				}

				if len(candles) == 0 {
					slog.Warn("Свечи по контракту отсутствуют после загрузки", "exchangeName", exchange.ExchangeName, "contract", contract)
					continue
				}
			}

			// Проверка актуальности свечей для таймфрейма 15m с учетом 10с буфера на обновление
			candlesValid := true
			for attempt := 0; attempt < 2; attempt++ {
				lastCandle := candles[len(candles)-1]
				lag := time.Since(lastCandle.OpenTime)

				// Если последняя свеча открыта не более 15 минут + 10 секунд назад — данные актуальны
				if lag <= candleInterval+candleCloseDelay {
					break
				}

				if attempt == 1 {
					slog.Error("Данные свечей остались устаревшими после обновления", "exchangeName", exchange.ExchangeName, "contract", contract, "lastCandleTime", lastCandle.OpenTime)
					candlesValid = false
					break
				}

				// Вычисляем, сколько 15-минутных свечей пропущено + 5 свечей запаса на перекрытие
				missingCandles := int(lag/candleInterval) + 5
				if missingCandles > limit {
					missingCandles = limit // Если отставание слишком большое — перезагружаем весь лимит целиком
				}

				slog.Info("Догрузка пропущенных свечей", "exchangeName", exchange.ExchangeName, "contract", contract, "lag", lag, "fetchCount", missingCandles)

				if err := GetKlineDataHistory(ctx, pool, exchange, contract, category, interval, missingCandles); err != nil {
					slog.Error("Ошибка при догрузке свечей", "exchangeName", exchange.ExchangeName, "contract", contract, "err", err)
					candlesValid = false
					break
				}

				candles, err = volatility.LoadCandles(ctx, pool, exchange.ExchangeName, contract, limit)
				if err != nil {
					slog.Error("Ошибка при повторном чтении свечей из БД", "exchangeName", exchange.ExchangeName, "contract", contract, "err", err)
					candlesValid = false
					break
				}

				if len(candles) == 0 {
					slog.Error("Получен пустой список свечей после догрузки", "exchangeName", exchange.ExchangeName, "contract", contract)
					candlesValid = false
					break
				}
			}

			if !candlesValid {
				continue
			}

			// Просчитаем конус RV
			dtes := []int{1, 3, 7, 14, 30}
			cone, seriesMap, err := volatility.CalculateVolatilityCone(candles, dtes)
			if err != nil {
				slog.Error("Ошибка при расчете RV cone", "exchangeName", exchange.ExchangeName, "contract", contract, "err", err)
				continue
			}

			forcastDtes := []int{1, 3, 7, 14, 30}
			forecasts, err := volatility.PredictHARRV(seriesMap, forcastDtes)
			if err != nil {
				slog.Error("Ошибка при прогнозировании RV cone", "exchangeName", exchange.ExchangeName, "contract", contract, "err", err)
				continue
			}

			forecastDTE := make([]int, len(forecasts))
			forecastValues := make([]float64, len(forecasts))
			for j, f := range forecasts {
				forecastDTE[j] = f.HorizonDays
				forecastValues[j] = f.ForecastRV
			}

			// Записываем рассчитанные данные в общий объект в памяти
			exchange.AllSymbols[i].RvConeData.Lock()
			exchange.AllSymbols[i].RvConeData.ConeLines = cone
			exchange.AllSymbols[i].RvConeData.ForecastLine.DTE = forecastDTE
			exchange.AllSymbols[i].RvConeData.ForecastLine.Forecast = forecastValues
			exchange.AllSymbols[i].RvConeData.Ts = time.Now().UTC()
			exchange.AllSymbols[i].RvConeData.Unlock()

			slog.Info("Данные RV cone успешно обновлены", "exchangeName", exchange.ExchangeName, "contract", contract)
		}
	}

	// Запускаем проверку сразу при старте воркера
	processSymbols()

	for {
		now := time.Now().UTC()
		// Вычисляем начало следующей 15-минутки (00, 15, 30, 45) + 10 секунд задержки на обновление свечи
		nextRun := now.Truncate(candleInterval).Add(candleInterval).Add(candleCloseDelay)
		sleepDuration := time.Until(nextRun)

		select {
		case <-time.After(sleepDuration):
			processSymbols()
		case <-ctx.Done():
			slog.Info("Воркер остановлен", "exchangeName", exchange.ExchangeName)
			return
		}
	}
}

//------- СИСТЕМНЫЕ ВОРКЕРЫ ------

// просматривает данные kline на всех биржах и монетах и отключает те время которых истекло
func ExpiredDataDeleteTimer(ctx context.Context, exchange *shared.ExchangeData, deltaTime time.Duration) {

	slog.Info("Запуск воркера", "exchangeName", exchange.ExchangeName)

	//создадим тикер который каждые * секунду будет срабатывать
	ticker := time.NewTicker(deltaTime)
	defer func() {
		ticker.Stop()
		slog.Info("Таймер остановлен", "exchangeName", exchange.ExchangeName)
	}()

	//основной цикл
	for {
		select {
		//если тикер дал тик
		case <-ticker.C:

			// fmt.Print("тик\n")

			//получим текущее время
			now := time.Now()

			//ключи для удаления
			var keysToDelete []string

			//блокируем мапу для чтения
			exchange.AllKlineData.RLock()
			for k, klineMu := range exchange.AllKlineData.KlineDataMap {
				klineMu.Lock()

				// slog.Error("Текущее время", "key", k, "time.Now()", time.Now())
				// slog.Error("Время уделаения", "key", k, "klineMu.KlineData.DeleteTime", klineMu.KlineData.DeleteTime)
				//проверим что текущее время больше записанного
				if now.After(klineMu.DeleteTime) {
					// slog.Error("Время уделаения", "key", k, "klineMu.KlineData.DeleteTime", klineMu.KlineData.DeleteTime)

					//запишем ключ
					keysToDelete = append(keysToDelete, k)
				}
				klineMu.Unlock()
			}
			exchange.AllKlineData.RUnlock()

			//если есть ключи для удаления
			if len(keysToDelete) > 0 {

				//удалим записи kline
				exchange.AllKlineData.Lock()
				for i := range keysToDelete {
					delete(exchange.AllKlineData.KlineDataMap, keysToDelete[i])
					slog.Warn("Запись kline удалена по истечению времени", "keysToDelete[i]", keysToDelete[i])
				}
				exchange.AllKlineData.Unlock()

				//для каждого ключа
				for i := range keysToDelete {
					//разделим ключ
					keySplitted := strings.Split(keysToDelete[i], ":")
					//если это верный формат ключа
					if len(keySplitted) == 2 {
						category := keySplitted[0]
						topic := keySplitted[1]

						//для каждого вебсокета
						for wsKey := range exchange.Ws {
							ws := exchange.Ws[wsKey]
							//категория ключа для удаления и ключ вебсокета совпадают
							if wsKey == category {

								ws.Lock()
								// найдем индекс топика в списке топиков
								if idx := slices.Index(ws.TopicList, topic); idx != -1 {
									// Удаляем топик по найденному индексу
									ws.TopicList = slices.Delete(ws.TopicList, idx, idx+1)
									ws.Unlock()

									//сформируем команду
									cmdMsg := shared.CmdChanMsg{
										ID:         exchange.GenID.Next(),
										Action:     "unsubscribe",
										Topic:      topic,
										DeleteTime: time.Now().Add(exchange.FetchIntervals.WsCmdMsgDeleteDelta),
									}

									// Отправляем команду в канал управления ws
									ws.CmdChan <- cmdMsg

									slog.Warn("Отправлена команда unsubscribe", "cmdMsg", cmdMsg)

									break
								}
								ws.Unlock()
							}
						}
					}
				}
			}

			//для каждого вебсокета
			for i := range exchange.Ws {
				ws := exchange.Ws[i]
				ws.Lock()
				//для каждой команды
				var deleteIndexList []int
				for j := range ws.CmdBuffer {
					//есл текущее время больше времени удаления
					if now.After(ws.CmdBuffer[j].DeleteTime) {
						deleteIndexList = append(deleteIndexList, j)
					}
				}

				// удалим элементы в обратном порядке
				for _, idx := range slices.Backward(deleteIndexList) {
					// Быстрое удаление со сдвигом элементов (сохраняет порядок в буфере)
					ws.CmdBuffer = append(ws.CmdBuffer[:idx], ws.CmdBuffer[idx+1:]...)
				}
				ws.Unlock()

			}

		//если работа программы остановлены
		case <-ctx.Done():
			// Завершаем работу функции по контексту - все defer отрабатают автоматически
			slog.Info("Воркер остановлен")
			return
		}
	}
}

// воркер раз в * сек показывает размер объекта
func GetMemStatsTimer(ctx context.Context, deltaTime time.Duration) {

	slog.Info("Запуск таймера GetMemStatsTimer")

	//создадим тикер который каждые 10 секунд будет срабатывать
	ticker := time.NewTicker(deltaTime)
	defer func() {
		ticker.Stop()
		slog.Info("Таймер остановлен GetMemStatsTimer")
	}()

	for {
		select {
		//если тикер дал тик
		case <-ticker.C:

			var m runtime.MemStats
			runtime.ReadMemStats(&m)

			slog.Warn("Метрики памяти", "Alloc_MB", float64(m.Alloc)/1024/1024, "Sys_MB", float64(m.Sys)/1024/1024, "HeapObjects", m.HeapObjects)

		case <-ctx.Done():
			// Завершаем работу функции по контексту - все defer отработают автоматически
			slog.Info("Таймер остановлен GetMemStatsTimer")
			return
		}
	}
}

// воркер раз в * сек показывает состояние выбранных параметров биржи
func GetExchangeStateTimer(ctx context.Context, exchange *shared.ExchangeData, deltaTime time.Duration) {

	slog.Info("Запуск воркера", "exchangeName", exchange.ExchangeName)

	//создадим тикер который каждые * секунд будет срабатывать
	ticker := time.NewTicker(deltaTime)
	defer func() {
		ticker.Stop()
		slog.Info("Таймер остановлен", "exchangeName", exchange.ExchangeName)
	}()

	for {
		select {
		//если тикер дал тик
		case <-ticker.C:

			//тип данных для отображения ключа kline и времени до удаления
			type KlinesRequested struct {
				Key        string
				DeleteTime time.Time
			}

			var klinesRequested []KlinesRequested

			// var KlineDataMapKeys []string

			exchange.AllKlineData.Lock()
			KlineDataMap := exchange.AllKlineData.KlineDataMap
			for key := range KlineDataMap {
				// KlineDataMapKeys = append(KlineDataMapKeys, key)

				KlineDataMap[key].Lock()
				klinesRequested = append(klinesRequested, KlinesRequested{Key: key, DeleteTime: KlineDataMap[key].DeleteTime})
				KlineDataMap[key].Unlock()
			}
			exchange.AllKlineData.Unlock()

			// slog.Debug("Запрашиваемые Klines", "ExchangeName", exchange.ExchangeName, "KlineDataMapKeys", KlineDataMapKeys)
			slog.Debug("Запрашиваемые Klines", "ExchangeName", exchange.ExchangeName, "timesToDelete", klinesRequested)

			//для подключенных веб сокетов
			for baseEndPoint := range exchange.Ws {

				ws := exchange.Ws[baseEndPoint]

				ws.Lock()
				topicListCopy := make([]string, len(ws.TopicList))
				copy(topicListCopy, ws.TopicList)
				cmdBufferCopy := make([]shared.CmdChanMsg, len(ws.CmdBuffer))
				copy(cmdBufferCopy, ws.CmdBuffer)
				ws.Unlock()

				slog.Debug("Состояние ws", "ExchangeName", exchange.ExchangeName, "baseEndPoint", baseEndPoint, "TopicList", topicListCopy, "CmdBuffer", cmdBufferCopy)

			}

		case <-ctx.Done():
			// Завершаем работу функции по контексту - все defer отработают автоматически
			slog.Info("Воркер остановлен", "exchangeName", exchange.ExchangeName)
			return
		}
	}
}

// воркер удаляет пользователей из allUsers время которых истекло
func UserDeleteTimer(ctx context.Context, allUsers *shared.AllUsersDataMu) {

	slog.Info("Запуск таймера UserDeleteTimer")

	//создадим тикер который каждые * секунду будет срабатывать
	ticker := time.NewTicker(1)
	defer func() {
		ticker.Stop()
		slog.Info("Таймер остановлен UserDeleteTimer")
	}()

	//основной цикл
	for {
		select {
		//если тикер дал тик
		case <-ticker.C:

			// fmt.Print("тик\n")

			//получим текущее время
			now := time.Now()

			//найдем пользователей время удаления которых истекло
			var expiredLogins []string
			allUsers.RLock()
			for login, user := range allUsers.UsersData {
				if now.After(user.DeleteTime) {
					expiredLogins = append(expiredLogins, login)
				}
			}
			allUsers.RUnlock()

			//удалим пользователей
			if len(expiredLogins) > 0 {
				allUsers.Lock()
				for _, login := range expiredLogins {
					if user, ok := allUsers.UsersData[login]; ok && now.After(user.DeleteTime) {
						delete(allUsers.UsersData, login)
					}
				}
				allUsers.Unlock()
			}

		//если работа программы остановлены
		case <-ctx.Done():
			// Завершаем работу функции по контексту - все defer отработают автоматически
			slog.Info("Таймер остановлен UserDeleteTimer")
			return
		}
	}
}
