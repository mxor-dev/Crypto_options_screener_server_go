package workers

//функция маскирует ключ
func MaskApiKey(value string) string {
	//переведем ключ в руны чтобы не было сбоев при кириллице и иероглифах
	r := []rune(value)

	//если длина ключа меньше 6 символов передадим просто значение
	if len(r) <= 6 {
		return value
	}

	//замаскированный ключ
	maskedKey := string(r[:3]) + "..." + string(r[len(r)-3:])

	return maskedKey
}
