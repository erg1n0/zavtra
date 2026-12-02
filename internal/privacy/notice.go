// Package privacy owns the user-data notice, deletion lifecycle, retention and
// anonymized aggregates, and privacy-safe logging.
package privacy

import "strings"

// Notice is the approved transparency summary. The same copy is shown on first
// use and remains reachable through /help and /config.
type Notice struct {
	Purpose      string
	ScheduleOnly string
	StoredData   string
	Deletion     string
}

// DataNotice returns the approved notice with its four required parts.
func DataNotice() Notice {
	return Notice{
		Purpose: "Бот надсилає повідомлення про графіки можливих відключень електроенергії " +
			"для обраної вами черги в регіоні.",
		ScheduleOnly: "Дані беруться з опублікованих графіків джерела. Бот не вимірює фактичне " +
			"споживання чи наявність струму і не підтверджує відновлення живлення. " +
			"Інтервали з позначкою «можливе відключення» є ймовірними.",
		StoredData: "Бот отримує ваш Telegram ID і ID чату, ім'я та ім'я користувача, " +
			"мову інтерфейсу й часовий пояс. Для кожного профілю з фіксованою назвою " +
			"Home, Work або Family зберігаються регіон, оператор, черга, населені пункти " +
			"й тиша профілю (/silence), а спільні налаштування сповіщень, час попередження й тихі " +
			"години — для всіх профілів. Для доставки та підтримки також зберігаються " +
			"службові записи. Ми не збираємо номери телефонів, контакти чи адреси.",
		Deletion: "Видалити дані: /config → «Видалити дані». Сповіщення припиняться одразу; " +
			"видаляються усі профілі Home, Work і Family. Після видалення /start створить " +
			"новий профіль Home.",
	}
}

// Text renders the complete notice.
func (n Notice) Text() string {
	parts := []string{
		"<b>Навіщо цей бот</b>\n" + n.Purpose,
		"<b>Лише графіки</b>\n" + n.ScheduleOnly,
		"<b>Які дані зберігаються</b>\n" + n.StoredData,
		"<b>Як видалити дані</b>\n" + n.Deletion,
	}
	return strings.Join(parts, "\n\n")
}

// NoticeText returns the approved notice text.
func NoticeText() string {
	return DataNotice().Text()
}
