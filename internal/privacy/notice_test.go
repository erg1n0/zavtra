package privacy_test

import (
	"strings"
	"testing"

	"energy-mk/internal/privacy"
)

func TestDataNoticeCoversPurposeDisclaimersStoredDataAndDeletion(t *testing.T) {
	notice := privacy.DataNotice()
	text := notice.Text()

	for name, section := range map[string]string{
		"purpose":       notice.Purpose,
		"schedule only": notice.ScheduleOnly,
		"stored data":   notice.StoredData,
		"deletion":      notice.Deletion,
	} {
		if strings.TrimSpace(section) == "" {
			t.Errorf("%s section is empty", name)
		}
	}

	lower := strings.ToLower(text)
	for _, want := range []string{
		"графік",
		"не вимірює",
		"не підтверджує",
		"telegram id",
		"не збираємо номери телефонів",
		"/config",
		"видалити",
		"/start",
	} {
		if !strings.Contains(lower, want) {
			t.Errorf("notice is missing %q", want)
		}
	}

	if strings.Contains(lower, "гарантує доставку") || strings.Contains(lower, "точної доставки") {
		t.Error("notice promises guaranteed delivery")
	}
}

func TestNoticeStoredDataSummaryIsCompactAndHonest(t *testing.T) {
	lower := strings.ToLower(privacy.NoticeText())
	if strings.Contains(lower, "не зберігаємо") && (strings.Contains(lower, "вхідні") || strings.Contains(lower, "повідомлення")) {
		t.Error("notice claims that incoming messages are never stored while delivery support records exist")
	}
	if strings.Contains(lower, "посилання на фото") {
		t.Error("notice repeats the removed photo-reference clause")
	}
	for _, want := range []string{
		"мову",
		"часовий пояс",
		"населені пункти",
		"час попередження",
		"службові",
	} {
		if !strings.Contains(lower, want) {
			t.Errorf("notice does not disclose stored field %q", want)
		}
	}
}

func TestNoticeTextIsIdenticalForFirstUseHelpAndConfig(t *testing.T) {
	// The same approved notice is exposed for /start, /help, and /config;
	// rendering code must not maintain separate copies.
	if privacy.NoticeText() != privacy.DataNotice().Text() {
		t.Fatal("NoticeText differs from DataNotice().Text()")
	}
}

// TestNoticeNamesFixedProfilesAndAllProfileDeletion covers change task 6.2:
// the transparency notice states the fixed profile labels, per-profile
// silence, and that deletion covers every named profile.
func TestNoticeNamesFixedProfilesAndAllProfileDeletion(t *testing.T) {
	text := privacy.NoticeText()
	for _, want := range []string{"Home", "Work", "Family", "усі профілі", "/silence", "тиша"} {
		if !strings.Contains(text, want) {
			t.Errorf("notice is missing %q:\n%s", want, text)
		}
	}
	if strings.Contains(strings.ToLower(text), "пауза") {
		t.Errorf("notice still describes the removed pause control:\n%s", text)
	}
}
