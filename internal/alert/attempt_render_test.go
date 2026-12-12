package alert

import "testing"

func TestRenderAttemptStatusOnlyReplacesEligibleHeadline(t *testing.T) {
	cases := []struct {
		kind               Kind
		text, circle, want string
	}{
		{KindPrewarning, "<b>🔔 Наближається відключення</b>\nінші дані", "🟢", "<b>🟢 Наближається відключення</b>\nінші дані"},
		{KindRestoration, "<b>⏱️ Відключення за графіком завершилося</b>\nінші дані", "🔴", "<b>🔴 Відключення за графіком завершилося</b>\nінші дані"},
		{KindChange, "<b>🔔 Наближається відключення</b>\nможливе → підтверджено", "🟡", "<b>🔔 Наближається відключення</b>\nможливе → підтверджено"},
		{KindChange, "<b>🟡 Можливе відключення за графіком</b>", "🔴", "<b>🟡 Можливе відключення за графіком</b>"},
	}
	for _, tc := range cases {
		got, ok := RenderAttemptStatus(tc.kind, tc.text, tc.circle)
		if !ok || got != tc.want {
			t.Errorf("%s: got %q, %v; want %q", tc.kind, got, ok, tc.want)
		}
	}
	if _, ok := RenderAttemptStatus(KindPrewarning, "<b>🔔 Наближається відключення</b>", ""); ok {
		t.Error("untrusted circle accepted")
	}
	if _, ok := RenderAttemptStatus(KindRestoration, "unexpected", "🟢"); ok {
		t.Error("unrecognized restoration accepted")
	}
}
