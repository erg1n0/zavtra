package profile_test

import (
	"context"
	"errors"
	"testing"

	"energy-mk/internal/identity"
	"energy-mk/internal/profile"
	"energy-mk/internal/schedule/model"
)

func TestNamedProfilesRead(t *testing.T) {
	ctx := context.Background()
	s, _ := newService(t, profile.Options{})
	home := configured(t, s, "1.1")
	for _, tc := range []struct {
		member int64
		name   profile.Name
	}{
		{42, profile.Work},
		{43, profile.Home},
	} {
		if _, err := s.ActiveProfileByName(ctx, identity.UserID(tc.member), tc.name); !errors.Is(err, profile.ErrProfileNotFound) {
			t.Fatalf("read missing slot %q: %v", tc.name, err)
		}
	}
	if _, err := s.ActiveProfileByName(ctx, 42, "other"); !errors.Is(err, profile.ErrUnknownProfileName) {
		t.Fatalf("read invalid slot: %v", err)
	}
	got, err := s.ActiveProfileByName(ctx, 42, profile.Home)
	if err != nil || got.ID != home.ID || got.Name != profile.Home {
		t.Fatalf("read home: %v, %v", got, err)
	}
	all, err := s.ActiveProfiles(ctx, 42)
	if err != nil || len(all) != 1 || all[0].ID != home.ID || all[0].Name != profile.Home {
		t.Fatalf("list home: %v, %v", all, err)
	}
	all, err = s.ActiveProfiles(ctx, 43)
	if err != nil || len(all) != 0 {
		t.Fatalf("list another member: %v, %v", all, err)
	}
}

func TestNamedProfilesCreate(t *testing.T) {
	ctx := context.Background()
	s, _ := newService(t, profile.Options{})
	home := configured(t, s, "1.1")
	for _, tc := range []struct {
		name  profile.Name
		queue model.QueueKey
		want  error
	}{
		{"office", "1.2", profile.ErrUnknownProfileName},
		{profile.Home, "1.2", profile.ErrProfileSlotTaken},
		{profile.Work, "1.1", profile.ErrProfileScopeTaken},
	} {
		_, err := s.CreateNamedProfile(ctx, 42, tc.name, profile.Scope{Region: "mykolaiv", Operator: "obl", Queue: tc.queue})
		if !errors.Is(err, tc.want) {
			t.Fatalf("create %q: got %v, want %v", tc.name, err, tc.want)
		}
		if errors.Is(err, profile.ErrProfileScopeTaken) {
			var conflict *profile.ProfileScopeConflict
			if !errors.As(err, &conflict) || conflict.Name != profile.Home {
				t.Fatalf("expected Home scope conflict: %v", err)
			}
		}
	}
	if _, err := s.ActiveProfileByName(ctx, 42, profile.Work); !errors.Is(err, profile.ErrProfileNotFound) {
		t.Fatalf("rejected creation left a Work profile: %v", err)
	}
	family := createNamed(t, s, profile.Family, "1.2")
	work := createNamed(t, s, profile.Work, "9.9")
	all, err := s.ActiveProfiles(ctx, 42)
	if err != nil || len(all) != 3 || all[0].ID != home.ID || all[1].ID != work.ID || all[2].ID != family.ID || all[0].Scope() != home.Scope() {
		t.Fatalf("list fixed slots: %v, %v", all, err)
	}
}

func createNamed(t *testing.T, s *profile.Service, name profile.Name, queue model.QueueKey) profile.Profile {
	t.Helper()
	p, err := s.CreateNamedProfile(context.Background(), 42, name, profile.Scope{Region: "mykolaiv", Operator: "obl", Queue: queue})
	if err != nil || p.ID == "" || p.Name != name || p.Queue != queue || p.Pause.Active {
		t.Fatalf("create %q: %v, %v", name, p, err)
	}
	return p
}

func TestNamedProfilesUpdate(t *testing.T) {
	ctx := context.Background()
	s, _ := newService(t, profile.Options{})
	home := configured(t, s, "1.1")
	work := createNamed(t, s, profile.Work, "1.2")
	err := s.UpdateProfileScope(ctx, 42, work.ID, home.Scope())
	var conflict *profile.ProfileScopeConflict
	if !errors.Is(err, profile.ErrProfileScopeTaken) || !errors.As(err, &conflict) || conflict.Name != profile.Home {
		t.Fatalf("expected Home scope conflict: %v", err)
	}
	for _, tc := range []struct {
		member identity.UserID
		id     string
	}{
		{43, work.ID},
		{42, "missing"},
	} {
		if err := s.UpdateProfileScope(ctx, tc.member, tc.id, work.Scope()); !errors.Is(err, profile.ErrProfileNotFound) {
			t.Fatalf("update unavailable profile: %v", err)
		}
	}
	got, err := s.ActiveProfileByName(ctx, 42, profile.Work)
	if err != nil || got.ID != work.ID || got.Scope() != work.Scope() || !got.UpdatedAt.Equal(work.UpdatedAt) {
		t.Fatalf("rejected edits changed Work: %v, %v", got, err)
	}
	next := profile.Scope{Region: "dnipro", Operator: "tsek", Queue: "1.1"}
	if err := s.UpdateProfileScope(ctx, 42, work.ID, next); err != nil {
		t.Fatalf("update Work: %v", err)
	}
	got, err = s.ActiveProfileByName(ctx, 42, profile.Work)
	if err != nil || got.ID != work.ID || got.Scope() != next || !got.CreatedAt.Equal(work.CreatedAt) {
		t.Fatalf("Work did not keep its identity with the new scope: %v, %v", got, err)
	}
	got, err = s.ActiveProfile(ctx, 42)
	if err != nil || got.ID != home.ID || got.Scope() != home.Scope() {
		t.Fatalf("edit changed Home: %v, %v", got, err)
	}
}

func TestNamedProfilesSilenceIsPerProfile(t *testing.T) {
	ctx := context.Background()
	s, _ := newService(t, profile.Options{})
	home := configured(t, s, "1.1")
	work := createNamed(t, s, profile.Work, "1.2")
	window, err := profile.ParseQuietHours("23:00", "07:00")
	if err != nil {
		t.Fatalf("parse quiet hours: %v", err)
	}
	if _, err := s.SetQuietHours(ctx, 42, &window); err != nil {
		t.Fatalf("set quiet hours: %v", err)
	}

	silenced, err := s.SetSilence(ctx, 42, work.ID, true)
	if err != nil || !silenced.Pause.Active {
		t.Fatalf("silence Work: %v, %+v", err, silenced)
	}
	if silenced.QuietHours == nil || *silenced.QuietHours != window {
		t.Fatalf("silence changed quiet hours: %+v", silenced.QuietHours)
	}
	// Repeating the same absolute state is idempotent.
	again, err := s.SetSilence(ctx, 42, work.ID, true)
	if err != nil || again.Pause != silenced.Pause || !again.UpdatedAt.Equal(silenced.UpdatedAt) {
		t.Fatalf("repeated silence changed Work: %v, %+v", err, again)
	}
	storedHome, err := s.ActiveProfileByName(ctx, 42, profile.Home)
	if err != nil || storedHome.ID != home.ID || storedHome.Pause.Active {
		t.Fatalf("Work silence changed Home: %v, %+v", err, storedHome)
	}
	storedWork, err := s.ActiveProfileByName(ctx, 42, profile.Work)
	if err != nil || !storedWork.Pause.Active {
		t.Fatalf("stored Work silence: %v, %+v", err, storedWork)
	}

	if _, err := s.SetSilence(ctx, 42, work.ID, false); err != nil {
		t.Fatalf("clear Work silence: %v", err)
	}
	storedWork, err = s.ActiveProfileByName(ctx, 42, profile.Work)
	if err != nil || storedWork.Pause.Active {
		t.Fatalf("clear Work silence: %v, %+v", err, storedWork)
	}
	if _, err := s.SetSilence(ctx, 42, "missing", true); !errors.Is(err, profile.ErrProfileNotFound) {
		t.Fatalf("silence missing profile = %v, want not found", err)
	}
	if _, err := s.SetSilence(ctx, 43, work.ID, true); !errors.Is(err, profile.ErrProfileNotFound) {
		t.Fatalf("silence another member's profile = %v, want not found", err)
	}
}

func TestNamedProfilesConcurrentScopeWrites(t *testing.T) {
	ctx := context.Background()
	s, _ := newService(t, profile.Options{})
	home := configured(t, s, "1.1")
	work := createNamed(t, s, profile.Work, "1.2")
	target := profile.Scope{Region: "dnipro", Operator: "dnem", Queue: "1.1"}
	type result struct {
		name profile.Name
		err  error
	}
	start := make(chan struct{})
	results := make(chan result, 2)
	go func() {
		<-start
		_, err := s.CreateNamedProfile(ctx, 42, profile.Family, target)
		results <- result{profile.Family, err}
	}()
	go func() {
		<-start
		results <- result{profile.Work, s.UpdateProfileScope(ctx, 42, work.ID, target)}
	}()
	close(start)
	first, second := <-results, <-results
	if first.err != nil {
		first, second = second, first
	}
	var conflict *profile.ProfileScopeConflict
	if first.err != nil || !errors.As(second.err, &conflict) || conflict.Name != first.name {
		t.Fatalf("expected exactly one winner and one named conflict: %v, %v", first, second)
	}
	all, err := s.ActiveProfiles(ctx, 42)
	if err != nil {
		t.Fatalf("read committed profiles: %v", err)
	}
	want := map[profile.Name]profile.Scope{profile.Home: home.Scope(), profile.Work: work.Scope()}
	want[first.name] = target
	if len(all) != len(want) {
		t.Fatalf("unexpected committed profiles: %v", all)
	}
	for _, p := range all {
		if p.Scope() != want[p.Name] {
			t.Fatalf("%q scope: got %v, want %v", p.Name, p.Scope(), want[p.Name])
		}
	}
}
