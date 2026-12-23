package profile

import (
	"context"
	"errors"
	"fmt"

	"energy-mk/internal/apperr"
	"energy-mk/internal/identity"
	"energy-mk/internal/schedule/model"
)

// Start stores the Telegram identity and returns the onboarding state for
// /start. A completed profile is shown for editing and is never duplicated.
func (s *Service) Start(ctx context.Context, contact Contact) (OnboardingView, error) {
	if _, err := s.EnsureUser(ctx, contact); err != nil {
		return OnboardingView{}, err
	}
	return s.View(ctx, contact.UserID)
}

// View returns the current onboarding or configuration state.
func (s *Service) View(ctx context.Context, userID identity.UserID) (OnboardingView, error) {
	view, _, err := s.onboardingView(ctx, userID, true)
	return view, err
}

// ReadOnlyView returns the current onboarding or configuration state without
// executing any write. writeRequired reports whether View would clear, apply,
// or save the setup draft for this state.
func (s *Service) ReadOnlyView(ctx context.Context, userID identity.UserID) (OnboardingView, bool, error) {
	return s.onboardingView(ctx, userID, false)
}

func (s *Service) onboardingView(ctx context.Context, userID identity.UserID, persist bool) (OnboardingView, bool, error) {
	user, err := s.User(ctx, userID)
	if err != nil {
		return OnboardingView{}, false, err
	}
	view := OnboardingView{User: user}
	regions, err := s.EnabledRegions(ctx)
	if err != nil {
		return OnboardingView{}, false, err
	}
	view.Regions = regions

	active, err := s.ActiveProfile(ctx, userID)
	if err != nil && !errors.Is(err, apperr.ErrNotFound) {
		return OnboardingView{}, false, err
	}
	if err == nil {
		view.Profile = &active
		view.Step = StepComplete
		view.Draft, err = s.loadDraft(ctx, userID)
		if err != nil {
			return OnboardingView{}, false, err
		}
		view.Localities, err = s.Localities(ctx, active.Region)
		if err != nil {
			return OnboardingView{}, false, err
		}
		view.LookupSupported = s.LookupSupported(active.Region)
		return view, false, nil
	}

	draft, err := s.loadDraft(ctx, userID)
	if err != nil {
		return OnboardingView{}, false, err
	}
	view.Draft = draft
	if draft.Region == "" {
		view.Step = StepNew
		return view, false, nil
	}
	if _, err := s.enabledRegion(ctx, draft.Region); err != nil {
		// A previously selected region is no longer enabled.
		if persist {
			if clearErr := s.clearDraft(ctx, userID); clearErr != nil {
				return OnboardingView{}, false, clearErr
			}
		}
		view.Draft = Draft{}
		view.Step = StepNew
		return view, true, nil
	}
	operators, err := s.Operators(ctx, draft.Region)
	if err != nil {
		return OnboardingView{}, false, err
	}
	view.Operators = operators
	switch {
	case len(operators) == 0:
		view.Step = StepRegion
	case len(operators) > 1 && draft.Operator == "":
		view.Step = StepOperator
	default:
		if draft.Operator == "" {
			if persist {
				if err := s.applyOperator(ctx, userID, operators[0].ID, &view); err != nil {
					return OnboardingView{}, false, err
				}
			} else {
				draft.Operator = operators[0].ID
				view.Draft = draft
				queues, err := s.Queues(ctx, draft.Region, draft.Operator)
				if err != nil {
					return OnboardingView{}, false, err
				}
				view.Queues = queues
				view.Step = StepQueue
			}
			return view, true, nil
		}
		exists, err := s.operatorExists(ctx, draft.Region, draft.Operator)
		if err != nil {
			return OnboardingView{}, false, err
		}
		if !exists {
			draft.Operator = ""
			if persist {
				if err := s.saveDraft(ctx, userID, draft); err != nil {
					return OnboardingView{}, false, err
				}
			}
			view.Draft = draft
			view.Step = StepOperator
			return view, true, nil
		}
		queues, err := s.Queues(ctx, draft.Region, draft.Operator)
		if err != nil {
			return OnboardingView{}, false, err
		}
		view.Queues = queues
		view.Step = StepQueue
	}
	return view, false, nil
}

func (s *Service) applyOperator(ctx context.Context, userID identity.UserID, operator model.OperatorID, view *OnboardingView) error {
	draft := view.Draft
	draft.Region = view.Draft.Region
	draft.Operator = operator
	if err := s.saveDraft(ctx, userID, draft); err != nil {
		return err
	}
	view.Draft = draft
	queues, err := s.Queues(ctx, draft.Region, operator)
	if err != nil {
		return err
	}
	view.Queues = queues
	view.Step = StepQueue
	return nil
}

// SelectRegion validates an enabled region and records it as the in-progress
// selection. A single-operator region selects its operator automatically.
func (s *Service) SelectRegion(ctx context.Context, userID identity.UserID, region model.RegionID) (OnboardingView, error) {
	if _, err := s.User(ctx, userID); err != nil {
		return OnboardingView{}, err
	}
	if _, err := s.enabledRegion(ctx, region); err != nil {
		return OnboardingView{}, err
	}
	operators, err := s.Operators(ctx, region)
	if err != nil {
		return OnboardingView{}, err
	}
	draft := Draft{Region: region}
	if len(operators) == 1 {
		draft.Operator = operators[0].ID
	}
	if err := s.saveDraft(ctx, userID, draft); err != nil {
		return OnboardingView{}, err
	}
	return s.View(ctx, userID)
}

// SelectOperator validates the operator belongs to the draft or active region
// and records it before queue selection.
func (s *Service) SelectOperator(ctx context.Context, userID identity.UserID, operator model.OperatorID) (OnboardingView, error) {
	if _, err := s.User(ctx, userID); err != nil {
		return OnboardingView{}, err
	}
	region, err := s.currentRegion(ctx, userID)
	if err != nil {
		return OnboardingView{}, err
	}
	exists, err := s.operatorExists(ctx, region, operator)
	if err != nil {
		return OnboardingView{}, err
	}
	if !exists {
		return OnboardingView{}, &apperr.ValidationError{Field: "operator", Err: apperr.ErrNotFound}
	}
	draft, err := s.loadDraft(ctx, userID)
	if err != nil {
		return OnboardingView{}, err
	}
	draft.Region = region
	draft.Operator = operator
	if err := s.saveDraft(ctx, userID, draft); err != nil {
		return OnboardingView{}, err
	}
	return s.View(ctx, userID)
}

// currentRegion resolves the region a selection step applies to: the draft
// when present, otherwise the active profile. It is the legacy Home wrapper for
// the slot-aware currentRegionFor.
func (s *Service) currentRegion(ctx context.Context, userID identity.UserID) (model.RegionID, error) {
	return s.currentRegionFor(ctx, userID, Home)
}

// currentRegionFor resolves the region a selection step applies to for one
// fixed slot, reading only that slot's draft and active profile.
func (s *Service) currentRegionFor(ctx context.Context, userID identity.UserID, target Name) (model.RegionID, error) {
	draft, err := s.loadDraftFor(ctx, userID, target)
	if err != nil {
		return "", err
	}
	if draft.Region != "" {
		return draft.Region, nil
	}
	active, err := s.ActiveProfileByName(ctx, userID, target)
	if err != nil {
		if errors.Is(err, ErrProfileNotFound) {
			return "", &apperr.ValidationError{Field: "region", Err: fmt.Errorf("select a region first")}
		}
		return "", err
	}
	return active.Region, nil
}

// SelectQueue validates a source-derived queue choice, then creates or updates
// the single active profile and cancels intents for the previous scope.
func (s *Service) SelectQueue(ctx context.Context, userID identity.UserID, queue model.QueueKey) (Profile, error) {
	region, operator, err := s.selectionScope(ctx, userID)
	if err != nil {
		return Profile{}, err
	}
	if err := s.queueMapped(ctx, region, operator, queue); err != nil {
		return Profile{}, err
	}

	active, activeErr := s.ActiveProfile(ctx, userID)
	hasActive := activeErr == nil
	if activeErr != nil && !errors.Is(activeErr, apperr.ErrNotFound) {
		return Profile{}, activeErr
	}
	scopeChanged := hasActive && (active.Region != region || active.Operator != operator || active.Queue != queue)
	if scopeChanged {
		if err := s.invalidateProfile(ctx, userID, active.ID, ReasonScopeChange); err != nil {
			return Profile{}, err
		}
	}
	if hasActive {
		if err := s.UpdateProfileScope(ctx, userID, active.ID, Scope{Region: region, Operator: operator, Queue: queue}); err != nil {
			return Profile{}, err
		}
	} else {
		if _, err := s.createProfile(ctx, userID, region, operator, queue); err != nil {
			return Profile{}, err
		}
	}
	if err := s.clearDraft(ctx, userID); err != nil {
		return Profile{}, err
	}
	return s.ActiveProfile(ctx, userID)
}

// selectionScope resolves region and operator for queue activation, requiring
// an operator when the region has more than one. It is the legacy Home wrapper
// for the slot-aware selectionScopeFor.
func (s *Service) selectionScope(ctx context.Context, userID identity.UserID) (model.RegionID, model.OperatorID, error) {
	return s.selectionScopeFor(ctx, userID, Home)
}

// selectionScopeFor resolves the region and operator for one fixed slot's queue
// activation, reading only that slot's draft and active profile.
func (s *Service) selectionScopeFor(ctx context.Context, userID identity.UserID, target Name) (model.RegionID, model.OperatorID, error) {
	region, err := s.currentRegionFor(ctx, userID, target)
	if err != nil {
		return "", "", err
	}
	draft, err := s.loadDraftFor(ctx, userID, target)
	if err != nil {
		return "", "", err
	}
	operator := draft.Operator
	if draft.Region == "" {
		active, err := s.ActiveProfileByName(ctx, userID, target)
		if err != nil {
			return "", "", err
		}
		operator = active.Operator
	}
	operators, err := s.Operators(ctx, region)
	if err != nil {
		return "", "", err
	}
	if operator == "" {
		if len(operators) > 1 {
			return "", "", &apperr.ValidationError{Field: "operator", Err: fmt.Errorf("choose an operator first")}
		}
		if len(operators) == 1 {
			operator = operators[0].ID
		}
	}
	return region, operator, nil
}
