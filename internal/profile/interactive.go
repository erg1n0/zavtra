package profile

import (
	"context"
	"database/sql"
	"errors"
	"fmt"

	"energy-mk/internal/apperr"
	"energy-mk/internal/identity"
	"energy-mk/internal/schedule/model"
)

// Interactive change kinds accepted by ApplyInteractive.
const (
	InteractiveRegion     = "region"
	InteractiveOperator   = "operator"
	InteractiveQueue      = "queue"
	InteractiveAlerts     = "alerts"
	InteractiveLead       = "lead"
	InteractiveQuiet      = "quiet"
	InteractiveEmergency  = "emergency"
	InteractiveDelete     = "delete"
	InteractiveClearDraft = "clear_draft"
	InteractiveSilence    = "silence"
)

// InteractiveChange is one absolute interactive settings change. Exactly one
// kind is applied; every other stored preference is preserved.
type InteractiveChange struct {
	Kind string
	// Target selects the fixed profile slot a scope change applies to. An
	// empty Target means Home, preserving existing single-profile callers.
	Target      Name
	Region      model.RegionID
	Operator    model.OperatorID
	Queue       model.QueueKey
	Alerts      Alerts
	LeadMinutes int
	QuietHours  *QuietHours
	Emergency   bool
	Profile     Name
	Silent      bool
}

// validTarget resolves the fixed slot a scope change applies to. An empty
// target means Home, so existing single-profile callers keep working.
func (c InteractiveChange) validTarget() (Name, error) {
	target := c.Target
	if target == "" {
		target = Home
	}
	if !target.valid() {
		return "", ErrUnknownProfileName
	}
	return target, nil
}

// MenuView is the menu-facing profile and onboarding state. It revalidates the
// durable setup draft so a staged or resumed selection is never partially
// saved and never depends on menu-local state.
type MenuView struct {
	Step              Step
	Configured        bool
	Region            model.RegionID
	Operator          model.OperatorID
	Queue             model.QueueKey
	DraftRegion       model.RegionID
	DraftOperator     model.OperatorID
	Regions           []RegionOption
	Operators         []OperatorOption
	Queues            []QueueOption
	LeadMinutes       int
	Alerts            Alerts
	QuietHours        *QuietHours
	Pause             Pause
	EmergencyBypass   bool
	DeletionRequested bool
	Profiles          []MenuProfile
	Slots             []MenuProfile
}

// MenuProfile is one fixed-slot profile. Configured is false for a free slot
// that the member can still set up; names are presentation data only.
type MenuProfile struct {
	Name         Name
	Configured   bool
	Region       model.RegionID
	Operator     model.OperatorID
	Queue        model.QueueKey
	RegionName   string
	OperatorName string
	QueueName    string
	Silent       bool
}

// menuSlots renders all three fixed slots in order.
func (s *Service) menuSlots(ctx context.Context, profiles []Profile, regions []RegionOption) ([]MenuProfile, error) {
	regionNames := make(map[model.RegionID]string, len(regions))
	for _, region := range regions {
		regionNames[region.ID] = region.Name
	}
	active := make(map[Name]Profile, len(profiles))
	for _, memberProfile := range profiles {
		active[memberProfile.Name] = memberProfile
	}
	slots := make([]MenuProfile, 0, 3)
	for _, name := range []Name{Home, Work, Family} {
		slot := MenuProfile{Name: name}
		memberProfile, ok := active[name]
		if !ok {
			slots = append(slots, slot)
			continue
		}
		slot.Configured = true
		slot.Region = memberProfile.Region
		slot.Operator = memberProfile.Operator
		slot.Queue = memberProfile.Queue
		slot.RegionName = regionNames[memberProfile.Region]
		slot.Silent = memberProfile.Pause.Active
		operators, err := s.Operators(ctx, memberProfile.Region)
		if err != nil {
			return nil, err
		}
		for _, operator := range operators {
			if operator.ID == memberProfile.Operator {
				slot.OperatorName = operator.Name
			}
		}
		queues, err := s.Queues(ctx, memberProfile.Region, memberProfile.Operator)
		if err != nil {
			return nil, err
		}
		for _, queue := range queues {
			if queue.Key == memberProfile.Queue {
				slot.QueueName = queue.Name
			}
		}
		if memberProfile.Region == "dnipro" && memberProfile.Operator == "dnem" &&
			(s.source == "miyinvertor" || s.source == "") && slot.QueueName == "" {
			slot.QueueName = string(memberProfile.Queue) + " (недоступна)"
		}
		slots = append(slots, slot)
	}
	return slots, nil
}

// txDB adapts a write transaction to the profile DB surface. No profile path
// begins a nested transaction, so BeginTx reports that misuse explicitly.
type txDB struct{ tx *sql.Tx }

func (t txDB) ExecContext(ctx context.Context, query string, args ...any) (sql.Result, error) {
	return t.tx.ExecContext(ctx, query, args...)
}

func (t txDB) QueryContext(ctx context.Context, query string, args ...any) (*sql.Rows, error) {
	return t.tx.QueryContext(ctx, query, args...)
}

func (t txDB) QueryRowContext(ctx context.Context, query string, args ...any) *sql.Row {
	return t.tx.QueryRowContext(ctx, query, args...)
}

func (t txDB) BeginTx(context.Context, *sql.TxOptions) (*sql.Tx, error) {
	return nil, fmt.Errorf("profile: nested transaction is not supported")
}

// TxIntentInvalidator is an IntentInvalidator that can bind itself to a write
// transaction. WithTx uses this seam so intent cancellations commit or roll
// back together with the profile change that caused them.
type TxIntentInvalidator interface {
	IntentInvalidator
	WithTx(tx *sql.Tx) IntentInvalidator
}

// WithTx returns a copy that performs every read and write through tx, so a
// profile change and the menu transition can commit together or not at all.
func (s *Service) WithTx(tx *sql.Tx) *Service {
	if s == nil || tx == nil {
		return s
	}
	if current, ok := s.db.(txDB); ok && current.tx == tx {
		return s
	}
	copy := *s
	copy.db = txDB{tx: tx}
	if binder, ok := s.intents.(TxIntentInvalidator); ok {
		copy.intents = binder.WithTx(tx)
	}
	return &copy
}

// EmitCommitted reports transaction-bound invalidations after the owner commits.
func (s *Service) EmitCommitted(ctx context.Context) {
	if emitter, ok := s.intents.(interface{ EmitCommitted(context.Context) }); ok {
		emitter.EmitCommitted(ctx)
	}
}

// MenuView derives the visible menu state from the active profile and the
// durable setup draft. A staged region or operator is revalidated against the
// current catalog; an invalid staged value is cleared and the first missing
// step is returned.
func (s *Service) MenuView(ctx context.Context, userID identity.UserID) (MenuView, error) {
	return s.MenuViewFor(ctx, userID, Home)
}

// MenuViewFor derives the menu state of one fixed slot. The durable setup
// draft is read for that slot only, so two concurrent guided sessions never
// resume or apply each other's staged scope.
func (s *Service) MenuViewFor(ctx context.Context, userID identity.UserID, target Name) (MenuView, error) {
	if !target.valid() {
		return MenuView{}, ErrUnknownProfileName
	}
	if _, err := s.User(ctx, userID); err != nil {
		return MenuView{}, err
	}
	view := MenuView{}
	regions, err := s.EnabledRegions(ctx)
	if err != nil {
		return MenuView{}, err
	}
	view.Regions = regions

	draft, err := s.loadDraftFor(ctx, userID, target)
	if err != nil {
		return MenuView{}, err
	}
	active, activeErr := s.ActiveProfileByName(ctx, userID, target)
	if activeErr != nil && !errors.Is(activeErr, ErrProfileNotFound) {
		return MenuView{}, activeErr
	}
	hasActive := activeErr == nil
	if hasActive {
		view.Configured = true
		view.Step = StepComplete
		view.Region = active.Region
		view.Operator = active.Operator
		view.Queue = active.Queue
		view.LeadMinutes = active.LeadMinutes
		view.Alerts = active.Alerts
		view.QuietHours = active.QuietHours
		view.Pause = active.Pause
		view.EmergencyBypass = active.EmergencyBypass
		view.DeletionRequested = active.DeletionRequested
	}
	profiles, listErr := s.ActiveProfiles(ctx, userID)
	if listErr != nil {
		return MenuView{}, listErr
	}
	for _, memberProfile := range profiles {
		view.Profiles = append(view.Profiles, MenuProfile{Name: memberProfile.Name, Silent: memberProfile.Pause.Active})
	}
	view.Slots, err = s.menuSlots(ctx, profiles, regions)
	if err != nil {
		return MenuView{}, err
	}

	region := draft.Region
	if region == "" && !hasActive {
		view.Step = StepNew
		return view, nil
	}
	if region != "" {
		if _, err := s.enabledRegion(ctx, region); err != nil {
			if clearErr := s.clearDraftFor(ctx, userID, target); clearErr != nil {
				return MenuView{}, clearErr
			}
			draft = Draft{}
			region = ""
			if !hasActive {
				view.Step = StepNew
				return view, nil
			}
		}
	}
	if region == "" && hasActive {
		return view, nil
	}
	view.DraftRegion = region
	operators, err := s.Operators(ctx, region)
	if err != nil {
		return MenuView{}, err
	}
	view.Operators = operators
	operator := draft.Operator
	if operator == "" && len(operators) == 1 {
		operator = operators[0].ID
	}
	if operator == "" {
		view.Step = StepOperator
		return view, nil
	}
	exists, err := s.operatorExists(ctx, region, operator)
	if err != nil {
		return MenuView{}, err
	}
	if !exists {
		draft.Region = region
		draft.Operator = ""
		if err := s.saveDraft(ctx, userID, draft); err != nil {
			return MenuView{}, err
		}
		view.DraftOperator = ""
		view.Step = StepOperator
		return view, nil
	}
	view.DraftOperator = operator
	queues, err := s.Queues(ctx, region, operator)
	if err != nil {
		return MenuView{}, err
	}
	view.Queues = queues
	view.Step = StepQueue
	return view, nil
}

// ApplyInteractive applies one absolute interactive change through the service
// instance's current transaction. Scope changes validate the full selection or
// stage only the durable setup draft, and every unrelated preference is kept.
func (s *Service) ApplyInteractive(ctx context.Context, userID identity.UserID, change InteractiveChange) (MenuView, error) {
	switch change.Kind {
	case InteractiveRegion:
		target, err := change.validTarget()
		if err != nil {
			return MenuView{}, err
		}
		if _, err := s.User(ctx, userID); err != nil {
			return MenuView{}, err
		}
		if _, err := s.enabledRegion(ctx, change.Region); err != nil {
			return MenuView{}, err
		}
		operators, err := s.Operators(ctx, change.Region)
		if err != nil {
			return MenuView{}, err
		}
		draft := Draft{Region: change.Region}
		if len(operators) == 1 {
			draft.Operator = operators[0].ID
		}
		// Record whether this selection started as an add of a free slot or
		// an edit, so the commit never retargets a profile another session
		// created in the meantime.
		if _, err := s.ActiveProfileByName(ctx, userID, target); errors.Is(err, ErrProfileNotFound) {
			draft.Create = true
		} else if err != nil {
			return MenuView{}, err
		}
		if err := s.saveDraftFor(ctx, userID, target, draft); err != nil {
			return MenuView{}, err
		}
	case InteractiveOperator:
		target, err := change.validTarget()
		if err != nil {
			return MenuView{}, err
		}
		if _, err := s.User(ctx, userID); err != nil {
			return MenuView{}, err
		}
		region, err := s.currentRegionFor(ctx, userID, target)
		if err != nil {
			return MenuView{}, err
		}
		exists, err := s.operatorExists(ctx, region, change.Operator)
		if err != nil {
			return MenuView{}, err
		}
		if !exists {
			return MenuView{}, &apperr.ValidationError{Field: "operator", Err: apperr.ErrNotFound}
		}
		draft, err := s.loadDraftFor(ctx, userID, target)
		if err != nil {
			return MenuView{}, err
		}
		draft.Region = region
		draft.Operator = change.Operator
		if err := s.saveDraftFor(ctx, userID, target, draft); err != nil {
			return MenuView{}, err
		}
	case InteractiveQueue:
		target, err := change.validTarget()
		if err != nil {
			return MenuView{}, err
		}
		if _, err := s.User(ctx, userID); err != nil {
			return MenuView{}, err
		}
		draft, err := s.loadDraftFor(ctx, userID, target)
		if err != nil {
			return MenuView{}, err
		}
		region, operator, err := s.selectionScopeFor(ctx, userID, target)
		if err != nil {
			return MenuView{}, err
		}
		// A queue button rendered before an administrator disabled its region
		// must be revalidated at write time like a fresh region choice.
		if _, err := s.enabledRegion(ctx, region); err != nil {
			return MenuView{}, err
		}
		if err := s.queueMapped(ctx, region, operator, change.Queue); err != nil {
			return MenuView{}, err
		}
		active, activeErr := s.ActiveProfileByName(ctx, userID, target)
		switch {
		case activeErr == nil:
			if draft.Create {
				// A concurrent session completed this add first; never
				// overwrite the profile it committed.
				return MenuView{}, ErrProfileSlotTaken
			}
			if active.Region != region || active.Operator != operator || active.Queue != change.Queue {
				if err := s.invalidateProfile(ctx, userID, active.ID, ReasonScopeChange); err != nil {
					return MenuView{}, err
				}
			}
			if err := s.UpdateProfileScope(ctx, userID, active.ID, Scope{Region: region, Operator: operator, Queue: change.Queue}); err != nil {
				return MenuView{}, err
			}
		case errors.Is(activeErr, ErrProfileNotFound):
			if !draft.Create {
				return MenuView{}, ErrProfileNotFound
			}
			if _, err := s.CreateNamedProfile(ctx, userID, target, Scope{Region: region, Operator: operator, Queue: change.Queue}); err != nil {
				return MenuView{}, err
			}
		default:
			return MenuView{}, activeErr
		}
		if err := s.clearDraftFor(ctx, userID, target); err != nil {
			return MenuView{}, err
		}
	case InteractiveAlerts:
		if _, err := s.UpdateAlerts(ctx, userID, change.Alerts); err != nil {
			return MenuView{}, err
		}
	case InteractiveLead:
		if _, err := s.SetLeadMinutes(ctx, userID, change.LeadMinutes); err != nil {
			return MenuView{}, err
		}
	case InteractiveQuiet:
		if _, err := s.SetQuietHours(ctx, userID, change.QuietHours); err != nil {
			return MenuView{}, err
		}
	case InteractiveSilence:
		name := change.Profile
		if name == "" {
			name = Home
		}
		target, err := s.ActiveProfileByName(ctx, userID, name)
		if err != nil {
			return MenuView{}, err
		}
		if _, err := s.SetSilence(ctx, userID, target.ID, change.Silent); err != nil {
			return MenuView{}, err
		}
	case InteractiveEmergency:
		if _, err := s.SetEmergencyBypass(ctx, userID, change.Emergency); err != nil {
			return MenuView{}, err
		}
	case InteractiveDelete:
		if _, err := s.RequestDeletion(ctx, userID); err != nil {
			return MenuView{}, err
		}
	case InteractiveClearDraft:
		target, err := change.validTarget()
		if err != nil {
			return MenuView{}, err
		}
		if err := s.clearDraftFor(ctx, userID, target); err != nil {
			return MenuView{}, err
		}
	default:
		return MenuView{}, &apperr.ValidationError{Field: "interactive", Err: fmt.Errorf("unknown change kind")}
	}
	return s.MenuViewFor(ctx, userID, change.resultTarget())
}

// resultTarget selects the fixed slot whose menu state is returned after an
// applied change. Scope and draft changes return the edited slot; every
// member-shared setting keeps the Home view.
func (c InteractiveChange) resultTarget() Name {
	switch c.Kind {
	case InteractiveRegion, InteractiveOperator, InteractiveQueue, InteractiveClearDraft:
		if target, err := c.validTarget(); err == nil {
			return target
		}
	case InteractiveSilence:
		if c.Profile.valid() {
			return c.Profile
		}
	}
	return Home
}
