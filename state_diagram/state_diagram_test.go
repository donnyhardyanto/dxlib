package state_diagram

import (
	"strings"
	"testing"
)

// BUG-096: *StateDiagram must satisfy its own interface.
var _ StateDiagramInterface = (*StateDiagram)(nil)

// newOrderDiagram has one action, CANCEL, that leads from IN_PROGRESS to two
// states, so only ActionTo can pick the second.
func newOrderDiagram() *StateDiagram {
	sd := NewStateDiagram()
	for _, s := range []string{"WAITING", "IN_PROGRESS", "COMPLETED", "CANCELLED", "REFUNDED"} {
		sd.States = append(sd.States, State{NameId: s})
	}
	sd.Connections = []StateConnection{
		{FromStateNameId: "WAITING", ToStateNameId: "IN_PROGRESS", ActionNameId: "ASSIGN"},
		{FromStateNameId: "IN_PROGRESS", ToStateNameId: "COMPLETED", ActionNameId: "FINISH"},
		{FromStateNameId: "IN_PROGRESS", ToStateNameId: "CANCELLED", ActionNameId: "CANCEL"},
		{FromStateNameId: "IN_PROGRESS", ToStateNameId: "REFUNDED", ActionNameId: "CANCEL"},
	}
	return sd
}

func wantErr(t *testing.T, err error, code string) {
	t.Helper()
	if err == nil {
		t.Fatalf("want error %s, got nil", code)
	}
	if !strings.Contains(err.Error(), code) {
		t.Fatalf("want error %s, got %q", code, err.Error())
	}
}

func TestStateDiagramHeldThroughTheInterface(t *testing.T) {
	sd := newOrderDiagram()
	var d StateDiagramInterface = sd

	wantErr(t, d.Action("ASSIGN", "SYSTEM"), "CURRENT_STATE_NOT_SET")
	wantErr(t, d.SetState("NO_SUCH_STATE"), "STATE_NAME_ID_NOT_FOUND")

	if err := d.SetState("WAITING"); err != nil {
		t.Fatalf("SetState(WAITING): %v", err)
	}
	if !d.IsStateNameIdExist("REFUNDED") || d.IsStateNameIdExist("NO_SUCH_STATE") {
		t.Fatalf("IsStateNameIdExist answers wrong")
	}
	if got := len(d.GetStateAsStrings()); got != 5 {
		t.Fatalf("GetStateAsStrings: %d states, want 5", got)
	}
	if err := d.Action("ASSIGN", "alice"); err != nil {
		t.Fatalf("Action(ASSIGN): %v", err)
	}
	if got := d.GetState(); got != "IN_PROGRESS" {
		t.Fatalf("state %s, want IN_PROGRESS", got)
	}
	wantErr(t, d.Action("ASSIGN", "alice"), "ACTION_NOT_FOUND")
	if got := d.GetState(); got != "IN_PROGRESS" {
		t.Fatalf("a refused action moved the state to %s", got)
	}

	if err := d.ActionTo("CANCEL", "bob", "REFUNDED"); err != nil {
		t.Fatalf("ActionTo(CANCEL, REFUNDED): %v", err)
	}
	if got := d.GetState(); got != "REFUNDED" {
		t.Fatalf("state %s, want REFUNDED", got)
	}
	if n := len(sd.ActionHistory); n != 2 {
		t.Fatalf("history has %d entries, want 2", n)
	}
	h := sd.ActionHistory[1]
	if h.ActionNameId != "CANCEL" || h.ActorNameId != "bob" || h.FromStateNameId != "IN_PROGRESS" || h.ToStateNameId != "REFUNDED" {
		t.Fatalf("history entry %+v", h)
	}
}

func TestActionToTakesTheNamedTarget(t *testing.T) {
	type call struct{ hook, from, to, action, actor string }
	sd := newOrderDiagram()
	var calls []call
	rec := func(hook string) func(string, string, string, string) {
		return func(from, to, action, actor string) { calls = append(calls, call{hook, from, to, action, actor}) }
	}
	sd.OnActionStart = rec("start")
	sd.OnLeaveState = rec("leave")
	sd.OnEnterState = rec("enter")
	sd.OnActionEnd = rec("end")
	var histories []ActionHistory
	sd.OnNewActionHistory = func(h ActionHistory) { histories = append(histories, h) }

	if err := sd.SetState("IN_PROGRESS"); err != nil {
		t.Fatal(err)
	}
	// CANCEL is listed first towards CANCELLED; ActionTo must still take REFUNDED.
	if err := sd.ActionTo("CANCEL", "bob", "REFUNDED"); err != nil {
		t.Fatalf("ActionTo: %v", err)
	}
	if sd.GetState() != "REFUNDED" {
		t.Fatalf("state %s, want REFUNDED", sd.GetState())
	}
	want := []call{
		{"start", "IN_PROGRESS", "REFUNDED", "CANCEL", "bob"},
		{"leave", "IN_PROGRESS", "REFUNDED", "CANCEL", "bob"},
		{"enter", "IN_PROGRESS", "REFUNDED", "CANCEL", "bob"},
		{"end", "IN_PROGRESS", "REFUNDED", "CANCEL", "bob"},
	}
	if len(calls) != len(want) {
		t.Fatalf("hooks %+v, want %+v", calls, want)
	}
	for i := range want {
		if calls[i] != want[i] {
			t.Fatalf("hook %d: %+v, want %+v", i, calls[i], want[i])
		}
	}
	if len(histories) != 1 || histories[0].ToStateNameId != "REFUNDED" || len(sd.ActionHistory) != 1 {
		t.Fatalf("history callback %+v, stored %+v", histories, sd.ActionHistory)
	}
}

func TestActionToRefusals(t *testing.T) {
	sd := newOrderDiagram()
	wantErr(t, sd.ActionTo("CANCEL", "bob", "CANCELLED"), "CURRENT_STATE_NOT_SET")

	if err := sd.SetState("WAITING"); err != nil {
		t.Fatal(err)
	}
	// A target that is not a state at all.
	wantErr(t, sd.ActionTo("ASSIGN", "bob", "NO_SUCH_STATE"), "STATE_NAME_ID_NOT_FOUND")
	// A real state, but no ASSIGN connection from WAITING leads there.
	wantErr(t, sd.ActionTo("ASSIGN", "bob", "COMPLETED"), "ACTION_NOT_FOUND")
	// An action that does not leave WAITING.
	wantErr(t, sd.ActionTo("CANCEL", "bob", "CANCELLED"), "ACTION_NOT_FOUND")

	if sd.GetState() != "WAITING" || len(sd.ActionHistory) != 0 {
		t.Fatalf("a refused ActionTo changed the diagram: state %s, history %d", sd.GetState(), len(sd.ActionHistory))
	}
}
