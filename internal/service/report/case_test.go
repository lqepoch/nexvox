package report

import (
	"errors"
	"testing"
	"time"
)

func TestCaseResolutionRequiresCurrentExactRevisionAndFiniteDisposition(t *testing.T) {
	opened := time.Date(2026, 12, 14, 0, 0, 0, 0, time.UTC)
	c := Case{ID: mustID(t, "owned-case"), Reason: Spam, Revision: 1, OpenedAt: opened, ExpiresAt: opened.Add(time.Hour)}
	if !c.Valid() || !c.Current(opened) || c.Current(opened.Add(-time.Nanosecond)) || c.Current(c.ExpiresAt) {
		t.Fatal("case did not enforce its exact visibility window")
	}
	if _, err := c.Resolve(2, PolicyViolation, opened); !errors.Is(err, ErrConflict) {
		t.Fatal("stale revision resolved an open case")
	}
	if _, err := c.Resolve(1, Disposition("ban"), opened); !errors.Is(err, ErrInvalid) {
		t.Fatal("unsupported punishment was accepted as a case disposition")
	}
	if _, err := c.Resolve(1, PolicyViolation, c.ExpiresAt); !errors.Is(err, ErrNotFound) {
		t.Fatal("expired case disclosed resolution state")
	}
	resolved, err := c.Resolve(1, InsufficientEvidence, opened.Add(time.Minute))
	if err != nil || !resolved.Valid() || c.Revision != 1 || resolved.Revision != 2 || resolved.Disposition != InsufficientEvidence {
		t.Fatal("authorized transition did not produce one immutable next revision", err)
	}
	if _, err := resolved.Resolve(2, PolicyViolation, opened.Add(time.Minute)); !errors.Is(err, ErrConflict) {
		t.Fatal("terminal case transitioned a second time")
	}
}
