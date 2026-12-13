package channel

import (
	"testing"
	"time"
)

func TestTimedEventDefinitionUsesAnExactHalfOpenWindow(t *testing.T) {
	route, err := ParseWorldRoutingKey(KindEvent, "tenant", "world", "immutable-event")
	if err != nil {
		t.Fatal(err)
	}
	start := time.Date(2026, 12, 13, 12, 0, 0, 0, time.UTC)
	end := start.Add(time.Hour)
	event, ok := NewTimedEventDefinition(route, 1, ChannelActive, start, end)
	if !ok {
		t.Fatal("could not construct valid timed event")
	}
	for _, sample := range []struct {
		at   time.Time
		want bool
	}{
		{time.Time{}, false}, {start.Add(-time.Nanosecond), false},
		{start, true}, {end.Add(-time.Nanosecond), true}, {end, false},
		{end.Add(time.Nanosecond), false},
	} {
		if event.ActiveAt(sample.at) != sample.want {
			t.Errorf("active at %s, wanted %t", sample.at, sample.want)
		}
	}
	archived, ok := NewTimedEventDefinition(route, 2, ChannelArchived, start, end)
	if !ok || archived.ActiveAt(start) {
		t.Fatal("archive must override the event window")
	}
	if _, ok := NewChannelDefinition(route, 1, ChannelActive); ok {
		t.Fatal("an event must not enter the system without a deadline")
	}
	if _, ok := NewTimedEventDefinition(route, 1, ChannelActive, start, start.Add(MaxEventWindow+time.Nanosecond)); ok {
		t.Fatal("event window bound was ignored")
	}
	legacy, _ := ParseWorldRoutingKey(KindGuild, "tenant", "world", "guild")
	old, ok := NewChannelDefinition(legacy, 1, ChannelActive)
	if !ok || !old.ActiveAt(end) {
		t.Fatal("existing non-expiring channel semantics changed")
	}
	if _, _, ok := old.EventWindow(); ok {
		t.Fatal("a guild received a scheduled event window")
	}
}
