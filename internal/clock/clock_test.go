package clock

import (
	"testing"
	"time"
)

func TestFakeAdvanceFiresDueWaitersOnly(t *testing.T) {
	start := time.Date(2026, 11, 16, 0, 0, 0, 0, time.UTC)
	f := NewFake(start)
	a := f.After(time.Second)
	b := f.After(3 * time.Second)

	f.Advance(2 * time.Second)
	select {
	case got := <-a:
		if !got.Equal(start.Add(2 * time.Second)) {
			t.Fatalf("a fired with %v", got)
		}
	default:
		t.Fatal("a should have fired")
	}
	select {
	case <-b:
		t.Fatal("b fired early")
	default:
	}
	if f.Waiters() != 1 {
		t.Fatalf("waiters = %d, want 1", f.Waiters())
	}

	f.Advance(time.Second)
	select {
	case <-b:
	default:
		t.Fatal("b should have fired")
	}
}

func TestFakeAfterNonPositiveFiresImmediately(t *testing.T) {
	f := NewFake(time.Unix(0, 0))
	select {
	case <-f.After(0):
	default:
		t.Fatal("After(0) should fire immediately")
	}
}
