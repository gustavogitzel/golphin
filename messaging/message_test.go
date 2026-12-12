package messaging

import (
	"errors"
	"testing"
	"time"
)

func TestMessageHeaders(t *testing.T) {
	h := NewMessageHeaders(MessageHeader{Name: "a", Value: "1"})

	if h.Len() != 1 {
		t.Fatalf("Len = %d, want 1", h.Len())
	}
	if got, ok := h.Get("a"); !ok || got.Value != "1" {
		t.Fatalf("Get(a) = %+v, %v", got, ok)
	}

	h2 := h.With(MessageHeader{Name: "b", Value: "2"}).With(MessageHeader{Name: "a", Value: "overridden"})
	if h2.Len() != 2 {
		t.Fatalf("Len after With = %d, want 2", h2.Len())
	}
	if got, _ := h2.Get("a"); got.Value != "overridden" {
		t.Fatalf("Get(a) = %+v, want overridden", got)
	}

	h3 := h2.Without("b")
	if _, ok := h3.Get("b"); ok {
		t.Fatal("b must be removed")
	}

	h4 := h2.WithoutAll("a", "b")
	if h4.Len() != 0 {
		t.Fatalf("Len after WithoutAll = %d, want 0", h4.Len())
	}
}

func TestMessageHeadersMerge(t *testing.T) {
	base := NewMessageHeaders(MessageHeader{Name: "a", Value: "base"})
	other := NewMessageHeaders(MessageHeader{Name: "a", Value: "other"}, MessageHeader{Name: "b", Value: "2"})

	merged := base.Merge(other)
	if got, _ := merged.Get("a"); got.Value != "other" {
		t.Fatalf("Merge(a) = %+v, want other (right wins)", got)
	}
	if merged.Len() != 2 {
		t.Fatalf("Merge Len = %d, want 2", merged.Len())
	}
}

func TestMessageEqual(t *testing.T) {
	now := time.Now()
	ref := NewSimpleMessageReference("id", "key")
	m := Message{Ref: ref, Payload: []byte("p"), Headers: NewMessageHeaders(), Timestamp: now}

	if !m.Equal(m) {
		t.Fatal("identical must be Equal")
	}

	other := m
	other.Payload = []byte("x")
	if m.Equal(other) {
		t.Fatal("different payload must not be Equal")
	}

	other2 := m
	other2.Ref = NewSimpleMessageReference("id2", "key")
	if m.Equal(other2) {
		t.Fatal("different ref must not be Equal")
	}
}

func TestMessageBatchResultMerge(t *testing.T) {
	r1 := MessageBatchResult{Successful: []MessageReference{NewSimpleMessageReference("1", "k")}}
	r2 := MessageBatchResult{Failed: []MessageError{{Ref: NewSimpleMessageReference("2", "k"), Err: errors.New("x")}}}

	merged := r1.Merge(r2)
	if len(merged.Successful) != 1 || len(merged.Failed) != 1 {
		t.Fatalf("Merge = %+v", merged)
	}
}

func TestMessageErrorCounter(t *testing.T) {
	c := NewMessageErrorCounter()
	if !c.IsEmpty() {
		t.Fatal("new counter must be empty")
	}

	err := errors.New("boom")
	if got := c.IncAndGet(err); got != 1 {
		t.Fatalf("IncAndGet = %d, want 1", got)
	}
	if !c.IsEmpty() {
		t.Fatal("IncAndGet must not mutate")
	}

	c2 := c.Inc(err)
	if got := c2.IncAndGet(err); got != 2 {
		t.Fatalf("IncAndGet after Inc = %d, want 2", got)
	}
}
