package nostr

import (
	"context"
	"net"
	"testing"
	"time"
)

func TestRelayStoresSignedEvents(t *testing.T) {
	relay, err := Listen("127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { relay.Close() })

	secret, err := ParseSecret("0101010101010101010101010101010101010101010101010101010101010101")
	if err != nil {
		t.Fatal(err)
	}
	event, err := Sign(secret, Event{
		CreatedAt: 1_800_000_000,
		Kind:      30078,
		Tags:      [][]string{{"d", "omesh/v1/profile"}, {"t", "omesh-v1"}},
		Content:   `{"ok":true}`,
	})
	if err != nil {
		t.Fatal(err)
	}
	if !Verify(event) {
		t.Fatal("event did not verify")
	}

	pool := NewPool()
	t.Cleanup(pool.Close)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := pool.Publish(ctx, []string{relay.URL()}, event); err != nil {
		t.Fatal(err)
	}

	var got []Event
	pool.Subscribe(ctx, []string{relay.URL()}, []int{30078}, []string{"omesh/v1/profile"}, 64, func(event Event) {
		got = append(got, event)
	})
	if len(got) != 1 || got[0].ID != event.ID {
		t.Fatalf("stored events %+v", got)
	}
	if relay.Len() != 1 {
		t.Fatalf("relay len %d", relay.Len())
	}

	again := event
	again.CreatedAt++
	again, err = Sign(secret, again)
	if err != nil {
		t.Fatal(err)
	}
	if err := pool.Publish(ctx, []string{relay.URL()}, again); err != nil {
		t.Fatal(err)
	}
	if relay.Len() != 1 {
		t.Fatalf("replaceable event duplicated: %d", relay.Len())
	}
}

func TestPublishReachesEveryRelayWhenOneIsDown(t *testing.T) {
	relays := make([]*Relay, 3)
	urls := make([]string, len(relays))
	for i := range relays {
		relay, err := Listen("127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { relay.Close() })
		relays[i] = relay
		urls[i] = relay.URL()
	}
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	dead := "ws://" + ln.Addr().String()
	ln.Close()

	secret, err := ParseSecret("0101010101010101010101010101010101010101010101010101010101010101")
	if err != nil {
		t.Fatal(err)
	}
	event, err := Sign(secret, Event{CreatedAt: 1_800_000_000, Kind: 1, Content: "mesh"})
	if err != nil {
		t.Fatal(err)
	}
	pool := NewPool()
	t.Cleanup(pool.Close)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := pool.Publish(ctx, append(append([]string{}, urls...), dead), event); err == nil {
		t.Fatal("closed relay was accepted")
	}
	for _, relay := range relays {
		if relay.Len() != 1 {
			t.Fatalf("%s stored %d", relay.URL(), relay.Len())
		}
	}
}
