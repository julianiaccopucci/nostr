package nostr

import (
	"context"
	"errors"
	"fmt"
	"net"
	"sync"
	"time"

	gn "github.com/nbd-wtf/go-nostr"
)

func listen(addr string) (net.Listener, error) {
	if addr == "" {
		addr = "127.0.0.1:0"
	}
	return net.Listen("tcp", addr)
}

// Pool keeps one connection per relay and publishes or subscribes through it.
// AssumeValid skips the signature check on events this pool receives. The
// local test relay and the local and dev environments do that. Stage and
// prod leave it false.
type Pool struct {
	mu          sync.Mutex
	relays      map[string]*gn.Relay
	AssumeValid bool
}

func NewPool() *Pool {
	return &Pool{relays: map[string]*gn.Relay{}}
}

// Publish sends event to every relay. The relays are dialed together, so one
// slow relay does not consume the time the others need. The error reports
// every relay that did not accept the event.
func (p *Pool) Publish(ctx context.Context, relays []string, event Event) error {
	if len(relays) == 0 {
		return nil
	}
	native := event.native()
	errs := make([]error, len(relays))
	var pending sync.WaitGroup
	for i, url := range relays {
		pending.Add(1)
		go func(i int, url string) {
			defer pending.Done()
			relay, err := p.connection(ctx, url)
			if err != nil {
				errs[i] = fmt.Errorf("%s: %w", url, err)
				return
			}
			if err := relay.Publish(ctx, native); err != nil {
				p.drop(url, relay)
				errs[i] = fmt.Errorf("%s: %w", url, err)
			}
		}(i, url)
	}
	pending.Wait()
	return errors.Join(errs...)
}

// Subscribe reads stored events until every relay sends EOSE or ctx ends.
func (p *Pool) Subscribe(ctx context.Context, relays []string, kinds []int, tagD []string, limit int, onEvent func(Event)) {
	if len(relays) == 0 {
		return
	}
	filter := gn.Filter{Kinds: kinds, Tags: gn.TagMap{"d": tagD}, Limit: limit}
	var pending sync.WaitGroup
	pending.Add(len(relays))
	for _, url := range relays {
		go func(url string) {
			defer pending.Done()
			relay, err := p.connection(ctx, url)
			if err != nil {
				return
			}
			sub, err := relay.Subscribe(ctx, gn.Filters{filter})
			if err != nil {
				return
			}
			defer sub.Unsub()
			for {
				select {
				case <-ctx.Done():
					return
				case <-sub.EndOfStoredEvents:
					return
				case event, ok := <-sub.Events:
					if !ok {
						return
					}
					if event != nil && onEvent != nil {
						onEvent(fromNative(*event))
					}
				}
			}
		}(url)
	}
	done := make(chan struct{})
	go func() {
		pending.Wait()
		close(done)
	}()
	select {
	case <-done:
	case <-ctx.Done():
	}
}

func (p *Pool) drop(url string, relay *gn.Relay) {
	p.mu.Lock()
	if p.relays[url] == relay {
		delete(p.relays, url)
	}
	p.mu.Unlock()
	relay.Close()
}

func (p *Pool) Close() {
	p.mu.Lock()
	defer p.mu.Unlock()
	for url, relay := range p.relays {
		relay.Close()
		delete(p.relays, url)
	}
}

func (p *Pool) connection(ctx context.Context, url string) (*gn.Relay, error) {
	p.mu.Lock()
	relay := p.relays[url]
	p.mu.Unlock()
	if relay != nil {
		return relay, nil
	}
	dial, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	relay = gn.NewRelay(context.Background(), url)
	relay.AssumeValid = p.AssumeValid
	if err := relay.Connect(dial); err != nil {
		return nil, err
	}
	p.mu.Lock()
	if existing := p.relays[url]; existing != nil {
		p.mu.Unlock()
		relay.Close()
		return existing, nil
	}
	p.relays[url] = relay
	p.mu.Unlock()
	return relay, nil
}
