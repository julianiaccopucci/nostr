package nostr

import (
	"context"
	"encoding/json"
	"net/http"
	"strconv"
	"sync"

	"github.com/coder/websocket"
	gn "github.com/nbd-wtf/go-nostr"
)

// Relay is an in-process Nostr relay. It stores replaceable events and does
// not apply NIP-09 deletions. That matches the relay the Node tests speak to.
type Relay struct {
	url    string
	server *http.Server
	mu     sync.Mutex
	events map[string]gn.Event
}

func Listen(addr string) (*Relay, error) {
	relay := &Relay{events: map[string]gn.Event{}}
	mux := http.NewServeMux()
	mux.HandleFunc("/", relay.serve)
	server := &http.Server{Addr: addr, Handler: mux}
	ln, err := listen(addr)
	if err != nil {
		return nil, err
	}
	relay.server = server
	relay.url = "ws://" + ln.Addr().String()
	go server.Serve(ln)
	return relay, nil
}

func (r *Relay) URL() string { return r.url }

func (r *Relay) Len() int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return len(r.events)
}

func (r *Relay) Close() error {
	return r.server.Close()
}

func (r *Relay) serve(w http.ResponseWriter, req *http.Request) {
	conn, err := websocket.Accept(w, req, &websocket.AcceptOptions{
		InsecureSkipVerify: true,
		CompressionMode:    websocket.CompressionContextTakeover,
	})
	if err != nil {
		return
	}
	defer conn.Close(websocket.StatusNormalClosure, "")
	session := &session{conn: conn, subs: map[string]gn.Filters{}}
	ctx := req.Context()
	for {
		_, data, err := conn.Read(ctx)
		if err != nil {
			return
		}
		r.handle(ctx, session, data)
	}
}

type session struct {
	conn    *websocket.Conn
	writeMu sync.Mutex
	mu      sync.Mutex
	subs    map[string]gn.Filters
}

func (s *session) write(ctx context.Context, payload []byte) {
	s.writeMu.Lock()
	defer s.writeMu.Unlock()
	_ = s.conn.Write(ctx, websocket.MessageText, payload)
}

func (r *Relay) handle(ctx context.Context, session *session, data []byte) {
	var raw []json.RawMessage
	if json.Unmarshal(data, &raw) != nil || len(raw) == 0 {
		return
	}
	var kind string
	if json.Unmarshal(raw[0], &kind) != nil {
		return
	}
	switch kind {
	case "EVENT":
		if len(raw) < 2 {
			return
		}
		var event gn.Event
		if json.Unmarshal(raw[1], &event) != nil {
			return
		}
		ok, _ := event.CheckSignature()
		if !ok {
			session.write(ctx, okMessage(event.ID, false, "invalid"))
			return
		}
		r.store(event)
		session.write(ctx, okMessage(event.ID, true, "stored"))
		r.fanout(ctx, session, event)
	case "REQ":
		if len(raw) < 3 {
			return
		}
		var id string
		if json.Unmarshal(raw[1], &id) != nil || id == "" {
			return
		}
		filters := make(gn.Filters, 0, len(raw)-2)
		for _, item := range raw[2:] {
			var filter gn.Filter
			if json.Unmarshal(item, &filter) != nil {
				return
			}
			filters = append(filters, filter)
		}
		session.mu.Lock()
		session.subs[id] = filters
		session.mu.Unlock()
		r.mu.Lock()
		matched := make([]gn.Event, 0)
		for _, event := range r.events {
			if filters.Match(&event) {
				matched = append(matched, event)
			}
		}
		r.mu.Unlock()
		for _, event := range matched {
			session.write(ctx, eventMessage(id, event))
		}
		session.write(ctx, []byte(`["EOSE",`+strconv.Quote(id)+`]`))
	case "CLOSE":
		if len(raw) < 2 {
			return
		}
		var id string
		if json.Unmarshal(raw[1], &id) != nil {
			return
		}
		session.mu.Lock()
		delete(session.subs, id)
		session.mu.Unlock()
	}
}

func (r *Relay) store(event gn.Event) {
	key := event.PubKey + ":" + strconv.Itoa(event.Kind) + ":" + event.Tags.GetD()
	r.mu.Lock()
	defer r.mu.Unlock()
	if previous, ok := r.events[key]; ok && previous.CreatedAt > event.CreatedAt {
		return
	}
	r.events[key] = event
}

func (r *Relay) fanout(ctx context.Context, session *session, event gn.Event) {
	session.mu.Lock()
	ids := make([]string, 0)
	for id, filters := range session.subs {
		if filters.Match(&event) {
			ids = append(ids, id)
		}
	}
	session.mu.Unlock()
	for _, id := range ids {
		session.write(ctx, eventMessage(id, event))
	}
}

func okMessage(id string, ok bool, reason string) []byte {
	flag := "false"
	if ok {
		flag = "true"
	}
	return []byte(`["OK",` + strconv.Quote(id) + `,` + flag + `,` + strconv.Quote(reason) + `]`)
}

func eventMessage(id string, event gn.Event) []byte {
	body, err := event.MarshalJSON()
	if err != nil {
		return nil
	}
	return append(append([]byte(`["EVENT",`+strconv.Quote(id)+`,`), body...), ']')
}
