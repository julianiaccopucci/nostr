package nostr

import (
	"encoding/hex"
	"errors"
	"strings"

	gn "github.com/nbd-wtf/go-nostr"
)

// Event is a NIP-01 event. Tags are the raw tag arrays.
type Event struct {
	ID        string
	PubKey    string
	CreatedAt int64
	Kind      int
	Tags      [][]string
	Content   string
	Sig       string
}

func NewSecret() ([]byte, error) {
	sk := gn.GeneratePrivateKey()
	if sk == "" {
		return nil, errors.New("nostr: generate key")
	}
	return hex.DecodeString(sk)
}

func ParseSecret(value string) ([]byte, error) {
	value = strings.TrimSpace(value)
	if len(value) != 64 || !lowerHex(value) {
		return nil, errors.New("Expected a 32-byte Nostr secret hex string")
	}
	return hex.DecodeString(value)
}

func SecretBytes(value []byte) ([]byte, error) {
	if len(value) != 32 {
		return nil, errors.New("Expected a 32-byte Nostr secret key")
	}
	out := make([]byte, 32)
	copy(out, value)
	return out, nil
}

func PublicKey(secret []byte) (string, error) {
	if len(secret) != 32 {
		return "", errors.New("Expected a 32-byte Nostr secret key")
	}
	return gn.GetPublicKey(hex.EncodeToString(secret))
}

func Sign(secret []byte, event Event) (Event, error) {
	if len(secret) != 32 {
		return Event{}, errors.New("Expected a 32-byte Nostr secret key")
	}
	sk := hex.EncodeToString(secret)
	if event.PubKey == "" {
		pk, err := PublicKey(secret)
		if err != nil {
			return Event{}, err
		}
		event.PubKey = pk
	}
	native := event.native()
	if err := native.Sign(sk); err != nil {
		return Event{}, err
	}
	return fromNative(native), nil
}

func Verify(event Event) bool {
	ok, err := event.native().CheckSignature()
	return err == nil && ok
}

func (e Event) D() string {
	for _, tag := range e.Tags {
		if len(tag) >= 2 && tag[0] == "d" {
			return tag[1]
		}
	}
	return ""
}

func (e Event) native() gn.Event {
	tags := make(gn.Tags, len(e.Tags))
	for i, tag := range e.Tags {
		tags[i] = append(gn.Tag(nil), tag...)
	}
	return gn.Event{
		ID:        e.ID,
		PubKey:    e.PubKey,
		CreatedAt: gn.Timestamp(e.CreatedAt),
		Kind:      e.Kind,
		Tags:      tags,
		Content:   e.Content,
		Sig:       e.Sig,
	}
}

func fromNative(event gn.Event) Event {
	tags := make([][]string, len(event.Tags))
	for i, tag := range event.Tags {
		tags[i] = append([]string(nil), tag...)
	}
	return Event{
		ID:        event.ID,
		PubKey:    event.PubKey,
		CreatedAt: int64(event.CreatedAt),
		Kind:      event.Kind,
		Tags:      tags,
		Content:   event.Content,
		Sig:       event.Sig,
	}
}

func lowerHex(value string) bool {
	for _, r := range value {
		switch {
		case r >= '0' && r <= '9', r >= 'a' && r <= 'f':
		default:
			return false
		}
	}
	return true
}
