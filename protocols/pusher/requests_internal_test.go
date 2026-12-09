package pusher

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"testing"

	"github.com/arandu-io/hesape/auth"
	"github.com/arandu-io/joaju"
)

// requestTestPolicy allows the requests of one subject, and records what it
// was asked about.
type requestTestPolicy struct {
	allow string
	asked *[]joaju.Request
}

func (p requestTestPolicy) Can(_ context.Context, s auth.Subject, a auth.Action, r joaju.Request) error {
	if p.asked != nil {
		*p.asked = append(*p.asked, r)
	}
	if a != joaju.Answer {
		return fmt.Errorf("asked about %s, not %s", a, joaju.Answer)
	}
	if s.ID != p.allow {
		return fmt.Errorf("%s may not ask the server anything", s.ID)
	}

	return nil
}

// requestTestResponder answers every request with its own data echoed under
// the reply's event, and records the Grant it was handed.
type requestTestResponder struct {
	reply  string
	err    error
	grants *[]auth.Grant
}

func (r requestTestResponder) Respond(_ context.Context, g auth.Grant, _ *joaju.Connection, req joaju.Request) (joaju.Reply, error) {
	if r.grants != nil {
		*r.grants = append(*r.grants, g)
	}
	if r.err != nil {
		return joaju.Reply{}, r.err
	}

	return joaju.Reply{Event: r.reply, Data: req.Data}, nil
}

func requestTestProtocol(policy joaju.RequestPolicy, responder joaju.Responder) joaju.Protocol {
	return NewPusher(NewMemoryBroker(), channelTestJoinPolicy{}, PusherConfig{
		Requests: Requests{Policy: policy, Responder: responder},
	})
}

func TestARequestIsAnsweredToTheSocketThatSentItAlone(t *testing.T) {
	ctx := context.Background()
	var asked []joaju.Request
	var grants []auth.Grant
	protocol := requestTestProtocol(requestTestPolicy{allow: "ana", asked: &asked},
		requestTestResponder{reply: "server-reading.answered", grants: &grants})
	conn, sink := channelTestConnection(t, "acme", "ana")
	other, otherSink := channelTestConnection(t, "acme", "bia")

	// Both sockets on one channel, so a reply that leaked onto it would show.
	subscribe := []byte(`{"event":"pusher:subscribe","data":{"channel":"private-field.1"}}`)
	for _, c := range []*joaju.Connection{conn, other} {
		if err := protocol.Message(ctx, c, subscribe); err != nil {
			t.Fatalf("subscribing: %v", err)
		}
	}
	before := len(otherSink.frames(t))

	err := protocol.Message(ctx, conn, []byte(`{"event":"server-reading","data":"{\"id\":\"r1\",\"plate\":\"ABC1D23\"}"}`))
	if err != nil {
		t.Fatalf("answering the request: %v", err)
	}

	frames := sink.frames(t)
	last := frames[len(frames)-1]
	if last.Event != "server-reading.answered" || last.Channel != "" {
		t.Fatalf("the answer was %+v, want server-reading.answered on no channel", last)
	}
	var data map[string]string
	if err := json.Unmarshal([]byte(last.Data), &data); err != nil || data["id"] != "r1" {
		t.Fatalf("the answer carried %q, want the request's own data", last.Data)
	}
	if got := len(otherSink.frames(t)); got != before {
		t.Fatalf("the other socket on the channel received %d frames from a request, want none", got-before)
	}
	if len(asked) != 1 || asked[0].Event != "server-reading" || asked[0].Socket != conn.ID() {
		t.Fatalf("the policy was asked about %+v, want the one request of this socket", asked)
	}
	if len(grants) != 1 || auth.Tenant(grants[0]) != "acme" {
		t.Fatalf("the responder was handed %d grants; want one in the socket's tenant", len(grants))
	}
	if err := grants[0].Check(joaju.Answer); err != nil {
		t.Fatalf("the responder's Grant is not for %s: %v", joaju.Answer, err)
	}
}

func TestARequestThePolicyRefusesNeverReachesTheResponder(t *testing.T) {
	ctx := context.Background()
	var grants []auth.Grant
	protocol := requestTestProtocol(requestTestPolicy{allow: "ana"}, requestTestResponder{reply: "server-x.answered", grants: &grants})
	conn, sink := channelTestConnection(t, "acme", "bia")

	err := protocol.Message(ctx, conn, []byte(`{"event":"server-reading","data":"{}"}`))
	if !errors.Is(err, auth.ErrForbidden) {
		t.Fatalf("the refused request answered %v, want auth.ErrForbidden", err)
	}
	if len(grants) != 0 {
		t.Fatal("the responder ran for a request the policy refused")
	}
	frames := sink.frames(t)
	if len(frames) != 1 || frames[0].Event != joaju.EventError || !jsonHasCode(t, frames[0].Data, CodeUnauthorized) {
		t.Fatalf("the client was told %+v, want one pusher:error with 4009", frames)
	}
}

func TestRequestsAreOffUntilBothHalvesAreGiven(t *testing.T) {
	ctx := context.Background()
	for name, requests := range map[string]Requests{
		"zero":         {},
		"no responder": {Policy: requestTestPolicy{allow: "ana"}},
		"no policy":    {Responder: requestTestResponder{reply: "server-x.answered"}},
	} {
		t.Run(name, func(t *testing.T) {
			protocol := NewPusher(NewMemoryBroker(), channelTestJoinPolicy{}, PusherConfig{Requests: requests})
			conn, sink := channelTestConnection(t, "acme", "ana")

			err := protocol.Message(ctx, conn, []byte(`{"event":"server-reading","data":"{}"}`))
			if !errors.Is(err, ErrRequestsDisabled) {
				t.Fatalf("got %v, want ErrRequestsDisabled", err)
			}
			frames := sink.frames(t)
			if len(frames) != 1 || !jsonHasCode(t, frames[0].Data, CodeRateLimited) {
				t.Fatalf("the client was told %+v, want 4301", frames)
			}
		})
	}
}

func TestARequestThatNamesAChannelIsRefused(t *testing.T) {
	protocol := requestTestProtocol(requestTestPolicy{allow: "ana"}, requestTestResponder{reply: "server-x.answered"})
	conn, _ := channelTestConnection(t, "acme", "ana")

	err := protocol.Message(context.Background(), conn, []byte(`{"event":"server-reading","channel":"private-field.1","data":"{}"}`))
	if !errors.Is(err, ErrInvalidMessage) {
		t.Fatalf("got %v, want ErrInvalidMessage", err)
	}
}

func TestAResponderMayNotSpeakInTheProtocolsVoice(t *testing.T) {
	for _, event := range []string{joaju.EventMemberAdded, joaju.EventConnectionEstablished} {
		protocol := requestTestProtocol(requestTestPolicy{allow: "ana"}, requestTestResponder{reply: event})
		conn, sink := channelTestConnection(t, "acme", "ana")

		if err := protocol.Message(context.Background(), conn, []byte(`{"event":"server-x","data":"{}"}`)); err == nil {
			t.Fatalf("a reply named %s was sent", event)
		}
		for _, f := range sink.frames(t) {
			if f.Event == event {
				t.Fatalf("the reply %s reached the client", event)
			}
		}
	}
}

func TestAResponderThatRepliesWithNothingSendsNothing(t *testing.T) {
	protocol := requestTestProtocol(requestTestPolicy{allow: "ana"}, requestTestResponder{reply: ""})
	conn, sink := channelTestConnection(t, "acme", "ana")

	if err := protocol.Message(context.Background(), conn, []byte(`{"event":"server-x","data":"{}"}`)); err != nil {
		t.Fatalf("answering: %v", err)
	}
	if frames := sink.frames(t); len(frames) != 0 {
		t.Fatalf("an empty reply wrote %+v", frames)
	}
}

func TestAResponderErrorIsToldWithoutItsCause(t *testing.T) {
	protocol := requestTestProtocol(requestTestPolicy{allow: "ana"},
		requestTestResponder{err: errors.New("the database at 10.0.0.7 refused")})
	conn, sink := channelTestConnection(t, "acme", "ana")

	if err := protocol.Message(context.Background(), conn, []byte(`{"event":"server-x","data":"{}"}`)); err == nil {
		t.Fatal("a failing responder answered no error")
	}
	frames := sink.frames(t)
	if len(frames) != 1 || !jsonHasCode(t, frames[0].Data, CodeInvalidMessage) {
		t.Fatalf("the client was told %+v, want 4200", frames)
	}
	if frames[0].Data != "" && json.Valid([]byte(frames[0].Data)) && containsCause(frames[0].Data) {
		t.Fatalf("the client was told the cause: %s", frames[0].Data)
	}
}

func TestClientMaySendARequest(t *testing.T) {
	if err := (Frame{Event: "server-reading"}).ClientMaySend(); err != nil {
		t.Fatalf("a server- frame was refused before Requests saw it: %v", err)
	}
	if !(Frame{Event: "server-reading"}).IsRequest() || (Frame{Event: "client-typing"}).IsRequest() {
		t.Fatal("IsRequest does not tell a server- frame from a client- one")
	}
}

func jsonHasCode(t *testing.T, data string, code ErrorCode) bool {
	t.Helper()

	var body struct {
		Code ErrorCode `json:"code"`
	}
	if err := json.Unmarshal([]byte(data), &body); err != nil {
		t.Fatalf("the error frame's data is not JSON: %v (%s)", err, data)
	}

	return body.Code == code
}

func containsCause(data string) bool {
	var body struct {
		Message string `json:"message"`
	}
	_ = json.Unmarshal([]byte(data), &body)

	return body.Message != ErrInvalidMessage.Message
}
