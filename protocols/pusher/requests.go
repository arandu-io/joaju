package pusher

import (
	"context"
	"fmt"
	"strings"

	"github.com/arandu-io/hesape/auth"
	"github.com/arandu-io/joaju"
)

// Requests is what answers a frame a client sent for the server itself: an
// event beginning with [RequestEventPrefix].
//
// The Pusher protocol has no such frame. A browser that wants the server to do
// something calls an HTTP route, and the socket only ever carries what the
// server has to say. That is right for a page and wrong for a device that
// keeps a socket open precisely so that it does not pay a request for every
// message: a phone sending what it read a moment ago, a sensor reporting, a
// field client asking a question whose answer it is waiting on. Opening an
// HTTP request for each of those is a TLS handshake, a header block and a
// round of authentication the socket already paid for once.
//
// So a server- frame is answered here, and the shape of that answer is the
// shape every other decision in this repository has:
//
//	Policy     asked about every frame, about [joaju.Answer]   may this subject ask this
//	Responder  handed the Grant the policy issued              what is done, what is said
//
// The answer goes to the socket that asked and to nobody else, as one frame
// whose event and data the [joaju.Responder] chose. There is no channel on it,
// and there is no way to give it one: a reply that reached a channel would be a
// client event the server signed, and that is what [ClientEvents] already
// decides about with its own rules.
//
// # What the zero value does
//
// It answers nothing: every server- frame is refused with
// [ErrRequestsDisabled] and the socket stays. Turning it on takes both fields,
// and a Requests with one of them is refused the same way -- a responder with
// no policy is the write nobody decided about, and a policy with no responder
// is a decision about nothing.
//
// # What is NOT here
//
// A correlation id. The protocol's frame has four fields and none of them is
// one, and adding a fifth would be a frame no other Pusher client can read. An
// application that sends several requests in flight puts its own id in the
// data and its responder echoes it; the requests of one socket are answered in
// the order they arrived, so one that sends a request at a time needs none.
//
// A rate limit of its own. [joaju.ServerConfig.MaxMessagesPerSecond] meters
// every frame a socket sends, these included, and a limit that is about the
// work a request does -- how many readings a phone may send in five minutes --
// is the application's, and belongs where the rest of its limits are.
type Requests struct {
	// Policy is asked about every request, about [joaju.Answer], with the
	// subject the socket was opened by.
	Policy joaju.RequestPolicy
	// Responder acts on a request the policy allowed, and answers it.
	Responder joaju.Responder
}

// on reports whether this server answers requests at all.
func (r Requests) on() bool { return r.Policy != nil && r.Responder != nil }

// answer is a server- frame: a client asking the server itself.
//
// The order is the order of what each step protects. Whether requests are
// answered at all comes first, so a server that does not answer them runs no
// policy for them. A frame that names a channel is refused next: a request is
// about the socket, and a client that thinks it is publishing somewhere is a
// client that would be surprised by who hears the answer. Then the policy, with
// the socket's own subject; then a check that the Grant it issued is in the
// socket's tenant, which a policy issuing for another tenant would otherwise
// carry into the responder; and only then the responder.
//
// The reply is checked before it is written: an event in the protocol's own
// namespaces is a responder speaking in the protocol's voice, and it is
// refused rather than sent.
func (p *pusher) answer(ctx context.Context, conn *joaju.Connection, f Frame) error {
	if !p.requests.on() {
		return ErrRequestsDisabled
	}
	if f.Channel != "" {
		return fmt.Errorf("%w: the request %s named a channel, and a request is answered to its socket alone", ErrInvalidMessage, f.Event)
	}

	request := joaju.Request{Event: f.Event, Data: f.Data, Socket: conn.ID()}
	grant, err := auth.Authorize(ctx, p.requests.Policy, conn.Subject(), joaju.Answer, request)
	if err != nil {
		return err
	}
	if auth.Tenant(grant) != conn.Tenant() {
		return joaju.ErrWrongTenant
	}

	reply, err := p.requests.Responder.Respond(ctx, grant, conn, request)
	if err != nil {
		return err
	}
	if reply.Event == "" {
		return nil
	}
	if strings.HasPrefix(reply.Event, joaju.ProtocolPrefix) || strings.HasPrefix(reply.Event, joaju.InternalPrefix) {
		return fmt.Errorf("joaju: the answer to %s is %s, an event only the protocol may send", f.Event, reply.Event)
	}

	return p.write(ctx, conn, Frame{Event: reply.Event, Data: reply.Data})
}
