package feature

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"net/url"
	"runtime"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/arandu-io/hesape/auth"
	"github.com/arandu-io/joaju"
	"github.com/arandu-io/joaju/protocols/pusher"
	"github.com/arandu-io/joaju/tests"
	"github.com/arandu-io/joaju/ws"
)

// The application this file's server is. One server is one application, so
// these are values and not a lookup.
const (
	serverAppID  = "app-1"
	serverAppKey = "key-1"
)

// serverConnectPolicy answers every handshake the same way, so that a test can
// say "allowed" or "refused" and look at what the server did next.
type serverConnectPolicy struct{ err error }

func (p serverConnectPolicy) Can(context.Context, auth.Subject, auth.Action, joaju.Handshake) error {
	return p.err
}

// serverSubscriptionPolicy is the same for a subscription, and it records what
// it was asked about -- which is how a test asserts that the channel a route
// reached is the channel the policy saw.
type serverSubscriptionPolicy struct {
	err error

	mu    sync.Mutex
	asked []joaju.Subscription
}

func (p *serverSubscriptionPolicy) Can(_ context.Context, _ auth.Subject, _ auth.Action, s joaju.Subscription) error {
	p.mu.Lock()
	p.asked = append(p.asked, s)
	p.mu.Unlock()

	return p.err
}

func (p *serverSubscriptionPolicy) seen() []joaju.Subscription {
	p.mu.Lock()
	defer p.mu.Unlock()

	return append([]joaju.Subscription(nil), p.asked...)
}

// serverChannel is a Channel that remembers what was broadcast on it.
type serverChannel struct {
	name        joaju.ChannelName
	subscribers []joaju.Subscriber

	mu        sync.Mutex
	delivered []joaju.Event
}

func (c *serverChannel) Name() joaju.ChannelName           { return c.name }
func (c *serverChannel) Connections() []joaju.Subscriber   { return c.subscribers }
func (c *serverChannel) Subscribed(*joaju.Connection) bool { return false }
func (c *serverChannel) Data() map[string]any              { return nil }
func (c *serverChannel) Unsubscribe(context.Context, *joaju.Connection) error {
	return nil
}

func (c *serverChannel) Find(joaju.SocketID) (joaju.Subscriber, bool) {
	return joaju.Subscriber{}, false
}

func (c *serverChannel) Subscribe(context.Context, auth.Grant, *joaju.Connection, joaju.Member) error {
	return nil
}

func (c *serverChannel) Broadcast(_ context.Context, e joaju.Event) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.delivered = append(c.delivered, e)

	return nil
}

func (c *serverChannel) BroadcastToAll(ctx context.Context, e joaju.Event) error {
	return c.Broadcast(ctx, e)
}

func (c *serverChannel) events() []joaju.Event {
	c.mu.Lock()
	defer c.mu.Unlock()

	return append([]joaju.Event(nil), c.delivered...)
}

// serverBroker is a Broker over a map, which records every Grant it was handed
// so that a test can assert a policy ran and not merely that one could have.
type serverBroker struct {
	mu       sync.Mutex
	channels map[string]*serverChannel
	grants   []auth.Grant
}

func newServerBroker(channels ...*serverChannel) *serverBroker {
	b := &serverBroker{channels: make(map[string]*serverChannel, len(channels))}
	for _, c := range channels {
		b.channels[c.name.String()] = c
	}

	return b
}

func (b *serverBroker) record(g auth.Grant) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.grants = append(b.grants, g)
}

func (b *serverBroker) handed() []auth.Grant {
	b.mu.Lock()
	defer b.mu.Unlock()

	return append([]auth.Grant(nil), b.grants...)
}

func (b *serverBroker) Find(_ context.Context, g auth.Grant, name joaju.ChannelName) (joaju.Channel, error) {
	b.record(g)

	b.mu.Lock()
	defer b.mu.Unlock()
	c, ok := b.channels[name.String()]
	if !ok {
		return nil, joaju.ErrNoChannel
	}

	return c, nil
}

func (b *serverBroker) FindOrCreate(ctx context.Context, g auth.Grant, name joaju.ChannelName) (joaju.Channel, error) {
	return b.Find(ctx, g, name)
}

func (b *serverBroker) Remove(_ context.Context, g auth.Grant, name joaju.ChannelName) error {
	b.record(g)

	b.mu.Lock()
	defer b.mu.Unlock()
	delete(b.channels, name.String())

	return nil
}

func (b *serverBroker) All(_ context.Context, g auth.Grant) ([]joaju.Channel, error) {
	b.record(g)

	b.mu.Lock()
	defer b.mu.Unlock()
	all := make([]joaju.Channel, 0, len(b.channels))
	for _, c := range b.channels {
		if c.name.Tenant() == auth.Tenant(g) {
			all = append(all, c)
		}
	}

	return all, nil
}

// serverProtocol is the frame layer as a recorder. Open writes one frame, so a
// test that reads it back has proved the writing goroutine runs.
type serverProtocol struct {
	openErr error

	mu       sync.Mutex
	opened   []joaju.SocketID
	handed   []*joaju.Connection
	messages []string
	closed   []joaju.SocketID
}

func (p *serverProtocol) Open(ctx context.Context, conn *joaju.Connection) error {
	p.mu.Lock()
	p.opened = append(p.opened, conn.ID())
	p.handed = append(p.handed, conn)
	p.mu.Unlock()

	if p.openErr != nil {
		return p.openErr
	}

	return conn.Send(ctx, []byte(`{"event":"opened"}`))
}

func (p *serverProtocol) Message(_ context.Context, _ *joaju.Connection, message []byte) error {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.messages = append(p.messages, string(message))

	return nil
}

func (p *serverProtocol) Close(_ context.Context, conn *joaju.Connection) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.closed = append(p.closed, conn.ID())
}

// Refuse answers the codes the Pusher protocol answers, because what the tests
// below check is that the server writes what it was handed, and a made-up frame
// would prove that just as well while telling a reader nothing about which
// refusal reached which socket.
func (p *serverProtocol) Refuse(r joaju.Refusal) []byte {
	var refusal pusher.ProtocolError
	switch r {
	case joaju.RefusalOverQuota:
		refusal = pusher.ErrOverQuota
	case joaju.RefusalRateLimited:
		refusal = pusher.ErrRateLimited
	case joaju.RefusalUnreadable:
		refusal = pusher.ErrInvalidMessage
	default:
		return nil
	}

	message, err := pusher.Encode(refusal.Frame())
	if err != nil {
		return nil
	}

	return message
}

// Routes are the Pusher protocol's own, built out of the API the server hands
// over. This type stands in for the frame layer so that a test can read what
// reached a socket; the HTTP API is not stood in for, because what these tests
// call is the real one.
func (p *serverProtocol) Routes(api joaju.API) http.Handler {
	return pusher.NewPusher(api.Broker, api.Subscribe, pusher.PusherConfig{}).Routes(api)
}

func (p *serverProtocol) sockets() []joaju.SocketID {
	p.mu.Lock()
	defer p.mu.Unlock()

	return append([]joaju.SocketID(nil), p.opened...)
}

// connections is every socket the Protocol was handed, in the order it was
// handed them.
//
// It is what a test that has to write to one particular socket reads: a client
// that has read the frame Open writes is a client whose connection is already
// in here, so dialling one at a time and reading that frame is what tells two
// of them apart.
func (p *serverProtocol) connections() []*joaju.Connection {
	p.mu.Lock()
	defer p.mu.Unlock()

	return append([]*joaju.Connection(nil), p.handed...)
}

func (p *serverProtocol) received() []string {
	p.mu.Lock()
	defer p.mu.Unlock()

	return append([]string(nil), p.messages...)
}

// serverSubject is the subject hesape/auth's Authenticate middleware would have
// put on the context. Nothing in joaju authenticates: it reads what the
// framework's front door left there.
func serverSubject(next http.Handler, subject auth.Subject, present bool) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if present {
			r = r.WithContext(auth.WithSubject(r.Context(), subject))
		}
		next.ServeHTTP(w, r)
	})
}

// serverFixture is one running server and the parts a test looks into.
type serverFixture struct {
	http      *httptest.Server
	broker    *serverBroker
	protocol  *serverProtocol
	subscribe *serverSubscriptionPolicy
	server    *joaju.Server
}

// newServerFixture starts a server whose caller is signed in as one subject of
// the tenant every channel here belongs to.
func newServerFixture(t *testing.T, cfg joaju.ServerConfig, channels ...*serverChannel) *serverFixture {
	t.Helper()

	f := &serverFixture{
		broker:    newServerBroker(channels...),
		protocol:  &serverProtocol{},
		subscribe: &serverSubscriptionPolicy{},
	}

	cfg.AppID = serverAppID
	cfg.AppKey = serverAppKey
	if cfg.Broker == nil {
		cfg.Broker = f.broker
	}
	if cfg.Connect == nil {
		cfg.Connect = serverConnectPolicy{}
	}
	if cfg.Subscribe == nil {
		cfg.Subscribe = f.subscribe
	}
	if cfg.Protocol == nil {
		cfg.Protocol = f.protocol
	}
	if cfg.Log == nil {
		// A refusal is logged, and every test here causes one on purpose. The
		// suite's output is not where they are read.
		cfg.Log = slog.New(slog.DiscardHandler)
	}

	server, err := joaju.NewServer(cfg)
	if err != nil {
		t.Fatalf("NewServer() = %v", err)
	}
	f.server = server

	f.http = httptest.NewServer(serverSubject(server, auth.Subject{ID: "u1", Tenant: tests.Tenant}, true))
	t.Cleanup(func() {
		server.Close(context.Background())
		f.http.Close()
	})

	return f
}

// socketURL is the ws:// address of the socket route.
func (f *serverFixture) socketURL(key string) string {
	return "ws" + strings.TrimPrefix(f.http.URL, "http") + "/app/" + key
}

// host is what a same-origin request claims, and what the upgrade compares the
// Origin header against.
func (f *serverFixture) host(t *testing.T) string {
	t.Helper()

	u, err := url.Parse(f.http.URL)
	if err != nil {
		t.Fatalf("parsing %q = %v", f.http.URL, err)
	}

	return u.Host
}

// get and post are the two shapes of API call this file makes.
func (f *serverFixture) get(t *testing.T, path string) (int, []byte) {
	t.Helper()

	response, err := f.http.Client().Get(f.http.URL + path)
	if err != nil {
		t.Fatalf("GET %s = %v", path, err)
	}
	defer func() { _ = response.Body.Close() }()

	body, err := io.ReadAll(response.Body)
	if err != nil {
		t.Fatalf("reading GET %s = %v", path, err)
	}

	return response.StatusCode, body
}

func (f *serverFixture) post(t *testing.T, path, body string) (int, []byte) {
	t.Helper()

	response, err := f.http.Client().Post(f.http.URL+path, "application/json", strings.NewReader(body))
	if err != nil {
		t.Fatalf("POST %s = %v", path, err)
	}
	defer func() { _ = response.Body.Close() }()

	read, err := io.ReadAll(response.Body)
	if err != nil {
		t.Fatalf("reading POST %s = %v", path, err)
	}

	return response.StatusCode, read
}

// dial opens the socket with the given Origin header. An empty origin sends no
// header at all, which is what a non-browser client does.
func (f *serverFixture) dial(t *testing.T, origin string) (*ws.Conn, *http.Response, error) {
	t.Helper()

	return f.dialKey(t, origin, serverAppKey)
}

func (f *serverFixture) dialKey(t *testing.T, origin, key string) (*ws.Conn, *http.Response, error) {
	t.Helper()

	header := http.Header{}
	if origin != "" {
		header.Set("Origin", origin)
	}

	dialer := *ws.DefaultDialer
	dialer.HandshakeTimeout = 5 * time.Second

	return dialer.Dial(f.socketURL(key), header)
}

func TestNewServerRefusesAConfigWithNoPolicy(t *testing.T) {
	for _, one := range []struct {
		name string
		cfg  joaju.ServerConfig
	}{
		{"no app id", joaju.ServerConfig{AppKey: serverAppKey}},
		{"no app key", joaju.ServerConfig{AppID: serverAppID}},
		{"no broker", joaju.ServerConfig{AppID: serverAppID, AppKey: serverAppKey}},
		{"no connect policy", joaju.ServerConfig{
			AppID: serverAppID, AppKey: serverAppKey, Broker: newServerBroker(),
		}},
		{"no subscription policy", joaju.ServerConfig{
			AppID: serverAppID, AppKey: serverAppKey, Broker: newServerBroker(),
			Connect: serverConnectPolicy{},
		}},
		{"no protocol", joaju.ServerConfig{
			AppID: serverAppID, AppKey: serverAppKey, Broker: newServerBroker(),
			Connect: serverConnectPolicy{}, Subscribe: &serverSubscriptionPolicy{},
		}},
	} {
		t.Run(one.name, func(t *testing.T) {
			if _, err := joaju.NewServer(one.cfg); err == nil {
				t.Fatal("NewServer() accepted a config with a missing part, and a server without one refuses nothing")
			}
		})
	}
}

func TestNewServerRefusesAPongTimeoutShorterThanThePing(t *testing.T) {
	_, err := joaju.NewServer(joaju.ServerConfig{
		AppID: serverAppID, AppKey: serverAppKey, Broker: newServerBroker(),
		Connect: serverConnectPolicy{}, Subscribe: &serverSubscriptionPolicy{},
		Protocol:     &serverProtocol{},
		PingInterval: 30 * time.Second,
		PongTimeout:  10 * time.Second,
	})
	if err == nil {
		t.Fatal("NewServer() accepted a read deadline that expires before the pong it asks for")
	}
}

func TestNewServerRefusesNegativeLimitsBeforeServing(t *testing.T) {
	for _, one := range []struct {
		name      string
		field     string
		configure func(*joaju.ServerConfig)
	}{
		{"message size", "MaxMessageSize", func(cfg *joaju.ServerConfig) { cfg.MaxMessageSize = -1 }},
		{"body size", "MaxBodySize", func(cfg *joaju.ServerConfig) { cfg.MaxBodySize = -1 }},
		{"outbound queue", "OutboundQueue", func(cfg *joaju.ServerConfig) { cfg.OutboundQueue = -1 }},
		{"message rate", "MaxMessagesPerSecond", func(cfg *joaju.ServerConfig) { cfg.MaxMessagesPerSecond = -1 }},
		{"write timeout", "WriteTimeout", func(cfg *joaju.ServerConfig) { cfg.WriteTimeout = -time.Second }},
		{"ping interval", "PingInterval", func(cfg *joaju.ServerConfig) { cfg.PingInterval = -time.Second }},
		{"pong timeout", "PongTimeout", func(cfg *joaju.ServerConfig) { cfg.PongTimeout = -time.Second }},
		{"metrics timeout", "MetricsTimeout", func(cfg *joaju.ServerConfig) { cfg.MetricsTimeout = -time.Second }},
	} {
		t.Run(one.name, func(t *testing.T) {
			cfg := joaju.ServerConfig{
				AppID: serverAppID, AppKey: serverAppKey, Broker: newServerBroker(),
				Connect: serverConnectPolicy{}, Subscribe: &serverSubscriptionPolicy{},
				Protocol: &serverProtocol{},
			}
			one.configure(&cfg)

			_, err := joaju.NewServer(cfg)
			if err == nil {
				t.Fatalf("NewServer() accepted a negative %s", one.field)
			}
			if !strings.Contains(err.Error(), one.field) {
				t.Fatalf("error = %v, and it does not name %s", err, one.field)
			}
		})
	}
}

func TestServerRefusesASocketFromAnotherOrigin(t *testing.T) {
	f := newServerFixture(t, joaju.ServerConfig{})

	conn, response, err := f.dial(t, "http://evil.example")
	if err == nil {
		_ = conn.Close()
		t.Fatal("the socket opened for another origin, which is CSRF over a socket: the browser attaches the cookies and there is no preflight")
	}
	if response == nil || response.StatusCode != http.StatusForbidden {
		t.Fatalf("dialling from another origin answered %v, want %d", response, http.StatusForbidden)
	}
	if opened := f.protocol.sockets(); len(opened) != 0 {
		t.Fatalf("the protocol saw %d sockets, want none", len(opened))
	}
}

func TestServerAcceptsASocketFromTheSameOrigin(t *testing.T) {
	f := newServerFixture(t, joaju.ServerConfig{})

	conn, _, err := f.dial(t, "http://"+f.host(t))
	if err != nil {
		t.Fatalf("dialling from the same origin = %v", err)
	}
	defer func() { _ = conn.Close() }()

	// The frame the Protocol wrote in Open, read back off the wire: the writing
	// goroutine started, the Sink queued, and the socket is the one the
	// Connection holds.
	_ = conn.SetReadDeadline(time.Now().Add(5 * time.Second))
	_, message, err := conn.ReadMessage()
	if err != nil {
		t.Fatalf("reading the first frame = %v", err)
	}
	if string(message) != `{"event":"opened"}` {
		t.Fatalf("the first frame was %q, want the one the Protocol wrote", message)
	}

	if opened := f.protocol.sockets(); len(opened) != 1 || opened[0] == "" {
		t.Fatalf("the protocol was handed %v, want one socket with an id", opened)
	}
}

func TestServerReadsWhatTheClientSendsIntoTheProtocol(t *testing.T) {
	f := newServerFixture(t, joaju.ServerConfig{})

	conn, _, err := f.dial(t, "http://"+f.host(t))
	if err != nil {
		t.Fatalf("dialling = %v", err)
	}
	defer func() { _ = conn.Close() }()

	if err := conn.WriteMessage(ws.TextMessage, []byte(`{"event":"pusher:ping"}`)); err != nil {
		t.Fatalf("writing a frame = %v", err)
	}

	deadline := time.Now().Add(5 * time.Second)
	for len(f.protocol.received()) == 0 && time.Now().Before(deadline) {
		time.Sleep(5 * time.Millisecond)
	}
	got := f.protocol.received()
	if len(got) != 1 || got[0] != `{"event":"pusher:ping"}` {
		t.Fatalf("the protocol received %v, want the one frame the client sent", got)
	}
}

func TestServerRefusesASocketWithNoSubject(t *testing.T) {
	server, err := joaju.NewServer(joaju.ServerConfig{
		AppID: serverAppID, AppKey: serverAppKey, Broker: newServerBroker(),
		Connect: serverConnectPolicy{}, Subscribe: &serverSubscriptionPolicy{},
		Protocol: &serverProtocol{},
	})
	if err != nil {
		t.Fatalf("NewServer() = %v", err)
	}

	// No middleware, so nothing put an auth.Subject on the context.
	bare := httptest.NewServer(serverSubject(server, auth.Subject{}, false))
	defer bare.Close()

	response, err := bare.Client().Get(bare.URL + "/apps/" + serverAppID + "/channels")
	if err != nil {
		t.Fatalf("GET /channels = %v", err)
	}
	defer func() { _ = response.Body.Close() }()

	if response.StatusCode != http.StatusUnauthorized {
		t.Fatalf("a request with no subject answered %d, want %d", response.StatusCode, http.StatusUnauthorized)
	}
}

func TestServerRefusesEveryRouteOfAnotherApp(t *testing.T) {
	f := newServerFixture(t, joaju.ServerConfig{})

	for _, path := range []string{
		"/apps/other/channels",
		"/apps/other/channels/orders.17",
		"/apps/other/channels/orders.17/users",
		"/apps/other/connections",
	} {
		if status, _ := f.get(t, path); status != http.StatusNotFound {
			t.Fatalf("GET %s answered %d, want %d", path, status, http.StatusNotFound)
		}
	}

	conn, response, err := f.dialKey(t, "http://"+f.host(t), "another-key")
	if err == nil {
		_ = conn.Close()
		t.Fatal("the socket route accepted an app key it was not configured with")
	}
	if response == nil || response.StatusCode != http.StatusNotFound {
		t.Fatalf("dialling with another app key answered %v, want %d", response, http.StatusNotFound)
	}
}

func TestServerRefusesTheChannelListWhenThePolicyDoes(t *testing.T) {
	f := newServerFixture(t, joaju.ServerConfig{
		Subscribe: &serverSubscriptionPolicy{err: errors.New("not this tenant's dashboard")},
	})

	status, _ := f.get(t, "/apps/"+serverAppID+"/channels")
	if status != http.StatusForbidden {
		t.Fatalf("listing channels answered %d, want %d: listing is a read, and a read is authorized exactly like a write", status, http.StatusForbidden)
	}
}

func TestServerListsChannelsByTheNameTheClientAsked(t *testing.T) {
	orders := &serverChannel{name: tests.ChannelName(t, "orders.17")}
	f := newServerFixture(t, joaju.ServerConfig{}, orders)

	status, body := f.get(t, "/apps/"+serverAppID+"/channels")
	if status != http.StatusOK {
		t.Fatalf("listing channels answered %d, want %d", status, http.StatusOK)
	}
	if strings.Contains(string(body), tests.Tenant) {
		t.Fatalf("the channel list carried the tenant: %s", body)
	}

	var listed struct {
		Channels map[string]map[string]any `json:"channels"`
	}
	if err := json.Unmarshal(body, &listed); err != nil {
		t.Fatalf("decoding the channel list = %v", err)
	}
	if _, ok := listed.Channels["orders.17"]; !ok {
		t.Fatalf("the channel list was %v, want it keyed by the requested name", listed.Channels)
	}

	// The Grant the Broker was handed is the one the SubscriptionPolicy issued,
	// and it carries the tenant of the subject rather than of anything that
	// arrived with the request.
	handed := f.broker.handed()
	if len(handed) != 1 {
		t.Fatalf("the broker was handed %d grants, want 1", len(handed))
	}
	if auth.Tenant(handed[0]) != tests.Tenant {
		t.Fatalf("the broker was handed a grant for %q, want %q", auth.Tenant(handed[0]), tests.Tenant)
	}
}

func TestServerRefusesAChannelNameThatCarriesATenant(t *testing.T) {
	f := newServerFixture(t, joaju.ServerConfig{})

	status, _ := f.get(t, "/apps/"+serverAppID+"/channels/"+tests.Tenant+":orders.17")
	if status != http.StatusBadRequest {
		t.Fatalf("a channel name carrying a tenant answered %d, want %d: naming a tenant is choosing whose events you hear", status, http.StatusBadRequest)
	}
	if asked := f.subscribe.seen(); len(asked) != 0 {
		t.Fatalf("the subscription policy was asked about %v, want nothing: the name was refused before it existed", asked)
	}
}

func TestServerAnswersAboutOneChannel(t *testing.T) {
	orders := &serverChannel{
		name:        tests.ChannelName(t, "presence-orders.17"),
		subscribers: []joaju.Subscriber{{Member: joaju.Member{UserID: "u1"}}, {Member: joaju.Member{UserID: "u1"}}, {Member: joaju.Member{UserID: "u2"}}},
	}
	f := newServerFixture(t, joaju.ServerConfig{}, orders)

	status, body := f.get(t, "/apps/"+serverAppID+"/channels/presence-orders.17")
	if status != http.StatusOK {
		t.Fatalf("asking about one channel answered %d, want %d", status, http.StatusOK)
	}

	var one struct {
		Occupied          bool `json:"occupied"`
		SubscriptionCount int  `json:"subscription_count"`
		UserCount         int  `json:"user_count"`
	}
	if err := json.Unmarshal(body, &one); err != nil {
		t.Fatalf("decoding the channel = %v", err)
	}
	// Three sockets, two people: one of them has two tabs open.
	if !one.Occupied || one.SubscriptionCount != 3 || one.UserCount != 2 {
		t.Fatalf("the channel answered %+v, want three subscriptions and two users", one)
	}

	asked := f.subscribe.seen()
	if len(asked) != 1 || asked[0].Channel.Requested() != "presence-orders.17" {
		t.Fatalf("the subscription policy was asked about %v, want the channel that was read", asked)
	}
}

func TestServerAnswersAboutTheMembersOfAPresenceChannel(t *testing.T) {
	orders := &serverChannel{
		name:        tests.ChannelName(t, "presence-orders.17"),
		subscribers: []joaju.Subscriber{{Member: joaju.Member{UserID: "u1"}}, {Member: joaju.Member{UserID: "u1"}}},
	}
	f := newServerFixture(t, joaju.ServerConfig{}, orders)

	status, body := f.get(t, "/apps/"+serverAppID+"/channels/presence-orders.17/users")
	if status != http.StatusOK {
		t.Fatalf("asking for the members answered %d, want %d", status, http.StatusOK)
	}

	var users struct {
		Users []struct {
			ID string `json:"id"`
		} `json:"users"`
	}
	if err := json.Unmarshal(body, &users); err != nil {
		t.Fatalf("decoding the members = %v", err)
	}
	if len(users.Users) != 1 || users.Users[0].ID != "u1" {
		t.Fatalf("the members were %v, want the one person behind the two sockets", users.Users)
	}
}

func TestServerRefusesTheMembersOfAChannelThatHasNone(t *testing.T) {
	orders := &serverChannel{name: tests.ChannelName(t, "orders.17")}
	f := newServerFixture(t, joaju.ServerConfig{}, orders)

	status, _ := f.get(t, "/apps/"+serverAppID+"/channels/orders.17/users")
	if status != http.StatusBadRequest {
		t.Fatalf("asking a public channel for its members answered %d, want %d", status, http.StatusBadRequest)
	}
}

func TestServerAnswersAnUnknownChannelWithNotFound(t *testing.T) {
	f := newServerFixture(t, joaju.ServerConfig{})

	status, _ := f.get(t, "/apps/"+serverAppID+"/channels/orders.17")
	if status != http.StatusNotFound {
		t.Fatalf("asking about an unheld channel answered %d, want %d", status, http.StatusNotFound)
	}
}

func TestServerPublishesToTheChannelTheGrantNamed(t *testing.T) {
	orders := &serverChannel{name: tests.ChannelName(t, "orders.17")}
	f := newServerFixture(t, joaju.ServerConfig{}, orders)

	status, _ := f.post(t, "/apps/"+serverAppID+"/events",
		`{"name":"OrderShipped","channel":"orders.17","data":"{\"id\":17}","socket_id":"1.2"}`)
	if status != http.StatusOK {
		t.Fatalf("publishing answered %d, want %d", status, http.StatusOK)
	}

	delivered := orders.events()
	if len(delivered) != 1 {
		t.Fatalf("the channel received %d events, want 1", len(delivered))
	}
	e := delivered[0]
	if e.Name != "OrderShipped" || string(e.Data) != `{"id":17}` || e.Socket != "1.2" {
		t.Fatalf("the event was %+v, want the one that was published", e)
	}
	// The name the client sent has no tenant in it, and the name the channel is
	// held under does. Both, from one Grant.
	if e.Channel.Requested() != "orders.17" || e.Channel.String() != tests.Tenant+":orders.17" {
		t.Fatalf("the event went to %q, published as %q", e.Channel.Requested(), e.Channel.String())
	}
}

func TestServerRefusesToPublishAReservedEventName(t *testing.T) {
	orders := &serverChannel{name: tests.ChannelName(t, "presence-orders.17")}
	f := newServerFixture(t, joaju.ServerConfig{}, orders)

	for _, name := range []string{"pusher:error", "pusher_internal:member_added"} {
		status, _ := f.post(t, "/apps/"+serverAppID+"/events",
			`{"name":"`+name+`","channel":"presence-orders.17","data":"{}"}`)
		if status != http.StatusBadRequest {
			t.Fatalf("publishing %q answered %d, want %d: a client that can send one can invent members", name, status, http.StatusBadRequest)
		}
	}
	if delivered := orders.events(); len(delivered) != 0 {
		t.Fatalf("the channel received %v, want nothing", delivered)
	}
}

func TestServerRefusesToPublishWhatIsNotJSON(t *testing.T) {
	orders := &serverChannel{name: tests.ChannelName(t, "orders.17")}
	f := newServerFixture(t, joaju.ServerConfig{}, orders)

	status, _ := f.post(t, "/apps/"+serverAppID+"/events",
		`{"name":"OrderShipped","channel":"orders.17","data":"not json"}`)
	if status != http.StatusBadRequest {
		t.Fatalf("publishing a payload that is not JSON answered %d, want %d", status, http.StatusBadRequest)
	}
}

func TestServerRefusesToPublishWhenTheSubscriptionPolicyDoes(t *testing.T) {
	orders := &serverChannel{name: tests.ChannelName(t, "orders.17")}
	f := newServerFixture(t, joaju.ServerConfig{
		Subscribe: &serverSubscriptionPolicy{err: errors.New("not yours")},
	}, orders)

	status, _ := f.post(t, "/apps/"+serverAppID+"/events",
		`{"name":"OrderShipped","channel":"orders.17","data":"{}"}`)
	if status != http.StatusForbidden {
		t.Fatalf("publishing to a refused channel answered %d, want %d", status, http.StatusForbidden)
	}
	if delivered := orders.events(); len(delivered) != 0 {
		t.Fatalf("the channel received %v, want nothing", delivered)
	}
}

func TestServerAuthorizesEveryElementOfABatch(t *testing.T) {
	orders := &serverChannel{name: tests.ChannelName(t, "orders.17")}
	invoices := &serverChannel{name: tests.ChannelName(t, "invoices.9")}
	f := newServerFixture(t, joaju.ServerConfig{}, orders, invoices)

	status, _ := f.post(t, "/apps/"+serverAppID+"/batch_events",
		`{"batch":[{"name":"A","channel":"orders.17","data":"{}"},{"name":"B","channel":"invoices.9","data":"{}"}]}`)
	if status != http.StatusOK {
		t.Fatalf("publishing a batch answered %d, want %d", status, http.StatusOK)
	}

	asked := f.subscribe.seen()
	if len(asked) != 2 {
		t.Fatalf("the subscription policy was asked %d times, want once per element of the batch", len(asked))
	}
	if len(orders.events()) != 1 || len(invoices.events()) != 1 {
		t.Fatal("each element of the batch should have reached its own channel")
	}
}

func TestServerCountsOnlyTheConnectionsItHolds(t *testing.T) {
	f := newServerFixture(t, joaju.ServerConfig{})

	status, body := f.get(t, "/apps/"+serverAppID+"/connections")
	if status != http.StatusOK {
		t.Fatalf("counting connections answered %d, want %d", status, http.StatusOK)
	}
	if strings.TrimSpace(string(body)) != `{"connections":0}` {
		t.Fatalf("an empty server counted %s, want none", body)
	}

	conn, _, err := f.dial(t, "http://"+f.host(t))
	if err != nil {
		t.Fatalf("dialling = %v", err)
	}
	defer func() { _ = conn.Close() }()

	// The registry is written before the Protocol is opened, and the first
	// frame proves the socket got that far.
	_ = conn.SetReadDeadline(time.Now().Add(5 * time.Second))
	if _, _, err := conn.ReadMessage(); err != nil {
		t.Fatalf("reading the first frame = %v", err)
	}

	if _, body = f.get(t, "/apps/"+serverAppID+"/connections"); strings.TrimSpace(string(body)) != `{"connections":1}` {
		t.Fatalf("one open socket counted %s, want one", body)
	}
}

func TestServerTerminatesTheSubjectsSockets(t *testing.T) {
	f := newServerFixture(t, joaju.ServerConfig{})

	conn, _, err := f.dial(t, "http://"+f.host(t))
	if err != nil {
		t.Fatalf("dialling = %v", err)
	}
	defer func() { _ = conn.Close() }()

	_ = conn.SetReadDeadline(time.Now().Add(5 * time.Second))
	if _, _, err := conn.ReadMessage(); err != nil {
		t.Fatalf("reading the first frame = %v", err)
	}

	status, _ := f.post(t, "/apps/"+serverAppID+"/users/u1/terminate_connections", `{}`)
	if status != http.StatusOK {
		t.Fatalf("terminating answered %d, want %d", status, http.StatusOK)
	}

	_ = conn.SetReadDeadline(time.Now().Add(5 * time.Second))
	if _, _, err := conn.ReadMessage(); err == nil {
		t.Fatal("the socket was still open after its subject's connections were terminated")
	}
}

func TestServerTerminatesNobodyForAnotherTenantsSubject(t *testing.T) {
	f := newServerFixture(t, joaju.ServerConfig{})

	conn, _, err := f.dial(t, "http://"+f.host(t))
	if err != nil {
		t.Fatalf("dialling = %v", err)
	}
	defer func() { _ = conn.Close() }()

	_ = conn.SetReadDeadline(time.Now().Add(5 * time.Second))
	if _, _, err := conn.ReadMessage(); err != nil {
		t.Fatalf("reading the first frame = %v", err)
	}

	// The subject in the path is not the one holding the socket. The tenant on
	// the Grant already scoped the search; the path only ever narrows it.
	if status, _ := f.post(t, "/apps/"+serverAppID+"/users/somebody-else/terminate_connections", `{}`); status != http.StatusOK {
		t.Fatalf("terminating answered %d, want %d", status, http.StatusOK)
	}

	_, body := f.get(t, "/apps/"+serverAppID+"/connections")
	if strings.TrimSpace(string(body)) != `{"connections":1}` {
		t.Fatalf("after terminating another subject the count was %s, want the socket still open", body)
	}
}

func TestServerAnswersItsHealthWithoutAGrant(t *testing.T) {
	server, err := joaju.NewServer(joaju.ServerConfig{
		AppID: serverAppID, AppKey: serverAppKey, Broker: newServerBroker(),
		Connect:  serverConnectPolicy{err: errors.New("nobody may connect")},
		Protocol: &serverProtocol{}, Subscribe: &serverSubscriptionPolicy{err: errors.New("nobody may listen")},
	})
	if err != nil {
		t.Fatalf("NewServer() = %v", err)
	}

	// No subject, no policy that allows anything: /up reads nothing, so it
	// needs nothing.
	bare := httptest.NewServer(serverSubject(server, auth.Subject{}, false))
	defer bare.Close()

	response, err := bare.Client().Get(bare.URL + "/up")
	if err != nil {
		t.Fatalf("GET /up = %v", err)
	}
	defer func() { _ = response.Body.Close() }()

	if response.StatusCode != http.StatusOK {
		t.Fatalf("GET /up answered %d, want %d", response.StatusCode, http.StatusOK)
	}
}

func TestServerRefusesASocketTheConnectPolicyRefuses(t *testing.T) {
	f := newServerFixture(t, joaju.ServerConfig{
		Connect: serverConnectPolicy{err: errors.New("not from here")},
	})

	conn, response, err := f.dial(t, "http://"+f.host(t))
	if err == nil {
		_ = conn.Close()
		t.Fatal("the socket opened for a handshake the ConnectPolicy refused")
	}
	if response == nil || response.StatusCode != http.StatusForbidden {
		t.Fatalf("a refused handshake answered %v, want %d", response, http.StatusForbidden)
	}
	if opened := f.protocol.sockets(); len(opened) != 0 {
		t.Fatalf("the protocol saw %v, want nothing: the decision happens before the upgrade", opened)
	}
}

// serverClosure is one socket that ended, as an Observer was told about it.
type serverClosure struct {
	id     joaju.SocketID
	reason string
}

// serverCloseObserver records which sockets ended and why, and announces each
// one on a channel so that a test waits for a close rather than polling for it.
//
// The channel is buffered and the send never blocks: an Observer runs on the
// path that serves connections, and one that waited for a test to read would be
// a socket held open by an assertion.
type serverCloseObserver struct {
	joaju.NopObserver

	mu    sync.Mutex
	ended []serverClosure

	closes chan serverClosure
}

func newServerCloseObserver() *serverCloseObserver {
	return &serverCloseObserver{closes: make(chan serverClosure, 16)}
}

func (o *serverCloseObserver) ConnectionClosed(_ context.Context, id joaju.SocketID, _, reason string) {
	one := serverClosure{id: id, reason: reason}

	o.mu.Lock()
	o.ended = append(o.ended, one)
	o.mu.Unlock()

	select {
	case o.closes <- one:
	default:
	}
}

func (o *serverCloseObserver) closed() []string {
	o.mu.Lock()
	defer o.mu.Unlock()

	reasons := make([]string, 0, len(o.ended))
	for _, one := range o.ended {
		reasons = append(reasons, one.reason)
	}

	return reasons
}

func (o *serverCloseObserver) sockets() []joaju.SocketID {
	o.mu.Lock()
	defer o.mu.Unlock()

	ids := make([]joaju.SocketID, 0, len(o.ended))
	for _, one := range o.ended {
		ids = append(ids, one.id)
	}

	return ids
}

// waitForClose answers the next socket the Observer was told about, and fails
// the test rather than hanging when none arrives.
func (o *serverCloseObserver) waitForClose(t *testing.T, what string) serverClosure {
	t.Helper()

	select {
	case one := <-o.closes:
		return one
	case <-time.After(10 * time.Second):
		t.Fatalf("no socket was reported closed after %s", what)
	}

	return serverClosure{}
}

// A socket refused because the tenant is full is told 4004, and told it before
// the close.
//
// A close on its own is exactly what a dropped network looks like, and what a
// Pusher client does about a dropped network is dial again -- so a tenant at
// its limit would be reconnected to for as long as it stayed there.
func TestServerTellsARefusedSocketItIsOverQuotaBeforeClosingIt(t *testing.T) {
	observer := newServerCloseObserver()
	f := newServerFixture(t, joaju.ServerConfig{MaxConnections: 1, Observer: observer})

	held, _, err := f.dial(t, "http://"+f.host(t))
	if err != nil {
		t.Fatalf("dialling the one connection the limit allows = %v", err)
	}
	defer func() { _ = held.Close() }()

	// Read what the Protocol wrote on the admitted socket, so the second dial
	// happens with the first one registered rather than still in flight.
	_ = held.SetReadDeadline(time.Now().Add(5 * time.Second))
	if _, _, err := held.ReadMessage(); err != nil {
		t.Fatalf("reading the admitted socket's first frame = %v", err)
	}

	refused, response, err := f.dial(t, "http://"+f.host(t))
	if err != nil {
		t.Fatalf("dialling past the limit = %v, answered %v -- the limit is refused after the upgrade, not during it", err, response)
	}
	defer func() { _ = refused.Close() }()

	_ = refused.SetReadDeadline(time.Now().Add(5 * time.Second))
	_, message, err := refused.ReadMessage()
	if err != nil {
		t.Fatalf("reading the refusal = %v -- the socket was closed without saying why", err)
	}

	var frame struct {
		Event string `json:"event"`
		Data  string `json:"data"`
	}
	if err := json.Unmarshal(message, &frame); err != nil {
		t.Fatalf("the refusal %q is not a frame: %v", message, err)
	}
	if frame.Event != joaju.EventError {
		t.Fatalf("the refused socket was sent %q, want %q", frame.Event, joaju.EventError)
	}

	var data struct {
		Code    pusher.ErrorCode `json:"code"`
		Message string           `json:"message"`
	}
	if err := json.Unmarshal([]byte(frame.Data), &data); err != nil {
		t.Fatalf("the refusal's data %q is not the error payload: %v", frame.Data, err)
	}
	if data.Code != pusher.CodeOverQuota {
		t.Fatalf("the refused socket was told %d, want %d", data.Code, pusher.CodeOverQuota)
	}

	// And then it closes, because the frame is a refusal and not a connection.
	_ = refused.SetReadDeadline(time.Now().Add(5 * time.Second))
	if _, _, err := refused.ReadMessage(); err == nil {
		t.Fatal("the socket refused by the tenant's limit stayed open")
	}

	// The close the client just saw happened after the Observer was told, so
	// this reads what the refusal reported and not a half-written slice.
	if got := observer.closed(); len(got) != 1 || got[0] != joaju.ReasonLimit {
		t.Fatalf("the Observer was told %v, want one close with the reason %q", got, joaju.ReasonLimit)
	}

	// The Protocol never saw the refused socket: the limit is checked before it
	// is handed over, so nothing subscribed on a connection that was refused.
	if opened := f.protocol.sockets(); len(opened) != 1 {
		t.Fatalf("the protocol was handed %v, want only the admitted socket", opened)
	}
}

// skipOpenFrame reads the frame the fixture's Protocol writes in Open, so that
// what a test reads afterwards is an answer to what it sent.
func (f *serverFixture) skipOpenFrame(t *testing.T, conn *ws.Conn) {
	t.Helper()

	_ = conn.SetReadDeadline(time.Now().Add(5 * time.Second))
	if _, _, err := conn.ReadMessage(); err != nil {
		t.Fatalf("reading the frame the Protocol wrote on open = %v", err)
	}
}

// waitFor waits until the fixture's Protocol has been handed the frame, and
// answers everything it holds. A frame the server dropped never arrives, which
// is what the deadline is for.
func (f *serverFixture) waitFor(t *testing.T, frame string) []string {
	t.Helper()

	deadline := time.Now().Add(5 * time.Second)
	for {
		held := f.protocol.received()
		for _, one := range held {
			if one == frame {
				return held
			}
		}
		if time.Now().After(deadline) {
			return held
		}
		time.Sleep(5 * time.Millisecond)
	}
}

// Past the limit the client is told 4301 and keeps its socket. There is no
// setting that closes it instead: a refusal that answers two ways is two
// behaviours to explain, and the client a limit is aimed at is the one worth
// keeping addressable.
func TestServerRefusesTheFramesPastTheSocketsRateLimit(t *testing.T) {
	const limit = 4
	f := newServerFixture(t, joaju.ServerConfig{MaxMessagesPerSecond: limit})

	conn, _, err := f.dial(t, "http://"+f.host(t))
	if err != nil {
		t.Fatalf("dialling = %v", err)
	}
	defer func() { _ = conn.Close() }()
	f.skipOpenFrame(t, conn)

	const burst = limit + 4
	for i := range burst {
		if err := conn.WriteMessage(ws.TextMessage, []byte(`{"event":"pusher:ping"}`)); err != nil {
			t.Fatalf("writing frame %d of the burst = %v", i, err)
		}
	}

	// The socket answered, which a closed one could not have done.
	_ = conn.SetReadDeadline(time.Now().Add(5 * time.Second))
	_, message, err := conn.ReadMessage()
	if err != nil {
		t.Fatalf("reading the answer to a burst past the limit = %v", err)
	}
	if want := tests.Encode(t, pusher.ErrRateLimited.Frame()); string(message) != want {
		t.Fatalf("the answer to a burst past the limit was %s, want %s", message, want)
	}

	// And it is still serving: one refill later a frame gets through, and it
	// reaches the Protocol like any other.
	time.Sleep(time.Second/limit + 100*time.Millisecond)
	const after = `{"event":"pusher:pong"}`
	if err := conn.WriteMessage(ws.TextMessage, []byte(after)); err != nil {
		t.Fatalf("writing after the limit tripped = %v", err)
	}

	held := f.waitFor(t, after)
	if len(held) == 0 || held[len(held)-1] != after {
		t.Fatalf("the protocol holds %v, want the frame sent after the refill: the socket did not survive the refusal", held)
	}
	if len(held) > burst {
		t.Fatalf("the protocol was handed %d frames of the %d sent, so the limit dropped none of them", len(held), burst+1)
	}
}

// The protocol is JSON over text frames, and a binary one carrying the same
// JSON would be a second way to send every message there is.
//
// The frame is dropped and the socket stays, which is what happens to every
// other frame this server cannot act on.
func TestServerDropsAFrameThatIsNotText(t *testing.T) {
	f := newServerFixture(t, joaju.ServerConfig{})

	conn, _, err := f.dial(t, "http://"+f.host(t))
	if err != nil {
		t.Fatalf("dialling = %v", err)
	}
	defer func() { _ = conn.Close() }()
	f.skipOpenFrame(t, conn)

	// Bytes a text frame would have carried through, so what is being refused
	// is the framing and not the content.
	const binary = `{"event":"pusher:ping"}`
	if err := conn.WriteMessage(ws.BinaryMessage, []byte(binary)); err != nil {
		t.Fatalf("writing a binary frame = %v", err)
	}

	_ = conn.SetReadDeadline(time.Now().Add(5 * time.Second))
	_, message, err := conn.ReadMessage()
	if err != nil {
		t.Fatalf("reading the answer to a binary frame = %v", err)
	}
	if want := tests.Encode(t, pusher.ErrInvalidMessage.Frame()); string(message) != want {
		t.Fatalf("the answer to a binary frame was %s, want %s", message, want)
	}

	// The same bytes in a text frame do reach the Protocol, and the one sent
	// before them never did.
	const text = `{"event":"pusher:pong"}`
	if err := conn.WriteMessage(ws.TextMessage, []byte(text)); err != nil {
		t.Fatalf("writing the text frame after the binary one = %v", err)
	}
	held := f.waitFor(t, text)
	if len(held) != 1 || held[0] != text {
		t.Fatalf("the protocol was handed %v, want only %s: a binary frame reached the protocol, or the socket did not survive the refusal", held, text)
	}
}

// Under the limit nothing happens at all: every frame reaches the Protocol and
// the client is told nothing.
func TestServerLeavesASocketUnderItsRateLimitAlone(t *testing.T) {
	f := newServerFixture(t, joaju.ServerConfig{MaxMessagesPerSecond: 100})

	conn, _, err := f.dial(t, "http://"+f.host(t))
	if err != nil {
		t.Fatalf("dialling = %v", err)
	}
	defer func() { _ = conn.Close() }()
	f.skipOpenFrame(t, conn)

	frames := []string{
		`{"event":"pusher:subscribe","data":{"channel":"orders.17"}}`,
		`{"event":"pusher:ping"}`,
		`{"event":"pusher:unsubscribe","data":{"channel":"orders.17"}}`,
	}
	for i, one := range frames {
		if err := conn.WriteMessage(ws.TextMessage, []byte(one)); err != nil {
			t.Fatalf("writing frame %d = %v", i, err)
		}
	}

	if held := f.waitFor(t, frames[len(frames)-1]); len(held) != len(frames) {
		t.Fatalf("the protocol was handed %v, want all %d frames: none of them was past the limit", held, len(frames))
	}

	// Nothing came back. The deadline is the assertion: a 4301 would arrive
	// long before it, and a closed socket would answer with a close error.
	_ = conn.SetReadDeadline(time.Now().Add(200 * time.Millisecond))
	_, message, err := conn.ReadMessage()
	if err == nil {
		t.Fatalf("a socket under its limit was sent %s", message)
	}
	var closed *ws.CloseError
	if errors.As(err, &closed) {
		t.Fatalf("a socket under its limit was closed: %v", closed)
	}
}

// The two sizes of the slow-client proof below.
//
// serverBackpressureFrame is large so that the loop that fills the queue is
// short: what a socket absorbs before a write blocks is the kernel's send
// buffer plus the peer's receive window, and neither of those is this test's to
// set. serverBackpressureAttempts is a bound and not an expectation -- reaching
// it means nothing was ever refused, which is the failure this test is for.
const (
	serverBackpressureFrame    = 64 << 10
	serverBackpressureAttempts = 4096
)

// A client that stops reading fills its own outbound queue, and the server
// closes it rather than waiting for it -- while the client next to it goes on
// being served.
//
// This is what the queue is for. A broadcast walks every subscriber of a
// channel and queues to each, so a queue that blocked on the slowest of them
// would stop the channel for everybody -- and the slowest one is often a client
// that is already gone and whose TCP window has not noticed yet.
//
// Nothing here waits for a clock. The queue fills because one client stopped
// reading, and the socket that fell behind is drained afterwards so that the
// close it was already given can go out: the write deadline, the ping and the
// pong timeout are all set past the end of the test on purpose, so that none of
// them can be what ended the socket.
func TestAFullOutboundQueueClosesTheSlowSocketAndLeavesTheHealthyOneServing(t *testing.T) {
	observer := newServerCloseObserver()
	f := newServerFixture(t, joaju.ServerConfig{
		Observer: observer,
		// One frame in flight and one queued. A queue of the default 64 would
		// need 64 times the bytes below to say the same thing.
		OutboundQueue: 1,
		WriteTimeout:  time.Minute,
		PingInterval:  time.Minute,
		PongTimeout:   2 * time.Minute,
	})

	healthy, _, err := f.dial(t, "http://"+f.host(t))
	if err != nil {
		t.Fatalf("dialling the healthy client = %v", err)
	}
	defer func() { _ = healthy.Close() }()
	f.skipOpenFrame(t, healthy)

	// Dialled second and read once, so that the order the Protocol was handed
	// these two is the order they were dialled in.
	slow, _, err := f.dial(t, "http://"+f.host(t))
	if err != nil {
		t.Fatalf("dialling the slow client = %v", err)
	}
	defer func() { _ = slow.Close() }()
	f.skipOpenFrame(t, slow)

	handed := f.protocol.connections()
	if len(handed) != 2 {
		t.Fatalf("the protocol was handed %d sockets, want the healthy one and the slow one", len(handed))
	}
	healthyConn, slowConn := handed[0], handed[1]

	// The fill and the healthy client's traffic run at once, so that what is
	// proved is isolation and not merely order.
	filled := make(chan error, 1)
	go func() {
		frame := bytes.Repeat([]byte("x"), serverBackpressureFrame)
		for range serverBackpressureAttempts {
			if err := slowConn.Send(context.Background(), frame); err != nil {
				filled <- err

				return
			}
		}
		filled <- nil
	}()

	// The healthy socket is asked for one frame at a time and answers each
	// before the next is sent, so its own queue never holds more than one: what
	// this proves is delivery while the other socket is drowning, not buffering.
	for i := range 8 {
		want := fmt.Sprintf("healthy-%d", i)
		if err := healthyConn.Send(context.Background(), []byte(want)); err != nil {
			t.Fatalf("sending %s while the slow socket filled = %v: a full queue reached the healthy socket", want, err)
		}
		if got := serverReadText(t, healthy); got != want {
			t.Fatalf("the healthy socket read %q while the slow one filled, want %q", got, want)
		}
	}

	dropped := <-filled
	if dropped == nil {
		t.Fatalf("%d frames of %d bytes went into a queue of one on a socket nobody was reading and none was refused: the queue waits for the slowest client instead of dropping it",
			serverBackpressureAttempts, serverBackpressureFrame)
	}
	if !errors.Is(dropped, joaju.ErrSocketClosed) {
		t.Fatalf("the full queue answered %v, want an error wrapping %v", dropped, joaju.ErrSocketClosed)
	}
	if !strings.Contains(dropped.Error(), "fell behind") {
		t.Fatalf("the full queue answered %q, want the answer a full queue gives: the socket ended some other way", dropped)
	}

	// It was closed and not merely refused one frame. Reading again lets the
	// write that was blocked finish, so the close the slow socket was already
	// given goes out -- and it does not save the socket: falling behind is what
	// closed it, and starting to read is too late.
	for {
		_ = slow.SetReadDeadline(time.Now().Add(10 * time.Second))
		if _, _, err := slow.ReadMessage(); err != nil {
			var closed *ws.CloseError
			if !errors.As(err, &closed) {
				t.Fatalf("the socket that fell behind ended with %v, want a close frame: it was dropped without being told", err)
			}

			break
		}
	}

	if ended := observer.waitForClose(t, "the slow socket fell behind"); ended.id != slowConn.ID() {
		t.Fatalf("the socket that ended was %s, want the slow one, %s", ended.id, slowConn.ID())
	}

	// And the healthy socket is still serving, after the other one was closed
	// underneath it.
	const after = "healthy-after"
	if err := healthyConn.Send(context.Background(), []byte(after)); err != nil {
		t.Fatalf("sending to the healthy socket after the slow one was closed = %v", err)
	}
	if got := serverReadText(t, healthy); got != after {
		t.Fatalf("the healthy socket read %q after the slow one was closed, want %q", got, after)
	}

	if ended := observer.sockets(); len(ended) != 1 || ended[0] != slowConn.ID() {
		t.Fatalf("the sockets that ended were %v, want only the slow one, %s: a full queue took a socket that was not full with it", ended, slowConn.ID())
	}
}

// serverReadText reads one text frame, and fails the test rather than hanging
// when none arrives.
func serverReadText(t *testing.T, conn *ws.Conn) string {
	t.Helper()

	_ = conn.SetReadDeadline(time.Now().Add(10 * time.Second))
	kind, message, err := conn.ReadMessage()
	if err != nil {
		t.Fatalf("reading a frame = %v", err)
	}
	if kind != ws.TextMessage {
		t.Fatalf("read opcode %d, want a text frame", kind)
	}

	return string(message)
}

// serverCloseFrame reads until the peer's close frame and answers what it
// carried.
//
// The frames before it are the ones a refusal writes, and they are not what
// this reads: a socket refused by the tenant's limit is told 4004 first, and
// the close is what comes after.
func serverCloseFrame(t *testing.T, conn *ws.Conn) *ws.CloseError {
	t.Helper()

	for {
		_ = conn.SetReadDeadline(time.Now().Add(10 * time.Second))
		if _, _, err := conn.ReadMessage(); err != nil {
			var closed *ws.CloseError
			if !errors.As(err, &closed) {
				t.Fatalf("the socket ended with %v, want a close frame: it was dropped without being told why", err)
			}

			return closed
		}
	}
}

// Every way a socket can end names itself twice, and both names agree: the
// close frame the client reads carries the same word the Observer was told.
//
// A close frame that says 1000 whatever happened is a client that cannot tell
// a shutdown it should dial through from a limit it should back off from, and
// an Observer told "client" for a socket the server itself closed is an
// operator reading a graph of the wrong thing.
func TestTheWayASocketEndedIsNamedToTheClientAndToTheObserverAlike(t *testing.T) {
	for _, one := range []struct {
		name   string
		reason string
		code   int
		// serve is where a case that needs a limit, or a Protocol that refuses,
		// says so before the server is built.
		serve func(cfg *joaju.ServerConfig)
		// open answers the socket whose close this case reads.
		open func(t *testing.T, f *serverFixture) *ws.Conn
		// end makes it happen, and is nil for the cases the dial itself decided.
		end func(t *testing.T, f *serverFixture)
	}{
		{
			name:   "the server shutting down",
			reason: joaju.ReasonShutdown,
			code:   ws.CloseGoingAway,
			open:   serverOpenOne,
			end: func(_ *testing.T, f *serverFixture) {
				f.server.Close(context.Background())
			},
		},
		{
			name:   "the subject's connections being terminated",
			reason: joaju.ReasonTerminated,
			code:   ws.ClosePolicyViolation,
			open:   serverOpenOne,
			end: func(t *testing.T, f *serverFixture) {
				t.Helper()

				if status, body := f.post(t, "/apps/"+serverAppID+"/users/u1/terminate_connections", ""); status != http.StatusOK {
					t.Fatalf("terminating the subject's connections answered %d: %s", status, body)
				}
			},
		},
		{
			name:   "the tenant already holding as many sockets as it may",
			reason: joaju.ReasonLimit,
			code:   ws.ClosePolicyViolation,
			serve:  func(cfg *joaju.ServerConfig) { cfg.MaxConnections = 1 },
			open: func(t *testing.T, f *serverFixture) *ws.Conn {
				t.Helper()

				// The first socket takes the only slot, and reading its frame
				// is what puts it in the registry before the second dial.
				held := serverOpenOne(t, f)
				t.Cleanup(func() { _ = held.Close() })

				return serverDialOne(t, f)
			},
		},
		{
			name:   "the protocol refusing to open the socket",
			reason: joaju.ReasonProtocol,
			code:   ws.CloseInternalServerErr,
			serve: func(cfg *joaju.ServerConfig) {
				cfg.Protocol = &serverProtocol{openErr: errors.New("this socket is not wanted")}
			},
			// Nothing is written on a socket the Protocol refused to open, so
			// the close is the first frame there is to read.
			open: serverDialOne,
		},
	} {
		t.Run(one.name, func(t *testing.T) {
			observer := newServerCloseObserver()
			cfg := joaju.ServerConfig{Observer: observer}
			if one.serve != nil {
				one.serve(&cfg)
			}
			f := newServerFixture(t, cfg)

			conn := one.open(t, f)
			defer func() { _ = conn.Close() }()

			if one.end != nil {
				one.end(t, f)
			}

			closed := serverCloseFrame(t, conn)
			if closed.Code != one.code {
				t.Fatalf("the close frame carried code %d, want %d", closed.Code, one.code)
			}
			if closed.Reason != one.reason {
				t.Fatalf("the close frame carried %q, want %q", closed.Reason, one.reason)
			}

			ended := observer.waitForClose(t, one.name)
			if ended.reason != one.reason {
				t.Fatalf("the Observer was told %q, want %q", ended.reason, one.reason)
			}
			if got := observer.closed(); len(got) != 1 {
				t.Fatalf("the Observer was told %v, want one close: a socket ends once", got)
			}
		})
	}
}

// serverDialOne dials the fixture and answers the socket, without reading.
func serverDialOne(t *testing.T, f *serverFixture) *ws.Conn {
	t.Helper()

	conn, _, err := f.dial(t, "http://"+f.host(t))
	if err != nil {
		t.Fatalf("dialling = %v", err)
	}

	return conn
}

// serverOpenOne dials and reads the frame the Protocol writes in Open, so that
// the socket is registered and serving before anything ends it.
func serverOpenOne(t *testing.T, f *serverFixture) *ws.Conn {
	t.Helper()

	conn := serverDialOne(t, f)
	f.skipOpenFrame(t, conn)

	return conn
}

// A socket the client closed is the client's, and the ordinary case: nothing
// else in this file is what happened.
func TestASocketTheClientHungUpOnIsReportedAsTheClients(t *testing.T) {
	observer := newServerCloseObserver()
	f := newServerFixture(t, joaju.ServerConfig{Observer: observer})

	conn := serverOpenOne(t, f)
	if err := conn.Close(); err != nil {
		t.Fatalf("closing the socket from the client = %v", err)
	}

	if ended := observer.waitForClose(t, "the client hung up"); ended.reason != joaju.ReasonClient {
		t.Fatalf("the Observer was told %q, want %q", ended.reason, joaju.ReasonClient)
	}
}

// A socket that says nothing within the pong timeout is gone, whatever its TCP
// connection still claims, and it is reported as the timeout it was.
//
// The client here stops reading, which is what stops it answering the ping: a
// pong is written by the read, so a client that reads can never time out.
func TestASocketThatStoppedAnsweringIsReportedAsATimeout(t *testing.T) {
	observer := newServerCloseObserver()
	f := newServerFixture(t, joaju.ServerConfig{
		Observer:     observer,
		PingInterval: 50 * time.Millisecond,
		PongTimeout:  150 * time.Millisecond,
	})

	conn := serverOpenOne(t, f)
	defer func() { _ = conn.Close() }()

	if ended := observer.waitForClose(t, "the pong timeout ran out"); ended.reason != joaju.ReasonTimeout {
		t.Fatalf("the Observer was told %q, want %q", ended.reason, joaju.ReasonTimeout)
	}
}

// serverWriters is how many socket writers this process is running, read off
// the goroutine dump.
//
// The writer is the goroutine that puts the close frame on the wire, so
// counting them is how a test says whether a shutdown finished or merely
// returned. There is no way to ask the package: the goroutine is the socket's
// and nothing exported reaches it, which is the same reason a leak here is
// invisible to anything but a dump.
func serverWriters() int {
	buf := make([]byte, 1<<20)
	for {
		n := runtime.Stack(buf, true)
		if n < len(buf) {
			return strings.Count(string(buf[:n]), "joaju.(*sink).write")
		}
		buf = make([]byte, 2*len(buf))
	}
}

// serverWaitForWriters waits until the process is running exactly that many
// socket writers.
//
// A test that counts them has to start from a known number, and the servers of
// the tests before this one end when their cleanup runs rather than when it
// returns.
func serverWaitForWriters(t *testing.T, want int, what string) {
	t.Helper()

	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		if serverWriters() == want {
			return
		}
		time.Sleep(2 * time.Millisecond)
	}

	t.Fatalf("%d socket writers are running %s, want %d", serverWriters(), what, want)
}

// Closing the server waits for the writers it terminated.
//
// The close frame goes out on the writing goroutine, so a Close that returned
// while those were still running would be a graceful shutdown in name only: the
// process that called it exits next, and the clients it was being polite to get
// a reset instead of a reason.
//
// The wait is bounded by the write timeout, which is what the socket below is
// stuck on: a client that stopped reading blocks its writer until the deadline
// expires, and Close has to outlast that rather than step over it.
func TestClosingTheServerWaitsForTheWritersItTerminated(t *testing.T) {
	serverWaitForWriters(t, 0, "before this test dialled anything")

	f := newServerFixture(t, joaju.ServerConfig{
		// Everything below fits, so nothing is dropped for falling behind:
		// what stops the writer here is the client, not the queue.
		OutboundQueue: 4096,
		WriteTimeout:  500 * time.Millisecond,
		PingInterval:  time.Minute,
		PongTimeout:   2 * time.Minute,
	})

	conn := serverOpenOne(t, f)
	defer func() { _ = conn.Close() }()

	handed := f.protocol.connections()
	if len(handed) != 1 {
		t.Fatalf("the protocol was handed %d sockets, want one", len(handed))
	}

	// The client read its first frame and stops there, so the bytes below fill
	// the socket and leave the writer blocked inside a write.
	frame := bytes.Repeat([]byte("x"), serverBackpressureFrame)
	for i := range 512 {
		if err := handed[0].Send(context.Background(), frame); err != nil {
			t.Fatalf("queueing frame %d on a queue of 4096 = %v", i, err)
		}
	}

	if running := serverWriters(); running != 1 {
		t.Fatalf("%d socket writers are running, want the one this test opened: the count is reading the wrong goroutine", running)
	}

	// A context already done is the other bound: the shutdown gives up waiting
	// and returns with the writer still stuck, rather than outlasting the
	// deadline it was given.
	cancelled, cancel := context.WithCancel(context.Background())
	cancel()
	f.server.Close(cancelled)

	if running := serverWriters(); running != 1 {
		t.Fatalf("Close waited anyway on a context that was already done: %d socket writers are running, want the one still stuck", running)
	}

	f.server.Close(context.Background())

	if running := serverWriters(); running != 0 {
		t.Fatalf("Close returned with %d socket writers still running, so the close frames it asked for had not gone out", running)
	}
}

// Closing the server twice ends each socket once.
//
// A process that catches two signals closes twice, and the second call has to
// be one that returns: not a second close frame, and not a second event on
// whatever is counting.
func TestClosingTheServerTwiceEndsEachSocketOnce(t *testing.T) {
	observer := newServerCloseObserver()
	f := newServerFixture(t, joaju.ServerConfig{Observer: observer})

	conn := serverOpenOne(t, f)
	defer func() { _ = conn.Close() }()

	f.server.Close(context.Background())
	f.server.Close(context.Background())

	closed := serverCloseFrame(t, conn)
	if closed.Code != ws.CloseGoingAway || closed.Reason != joaju.ReasonShutdown {
		t.Fatalf("the client was told %d %q, want %d %q", closed.Code, closed.Reason, ws.CloseGoingAway, joaju.ReasonShutdown)
	}

	if ended := observer.waitForClose(t, "the server was closed twice"); ended.reason != joaju.ReasonShutdown {
		t.Fatalf("the Observer was told %q, want %q", ended.reason, joaju.ReasonShutdown)
	}

	select {
	case extra := <-observer.closes:
		t.Fatalf("a second close was announced, as %q: a socket ends once however often the server is closed", extra.reason)
	case <-time.After(100 * time.Millisecond):
	}
}
