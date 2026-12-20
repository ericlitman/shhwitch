//go:build unix

package t3

import (
	"context"
	"crypto/x509"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/ericlitman/shhwitch/internal/config"
	"github.com/gorilla/websocket"
)

var (
	ErrAuthBlocked     = errors.New("blocked_auth")
	ErrProtocolBlocked = errors.New("blocked_protocol")
	ErrSnapshot        = errors.New("fresh snapshot required")
	errRPC             = errors.New("RPC failed")
)

func transportReason(err error) string {
	if errors.Is(err, context.Canceled) {
		return "canceled"
	}
	var ne net.Error
	if errors.Is(err, context.DeadlineExceeded) || (errors.As(err, &ne) && ne.Timeout()) {
		return "timeout"
	}
	if errors.Is(err, http.ErrUseLastResponse) {
		return "unexpected redirect"
	}
	var dnsErr *net.DNSError
	if errors.As(err, &dnsErr) {
		return "DNS lookup failed"
	}
	if errors.Is(err, syscall.ECONNREFUSED) {
		return "connection refused"
	}
	var ua x509.UnknownAuthorityError
	var ci x509.CertificateInvalidError
	var hn x509.HostnameError
	if errors.As(err, &ua) || errors.As(err, &ci) || errors.As(err, &hn) {
		return "TLS certificate error"
	}
	return "transport error"
}

func AcquireTicket(ctx context.Context, h config.Host) (string, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, h.BaseURL+"/api/auth/websocket-ticket", nil)
	if err != nil {
		return "", errRPC
	}
	req.Header.Set("Authorization", "Bearer "+h.Token)
	client := http.Client{Timeout: 15 * time.Second, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
	resp, errDo := client.Do(req)
	if errDo != nil {
		return "", fmt.Errorf("%w: websocket ticket: %s", errRPC, transportReason(errDo))
	}
	var result struct{ Ticket string }
	errRead := json.NewDecoder(resp.Body).Decode(&result)
	_ = resp.Body.Close()
	if resp.StatusCode == 401 || resp.StatusCode == 403 {
		return "", ErrAuthBlocked
	}
	if resp.StatusCode != 200 {
		return "", fmt.Errorf("%w: websocket ticket HTTP %d", errRPC, resp.StatusCode)
	}
	if errRead != nil || result.Ticket == "" {
		return "", fmt.Errorf("%w: invalid websocket ticket response", errRPC)
	}
	return result.Ticket, nil
}

const (
	heartbeat    = 20 * time.Second
	readDeadline = 3 * heartbeat
)

type Client struct {
	ws *websocket.Conn

	writer     sync.Mutex
	next       atomic.Uint64
	taskStream atomic.Uint64
	calls      sync.Map
}

func Connect(ctx context.Context, h config.Host) (*Client, error) {
	ticket, err := AcquireTicket(ctx, h)
	if err != nil {
		return nil, err
	}
	dialer := net.Dialer{KeepAlive: 30 * time.Second}
	stop := func() bool { return false }
	defer func() { stop() }()
	base, err := url.Parse(h.BaseURL)
	if err != nil {
		return nil, errRPC
	}
	base.Scheme = "ws" + strings.TrimPrefix(base.Scheme, "http")
	d := websocket.Dialer{HandshakeTimeout: 15 * time.Second, NetDialContext: func(dialCtx context.Context, network, addr string) (net.Conn, error) {
		conn, errConn := dialer.DialContext(dialCtx, network, addr)
		if errConn == nil {
			stop = context.AfterFunc(ctx, func() {
				if errClose := conn.Close(); errClose != nil && !errors.Is(errClose, net.ErrClosed) {
					slog.Warn("WebSocket handshake close failed")
				}
			})
		}
		return conn, errConn
	}}
	address := base.String() + "/ws?orchestrationProtocol=2&wsTicket=" + url.QueryEscape(ticket)
	ws, resp, errDial := d.DialContext(ctx, address, nil)
	if errDial != nil {
		if resp != nil {
			if errClose := resp.Body.Close(); errClose != nil {
				slog.Warn("handshake response close failed")
			}
			switch resp.StatusCode {
			case 426:
				return nil, ErrProtocolBlocked
			case 401, 403:
				return nil, ErrAuthBlocked
			}
			return nil, fmt.Errorf("%w: websocket handshake HTTP %d", errRPC, resp.StatusCode)
		}
		return nil, fmt.Errorf("%w: websocket dial: %s", errRPC, transportReason(errDial))
	}
	return &Client{ws: ws}, nil
}

func (c *Client) Close() {
	if errClose := c.ws.Close(); errClose != nil && !errors.Is(errClose, net.ErrClosed) {
		slog.Warn("WebSocket close failed")
	}
}

type request struct {
	Tag     string   `json:"_tag"`
	ID      string   `json:"id"`
	Method  string   `json:"tag"`
	Payload any      `json:"payload"`
	Headers []string `json:"headers"`
}

func (c *Client) write(ctx context.Context, msg any) error {
	data, err := json.Marshal(msg)
	if err != nil {
		return errRPC
	}
	c.writer.Lock()
	defer c.writer.Unlock()
	if ctx.Err() != nil {
		return ctx.Err()
	}
	if c.ws.WriteMessage(websocket.TextMessage, data) != nil {
		c.Close()

		return errRPC
	}
	return nil
}

func (c *Client) StartTaskStream(ctx context.Context) error {
	id := c.next.Add(1) + 1
	c.taskStream.Store(id)
	if err := c.write(ctx, request{"Request", strconv.FormatUint(id, 10), "scheduledTasks.subscribe", struct{}{}, []string{}}); err != nil {
		c.taskStream.CompareAndSwap(id, 0)
		return err
	}
	return nil
}

func (c *Client) isTaskStream(id string) bool {
	current := c.taskStream.Load()
	return current != 0 && id == strconv.FormatUint(current, 10)
}

func (c *Client) clearTaskStream(id string) bool {
	current := c.taskStream.Load()
	if current == 0 || id != strconv.FormatUint(current, 10) {
		return false
	}
	return c.taskStream.CompareAndSwap(current, 0)
}

func (c *Client) Subscribe(ctx context.Context, shell any) error {
	if err := c.write(ctx, request{"Request", "1", "subscribeServerConfig", struct{}{}, []string{}}); err != nil {
		return err
	}
	if err := c.write(ctx, request{"Request", "0", "orchestration.subscribeShell", shell, []string{}}); err != nil {
		return err
	}
	return c.StartTaskStream(ctx)
}

func (c *Client) Call(ctx context.Context, method string, payload, out any) error {
	return c.Send(ctx, ctx, method, payload, out)
}

type callResult struct {
	data json.RawMessage
	err  error
}

func (c *Client) Send(sendCtx, waitCtx context.Context, method string, payload, out any) error {
	id := strconv.FormatUint(c.next.Add(1)+1, 10)
	ch := make(chan callResult, 1)
	c.calls.Store(id, ch)
	defer c.calls.Delete(id)
	if err := c.write(sendCtx, request{"Request", id, method, payload, []string{}}); err != nil {
		return err
	}
	select {
	case <-waitCtx.Done():
		return waitCtx.Err()
	case result := <-ch:
		if result.err != nil {
			return result.err
		}
		if result.data == nil || (out != nil && json.Unmarshal(result.data, out) != nil) {
			return errRPC
		}
		return nil
	}
}

type frame struct {
	Tag       string `json:"_tag"`
	RequestID string
	Values    []json.RawMessage
	Exit      struct {
		Tag   string `json:"_tag"`
		Value json.RawMessage
		Cause []struct {
			Error struct {
				Tag string `json:"_tag"`
			}
		}
	}
}

func (c *Client) Read(ctx context.Context, onFrame func(), onItem, onConfig func(json.RawMessage) error, onTask func(json.RawMessage), onTaskExit func(bool)) error {
	for {
		if c.ws.SetReadDeadline(time.Now().Add(readDeadline)) != nil {
			return errRPC
		}
		_, data, err := c.ws.ReadMessage()
		if err != nil {
			return errRPC
		}
		var f frame
		if json.Unmarshal(data, &f) != nil {
			return errRPC
		}
		onFrame()
		switch f.Tag {
		case "Ping":
			if errPong := c.write(ctx, struct {
				Tag string `json:"_tag"`
			}{"Pong"}); errPong != nil {
				return errPong
			}
		case "Pong":
		case "Chunk":
			switch {
			case f.RequestID == "0" && onItem != nil:
				for _, value := range f.Values {
					if errItem := onItem(value); errItem != nil {
						return errItem
					}
				}
			case f.RequestID == "1" && onConfig != nil:
				for _, value := range f.Values {
					if err := onConfig(value); err != nil {
						return err
					}
				}
			case c.isTaskStream(f.RequestID):
				for _, value := range f.Values {
					onTask(value)
				}
			default:
				return errRPC
			}
			if errAck := c.write(ctx, struct {
				Tag string `json:"_tag"`
				ID  string `json:"requestId"`
			}{"Ack", f.RequestID}); errAck != nil {
				return errAck
			}
		case "Exit":
			authDenied := false
			for _, cause := range f.Exit.Cause {
				if cause.Error.Tag == "EnvironmentAuthorizationError" {
					authDenied = true
				}
			}
			if f.RequestID == "0" || f.RequestID == "1" {
				if authDenied {
					return ErrAuthBlocked
				}
				return ErrSnapshot
			}
			if c.clearTaskStream(f.RequestID) {
				onTaskExit(authDenied)
				continue
			}
			value, _ := c.calls.LoadAndDelete(f.RequestID)
			waiter, _ := value.(chan callResult)
			result := callResult{data: f.Exit.Value}
			if f.Exit.Tag != "Success" {
				result.err = errRPC
			}
			if authDenied {
				result.err = ErrAuthBlocked
			}
			if waiter != nil {
				waiter <- result
			}
		}
	}
}

func Verify(ctx context.Context, h config.Host, out any) error {
	c, err := Connect(ctx, h)
	if err != nil {
		return err
	}
	defer c.Close()
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	stop := context.AfterFunc(ctx, c.Close)
	defer stop()
	go func() {
		defer cancel()
		_ = c.Read(ctx, func() {}, nil, nil, nil, nil)
	}()
	return c.Call(ctx, "server.getConfig", struct{}{}, out)
}
