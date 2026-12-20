//go:build unix

package t3

import (
	"context"
	"crypto/x509"
	"errors"
	"net"
	"net/http"
	"net/url"
	"strings"
	"syscall"
	"testing"
)

type timeoutNetError struct {
	msg string
}

func (e timeoutNetError) Error() string   { return e.msg }
func (e timeoutNetError) Timeout() bool   { return true }
func (e timeoutNetError) Temporary() bool { return true }

func TestTransportReason(t *testing.T) {
	const (
		secretTicket   = "SECRET_TICKET_VALUE"
		secretToken    = "SECRET_BEARER_TOKEN"
		secretRedirect = "SECRET_REDIRECT_TARGET"
		secretBody     = "SECRET_HTTP_BODY"
	)

	cases := []struct {
		name string
		err  error
		want string
	}{
		{
			name: "context-canceled",
			err:  context.Canceled,
			want: "canceled",
		},
		{
			name: "url-error-canceled-with-secret",
			err:  &url.Error{Op: "Get", URL: "wss://t3.example/ws?wsTicket=" + secretTicket, Err: context.Canceled},
			want: "canceled",
		},
		{
			name: "deadline-exceeded",
			err:  context.DeadlineExceeded,
			want: "timeout",
		},
		{
			name: "net-timeout-with-secret",
			err:  &url.Error{Op: "Post", URL: "https://t3.example/api?token=" + secretToken, Err: timeoutNetError{msg: "i/o timeout " + secretTicket}},
			want: "timeout",
		},
		{
			name: "unexpected-redirect",
			err:  &url.Error{Op: "Post", URL: "https://t3.example/api?token=" + secretToken, Err: http.ErrUseLastResponse},
			want: "unexpected redirect",
		},
		{
			name: "dns-error",
			err:  &url.Error{Op: "Post", URL: "https://t3.example/api?token=" + secretToken, Err: &net.DNSError{Err: "no such host", Name: secretTicket + ".internal"}},
			want: "DNS lookup failed",
		},
		{
			name: "connection-refused",
			err:  &url.Error{Op: "Post", URL: "http://127.0.0.1:9/api?wsTicket=" + secretTicket, Err: &net.OpError{Op: "dial", Net: "tcp", Err: syscall.ECONNREFUSED}},
			want: "connection refused",
		},
		{
			name: "x509-unknown-authority",
			err:  &url.Error{Op: "Post", URL: "https://t3.example/api?token=" + secretToken, Err: x509.UnknownAuthorityError{}},
			want: "TLS certificate error",
		},
		{
			name: "x509-certificate-invalid",
			err:  x509.CertificateInvalidError{Reason: x509.Expired, Detail: secretToken},
			want: "TLS certificate error",
		},
		{
			name: "x509-hostname-error",
			err:  x509.HostnameError{Host: secretTicket + ".example"},
			want: "TLS certificate error",
		},
		{
			name: "url-error-with-embedded-secret",
			err:  &url.Error{Op: "Get", URL: "wss://t3.example/ws?wsTicket=" + secretTicket, Err: errors.New("unexpected EOF " + secretToken)},
			want: "transport error",
		},
		{
			name: "malformed-redirect-error-with-secret",
			err:  &url.Error{Op: "Post", URL: "https://t3.example/api?token=" + secretToken, Err: errors.New("failed to parse Location header " + secretRedirect)},
			want: "transport error",
		},
		{
			name: "malformed-http-response-error-with-secret",
			err:  errors.New("malformed HTTP response " + secretBody + " " + secretToken),
			want: "transport error",
		},
	}

	secrets := []string{secretTicket, secretToken, secretRedirect, secretBody}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got := transportReason(tc.err)
			if got != tc.want {
				t.Fatalf("transportReason(%v) = %q, want %q", tc.err, got, tc.want)
			}
			for _, secret := range secrets {
				if strings.Contains(got, secret) {
					t.Fatalf("transportReason leaked secret %q in %q", secret, got)
				}
			}
		})
	}
}
