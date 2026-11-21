package mail

import (
	"bufio"
	"context"
	"io"
	"log/slog"
	"net"
	"strings"
	"testing"
	"time"

	"github.com/ObserveFlow/observeflow-server/internal/config"
)

// fakeSMTP serves one SMTP session on conn and returns what it received.
func fakeSMTP(t *testing.T, conn net.Conn, starttls bool) <-chan string {
	out := make(chan string, 1)
	go func() {
		defer conn.Close()
		r := bufio.NewReader(conn)
		var got strings.Builder
		say := func(s string) { _, _ = io.WriteString(conn, s+"\r\n") }
		say("220 fake ESMTP")
		inData := false
		for {
			line, err := r.ReadString('\n')
			if err != nil {
				out <- got.String()
				return
			}
			if inData {
				if line == ".\r\n" {
					inData = false
					say("250 queued")
					continue
				}
				got.WriteString(line)
				continue
			}
			cmd := strings.ToUpper(strings.TrimSpace(line))
			switch {
			case strings.HasPrefix(cmd, "EHLO"):
				if starttls {
					say("250-fake")
					say("250 STARTTLS")
				} else {
					say("250 fake")
				}
			case strings.HasPrefix(cmd, "MAIL"), strings.HasPrefix(cmd, "RCPT"):
				got.WriteString(line)
				say("250 ok")
			case cmd == "DATA":
				inData = true
				say("354 go ahead")
			case cmd == "QUIT":
				say("221 bye")
				out <- got.String()
				return
			default:
				say("502 not implemented")
			}
		}
	}()
	return out
}

func mailerWith(t *testing.T, cfg config.SMTP, starttls bool) (*SMTPMailer, <-chan string) {
	client, server := net.Pipe()
	got := fakeSMTP(t, server, starttls)
	m := &SMTPMailer{cfg: cfg, dial: func(context.Context, string) (net.Conn, error) { return client, nil }}
	return m, got
}

func TestSMTPSend(t *testing.T) {
	m, got := mailerWith(t, config.SMTP{Host: "relay", Port: 25, From: "ObserveFlow <of@example.com>", InsecureTLS: true}, false)
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	if err := m.Send(ctx, Invitation("dana@example.com", "Riley", "Initech", "member", "https://of.example.com/accept-invite?token=abc")); err != nil {
		t.Fatalf("Send: %v", err)
	}
	s := <-got
	for _, want := range []string{"MAIL FROM:<of@example.com>", "RCPT TO:<dana@example.com>", "Subject: Riley invited you to Initech on ObserveFlow", "https://of.example.com/accept-invite?token=abc", `charset="utf-8"`} {
		if !strings.Contains(s, want) {
			t.Errorf("message lacks %q:\n%s", want, s)
		}
	}
}

func TestSMTPRefusesWithoutSTARTTLS(t *testing.T) {
	m, _ := mailerWith(t, config.SMTP{Host: "relay", Port: 25, From: "of@example.com", Username: "u", Password: "p"}, false)
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	if err := m.Send(ctx, PasswordChanged("a@example.com", "A")); err == nil || !strings.Contains(err.Error(), "STARTTLS") {
		t.Fatalf("Send without STARTTLS = %v, want a refusal", err)
	}
}

func TestNewPicksMailer(t *testing.T) {
	l := slog.New(slog.DiscardHandler)
	if New(config.Mail{}, l).Delivers() {
		t.Error("without SMTP the mailer claims to deliver")
	}
	if !New(config.Mail{SMTP: &config.SMTP{Host: "h", Port: 25, From: "a@example.com"}}, l).Delivers() {
		t.Error("with SMTP the mailer does not deliver")
	}
}

func TestComposeHeadersAndLineEndings(t *testing.T) {
	b := string(compose("of@example.com", Message{To: "a@example.com", Subject: "Grüße", Text: "line 1\nline 2"}, time.Unix(0, 0)))
	if !strings.Contains(b, "Subject: =?utf-8?q?Gr=C3=BC=C3=9Fe?=") {
		t.Errorf("subject not encoded:\n%s", b)
	}
	if !strings.Contains(b, "line 1\r\nline 2\r\n") {
		t.Errorf("body lines not CRLF:\n%q", b)
	}
}
