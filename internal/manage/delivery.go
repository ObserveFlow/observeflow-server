package manage

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"time"

	"github.com/ObserveFlow/observeflow-server/internal/mail"
	"github.com/ObserveFlow/observeflow-server/internal/storage/control"
)

// pagerDutyEventsURL is PagerDuty's Events API v2 endpoint.
var pagerDutyEventsURL = "https://events.pagerduty.com/v2/enqueue"

// deliveryTimeout bounds one notification delivery.
const deliveryTimeout = 10 * time.Second

// Notification is a message sent to a destination.
type Notification struct {
	Title string
	Text  string
	// Severity is "info", "warning" or "critical".
	Severity string
}

func deliveryFailed(msg string) error {
	return &Error{Kind: KindUnavailable, Code: "delivery_failed", Message: msg}
}

// deliver sends n to d.
func (s *Service) deliver(ctx context.Context, d control.Destination, n Notification) error {
	ctx, cancel := context.WithTimeout(ctx, deliveryTimeout)
	defer cancel()
	switch d.Type {
	case control.DestinationEmail:
		if !s.mailer.Delivers() {
			return deliveryFailed("email delivery is not configured on this server (see the mail section of the configuration)")
		}
		if err := s.mailer.Send(ctx, mail.Message{To: d.Target, Subject: n.Title, Text: n.Text}); err != nil {
			s.logger.Warn("sending a notification email failed", "destination", d.ID, "error", err)
			return deliveryFailed("the email could not be sent; the server log has the details")
		}
		return nil
	case control.DestinationSlack:
		return s.postJSON(ctx, d, d.Target, map[string]any{"text": "*" + n.Title + "*\n" + n.Text})
	case control.DestinationWebhook:
		return s.postJSON(ctx, d, d.Target, map[string]any{
			"source": "observeflow", "title": n.Title, "text": n.Text, "severity": n.Severity,
			"destination": d.Name, "sent_at": s.now().Format(time.RFC3339),
		})
	case control.DestinationPagerDuty:
		sev := n.Severity
		if sev != "critical" && sev != "warning" {
			sev = "info"
		}
		return s.postJSON(ctx, d, pagerDutyEventsURL, map[string]any{
			"routing_key": d.Target, "event_action": "trigger",
			"payload": map[string]any{"summary": n.Title + ": " + n.Text, "source": "observeflow", "severity": sev},
		})
	}
	return deliveryFailed(fmt.Sprintf("destinations of type %q cannot be delivered to", d.Type))
}

func (s *Service) postJSON(ctx context.Context, d control.Destination, url string, body any) error {
	b, err := json.Marshal(body)
	if err != nil {
		return err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, url, bytes.NewReader(b))
	if err != nil {
		return deliveryFailed("the destination's URL is not valid")
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("User-Agent", "observeflow/"+s.version)
	resp, err := s.httpClient.Do(req)
	if err != nil {
		s.logger.Warn("delivering a notification failed", "destination", d.ID, "type", d.Type, "error", err)
		return deliveryFailed("the destination could not be reached")
	}
	defer resp.Body.Close()
	_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 64<<10))
	if resp.StatusCode < 200 || resp.StatusCode > 299 {
		return deliveryFailed(fmt.Sprintf("the destination answered with HTTP status %d", resp.StatusCode))
	}
	return nil
}
