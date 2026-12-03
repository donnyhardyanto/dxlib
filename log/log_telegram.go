package log

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/url"
	"strings"
	"time"
)

// telegramMessageMaxChars is Telegram's limit on one message's text.
const telegramMessageMaxChars = 4096

// telegramSendTimeout bounds one alert, so a Telegram API that does not answer
// cannot hold the goroutine that logged the warning.
const telegramSendTimeout = 10 * time.Second

// SetTelegramBot configures Telegram alerting for dxlib/log.
// Messages are sent on WARN/ERROR/FATAL/PANIC severity via raw HTTP POST (zero new dependencies).
// token: Telegram bot token, chatIDs: list of chat IDs to send to.
func SetTelegramBot(token string, chatIDs []string) {
	prevHandler := OnError // preserve existing handler (e.g. file logger) for chaining
	OnError = func(l *DXLog, errPrev error, severity DXLogLevel, location string, text string, stack string) error {
		if severity <= DXLogLevelWarn {
			msg := truncateRunes(fmt.Sprintf("[%s] %s: %s", DXLogLevelAsString[severity], l.Prefix, text), telegramMessageMaxChars)
			for _, chatID := range chatIDs {
				sendTelegramMessage(token, chatID, msg)
			}
		}
		if prevHandler != nil {
			return prevHandler(l, errPrev, severity, location, text, stack)
		}
		return nil
	}
}

// truncateRunes keeps at most max characters of s, never cutting one in two.
func truncateRunes(s string, max int) string {
	if len(s) <= max {
		return s
	}
	n := 0
	for i := range s {
		if n == max {
			return s[:i]
		}
		n++
	}
	return s
}

func sendTelegramMessage(token string, chatID string, text string) {
	apiURL := fmt.Sprintf("https://api.telegram.org/bot%s/sendMessage", token)
	ctx, cancel := context.WithTimeout(context.Background(), telegramSendTimeout)
	defer cancel()
	form := url.Values{"chat_id": {chatID}, "text": {text}}
	request, err := http.NewRequestWithContext(ctx, http.MethodPost, apiURL, strings.NewReader(form.Encode()))
	if err != nil {
		slog.Warn("TELEGRAM_ALERT_NOT_SENT", slog.String("chat_id", chatID), slog.String("error", redactTelegramError(err)))
		return
	}
	request.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	response, err := http.DefaultClient.Do(request)
	if err != nil {
		// Logged through slog directly, not DXLog: a failed alert must not
		// raise another alert. The URL holds the bot token and is left out.
		slog.Warn("TELEGRAM_ALERT_NOT_SENT", slog.String("chat_id", chatID), slog.String("error", redactTelegramError(err)))
		return
	}
	defer func() { _ = response.Body.Close() }()
	_, _ = io.Copy(io.Discard, io.LimitReader(response.Body, 64<<10))
	if response.StatusCode < 200 || response.StatusCode >= 300 {
		slog.Warn("TELEGRAM_ALERT_REFUSED", slog.String("chat_id", chatID), slog.Int("status_code", response.StatusCode))
	}
}

// redactTelegramError returns the error without the request URL, which
// carries the bot token.
func redactTelegramError(err error) string {
	var urlErr *url.Error
	if errors.As(err, &urlErr) {
		return urlErr.Op + " telegram sendMessage: " + urlErr.Err.Error()
	}
	return err.Error()
}
