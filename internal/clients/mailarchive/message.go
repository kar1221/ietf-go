package mailarchive

import (
	"bytes"
	"errors"
	"fmt"
	"net/mail"
	"net/url"
	"regexp"
	"strings"
	"time"

	"github.com/jhillyerd/enmime/v2"
)

type MailMessage struct {
	Hash       *string
	MessageID  *string
	Subject    string
	From       mail.Address
	To         []mail.Address
	Cc         []mail.Address
	Content    string
	Date       *time.Time
	InReplyTo  *string
	References []string
}

var referenceRegex = regexp.MustCompile(`<[^>]*>`)

// ParseMessage will parse the raw bytes of the mail and return a parsed MailMessage struct
//
// Argument hash is optional, if not provided, it will infer its own from the Archived-At
// header,
//
// which is likely not you want if you want to keep messages hashes identical to
// the date index website.
//
// So provide one if you're fetching hash from the date index website.
func ParseMessage(raw []byte, hash string) (MailMessage, error) {
	env, err := enmime.ReadEnvelope(bytes.NewReader(raw))
	if err != nil {
		return MailMessage{}, fmt.Errorf("mailarchive: parse message: read envelope: %w", err)
	}

	from, err := addressList(env, "From")
	if err != nil || len(from) == 0 || from[0].Address == "" {
		return MailMessage{}, fmt.Errorf("mailarchive: parse message: missing 'From' address (%q)", env.GetHeader("Subject"))
	}

	to, err := addressList(env, "To")
	if err != nil {
		return MailMessage{}, err
	}

	cc, err := addressList(env, "Cc")
	if err != nil {
		return MailMessage{}, err
	}

	content := env.Text
	if content == "" {
		content = env.HTML
	}

	msg := MailMessage{
		Subject:    env.GetHeader("Subject"),
		From:       from[0],
		To:         to,
		Cc:         cc,
		Content:    content,
		Date:       parseDate(env),
		MessageID:  trimToPointer(env.GetHeader("Message-Id")),
		InReplyTo:  trimToPointer(env.GetHeader("In-Reply-To")),
		References: referenceRegex.FindAllString(env.GetHeader("References"), -1),
	}

	if hash != "" {
		msg.Hash = &hash
	} else if archived := env.GetHeader("Archived-At"); archived != "" {
		if h := archivedAtHash(archived); h != "" {
			msg.Hash = &h
		}
	}

	return msg, nil
}

func addressList(env *enmime.Envelope, key string) ([]mail.Address, error) {
	list, err := env.AddressList(key)
	if err != nil {
		// "From" is mandatory, other isn't
		if errors.Is(err, mail.ErrHeaderNotPresent) || key != "From" {
			return []mail.Address{}, nil
		}

		return nil, fmt.Errorf("mailarchive: %s: %w", key, err)
	}

	out := make([]mail.Address, 0, len(list))

	for _, addr := range list {
		if addr == nil || addr.Address == "" {
			continue
		}

		copied := *addr
		copied.Address = strings.ToLower(copied.Address)
		out = append(out, copied)
	}

	return out, nil
}

func parseDate(env *enmime.Envelope) *time.Time {
	time, err := env.Date()
	if err != nil {
		return nil
	}

	return &time
}

func trimToPointer(s string) *string {
	s = strings.TrimSpace(s)
	if s == "" {
		return nil
	}

	return &s
}

func archivedAtHash(value string) string {
	value = strings.TrimSpace(value)
	value = strings.Trim(value, "<>")

	value = strings.Join(strings.Fields(value), "")

	u, err := url.Parse(value)
	if err != nil {
		return ""
	}

	parts := strings.Split(strings.Trim(u.Path, "/"), "/")
	if len(parts) == 0 {
		return ""
	}

	return parts[len(parts)-1]
}
