package conncheck

import (
	"errors"
	"fmt"
	"net/url"
	"strings"
)

// ErrMongoURIOption is wrapped by every ValidateMongoURI refusal.
var ErrMongoURIOption = errors.New("uri: option not allowed")

// ValidateMongoURI refuses MongoDB URI options that make the server use its own credentials, files or
// network routes instead of what the caller typed. It is for URIs that arrive from the Web API or console
// (connection tests, saved connections, the pipeline wizard): with authMechanism=MONGODB-OIDC / MONGODB-AWS /
// GSSAPI / MONGODB-X509 or authMechanismProperties the driver reads the host's cloud identity token, AWS
// credentials, Kerberos ticket or a client certificate and presents it to whatever host the URI names;
// *File options read files of this host; proxy* options route the connection. Only SCRAM-SHA-1,
// SCRAM-SHA-256 or no authMechanism is accepted. Option names are matched case-insensitively, the way the
// driver parses them. Errors name the option, never the URI (it holds the password).
func ValidateMongoURI(uri string) error {
	rest := strings.TrimSpace(uri)
	switch {
	case strings.HasPrefix(rest, "mongodb+srv://"):
		rest = rest[len("mongodb+srv://"):]
	case strings.HasPrefix(rest, "mongodb://"):
		rest = rest[len("mongodb://"):]
	default:
		return errors.New("uri: must start with mongodb:// or mongodb+srv://")
	}
	// Same split as the driver: user info ends at the first '@'; the options follow the first '?'.
	if i := strings.Index(rest, "@"); i >= 0 {
		rest = rest[i+1:]
	}
	i := strings.Index(rest, "?")
	if i < 0 {
		return nil
	}
	for _, pair := range strings.FieldsFunc(rest[i+1:], func(r rune) bool { return r == '&' || r == ';' }) {
		rawKey, rawVal, _ := strings.Cut(pair, "=")
		key, err := url.QueryUnescape(rawKey)
		if err != nil {
			return errors.New("uri: invalid option name")
		}
		val, err := url.QueryUnescape(rawVal)
		if err != nil {
			return errors.New("uri: invalid option value")
		}
		key = strings.ToLower(strings.TrimSpace(key))
		switch {
		case key == "authmechanism":
			switch strings.ToUpper(strings.TrimSpace(val)) {
			case "", "SCRAM-SHA-1", "SCRAM-SHA-256":
			default:
				return fmt.Errorf("%w: authMechanism %q (only SCRAM-SHA-1 or SCRAM-SHA-256; configure other mechanisms in the strand configuration file)", ErrMongoURIOption, val)
			}
		case key == "authmechanismproperties":
			return fmt.Errorf("%w: authMechanismProperties", ErrMongoURIOption)
		case strings.HasSuffix(key, "file"):
			return fmt.Errorf("%w: %s (files of the Strand host cannot be referenced from the Web)", ErrMongoURIOption, key)
		case strings.HasPrefix(key, "proxy"):
			return fmt.Errorf("%w: %s", ErrMongoURIOption, key)
		}
	}
	return nil
}
