// Package routing maps validated Relay identities to broker names.
package routing

import (
	"regexp"
	"strconv"
)

var identifier = regexp.MustCompile(`^[A-Za-z][A-Za-z0-9_.-]{0,63}$`)

// ValidIdentifier checks the shared Relay naming rules before routing or binding.
func ValidIdentifier(name string) bool { return identifier.MatchString(name) }

// Name prefixes the namespace length so either identifier can contain dots.
func Name(namespace, service string) string {
	return "relay." + strconv.Itoa(len(namespace)) + "." + namespace + "." + service
}
