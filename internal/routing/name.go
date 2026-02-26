// Package routing maps validated Relay identities to broker names.
package routing

import "strconv"

// Name prefixes the namespace length so either identifier can contain dots.
func Name(namespace, service string) string {
	return "relay." + strconv.Itoa(len(namespace)) + "." + namespace + "." + service
}
