// Package contracts defines the result shared by the workers and client.
package contracts

type Result struct {
	Squares []int64 `json:"squares"`
	Total   int64   `json:"total"`
}
