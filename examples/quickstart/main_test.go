package main

import (
	"math"
	"slices"
	"testing"

	"github.com/stremovskyy/relay"
)

func TestSumOfSquares(t *testing.T) {
	for _, tc := range []struct {
		input, squares []int64
		total          int64
	}{
		{[]int64{3, 4}, []int64{9, 16}, 25},
		{[]int64{-5, 0}, []int64{25, 0}, 25},
		{[]int64{7, 7}, []int64{49, 49}, 98},
	} {
		var values []int64

		for _, n := range tc.input {
			value, err := square(relay.Call{}, n)
			if err != nil {
				t.Fatal(err)
			}

			values = append(values, value)
		}

		result, err := sum(relay.Call{}, values)

		if err != nil || result.Total != tc.total || !slices.Equal(result.Squares, tc.squares) {
			t.Fatalf("input %v: %+v, %v", tc.input, result, err)
		}
	}
}

func TestSumRejectsOverflow(t *testing.T) {
	const largest = math.MaxInt32 * math.MaxInt32

	if _, err := sum(relay.Call{}, []int64{largest, largest, largest}); err == nil {
		t.Fatal("accepted an overflowing sum")
	}
}

func TestSquareRejectsUnsafeInputs(t *testing.T) {
	for _, n := range []int64{math.MinInt64, -1 << 31, 1 << 31, math.MaxInt64} {
		if _, err := square(relay.Call{}, n); err == nil {
			t.Fatalf("accepted %d", n)
		}
	}
}
