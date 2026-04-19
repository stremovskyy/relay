package memory

import (
	"context"
	"strconv"
	"testing"

	"github.com/stremovskyy/relay/store"
)

func BenchmarkDueQueue(b *testing.B) {
	for _, work := range []int{8, 10000} {
		b.Run(strconv.Itoa(work), func(b *testing.B) {
			s := New()
			ctx := context.Background()

			for i := 0; i < 10000; i++ {
				k := store.Key{Namespace: "bench", Service: "worker", Tenant: "one", Run: strconv.Itoa(i)}
				err := s.Update(ctx, k, func(tx store.Transaction) error {
					tx.Record().WakeAt = store.Idle

					if i < work {
						tx.Record().WakeAt = int64(i)
					}

					return nil
				})
				if err != nil {
					b.Fatal(err)
				}
			}

			b.ReportAllocs()
			b.ResetTimer()

			for i := 0; i < b.N; i++ {
				keys, err := s.Due(ctx, "bench", "worker", 32)

				if err != nil || len(keys) != min(work, 32) || keys[0].Run != "0" {
					b.Fatal(err, len(keys))
				}
			}
		})
	}
}
