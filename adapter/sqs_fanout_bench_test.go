package adapter

import (
	"fmt"
	"testing"
)

func BenchmarkSQSReceiveFanout(b *testing.B) {
	for _, queues := range []int{1, 64, 1024} {
		b.Run(fmt.Sprintf("queues=%d", queues), func(b *testing.B) {
			var s SQSServer
			names := make([]string, queues)
			for i := range names {
				names[i] = fmt.Sprintf("q%d", i)
				s.nextReceiveFanoutStart(names[i], 4)
			}
			b.ReportAllocs()
			b.ResetTimer()
			b.RunParallel(func(pb *testing.PB) {
				i := 0
				for pb.Next() {
					s.nextReceiveFanoutStart(names[i], 4)
					i = (i + 1) % queues
				}
			})
		})
	}
}
