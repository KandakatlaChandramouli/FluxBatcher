package telemetry

import (
	"fmt"
	"time"

	"github.com/KandakatlaChandramouli/fluxbatcher/internal/batcher"
)

func StartShardReporter(
	dispatcher *batcher.Dispatcher,
) {

	ticker := time.NewTicker(1 * time.Second)

	go func() {

		for range ticker.C {

			fmt.Println()
			fmt.Println("========== LIVE SHARDS ==========")

			for i := 0; i < dispatcher.NumShards(); i++ {

				queueLen, dropped := dispatcher.ShardStats(i)

				fmt.Printf(
					"shard=%d queue=%d dropped=%d\n",
					i,
					queueLen,
					dropped,
				)
			}
		}
	}()
}
