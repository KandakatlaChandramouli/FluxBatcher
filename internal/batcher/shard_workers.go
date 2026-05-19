package batcher

func StartShardWorkers(
	dispatcher *Dispatcher,
	config Config,
	done <-chan struct{},
	onFlush func(
		batchSize int,
		latencyUs uint32,
	),
) []*Worker {

	workers := make(
		[]*Worker,
		dispatcher.NumShards(),
	)

	for i := 0; i < dispatcher.NumShards(); i++ {

		w := NewWorker(
			dispatcher.shards[i],
			done,
			config,
			onFlush,
		)

		workers[i] = w

		go w.Run()
	}

	return workers
}
