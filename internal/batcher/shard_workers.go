package batcher

func StartShardWorkers(
	dispatcher *Dispatcher,
	cfg Config,
	done <-chan struct{},
	onFlush func(int, uint32),
) []*Worker {

	workers := make([]*Worker, len(dispatcher.shards))

	for i := range dispatcher.shards {

		w := NewWorker(
			dispatcher.shards[i].Chan(),
			done,
			cfg,
			onFlush,
		)

		workers[i] = w

		go w.Run()
	}

	return workers
}
