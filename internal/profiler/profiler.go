package profiler

import (
	"log"
	"net/http"
	_ "net/http/pprof"
)

func Start() {

	go func() {

		log.Println(
			http.ListenAndServe(
				"localhost:6060",
				nil,
			),
		)
	}()
}
