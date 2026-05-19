package engine

import "sync"

type MatrixContainer struct {
	Rows    [][]uint32
	backing [][]uint32
}

var matrixPool = sync.Pool{
	New: func() any {
		return &MatrixContainer{}
	},
}

func AcquireMatrix(size int) *MatrixContainer {

	mc := matrixPool.Get().(*MatrixContainer)

	if cap(mc.backing) < size {
		mc.backing = make([][]uint32, size)
	}

	mc.backing = mc.backing[:size]
	mc.Rows = mc.backing

	return mc
}

func ReleaseMatrix(mc *MatrixContainer) {

	for i := range mc.Rows {
		mc.Rows[i] = nil
	}

	mc.Rows = mc.backing[:0]

	matrixPool.Put(mc)
}
