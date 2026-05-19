package engine

const (
	KernelIterations = 128
)

func mix64(v uint64) uint64 {

	v ^= v >> 33
	v *= 0xff51afd7ed558ccd
	v ^= v >> 33
	v *= 0xc4ceb9fe1a85ec53
	v ^= v >> 33

	return v
}

func RunSyntheticInference(
	matrix [][]uint32,
) uint64 {

	var acc uint64

	for iter := 0; iter < KernelIterations; iter++ {

		for i := range matrix {

			row := matrix[i]

			n := len(row)

			for j := 0; j < n; j += 4 {

				if j < n {

					v := uint64(row[j])
					v ^= uint64(iter)

					v = mix64(v)

					acc ^= v

					row[j] = uint32(
						(v*1664525 + 1013904223) & 0xffffffff,
					)
				}

				if j+1 < n {

					v := uint64(row[j+1])
					v ^= uint64(iter)

					v = mix64(v)

					acc ^= v

					row[j+1] = uint32(
						(v*1664525 + 1013904223) & 0xffffffff,
					)
				}

				if j+2 < n {

					v := uint64(row[j+2])
					v ^= uint64(iter)

					v = mix64(v)

					acc ^= v

					row[j+2] = uint32(
						(v*1664525 + 1013904223) & 0xffffffff,
					)
				}

				if j+3 < n {

					v := uint64(row[j+3])
					v ^= uint64(iter)

					v = mix64(v)

					acc ^= v

					row[j+3] = uint32(
						(v*1664525 + 1013904223) & 0xffffffff,
					)
				}
			}
		}
	}

	return acc
}
