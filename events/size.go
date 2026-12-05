package events

import (
	"slices"

	"go.opentelemetry.io/otel/attribute"
)

// Costs added to the body's JSON length, which cover the memory a queued record holds.
const (
	recordCost = 832 // the record, in its slot of the queue
	valueCost  = 96  // the slot of each map entry and list element, and its allocation's rounding
)

// sizeClasses are the allocator's size classes, from SizeClassToSize in Go 1.27.4's internal/runtime/gc/sizeclasses.go.
var sizeClasses = []int{
	8, 16, 24, 32, 48, 64, 80, 96, 112, 128, 144, 160, 176, 192, 208, 224, 240, 256, 288, 320, 352, 384, 416, 448,
	480, 512, 576, 640, 704, 768, 896, 1024, 1152, 1280, 1408, 1536, 1792, 2048, 2304, 2688, 3072, 3200, 3456, 4096,
	4864, 5376, 6144, 6528, 6784, 6912, 8192, 9472, 9728, 10240, 10880, 12288, 13568, 14336, 16384, 18432, 19072,
	20480, 21760, 24576, 27264, 28672, 32768,
}

// pageSize is the allocator's page; it rounds up an allocation larger than the largest size class.
const pageSize = 8192

// allocated is the memory the allocator gives n bytes without pointers.
func allocated(n int) int {
	if n == 0 {
		return 0
	}
	if i, _ := slices.BinarySearch(sizeClasses, n); i < len(sizeClasses) {
		return sizeClasses[i]
	}
	return (n + pageSize - 1) / pageSize * pageSize
}

// Size is the size of a record whose body is body: its JSON length plus overhead(body).
func Size(body attribute.Value) (int, error) {
	n, err := jsonSize(body)
	if err != nil {
		return 0, err
	}
	return n + overhead(body), nil
}

// overhead is the memory a record whose body is body holds beyond the body's JSON length: recordCost, valueCost
// for each map entry and list element, nested included, and the rounding of each text and bytes value and each
// nested map key.
func overhead(body attribute.Value) int {
	return recordCost + values(body, false)
}

// values is valueCost for each map entry and list element of v, nested included, plus the rounding of each text
// and bytes value and, when v is nested, of each map key: the body's own keys are column names, which records share.
func values(v attribute.Value, nested bool) int {
	n := 0
	if t := v.Type(); t == attribute.MAP {
		for _, kv := range v.AsMap() {
			n += valueCost + values(kv.Value, true)
			if nested {
				n += allocated(len(kv.Key)) - len(kv.Key)
			}
		}
	} else if t == attribute.SLICE {
		for _, e := range v.AsSlice() {
			n += valueCost + values(e, true)
		}
	} else if t == attribute.STRING || t == attribute.BYTESLICE {
		// AsString holds the bytes of a BYTESLICE too, without the copy AsByteSlice makes.
		l := len(v.AsString())
		n += allocated(l) - l
	}
	return n
}
