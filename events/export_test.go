package events

// SetConverter makes f the Converter of every run and returns the function that restores the previous one.
func SetConverter(f Converter) (restore func()) {
	prev := convert
	convert = f
	return func() { convert = prev }
}

// The costs Size adds to a body's JSON length.
const (
	RecordCost = recordCost
	ValueCost  = valueCost
)
