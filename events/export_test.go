package events

import "weak"

// SetConverter makes f the Converter of every run and returns the function that restores the previous one.
func SetConverter(f Converter) (restore func()) {
	prev := convert
	convert = f
	return func() { convert = prev }
}

// Remembered returns how many queued rows w remembers.
func Remembered(w *Windows) int {
	w.mu.Lock()
	defer w.mu.Unlock()
	return len(w.queued)
}

// WindowAlive returns whether the window w holds for k now is still in memory.
func WindowAlive(w *Windows, k Key) func() bool {
	p := weak.Make(w.states[k])
	return func() bool { return p.Value() != nil }
}

// The costs Size adds to a body's JSON length.
const (
	RecordCost = recordCost
	ValueCost  = valueCost
)
