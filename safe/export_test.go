package safe

// Sites returns how many sites have a logged panic on record.
func Sites() int {
	mu.Lock()
	defer mu.Unlock()
	return len(last)
}
