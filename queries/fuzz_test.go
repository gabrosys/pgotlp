package queries_test

import (
	"testing"

	"github.com/gabrosys/pgotlp/queries"
	"github.com/gabrosys/pgotlp/test/fixture"
)

func FuzzParse(f *testing.F) {
	for _, name := range []string{
		"reference-queries-a.yaml",
		"reference-queries-b.yaml",
		"pg-exporter.yaml",
	} {
		f.Add(fixture.Read(f, "testdata", name))
	}

	f.Fuzz(func(t *testing.T, content []byte) {
		parsed, err := queries.Parse(content)
		if err != nil {
			return
		}

		for key, q := range parsed {
			first := queries.Define(key, q, queries.Options{MaxLabelsPerSeries: 32})
			second := queries.Define(key, q, queries.Options{MaxLabelsPerSeries: 32})
			if first.Fingerprint != second.Fingerprint {
				t.Fatalf("fingerprint of %q differs between calls: %s, %s", key, first.Fingerprint, second.Fingerprint)
			}
		}
	})
}
