// Package version reports the module version from the build information.
package version

import "runtime/debug"

const module = "github.com/gabrosys/pgotlp"

// Version is the module version, or "(devel)" when the build information has none.
var Version = read()

func read() string {
	info, ok := debug.ReadBuildInfo()
	if !ok {
		return "(devel)"
	}
	if info.Main.Path == module && info.Main.Version != "" {
		return info.Main.Version
	}
	for _, dep := range info.Deps {
		if dep.Path == module && dep.Version != "" {
			return dep.Version
		}
	}
	return "(devel)"
}
