package nightwatch

import (
	"runtime/debug"
	"strconv"
	"strings"
	"sync"
)

// Version is the laravel/nightwatch release this package follows. The agent
// sends it in its User-Agent, as NightwatchAgent/<version>.
const Version = "1.30.7"

// laravelVersion fills the laravel_version field with the version of
// Laravel for Go the application is built with, such as 0.2.0.
var laravelVersion = sync.OnceValue(func() string {
	info, ok := debug.ReadBuildInfo()
	if !ok {
		return ""
	}
	for _, dep := range info.Deps {
		if dep.Path == "go.laravel.com" {
			if dep.Replace != nil && dep.Replace.Version != "" {
				return strings.TrimPrefix(dep.Replace.Version, "v")
			}

			return strings.TrimPrefix(dep.Version, "v")
		}
	}

	return ""
})

func itoa(n int) string {
	return strconv.Itoa(n)
}
