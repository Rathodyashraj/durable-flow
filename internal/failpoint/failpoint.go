//go:build !chaos

// Package failpoint marks places where a chaos build may crash the process.
// In normal builds Inject is an empty function the compiler inlines away;
// build with `-tags chaos` and set DF_FAILPOINTS to enable it.
package failpoint

// Enabled reports whether this binary was built with failpoints.
const Enabled = false

// Inject does nothing outside chaos builds.
func Inject(string) {}
