package monitoring

import (
	"fmt"
	"os/exec"
	"strings"
)

// DetectGroups resolves which framework modules a package imports (transitively)
// by running `go list -deps` and mapping each golphin import path to its
// MetricGroup. It is the Go equivalent of the Koffee Gradle plugin's
// DEPENDENCIES_MAP: only the modules actually used by the binary are reported.
func DetectGroups(pkgPath string) ([]MetricGroup, error) {
	out, err := exec.Command("go", "list", "-deps", pkgPath).Output()
	if err != nil {
		if exitErr, ok := err.(*exec.ExitError); ok {
			return nil, fmt.Errorf("go list -deps %s: %w\n%s", pkgPath, err, exitErr.Stderr)
		}
		return nil, fmt.Errorf("go list -deps %s: %w", pkgPath, err)
	}

	seen := make(map[string]bool)
	var groups []MetricGroup
	for _, line := range strings.Split(string(out), "\n") {
		importPath := strings.TrimSpace(line)
		if importPath == "" {
			continue
		}
		g, ok := GroupForPackage(importPath)
		if !ok || seen[g.ID] {
			continue
		}
		seen[g.ID] = true
		groups = append(groups, g)
	}
	return groups, nil
}
