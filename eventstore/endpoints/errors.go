package endpoints

import "fmt"

func errRequired(name string) error {
	return fmt.Errorf("endpoints: %s is required", name)
}
