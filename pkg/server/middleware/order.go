package middleware

import (
	"fmt"
	"slices"
	"sort"
	"strings"
)

// ResolveMiddlewareOrder returns the execution order of the given middlewares.
//
// When no middleware declares an order, the declaration order is preserved for
// backward compatibility. When at least one middleware declares an order, every
// middleware must declare a unique positive order, and the chain is sorted by
// that order. Mixing ordered and unordered middlewares, or declaring the same
// order twice, is an error: silently falling back to another order (such as the
// alphabetical order of the middleware names) could change security semantics.
func ResolveMiddlewareOrder(middlewares []string, orders map[string]int) ([]string, error) {
	if len(middlewares) == 0 {
		return slices.Clone(middlewares), nil
	}

	var (
		explicit        int
		unordered       []string
		negativeOrdered []string
	)
	for _, name := range middlewares {
		order, ok := orders[name]
		if !ok {
			return nil, fmt.Errorf("middleware %q does not exist", name)
		}

		switch {
		case order < 0:
			negativeOrdered = append(negativeOrdered, name)
		case order > 0:
			explicit++
		default:
			unordered = append(unordered, name)
		}
	}

	if len(negativeOrdered) > 0 {
		return nil, fmt.Errorf("middleware execution order must be positive, got a negative order for %s", quoteNames(negativeOrdered))
	}

	if explicit == 0 {
		return slices.Clone(middlewares), nil
	}

	if len(unordered) > 0 {
		return nil, fmt.Errorf("middleware execution order must be declared for every middleware in the same chain, missing for %s", quoteNames(unordered))
	}

	seen := make(map[int]string, len(middlewares))
	for _, name := range middlewares {
		order := orders[name]
		if other, ok := seen[order]; ok {
			return nil, fmt.Errorf("middleware execution order conflict: %q and %q both declare order %d", other, name, order)
		}
		seen[order] = name
	}

	ordered := slices.Clone(middlewares)
	sort.SliceStable(ordered, func(i, j int) bool {
		return orders[ordered[i]] < orders[ordered[j]]
	})

	return ordered, nil
}

// MiddlewareOrderPreview describes the impact of replacing one middleware execution order with another.
type MiddlewareOrderPreview struct {
	Added   []string `json:"added,omitempty"`
	Removed []string `json:"removed,omitempty"`
	Moved   []string `json:"moved,omitempty"`
}

// PreviewMiddlewareOrder computes the visible impact of an execution order change.
func PreviewMiddlewareOrder(current, proposed []string) MiddlewareOrderPreview {
	currentPositions := make(map[string]int, len(current))
	for i, name := range current {
		currentPositions[name] = i
	}

	proposedPositions := make(map[string]int, len(proposed))
	for i, name := range proposed {
		proposedPositions[name] = i
	}

	preview := MiddlewareOrderPreview{Added: []string{}, Removed: []string{}, Moved: []string{}}
	for _, name := range proposed {
		if _, ok := currentPositions[name]; !ok {
			preview.Added = append(preview.Added, name)
			continue
		}
		if currentPositions[name] != proposedPositions[name] {
			preview.Moved = append(preview.Moved, name)
		}
	}
	for _, name := range current {
		if _, ok := proposedPositions[name]; !ok {
			preview.Removed = append(preview.Removed, name)
		}
	}

	return preview
}

func quoteNames(names []string) string {
	quoted := make([]string, 0, len(names))
	for _, name := range names {
		quoted = append(quoted, fmt.Sprintf("%q", name))
	}
	return strings.Join(quoted, ", ")
}
