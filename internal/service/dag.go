package service

import (
	"fmt"
	"strings"
)

// CycleError is returned by DetectCycle when a dependency cycle is found.
// Path contains the cycle from the repeated node back to itself,
// e.g., ["A", "B", "C", "A"] for the cycle A -> B -> C -> A.
type CycleError struct {
	Path []string
}

// Error returns a human-readable cycle description per CONTEXT.md locked decision:
// "Cycle detected: A -> B -> C -> A".
func (e *CycleError) Error() string {
	return fmt.Sprintf("Cycle detected: %s", strings.Join(e.Path, " -> "))
}

// DetectCycle checks for cycles in a directed graph after adding proposed edges.
// It takes the current dependency graph (map of nodeID -> list of nodes it depends on),
// a new node ID, and the edges (dependencies) that the new node would have.
// Returns nil if no cycle, or *CycleError with the cycle path if a cycle is found.
//
// The algorithm uses DFS with white-grey-black coloring:
//   - white: not yet visited
//   - grey: in current DFS path (back edge to grey = cycle)
//   - black: fully explored, no cycle through this node
func DetectCycle(graph map[string][]string, newNodeID string, newEdges []string) error {
	// Clone the graph to avoid mutating caller's map.
	g := make(map[string][]string, len(graph)+1)
	for k, v := range graph {
		edges := make([]string, len(v))
		copy(edges, v)
		g[k] = edges
	}

	// Add proposed edges for the new node.
	g[newNodeID] = newEdges

	// Ensure all referenced nodes exist in the graph (may have no outgoing edges).
	for _, edge := range newEdges {
		if _, ok := g[edge]; !ok {
			g[edge] = nil
		}
	}
	// Also ensure all existing edge targets are in the graph.
	for _, edges := range g {
		for _, target := range edges {
			if _, ok := g[target]; !ok {
				g[target] = nil
			}
		}
	}

	const (
		white = 0 // not visited
		grey  = 1 // in current DFS path
		black = 2 // fully explored
	)

	color := make(map[string]int, len(g))
	for node := range g {
		color[node] = white
	}

	// path tracks the current DFS traversal path for cycle extraction.
	var path []string

	var dfs func(node string) *CycleError
	dfs = func(node string) *CycleError {
		color[node] = grey
		path = append(path, node)

		for _, neighbor := range g[node] {
			if color[neighbor] == grey {
				// Found a back edge -- extract the cycle path.
				// Find where the neighbor first appears in the current path.
				cycleStart := -1
				for i, n := range path {
					if n == neighbor {
						cycleStart = i
						break
					}
				}
				// Build cycle: from cycleStart to end of path, plus the neighbor again to close.
				cyclePath := make([]string, len(path[cycleStart:]))
				copy(cyclePath, path[cycleStart:])
				cyclePath = append(cyclePath, neighbor)
				return &CycleError{Path: cyclePath}
			}
			if color[neighbor] == white {
				if cycleErr := dfs(neighbor); cycleErr != nil {
					return cycleErr
				}
			}
			// black nodes are already fully explored; skip them.
		}

		path = path[:len(path)-1]
		color[node] = black
		return nil
	}

	// Run DFS from every unvisited node to catch all components.
	// Use a sorted order for deterministic results by iterating in a stable way.
	// Since map iteration is non-deterministic, collect keys first.
	nodes := make([]string, 0, len(g))
	for node := range g {
		nodes = append(nodes, node)
	}
	// Sort for deterministic test results.
	sortStrings(nodes)

	for _, node := range nodes {
		if color[node] == white {
			if cycleErr := dfs(node); cycleErr != nil {
				return cycleErr
			}
		}
	}

	return nil
}

// sortStrings sorts a slice of strings in ascending order.
// Inline implementation to avoid importing sort package for a trivial operation.
func sortStrings(s []string) {
	for i := 1; i < len(s); i++ {
		for j := i; j > 0 && s[j] < s[j-1]; j-- {
			s[j], s[j-1] = s[j-1], s[j]
		}
	}
}
