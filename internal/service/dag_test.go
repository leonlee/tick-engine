package service

import (
	"errors"
	"testing"
)

func TestDetectCycle(t *testing.T) {
	tests := []struct {
		name      string
		graph     map[string][]string
		newNodeID string
		newEdges  []string
		wantErr   bool
		wantPath  []string // expected cycle path if wantErr is true
	}{
		{
			name:      "no cycle, empty graph",
			graph:     map[string][]string{},
			newNodeID: "A",
			newEdges:  nil,
			wantErr:   false,
		},
		{
			name: "no cycle, linear chain",
			graph: map[string][]string{
				"A": {"B"},
			},
			newNodeID: "C",
			newEdges:  []string{"A"},
			wantErr:   false,
		},
		{
			name: "direct cycle",
			graph: map[string][]string{
				"A": {"B"},
			},
			newNodeID: "B",
			newEdges:  []string{"A"},
			wantErr:   true,
			wantPath:  []string{"A", "B", "A"},
		},
		{
			name: "transitive cycle",
			graph: map[string][]string{
				"A": {"B"},
				"B": {"C"},
			},
			newNodeID: "C",
			newEdges:  []string{"A"},
			wantErr:   true,
			wantPath:  []string{"A", "B", "C", "A"},
		},
		{
			name:      "self-loop",
			graph:     map[string][]string{},
			newNodeID: "A",
			newEdges:  []string{"A"},
			wantErr:   true,
			wantPath:  []string{"A", "A"},
		},
		{
			name: "diamond, no cycle",
			graph: map[string][]string{
				"A": {"B", "C"},
				"B": {"D"},
				"C": {"D"},
			},
			newNodeID: "E",
			newEdges:  []string{"D"},
			wantErr:   false,
		},
		{
			name: "cycle in existing graph, unrelated to new node",
			graph: map[string][]string{
				"X": {"Y"},
				"Y": {"X"},
			},
			newNodeID: "A",
			newEdges:  []string{"B"},
			wantErr:   true,
		},
		{
			name: "multiple new edges, one creates cycle",
			graph: map[string][]string{
				"A": {"B"},
				"B": {"C"},
			},
			newNodeID: "C",
			newEdges:  []string{"A", "B"},
			wantErr:   true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := DetectCycle(tt.graph, tt.newNodeID, tt.newEdges)

			if tt.wantErr {
				if err == nil {
					t.Fatalf("expected CycleError, got nil")
				}
				var cycleErr *CycleError
				if !errors.As(err, &cycleErr) {
					t.Fatalf("expected *CycleError, got %T: %v", err, err)
				}
				if len(cycleErr.Path) < 2 {
					t.Fatalf("expected cycle path with at least 2 elements, got %v", cycleErr.Path)
				}
				// Verify the path forms a cycle (first element == last element)
				if cycleErr.Path[0] != cycleErr.Path[len(cycleErr.Path)-1] {
					t.Errorf("cycle path should start and end with same node, got %v", cycleErr.Path)
				}
				// If specific path expected, verify it
				if tt.wantPath != nil {
					if len(cycleErr.Path) != len(tt.wantPath) {
						t.Errorf("expected path length %d, got %d: %v", len(tt.wantPath), len(cycleErr.Path), cycleErr.Path)
					} else {
						for i, node := range tt.wantPath {
							if cycleErr.Path[i] != node {
								t.Errorf("path[%d] = %q, want %q (full path: %v)", i, cycleErr.Path[i], node, cycleErr.Path)
							}
						}
					}
				}
			} else {
				if err != nil {
					t.Fatalf("expected nil error, got: %v", err)
				}
			}
		})
	}
}

func TestCycleError_Error(t *testing.T) {
	err := &CycleError{Path: []string{"A", "B", "C", "A"}}
	want := "Cycle detected: A -> B -> C -> A"
	if got := err.Error(); got != want {
		t.Errorf("CycleError.Error() = %q, want %q", got, want)
	}
}
