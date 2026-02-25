package wsconn

import (
	"testing"
)

func TestMatchesTags(t *testing.T) {
	tests := []struct {
		name     string
		tags     []string
		required []string
		want     bool
	}{
		{
			name:     "empty required matches any",
			tags:     []string{"gpu", "region-us"},
			required: nil,
			want:     true,
		},
		{
			name:     "empty required empty tags",
			tags:     nil,
			required: nil,
			want:     true,
		},
		{
			name:     "exact match single",
			tags:     []string{"gpu"},
			required: []string{"gpu"},
			want:     true,
		},
		{
			name:     "exact match multiple",
			tags:     []string{"gpu", "region-us"},
			required: []string{"gpu", "region-us"},
			want:     true,
		},
		{
			name:     "superset matches",
			tags:     []string{"gpu", "region-us", "fast"},
			required: []string{"gpu"},
			want:     true,
		},
		{
			name:     "missing required tag",
			tags:     []string{"gpu"},
			required: []string{"cpu"},
			want:     false,
		},
		{
			name:     "partial match fails",
			tags:     []string{"gpu"},
			required: []string{"gpu", "cpu"},
			want:     false,
		},
		{
			name:     "no tags with required fails",
			tags:     nil,
			required: []string{"gpu"},
			want:     false,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ec := &ExecutorConn{tags: tt.tags}
			got := ec.matchesTags(tt.required)
			if got != tt.want {
				t.Errorf("matchesTags(%v) = %v, want %v", tt.required, got, tt.want)
			}
		})
	}
}
