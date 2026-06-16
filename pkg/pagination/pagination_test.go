package pagination

import "testing"

func TestNormalize(t *testing.T) {
	tests := []struct {
		name                 string
		limit, offset        int
		wantLimit, wantOffset int
	}{
		{"defaults on zero", 0, 0, DefaultLimit, 0},
		{"negative limit", -5, 0, DefaultLimit, 0},
		{"over max clamped", 1000, 0, MaxLimit, 0},
		{"negative offset", 10, -3, 10, 0},
		{"within bounds", 50, 20, 50, 20},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := Normalize(tt.limit, tt.offset)
			if got.Limit != tt.wantLimit || got.Offset != tt.wantOffset {
				t.Fatalf("Normalize(%d,%d) = %+v, want {%d %d}",
					tt.limit, tt.offset, got, tt.wantLimit, tt.wantOffset)
			}
		})
	}
}
