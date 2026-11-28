package db

import "testing"

func TestPublicationPhysicalScopeRelations(t *testing.T) {
	for _, test := range []struct {
		name                    string
		aRoot, bRoot            string
		a, b                    []string
		overlap, aOwnsB, bOwnsA bool
	}{
		{name: "nested whole roots", aRoot: "/repo", bRoot: "/repo/sub", overlap: true, aOwnsB: true},
		{name: "same physical file different roots", aRoot: "/repo", a: []string{"sub/a"}, bRoot: "/repo/sub", b: []string{"a"}, overlap: true, aOwnsB: true, bOwnsA: true},
		{name: "nonmatching nested files", aRoot: "/repo", a: []string{"other"}, bRoot: "/repo/sub", b: []string{"a"}},
		{name: "whole child excludes parent sibling file", aRoot: "/repo/sub", bRoot: "/repo", b: []string{"other"}},
		{name: "whole child contains parent scoped file", aRoot: "/repo/sub", bRoot: "/repo", b: []string{"sub/a"}, overlap: true, aOwnsB: true},
		{name: "sibling string prefix is not containment", aRoot: "/repo", bRoot: "/repository"},
		{name: "filesystem root", aRoot: "/", bRoot: "/repo/sub", overlap: true, aOwnsB: true},
		{name: "foreign does not alias local", aRoot: "weft-origin://edge/repo", a: []string{"a"}, bRoot: "/repo", b: []string{"a"}},
		{name: "foreign hosts stay distinct", aRoot: "weft-origin://edge-one/repo", bRoot: "weft-origin://edge-two/repo"},
		{name: "foreign descendant", aRoot: "weft-origin://edge/repo", bRoot: "weft-origin://edge/repo/sub", b: []string{"a"}, overlap: true, aOwnsB: true},
		{name: "finite owner permits only contained files", aRoot: "/repo", a: []string{"sub/a", "sub/b"}, bRoot: "/repo/sub", b: []string{"a"}, overlap: true, aOwnsB: true},
		{name: "unknown root cannot prove absence or ownership", aRoot: "/repo", bRoot: "", overlap: true},
	} {
		t.Run(test.name, func(t *testing.T) {
			if got := publicationPhysicalScopeOverlaps(test.aRoot, test.a, test.bRoot, test.b); got != test.overlap {
				t.Fatalf("overlap = %v, want %v", got, test.overlap)
			}
			if got := publicationPhysicalScopeOverlaps(test.bRoot, test.b, test.aRoot, test.a); got != test.overlap {
				t.Fatalf("reverse overlap = %v, want %v", got, test.overlap)
			}
			if got := publicationPhysicalScopeContains(test.aRoot, test.a, test.bRoot, test.b); got != test.aOwnsB {
				t.Fatalf("first scope owns second = %v, want %v", got, test.aOwnsB)
			}
			if got := publicationPhysicalScopeContains(test.bRoot, test.b, test.aRoot, test.a); got != test.bOwnsA {
				t.Fatalf("second scope owns first = %v, want %v", got, test.bOwnsA)
			}
		})
	}
}
