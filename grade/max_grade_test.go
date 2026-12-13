/*
 * Copyright (c) 2026 Brandon Miller-Mumford.
 * Licensed under the MIT License; see LICENSE.
 */
package grade

import (
	"testing"

	"github.com/ORBTR/aether"
)

// TestMaxSupportedGrade: an endpoint-independent mapping supports grade A
// whatever the filtering, a destination-dependent mapping grade B, and an
// unknown mapping grade C.
func TestMaxSupportedGrade(t *testing.T) {
	cases := []struct {
		b    aether.NATBehaviour
		want Grade
	}{
		{aether.NATBehaviour{Mapping: aether.MappingEndpointIndependent, Filtering: aether.FilteringEndpointIndependent}, GradeA},
		{aether.NATBehaviour{Mapping: aether.MappingEndpointIndependent, Filtering: aether.FilteringAddressPortDependent}, GradeA},
		{aether.NATBehaviour{Mapping: aether.MappingAddressDependent}, GradeB},
		{aether.NATBehaviour{Mapping: aether.MappingAddressPortDependent, Filtering: aether.FilteringAddressPortDependent}, GradeB},
		{aether.NATBehaviour{}, GradeC},
	}
	for _, c := range cases {
		if got := MaxSupportedGrade(c.b); got != c.want {
			t.Errorf("MaxSupportedGrade(%s) = %v, want %v", c.b, got, c.want)
		}
	}
}
