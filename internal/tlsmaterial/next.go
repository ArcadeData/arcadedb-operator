/*
Copyright 2026 Arcade Data Ltd.

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

package tlsmaterial

import (
	"crypto/x509"
	"slices"
	"time"
)

// Next is the material the members may move to in one roll, during which members on inUse and on
// next must accept each other. done: nothing to do. The source must have passed Check.
//
// A new CA takes two rolls: first every member trusts both CAs, then every member gets the new
// certificate. The old CA stays until the next renewal.
func Next(inUse, source *Material, now time.Time) (next *Material, done bool) {
	// The whole chain: the members also send the intermediates, which can be renewed without the leaf.
	if slices.EqualFunc(inUse.Chain, source.Chain, (*x509.Certificate).Equal) &&
		len(union(inUse.CAs, source.CAs)) == len(inUse.CAs) {
		return nil, true
	}
	sourceTrusted := source.trustedBy(inUse.CAs, now, x509.ExtKeyUsageAny)
	// An expired certificate in use is still one of the same CA.
	if sourceTrusted && inUse.trustedByIgnoringTime(source.CAs) {
		return source, false
	}
	leaf := inUse
	if sourceTrusted {
		leaf = source
	}
	return &Material{
		Chain: slices.Clone(leaf.Chain),
		Key:   leaf.Key,
		CAs:   union(inUse.CAs, source.CAs),
	}, false
}
