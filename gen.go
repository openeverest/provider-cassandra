// Package providercassandra contains the //go:generate directive
// for generating the Provider CR spec for the Helm chart.
package providercassandra

//go:generate go tool provider-sdk generate
//go:generate go run ./hack/reference-docs
