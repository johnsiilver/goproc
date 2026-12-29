//go:build linux && !amd64

package jailsetup

// legacyMetadataCalls are the metadataCalls that only some architectures have. arm64 has none of them.
var legacyMetadataCalls []uint32
