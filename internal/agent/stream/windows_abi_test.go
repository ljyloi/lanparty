//go:build windows

package stream

import (
	"testing"
	"unsafe"
)

func TestWindowsCOMStructABILayouts(t *testing.T) {
	if got := unsafe.Sizeof(audioClientActivationParams{}); got != 12 {
		t.Fatalf("sizeof(audioClientActivationParams) = %d, want 12", got)
	}
	if got := unsafe.Offsetof(propVariantBlob{}.CbSize); got != 8 {
		t.Fatalf("offsetof(propVariantBlob.CbSize) = %d, want 8", got)
	}
	if got := unsafe.Offsetof(propVariantBlob{}.PBlobData); got != 16 {
		t.Fatalf("offsetof(propVariantBlob.PBlobData) = %d, want 16", got)
	}
	if got := unsafe.Offsetof(dxgiOutputDesc{}.DesktopCoordinates); got != 64 {
		t.Fatalf("offsetof(dxgiOutputDesc.DesktopCoordinates) = %d, want 64", got)
	}
	if got := unsafe.Offsetof(dxgiOutputDesc{}.Monitor); got != 88 {
		t.Fatalf("offsetof(dxgiOutputDesc.Monitor) = %d, want 88", got)
	}
	if waveFormatExtensibleSubFormatOffset != 24 {
		t.Fatalf("waveFormatExtensibleSubFormatOffset = %d, want 24", waveFormatExtensibleSubFormatOffset)
	}
}

func TestWindowsListCaptureTargetsIdempotentNoCallbackLeak(t *testing.T) {
	for i := 0; i < 5; i++ {
		targets := ListCaptureTargets()
		foundSynth := false
		for _, tgt := range targets {
			if tgt.ID == "synthetic" {
				foundSynth = true
			}
		}
		if !foundSynth {
			t.Fatalf("iteration %d: expected synthetic fallback target in ListCaptureTargets()", i)
		}
	}
}
