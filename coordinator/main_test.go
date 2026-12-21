package main

import (
	"strings"
	"testing"
	"unicode/utf8"
)

// A worker's failure reason is stored on the job, so it is bounded, and the
// cut must never split a multi-byte character (proto3 strings must be valid
// UTF-8, or marshalling the job fails).
func TestTruncateUTF8(t *testing.T) {
	if got := truncateUTF8("short", 512); got != "short" {
		t.Fatalf("short reason changed: %q", got)
	}

	long := strings.Repeat("a", 600)
	if got := truncateUTF8(long, 512); len(got) != 512 {
		t.Fatalf("ASCII reason cut to %d bytes, want 512", len(got))
	}

	// "é" is 2 bytes. 511 ASCII bytes then "é" puts byte 512 mid-character.
	split := strings.Repeat("a", 511) + "é" + "tail"
	got := truncateUTF8(split, 512)
	if !utf8.ValidString(got) {
		t.Fatalf("cut produced invalid UTF-8: % x", got[len(got)-4:])
	}
	if len(got) != 511 {
		t.Fatalf("cut to %d bytes, want 511 (before the split character)", len(got))
	}
}
