package tunnel

import (
	"crypto/rand"
	"encoding/base64"
	"encoding/hex"
	"fmt"

	"golang.org/x/crypto/curve25519"
)

// KeyPair holds a WireGuard Curve25519 private/public key pair.
type KeyPair struct {
	Private [32]byte
	Public  [32]byte
}

// GenerateKeyPair generates an ephemeral WireGuard X25519 key pair.
func GenerateKeyPair() (KeyPair, error) {
	var kp KeyPair
	if _, err := rand.Read(kp.Private[:]); err != nil {
		return KeyPair{}, fmt.Errorf("read random private key: %w", err)
	}
	// Standard WireGuard / Curve25519 scalar clamping.
	kp.Private[0] &= 248
	kp.Private[31] = (kp.Private[31] & 127) | 64

	pub, err := curve25519.X25519(kp.Private[:], curve25519.Basepoint)
	if err != nil {
		return KeyPair{}, fmt.Errorf("derive public key: %w", err)
	}
	copy(kp.Public[:], pub)
	return kp, nil
}

// PrivateHex returns the hex-encoded private key for wireguard-go UAPI configuration.
func (kp KeyPair) PrivateHex() string {
	return hex.EncodeToString(kp.Private[:])
}

// PublicHex returns the hex-encoded public key for wireguard-go UAPI configuration.
func (kp KeyPair) PublicHex() string {
	return hex.EncodeToString(kp.Public[:])
}

// PublicBase64 returns the standard base64-encoded public key for JSON signaling.
func (kp KeyPair) PublicBase64() string {
	return base64.StdEncoding.EncodeToString(kp.Public[:])
}

// Base64KeyToHex converts a standard WireGuard base64 key to wireguard-go UAPI hex.
func Base64KeyToHex(b64 string) (string, error) {
	raw, err := base64.StdEncoding.DecodeString(b64)
	if err != nil {
		return "", fmt.Errorf("decode base64 key: %w", err)
	}
	if len(raw) != 32 {
		return "", fmt.Errorf("invalid wireguard key length: got %d, want 32", len(raw))
	}
	return hex.EncodeToString(raw), nil
}
