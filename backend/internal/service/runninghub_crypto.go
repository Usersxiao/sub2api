package service

import (
	"crypto/aes"
	"crypto/cipher"
	"crypto/hmac"
	"crypto/rand"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"os"
	"regexp"
	"strings"
)

const rhCipherVersion byte = 0x01

var (
	errRHCipherKeyInvalid = errors.New("RunningHub encryption key must be 32 bytes")
	errRHCipherMalformed  = errors.New("RunningHub ciphertext is malformed")

	rhQuerySecretPattern = regexp.MustCompile(`(?i)([?&](?:apiKey|api_key|accessPassword|s|secret|token)=)([^&\s"']+)`)
	rhJSONSecretPattern  = regexp.MustCompile(`(?i)("(?:apiKey|api_key|accessPassword|access_password|secret)"\s*:\s*")([^"]+)(")`)
	rhBearerPattern      = regexp.MustCompile(`(?i)(Bearer\s+)([A-Za-z0-9._\-]{8,})`)
)

// rhCipher encrypts RunningHub pool API keys and encrypted-app access passwords
// at rest using AES-256-GCM: [version(1) || nonce(12) || ciphertext+tag].
type rhCipher struct {
	key [32]byte
}

func newRHCipher(key []byte) (*rhCipher, error) {
	if len(key) != 32 {
		return nil, errRHCipherKeyInvalid
	}
	var c rhCipher
	copy(c.key[:], key)
	return &c, nil
}

func deriveRHCipherKeyFromSecret(secret string) [32]byte {
	mac := hmac.New(sha256.New, []byte("sub2api-runninghub-aes-256-gcm-v1"))
	_, _ = mac.Write([]byte(secret))
	var out [32]byte
	copy(out[:], mac.Sum(nil))
	return out
}

func parseOrDeriveRHKey(raw string) ([]byte, bool) {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return nil, false
	}
	if len(raw) == 64 {
		if decoded, err := hex.DecodeString(raw); err == nil && len(decoded) == 32 {
			return decoded, true
		}
	}
	derived := deriveRHCipherKeyFromSecret(raw)
	return derived[:], true
}

func resolveDefaultRHCipher(db *sql.DB) *rhCipher {
	for _, envName := range []string{"RUNNINGHUB_ENCRYPTION_KEY", "TOTP_ENCRYPTION_KEY", "JWT_SECRET"} {
		if key, ok := parseOrDeriveRHKey(os.Getenv(envName)); ok {
			c, _ := newRHCipher(key)
			return c
		}
	}
	if db != nil {
		var secret string
		err := db.QueryRow(`SELECT value FROM security_secrets WHERE key = 'jwt_secret' LIMIT 1`).Scan(&secret)
		if err == nil {
			if key, ok := parseOrDeriveRHKey(secret); ok {
				c, _ := newRHCipher(key)
				return c
			}
		}
	}
	// Deterministic fallback for isolated test environments where no global secret env is set.
	fallback := deriveRHCipherKeyFromSecret("runninghub-local-dev-default-master-key")
	c, _ := newRHCipher(fallback[:])
	return c
}

func (c *rhCipher) Encrypt(plaintext string) ([]byte, error) {
	if c == nil {
		return nil, errRHCipherKeyInvalid
	}
	block, err := aes.NewCipher(c.key[:])
	if err != nil {
		return nil, fmt.Errorf("create cipher: %w", err)
	}
	gcm, err := cipher.NewGCM(block)
	if err != nil {
		return nil, fmt.Errorf("create gcm: %w", err)
	}
	nonce := make([]byte, gcm.NonceSize())
	if _, err := io.ReadFull(rand.Reader, nonce); err != nil {
		return nil, fmt.Errorf("generate nonce: %w", err)
	}
	sealed := gcm.Seal(nil, nonce, []byte(plaintext), nil)
	out := make([]byte, 1+len(nonce)+len(sealed))
	out[0] = rhCipherVersion
	copy(out[1:], nonce)
	copy(out[1+len(nonce):], sealed)
	return out, nil
}

func (c *rhCipher) Decrypt(ciphertext []byte) (string, error) {
	if c == nil {
		return "", errRHCipherKeyInvalid
	}
	if len(ciphertext) < 1+12+16 || ciphertext[0] != rhCipherVersion {
		return "", errRHCipherMalformed
	}
	block, err := aes.NewCipher(c.key[:])
	if err != nil {
		return "", fmt.Errorf("create cipher: %w", err)
	}
	gcm, err := cipher.NewGCM(block)
	if err != nil {
		return "", fmt.Errorf("create gcm: %w", err)
	}
	nonceSize := gcm.NonceSize()
	if len(ciphertext) < 1+nonceSize+gcm.Overhead() {
		return "", errRHCipherMalformed
	}
	nonce := ciphertext[1 : 1+nonceSize]
	sealed := ciphertext[1+nonceSize:]
	plain, err := gcm.Open(nil, nonce, sealed, nil)
	if err != nil {
		return "", fmt.Errorf("decrypt: %w", err)
	}
	return string(plain), nil
}

func rhKeyLast4(key string) string {
	key = strings.TrimSpace(key)
	if key == "" {
		return ""
	}
	runes := []rune(key)
	if len(runes) <= 4 {
		return string(runes)
	}
	return string(runes[len(runes)-4:])
}

// redactRHString strips RunningHub API keys, access passwords, webhook secrets
// and bearer tokens before logging or persisting error details.
func redactRHString(msg string, secrets ...string) string {
	if msg == "" {
		return ""
	}
	out := msg
	for _, sec := range secrets {
		sec = strings.TrimSpace(sec)
		if len(sec) >= 4 {
			out = strings.ReplaceAll(out, sec, "[REDACTED]")
		}
	}
	out = rhQuerySecretPattern.ReplaceAllString(out, "${1}[REDACTED]")
	out = rhJSONSecretPattern.ReplaceAllString(out, "${1}[REDACTED]${3}")
	out = rhBearerPattern.ReplaceAllString(out, "${1}[REDACTED]")
	return out
}
