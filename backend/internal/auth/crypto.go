package auth

import (
	"crypto/aes"
	"crypto/cipher"
	"crypto/hmac"
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"errors"
	"fmt"
	"io"

	"golang.org/x/crypto/bcrypt"
)

const (
	HeaderAuthorization = "Authorization"
	HeaderGroupID       = "X-Group-ID"
	HeaderAccessKey     = "X-Access-Key"
	HeaderTimestamp     = "X-Timestamp"
	HeaderNonce         = "X-Nonce"
	HeaderSignature     = "X-Signature"
)

// HashPassword hashes a plaintext password with bcrypt.
func HashPassword(plain string) (string, error) {
	hash, err := bcrypt.GenerateFromPassword([]byte(plain), bcrypt.DefaultCost)
	if err != nil {
		return "", err
	}
	return string(hash), nil
}

// VerifyPassword compares a bcrypt password hash with a plaintext password.
func VerifyPassword(hash, plain string) bool {
	if hash == "" || plain == "" {
		return false
	}
	return bcrypt.CompareHashAndPassword([]byte(hash), []byte(plain)) == nil
}

// GenerateRandomHex returns a cryptographically random hex string of n random bytes.
func GenerateRandomHex(n int) (string, error) {
	buf := make([]byte, n)
	if _, err := io.ReadFull(rand.Reader, buf); err != nil {
		return "", err
	}
	return hex.EncodeToString(buf), nil
}

// GenerateAccessKey generates a unique public access key with dfk_ prefix.
func GenerateAccessKey() (string, error) {
	raw, err := GenerateRandomHex(12)
	if err != nil {
		return "", err
	}
	return "dfk_" + raw, nil
}

// GenerateSecretKey generates a high-entropy secret key with dfs_ prefix.
func GenerateSecretKey() (string, error) {
	raw, err := GenerateRandomHex(24)
	if err != nil {
		return "", err
	}
	return "dfs_" + raw, nil
}

func deriveAESKey(masterKey string) ([]byte, error) {
	if masterKey == "" {
		return nil, errors.New("sk_master_key is empty")
	}
	sum := sha256.Sum256([]byte(masterKey))
	return sum[:], nil
}

// EncryptSecret encrypts plaintext using AES-256-GCM with a key derived from masterKey.
func EncryptSecret(masterKey, plaintext string) (string, error) {
	key, err := deriveAESKey(masterKey)
	if err != nil {
		return "", err
	}
	block, err := aes.NewCipher(key)
	if err != nil {
		return "", err
	}
	gcm, err := cipher.NewGCM(block)
	if err != nil {
		return "", err
	}
	nonce := make([]byte, gcm.NonceSize())
	if _, err := io.ReadFull(rand.Reader, nonce); err != nil {
		return "", err
	}
	ciphertext := gcm.Seal(nonce, nonce, []byte(plaintext), nil)
	return base64.StdEncoding.EncodeToString(ciphertext), nil
}

// DecryptSecret decrypts an AES-256-GCM ciphertext produced by EncryptSecret.
func DecryptSecret(masterKey, encoded string) (string, error) {
	key, err := deriveAESKey(masterKey)
	if err != nil {
		return "", err
	}
	raw, err := base64.StdEncoding.DecodeString(encoded)
	if err != nil {
		return "", fmt.Errorf("decode secret cipher: %w", err)
	}
	block, err := aes.NewCipher(key)
	if err != nil {
		return "", err
	}
	gcm, err := cipher.NewGCM(block)
	if err != nil {
		return "", err
	}
	if len(raw) < gcm.NonceSize() {
		return "", errors.New("invalid secret cipher length")
	}
	nonce, ciphertext := raw[:gcm.NonceSize()], raw[gcm.NonceSize():]
	plain, err := gcm.Open(nil, nonce, ciphertext, nil)
	if err != nil {
		return "", fmt.Errorf("decrypt secret: %w", err)
	}
	return string(plain), nil
}

// ComputeHMACSignature computes the canonical HMAC-SHA256 hex signature for AK/SK requests.
func ComputeHMACSignature(secretKey, method, target, timestamp, nonce string) string {
	payload := method + "\n" + target + "\n" + timestamp + "\n" + nonce
	mac := hmac.New(sha256.New, []byte(secretKey))
	mac.Write([]byte(payload))
	return hex.EncodeToString(mac.Sum(nil))
}

// VerifyHMACSignature verifies an incoming AK/SK HMAC-SHA256 signature in constant time.
func VerifyHMACSignature(secretKey, method, target, timestamp, nonce, provided string) bool {
	if secretKey == "" || provided == "" {
		return false
	}
	expected := ComputeHMACSignature(secretKey, method, target, timestamp, nonce)
	return hmac.Equal([]byte(expected), []byte(provided))
}
