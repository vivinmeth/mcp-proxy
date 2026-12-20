package main

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
	"time"

	"github.com/mark3labs/mcp-go/client/transport"
)

func TestOAuthStorageName(t *testing.T) {
	t.Parallel()

	name, err := oauthStorageName("notion-prod_1")
	if err != nil {
		t.Fatalf("safe storage name: %v", err)
	}
	if name != "notion-prod_1" {
		t.Fatalf("safe name = %q", name)
	}

	unsafeName, err := oauthStorageName("../../credentials")
	if err != nil {
		t.Fatalf("unsafe storage name: %v", err)
	}
	if !strings.HasPrefix(unsafeName, "server-") || strings.ContainsAny(unsafeName, `/\\`) {
		t.Fatalf("unsafe name was not safely hashed: %q", unsafeName)
	}
	repeated, err := oauthStorageName("../../credentials")
	if err != nil || repeated != unsafeName {
		t.Fatalf("storage name is not deterministic: %q, %q, %v", unsafeName, repeated, err)
	}

	if _, err := oauthStorageName(""); err == nil {
		t.Fatal("empty server name was accepted")
	}
}

func TestFileTokenStoreSaveAndGet(t *testing.T) {
	t.Parallel()

	path := filepath.Join(t.TempDir(), "nested", "token.json")
	store := NewFileTokenStore(path)
	ctx := context.Background()

	if _, err := store.GetToken(ctx); !errors.Is(err, transport.ErrNoToken) {
		t.Fatalf("missing token error = %v, want ErrNoToken", err)
	}
	if err := store.SaveToken(ctx, nil); err == nil {
		t.Fatal("saving nil token succeeded")
	}

	first := &transport.Token{AccessToken: "first", TokenType: "Bearer", RefreshToken: "refresh-1"}
	if err := store.SaveToken(ctx, first); err != nil {
		t.Fatalf("save first token: %v", err)
	}
	second := &transport.Token{AccessToken: "second", TokenType: "Bearer", RefreshToken: "refresh-2"}
	if err := store.SaveToken(ctx, second); err != nil {
		t.Fatalf("replace token: %v", err)
	}

	got, err := store.GetToken(ctx)
	if err != nil {
		t.Fatalf("get token: %v", err)
	}
	if got.AccessToken != second.AccessToken || got.RefreshToken != second.RefreshToken {
		t.Fatalf("token = %#v, want %#v", got, second)
	}

	if runtime.GOOS != "windows" {
		info, err := os.Stat(path)
		if err != nil {
			t.Fatalf("stat token: %v", err)
		}
		if permission := info.Mode().Perm(); permission != 0600 {
			t.Fatalf("token permissions = %o, want 600", permission)
		}
		dirInfo, err := os.Stat(filepath.Dir(path))
		if err != nil {
			t.Fatalf("stat token directory: %v", err)
		}
		if permission := dirInfo.Mode().Perm(); permission != 0700 {
			t.Fatalf("token directory permissions = %o, want 700", permission)
		}
	}

	temporaryFiles, err := filepath.Glob(filepath.Join(filepath.Dir(path), ".token.json.tmp-*"))
	if err != nil {
		t.Fatalf("glob temporary files: %v", err)
	}
	if len(temporaryFiles) != 0 {
		t.Fatalf("temporary files were not cleaned up: %v", temporaryFiles)
	}
}

func TestFileTokenStoreHonorsCanceledContext(t *testing.T) {
	t.Parallel()

	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	store := NewFileTokenStore(filepath.Join(t.TempDir(), "token.json"))

	if _, err := store.GetToken(ctx); !errors.Is(err, context.Canceled) {
		t.Fatalf("GetToken error = %v, want context.Canceled", err)
	}
	if err := store.SaveToken(ctx, &transport.Token{AccessToken: "token"}); !errors.Is(err, context.Canceled) {
		t.Fatalf("SaveToken error = %v, want context.Canceled", err)
	}
}

func TestOAuthTokenPathForSharedKey(t *testing.T) {
	isolateUserConfigDir(t)

	own, err := oauthTokenPath("gmail-surkyl")
	if err != nil {
		t.Fatalf("oauthTokenPath: %v", err)
	}
	for _, conf := range []*OAuthClientConfig{nil, {}, {ClientID: "id"}} {
		got, err := oauthTokenPathFor("gmail-surkyl", conf)
		if err != nil || got != own {
			t.Fatalf("no tokenKey: got %q, %v; want the server's own %q", got, err, own)
		}
	}

	shared := &OAuthClientConfig{ClientID: "id", TokenKey: "google-surkyl"}
	a, err := oauthTokenPathFor("gmail-surkyl", shared)
	if err != nil {
		t.Fatalf("oauthTokenPathFor: %v", err)
	}
	b, err := oauthTokenPathFor("drive-surkyl", shared)
	if err != nil {
		t.Fatalf("oauthTokenPathFor: %v", err)
	}
	if a != b {
		t.Fatalf("servers sharing a tokenKey got different files: %q, %q", a, b)
	}
	if a == own {
		t.Fatalf("shared file %q is the server's own token file", a)
	}

	// No server name, and no other key, can reach the shared file: not a
	// server named after the key, and not that server's client file.
	keyServer, _ := oauthTokenPath("google-surkyl")
	keyClient, _ := oauthClientPath("google-surkyl")
	other, _ := oauthTokenPathFor("x", &OAuthClientConfig{ClientID: "id", TokenKey: "google-iam"})
	for _, p := range []string{keyServer, keyClient, other} {
		if p == a {
			t.Fatalf("shared token file %q collides with %q", a, p)
		}
	}
}

func TestSharedTokenKeyOneLoginServesEveryServer(t *testing.T) {
	isolateUserConfigDir(t)

	shared := &OAuthClientConfig{ClientID: "id", ClientSecret: "secret", TokenKey: "google-surkyl"}
	gmail, err := buildOAuthConfig("gmail-surkyl", shared)
	if err != nil {
		t.Fatalf("buildOAuthConfig: %v", err)
	}
	drive, err := buildOAuthConfig("drive-surkyl", shared)
	if err != nil {
		t.Fatalf("buildOAuthConfig: %v", err)
	}
	ctx := context.Background()
	token := &transport.Token{AccessToken: "a", RefreshToken: "r", TokenType: "Bearer", ExpiresAt: time.Now().Add(time.Hour)}
	if err := gmail.TokenStore.SaveToken(ctx, token); err != nil {
		t.Fatalf("SaveToken: %v", err)
	}
	got, err := drive.TokenStore.GetToken(ctx)
	if err != nil {
		t.Fatalf("drive GetToken after gmail's login: %v", err)
	}
	if got.RefreshToken != "r" || got.AccessToken != "a" {
		t.Fatalf("drive read a different token: %+v", got)
	}

	// A server without the key still has no token.
	alone, err := buildOAuthConfig("calendar-iam", &OAuthClientConfig{ClientID: "id"})
	if err != nil {
		t.Fatalf("buildOAuthConfig: %v", err)
	}
	if _, err := alone.TokenStore.GetToken(ctx); !errors.Is(err, transport.ErrNoToken) {
		t.Fatalf("unshared server got err %v, want ErrNoToken", err)
	}
}

func TestOAuthTokenKeyRefusesNamesThatHash(t *testing.T) {
	isolateUserConfigDir(t)

	// "google/account" would hash to "server-<hex>", which is also a valid
	// literal key: both would share one file. Neither form is accepted.
	hashed, err := oauthStorageName("google/account")
	if err != nil {
		t.Fatalf("oauthStorageName: %v", err)
	}
	for _, key := range []string{"google/account", hashed, ".", "..", strings.Repeat("a", 129), "a b"} {
		if _, err := oauthTokenPathFor("x", &OAuthClientConfig{ClientID: "id", TokenKey: key}); err == nil {
			t.Errorf("tokenKey %q: got a path, want an error", key)
		}
		if err := validateOAuthTokenKey(key); err == nil {
			t.Errorf("validateOAuthTokenKey(%q) = nil, want an error", key)
		}
	}
	for _, key := range []string{"google-surkyl", "a", "A.b_c-1", strings.Repeat("a", 128)} {
		if err := validateOAuthTokenKey(key); err != nil {
			t.Errorf("validateOAuthTokenKey(%q) = %v, want nil", key, err)
		}
	}
}
