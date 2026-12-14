// pkgcommon's init() exits the process when the working directory has no .env
// file; run these with one present (an empty file is enough).
package pkgcommon

import (
	"errors"
	"path/filepath"
	"testing"

	"github.com/aws/aws-sdk-go/aws/credentials"
)

func TestMessagingEnvNames(t *testing.T) {
	t.Setenv("AWS_REGION", "us-east-1")
	t.Setenv("AWS_ACCOUNT_ID", "123456789012")
	const arn, url = "arn:aws:sns:us-east-1:123456789012:", "https://sqs.us-east-1.amazonaws.com/123456789012/"

	// msgEnv "" covers unset too: messagingEnv() treats them the same, and a set
	// empty value keeps a developer's own .env from filling it in.
	cases := []struct {
		name, appEnv, msgEnv string
		env                  string // what messagingEnv() returns
		prefix               string // "" = no prefix
		prod                 bool   // subscriber skips the prefix
	}{
		{"app dev, messaging empty", "dev", "", "dev", "dev_", false},
		{"app prod, messaging empty", "prod", "", "prod", "", true},
		{"app production, messaging empty", "production", "", "production", "", true},
		// Pins the existing subscriber quirk: empty is not production in isProductionEnv, so the subscriber builds "_<queue>".
		{"app empty, messaging empty", "", "", "", "", false},
		{"messaging wins over app", "dev", "test", "test", "test_", false},
		{"messaging wins over app prod", "prod", "test", "test", "test_", false},
		{"messaging prod", "dev", "prod", "prod", "", true},
		{"messaging production", "dev", "production", "production", "", true},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			t.Setenv("APP_ENV", c.appEnv)
			t.Setenv("MESSAGING_ENV", c.msgEnv)

			if got, want := GetSNSArn("topic"), arn+c.prefix+"topic"; got != want {
				t.Errorf("GetSNSArn = %q, want %q", got, want)
			}
			if got, want := GetQueueURL("queue"), url+c.prefix+"queue"; got != want {
				t.Errorf("GetQueueURL = %q, want %q", got, want)
			}
			// NewSQSSubscriber prefixes with messagingEnv() unless isProductionEnv().
			if got := messagingEnv(); got != c.env {
				t.Errorf("messagingEnv = %q, want %q", got, c.env)
			}
			if got := isProductionEnv(); got != c.prod {
				t.Errorf("isProductionEnv = %v, want %v", got, c.prod)
			}
		})
	}
}

func TestBuildSessionCredentials(t *testing.T) {
	// Keep the real shared AWS files out of it; the SDK default chain then
	// resolves from these standard env vars with no network call.
	dir := t.TempDir()
	t.Setenv("AWS_CONFIG_FILE", filepath.Join(dir, "config"))
	t.Setenv("AWS_SHARED_CREDENTIALS_FILE", filepath.Join(dir, "credentials"))
	t.Setenv("AWS_PROFILE", "")
	t.Setenv("AWS_SESSION_TOKEN", "")
	t.Setenv("AWS_REGION", "us-east-1")
	t.Setenv("AWS_ACCESS_KEY_ID", "chain-id")
	t.Setenv("AWS_SECRET_ACCESS_KEY", "chain-secret")

	cases := []struct {
		name, key, secret, wantID, wantProvider string
		wantErr                                 error
	}{
		{"both keys set: static", "static-id", "static-secret", "static-id", "StaticProvider", nil},
		{"no keys: default chain", "", "", "chain-id", "EnvConfigCredentials", nil},
		// A half-set pair stays static and fails as before, never falls back to the chain.
		{"secret missing: static, empty error", "static-id", "", "", "", credentials.ErrStaticCredentialsEmpty},
		{"key missing: static, empty error", "", "static-secret", "", "", credentials.ErrStaticCredentialsEmpty},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			t.Setenv("AWS_ACCESS_KEY", c.key)
			t.Setenv("AWS_SECRET", c.secret)

			sess, err := BuildSession()
			if err != nil {
				t.Fatal(err)
			}
			v, err := sess.Config.Credentials.Get()
			if !errors.Is(err, c.wantErr) {
				t.Fatalf("Get() error = %v, want %v (credentials %q from %q)", err, c.wantErr, v.AccessKeyID, v.ProviderName)
			}
			if c.wantErr == nil && (v.AccessKeyID != c.wantID || v.ProviderName != c.wantProvider) {
				t.Errorf("credentials = %q from %q, want %q from %q", v.AccessKeyID, v.ProviderName, c.wantID, c.wantProvider)
			}
		})
	}
}
