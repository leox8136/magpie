package access

import (
	"slices"
	"testing"
)

// A key that names accounts and no model may use only its accounts'
// providers' models (Linka on Discord); one that lists models keeps
// them, and one that lists neither uses every model. Models and accounts
// together hold each provider apart (mayne_wong on X): a picked account's
// provider is the key's unless its models narrow that provider.
func TestHeldModels(t *testing.T) {
	for _, c := range []struct {
		models, accounts, want []string
	}{
		{nil, nil, nil},
		{nil, []string{"codex/acct-1", "CODEX/acct-2", "relay/abc"}, []string{"codex/*", "relay/*"}},
		// models alone, or beside accounts kept out only: those, exactly
		{[]string{"openai/gpt-5", "group/fast"}, nil, []string{"openai/gpt-5", "group/fast"}},
		{[]string{"openai/gpt-5"}, []string{"codex/!acct-1"}, []string{"openai/gpt-5"}},
		// mayne_wong on X: a Claude account and Devin's swe-2-1 is every
		// Claude model on that account and swe-2-1
		{[]string{"devin/swe-2-1"}, []string{"claude/acct-1"}, []string{"devin/swe-2-1", "claude/*"}},
		{[]string{"openai/gpt-5"}, []string{"codex/acct-1", "Codex/acct-2", "relay/!k"}, []string{"openai/gpt-5", "codex/*"}},
		{[]string{"group/fast"}, []string{"codex/acct-1"}, []string{"group/fast", "codex/*"}},
		// a model of the account's provider narrows it alone
		{[]string{"claude/claude-opus-4-8", "devin/swe-2-1"}, []string{"Claude/acct-1", "zed/acct-2"}, []string{"claude/claude-opus-4-8", "devin/swe-2-1", "zed/*"}},
		{[]string{"CLAUDE/*"}, []string{"claude/acct-1"}, []string{"CLAUDE/*"}},
		// a Remote magpie's account is its provider "<remote>/<provider>"'s
		{[]string{"openai/gpt-5"}, []string{"office/codex/acct-1"}, []string{"openai/gpt-5", "office/codex/*"}},
		{[]string{"office/codex/gpt-5.5"}, []string{"office/codex/acct-1"}, []string{"office/codex/gpt-5.5"}},
		// a pattern that may name any provider's models adds none
		{[]string{"re:^gpt-"}, []string{"codex/acct-1"}, []string{"re:^gpt-"}},
		{[]string{"*/gpt-5"}, []string{"codex/acct-1"}, []string{"*/gpt-5"}},
		// held to no model, or an account group gone: no wider
		{[]string{NoModels}, []string{"codex/acct-1"}, []string{NoModels}},
		{[]string{"openai/gpt-5"}, []string{heldToNothing}, []string{"openai/gpt-5"}},
	} {
		if got := HeldModels(c.models, c.accounts); !slices.Equal(got, c.want) {
			t.Errorf("HeldModels(%v, %v) = %v, want %v", c.models, c.accounts, got, c.want)
		}
	}
	who := Identity{Models: HeldModels(nil, []string{"codex/acct-1"}), Accounts: []string{"codex/acct-1"}}
	if !who.Allows("codex/gpt-5.5") || who.Allows("anthropic/claude-opus-4-8") || who.Allows("group/any") {
		t.Fatal("an account-only key's models", who.Models)
	}
	// the reporter's key: Claude served, the other Devin models not,
	// and with swe-2-1 gone the key keeps Claude's
	for _, ms := range [][]string{{"devin/swe-2-1"}, {"devin/gone"}} {
		who := Identity{Models: HeldModels(ms, []string{"claude/acct-1"}), Accounts: []string{"claude/acct-1"}}
		if !who.Allows("claude/claude-opus-4-8") || who.Allows("devin/swe-1-6") || who.Allows("codex/gpt-5.5") || who.Allows("group/any") {
			t.Errorf("%v: %v", ms, who.Models)
		}
		if !who.AllowsAccount("claude", "acct-1") || who.AllowsAccount("claude", "acct-2") {
			t.Errorf("%v: the Claude account no longer holds Claude", ms)
		}
	}
}

// Authentication must derive restrictions on both prepared and reused key
// snapshots, without persisting derived model picks or losing other limits.
func TestAccountsOnlyAuthenticationKeepsOwnedCurrentPolicy(t *testing.T) {
	t.Setenv("XDG_CONFIG_HOME", t.TempDir())
	secret := Prefix + "account-scope"
	key := Key{ID: "tenant", Secret: secret, Accounts: []string{"a/one"}, Limit: &Limit{Tokens: 100}, Concurrency: &Concurrency{MaxConcurrency: 2}}
	if err := Restore([]Key{key}); err != nil {
		t.Fatal(err)
	}
	check := func(allowed, barred string) {
		t.Helper()
		who, ok := Authenticate(secret)
		if !ok || !who.Allows(allowed) || who.Allows(barred) || who.Limit == nil || who.Limit.Tokens != 100 || who.Concurrency == nil || who.Concurrency.MaxConcurrency != 2 {
			t.Fatalf("wrong cached permissions: %+v", who)
		}
		who.Models[0] = "*"
	}
	check("a/m", "b/m")
	check("a/m", "b/m")
	key.Accounts = []string{"b/two"}
	if err := Restore([]Key{key}); err != nil {
		t.Fatal(err)
	}
	check("b/m", "a/m")
	keys, err := List()
	if err != nil || len(keys[0].Models) != 0 {
		t.Fatal("derived models were persisted", keys, err)
	}
	if _, err := Update("models-key", Change{Key: "tenant", Models: []string{"b/m"}}); err != nil {
		t.Fatal(err)
	}
	// Upstream now combines different providers' model/account picks.
	// Narrow this account's own provider to verify the cached update.
	check("b/m", "b/other")
}
