package i18n

import (
	"os"
	"testing"
)

func TestNormalize(t *testing.T) {
	cases := map[string]string{
		"zh":             "zh",
		"zh_CN.UTF-8":    "zh",
		"zh-Hans":        "zh",
		"ZH":             "zh",
		"en":             "en",
		"en_US.UTF-8":    "en",
		"fr_FR":          "",
		"":               "",
		"C":              "",
		"zh_CN.UTF-8@eu": "zh",
	}
	for in, want := range cases {
		if got := Normalize(in); got != want {
			t.Errorf("Normalize(%q) = %q, want %q", in, got, want)
		}
	}
}

func TestSetLanguageFallsBackToEnglish(t *testing.T) {
	t.Cleanup(func() { SetLanguage("en") })

	// An explicitly requested language without a catalog must not fall back to
	// the server language.
	t.Setenv("LC_ALL", "")
	t.Setenv("LC_MESSAGES", "")
	t.Setenv("LANGUAGE", "")
	t.Setenv("LANG", "zh_CN.UTF-8")

	if got := SetLanguage("fr"); got != DefaultLanguage {
		t.Errorf("unsupported language resolved to %q, want %q", got, DefaultLanguage)
	}
	if got := T("Last Seen"); got != "Last Seen" {
		t.Errorf("untranslated string = %q, want the English source", got)
	}

	// A server language without a catalog falls back to English as well.
	t.Setenv("LANG", "fr_FR.UTF-8")
	if got := SetLanguage(""); got != DefaultLanguage {
		t.Errorf("unsupported server language resolved to %q, want %q", got, DefaultLanguage)
	}
}

func TestSetLanguageUsesServerLanguage(t *testing.T) {
	t.Cleanup(func() { SetLanguage("en") })

	t.Setenv("LC_ALL", "")
	t.Setenv("LC_MESSAGES", "")
	t.Setenv("LANGUAGE", "")
	t.Setenv("LANG", "zh_CN.UTF-8")

	if got := SetLanguage(""); got != "zh" {
		t.Fatalf("empty name resolved to %q, want zh from LANG", got)
	}
	if got := T("Last Seen"); got != "最近出现" {
		t.Errorf("T(%q) = %q, want %q", "Last Seen", got, "最近出现")
	}
}

func TestSetLanguageExplicit(t *testing.T) {
	t.Cleanup(func() { SetLanguage("en") })

	if got := SetLanguage("zh-Hans"); got != "zh" {
		t.Fatalf("SetLanguage(zh-Hans) = %q, want zh", got)
	}
	if got := T("Resolve"); got != "解决" {
		t.Errorf("T(%q) = %q, want %q", "Resolve", got, "解决")
	}
	// Strings without a translation keep the English source.
	if got := T("Definitely not translated"); got != "Definitely not translated" {
		t.Errorf("missing key = %q, want the English source", got)
	}
	// Arguments are applied to the translated string.
	if got := T("Proj: %s", "1"); got != "项目：1" {
		t.Errorf("T with args = %q, want %q", got, "项目：1")
	}
}

func TestDetectServerLanguagePrefersLCAll(t *testing.T) {
	t.Setenv("LC_ALL", "zh_CN.UTF-8")
	t.Setenv("LANG", "en_US.UTF-8")
	if got := DetectServerLanguage(); got != "zh_CN.UTF-8" {
		t.Errorf("DetectServerLanguage() = %q, want %q", got, "zh_CN.UTF-8")
	}
	if _, ok := os.LookupEnv("LANG"); !ok {
		t.Fatal("LANG should still be set for the test")
	}
}
