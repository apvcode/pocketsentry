// Package i18n holds the dashboard's UI translations.
//
// Translations are keyed by the English source string, so any string without an
// entry in the active catalog falls back to English automatically.
package i18n

import (
	"encoding/json"
	"fmt"
	"os"
	"sort"
	"strings"
	"sync/atomic"
)

// DefaultLanguage is used whenever the requested language has no catalog.
const DefaultLanguage = "en"

// catalogs maps a language tag to its English -> translated catalog. English is
// the source language, so it needs no entries.
var catalogs = map[string]map[string]string{
	"zh": zhCatalog,
}

var (
	active    atomic.Pointer[map[string]string]
	activeTag atomic.Pointer[string]
)

func init() {
	setLanguage(DefaultLanguage)
}

func setLanguage(tag string) {
	t := tag
	activeTag.Store(&t)

	cat := map[string]string{}
	if c, ok := catalogs[tag]; ok {
		cat = c
	}
	active.Store(&cat)
}

// Language returns the language tag currently used to render the UI.
func Language() string {
	return *activeTag.Load()
}

// Supported returns every supported language tag, sorted.
func Supported() []string {
	tags := make([]string, 0, len(catalogs)+1)
	tags = append(tags, DefaultLanguage)
	for tag := range catalogs {
		tags = append(tags, tag)
	}
	sort.Strings(tags)
	return tags
}

// Normalize maps a locale such as "zh_CN.UTF-8", "zh-Hans" or "EN" onto a
// supported language tag. It returns "" when the language is not supported.
func Normalize(locale string) string {
	locale = strings.TrimSpace(locale)
	if locale == "" {
		return ""
	}
	// Drop the codeset (".UTF-8") and modifier ("@euro") parts.
	if i := strings.IndexAny(locale, ".@"); i >= 0 {
		locale = locale[:i]
	}
	locale = strings.ReplaceAll(locale, "_", "-")
	primary := strings.ToLower(locale)
	if i := strings.Index(primary, "-"); i >= 0 {
		primary = primary[:i]
	}
	if primary == DefaultLanguage {
		return DefaultLanguage
	}
	if _, ok := catalogs[primary]; ok {
		return primary
	}
	return ""
}

// SetLanguage selects the UI language and returns the resolved tag. An empty
// name means "use the server language"; an explicitly requested language that
// has no catalog falls back to English instead of the server language.
func SetLanguage(name string) string {
	var tag string
	if strings.TrimSpace(name) == "" {
		tag = Normalize(DetectServerLanguage())
	} else {
		tag = Normalize(name)
	}
	if tag == "" {
		tag = DefaultLanguage
	}
	setLanguage(tag)
	return tag
}

// DetectServerLanguage reports the locale configured on the host, e.g.
// "zh_CN.UTF-8". It returns "" when nothing can be determined.
func DetectServerLanguage() string {
	for _, key := range []string{"LC_ALL", "LC_MESSAGES", "LANG", "LANGUAGE"} {
		v := strings.TrimSpace(os.Getenv(key))
		if v == "" {
			continue
		}
		// LANGUAGE holds a colon-separated priority list.
		if i := strings.Index(v, ":"); i >= 0 {
			v = v[:i]
		}
		return v
	}
	return systemLanguage()
}

// T translates s with the active catalog. Strings without a translation are
// returned unchanged, so English is always the fallback. Extra arguments are
// applied with fmt.Sprintf.
func T(s string, args ...any) string {
	out := s
	if cat := active.Load(); cat != nil {
		if v, ok := (*cat)[s]; ok && v != "" {
			out = v
		}
	}
	if len(args) > 0 {
		return fmt.Sprintf(out, args...)
	}
	return out
}

// CatalogJSON returns the active catalog as a JSON object for the dashboard's
// client-side scripts.
func CatalogJSON() string {
	cat := map[string]string{}
	if c := active.Load(); c != nil {
		cat = *c
	}
	b, err := json.Marshal(cat)
	if err != nil {
		return "{}"
	}
	return string(b)
}
