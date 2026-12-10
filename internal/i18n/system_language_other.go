//go:build !windows

package i18n

// systemLanguage has no portable equivalent outside Windows; the locale
// environment variables are used instead.
func systemLanguage() string { return "" }
