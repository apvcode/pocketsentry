//go:build windows

package i18n

import (
	"syscall"
	"unsafe"
)

var (
	kernel32                       = syscall.NewLazyDLL("kernel32.dll")
	procGetSystemDefaultLocaleName = kernel32.NewProc("GetSystemDefaultLocaleName")
)

// systemLanguage returns the Windows system locale name, e.g. "zh-CN".
func systemLanguage() string {
	const localeNameMaxLength = 85
	buf := make([]uint16, localeNameMaxLength)
	n, _, _ := procGetSystemDefaultLocaleName.Call(uintptr(unsafe.Pointer(&buf[0])), uintptr(len(buf)))
	if n == 0 {
		return ""
	}
	return syscall.UTF16ToString(buf[:n])
}
