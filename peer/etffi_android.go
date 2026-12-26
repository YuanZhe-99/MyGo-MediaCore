//go:build android && cgo

package peer

/*
#cgo LDFLAGS: -ldl
#include <dlfcn.h>
#include <stdlib.h>
#include <stddef.h>

typedef struct { const char *key; const char *value; } mc_etffi_kv;

static void *mc_etffi_open(const char *path, const char **err) {
	void *h = dlopen(path, RTLD_NOW);
	if (!h) *err = dlerror();
	return h;
}
static void *mc_etffi_sym(void *h, const char *name) { return dlsym(h, name); }
static int mc_etffi_str(void *f, const char *s) { return ((int (*)(const char *))f)(s); }
static int mc_etffi_retain(void *f, const char **names, size_t n) { return ((int (*)(const char **, size_t))f)(names, n); }
static int mc_etffi_collect(void *f, mc_etffi_kv *out, size_t n) { return ((int (*)(mc_etffi_kv *, size_t))f)(out, n); }
static void mc_etffi_err(void *f, const char **out) { ((void (*)(const char **))f)(out); }
static void mc_etffi_free(void *f, const char *s) { ((void (*)(const char *))f)(s); }
*/
import "C"

import (
	"errors"
	"fmt"
	"sync"
	"unsafe"
)

const androidEasyTierFFISupported = true

// androidFFILib stores dynamically resolved native entry points.
type androidFFILib struct {
	parse, run, retain, collect, errMsg, free unsafe.Pointer
}

var (
	androidFFIMu     sync.Mutex
	androidFFIOpened *androidFFILib
)

// openAndroidEasyTierFFI loads libeasytier_ffi.so once per process from the
// Android application's native library directory and resolves its C ABI symbols.
func openAndroidEasyTierFFI() (easyTierFFILib, error) {
	androidFFIMu.Lock()
	defer androidFFIMu.Unlock()
	if androidFFIOpened != nil {
		return androidFFIOpened, nil
	}
	cpath := C.CString(easyTierFFILibName)
	defer C.free(unsafe.Pointer(cpath))
	var cerr *C.char
	h := C.mc_etffi_open(cpath, &cerr)
	if h == nil {
		return nil, fmt.Errorf("load %s: %s", easyTierFFILibName, C.GoString(cerr))
	}
	sym := func(name string) unsafe.Pointer {
		cname := C.CString(name)
		defer C.free(unsafe.Pointer(cname))
		return C.mc_etffi_sym(h, cname)
	}
	l := &androidFFILib{
		parse:   sym("parse_config"),
		run:     sym("run_network_instance"),
		retain:  sym("retain_network_instance"),
		collect: sym("collect_network_infos"),
		errMsg:  sym("get_error_msg"),
		free:    sym("free_string"),
	}
	for name, fn := range map[string]unsafe.Pointer{
		"parse_config":            l.parse,
		"run_network_instance":    l.run,
		"retain_network_instance": l.retain,
		"collect_network_infos":   l.collect,
		"get_error_msg":           l.errMsg,
		"free_string":             l.free,
	} {
		if fn == nil {
			C.dlclose(h)
			return nil, fmt.Errorf("load %s: missing symbol %s", easyTierFFILibName, name)
		}
	}
	androidFFIOpened = l
	return androidFFIOpened, nil
}

// lastError releases the native error buffer and reports only the operation.
func (l *androidFFILib) lastError(op string) error {
	var p *C.char
	C.mc_etffi_err(l.errMsg, &p)
	if p == nil {
		return errors.New(op + " failed")
	}
	defer C.mc_etffi_free(l.free, p)
	return errors.New(op + " failed")
}

// callStr passes one temporary C string to a native operation.
func (l *androidFFILib) callStr(fn unsafe.Pointer, op, s string) error {
	if l == nil {
		return errEasyTierFFINotLoaded
	}
	cs := C.CString(s)
	defer C.free(unsafe.Pointer(cs))
	if C.mc_etffi_str(fn, cs) != 0 {
		return l.lastError(op)
	}
	return nil
}

// Parse validates a configuration in memory.
func (l *androidFFILib) Parse(tomlDoc string) error {
	return l.callStr(l.parse, "parse_config", tomlDoc)
}

// Run starts a native instance.
func (l *androidFFILib) Run(tomlDoc string) error {
	return l.callStr(l.run, "run_network_instance", tomlDoc)
}

// Retain requests shutdown of every instance outside the keep set.
func (l *androidFFILib) Retain(names ...string) error {
	if l == nil {
		return errEasyTierFFINotLoaded
	}
	cs := make([]*C.char, len(names)+1)
	for i, n := range names {
		cs[i] = C.CString(n)
		defer C.free(unsafe.Pointer(cs[i]))
	}
	if C.mc_etffi_retain(l.retain, &cs[0], C.size_t(len(names))) != 0 {
		return l.lastError("retain_network_instance")
	}
	return nil
}

// Collect copies native snapshots and releases their backing strings.
func (l *androidFFILib) Collect() (map[string]string, error) {
	if l == nil {
		return nil, errEasyTierFFINotLoaded
	}
	for size := 16; size <= 1<<16; size *= 2 {
		out := make([]C.mc_etffi_kv, size)
		n := int(C.mc_etffi_collect(l.collect, &out[0], C.size_t(size)))
		var snapshot map[string]string
		if n >= 0 && n < size {
			snapshot = make(map[string]string, n)
		}
		for _, kv := range out {
			if kv.key == nil && kv.value == nil {
				break
			}
			if snapshot != nil {
				snapshot[C.GoString(kv.key)] = C.GoString(kv.value)
			}
			if kv.key != nil {
				C.mc_etffi_free(l.free, kv.key)
			}
			if kv.value != nil {
				C.mc_etffi_free(l.free, kv.value)
			}
		}
		if n < 0 {
			return nil, l.lastError("collect_network_infos")
		}
		if snapshot != nil {
			if len(snapshot) != n {
				return nil, errors.New("inconsistent EasyTier FFI snapshot")
			}
			return snapshot, nil
		}
	}
	return nil, errors.New("EasyTier FFI snapshot too large")
}
