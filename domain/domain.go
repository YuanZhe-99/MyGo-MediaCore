// Package domain binds one host's storage and wire conventions to a process.
package domain

import (
	"encoding/json"
	"strings"
	"sync/atomic"
)

// ParsedCode carries a host-normalized catalog key and optional part number.
type ParsedCode struct {
	Namespace, Code, Raw string
	Part                 int
	Matched              bool
}

// TimelineProfile groups comparable timeline markers without interpreting their values.
type TimelineProfile struct{ Variant, Cut, Projection string }

// MarshalJSON preserves the host's original variant field on the local API.
func (p TimelineProfile) MarshalJSON() ([]byte, error) {
	return json.Marshal(map[string]string{Current().VariantKey: p.Variant, "Cut": p.Cut, "Projection": p.Projection})
}

// UnmarshalJSON reads the same variant field emitted by MarshalJSON.
func (p *TimelineProfile) UnmarshalJSON(b []byte) error {
	var fields map[string]string
	if err := json.Unmarshal(b, &fields); err != nil {
		return err
	}
	*p = TimelineProfile{fields[Current().VariantKey], fields["Cut"], fields["Projection"]}
	return nil
}

// ReleaseTraits holds supplemental labels which do not affect timeline equality.
type ReleaseTraits struct{ Special, ChineseSub bool }

// DomainSpec supplies fixed installation, protocol and parsing policy.
// Notes: install once before the first use. Callbacks must be concurrency-safe.
type DomainSpec struct {
	Name, DataName, AppID, Version                                                  string
	Scheme, HeaderPrefix, RegistryName, LaunchLabel, DesktopFile                    string
	WorkHashPrefix, RootHashPrefix, PairPrefix, BundleMagic, VariantKey, ProfileKey string
	Parse                                                                           func(string) ParsedCode
	ParsePath                                                                       func(string) (ParsedCode, bool)
	Profile                                                                         func(string) TimelineProfile
	Traits                                                                          func(string) ReleaseTraits
	Kind                                                                            func(TimelineProfile) string
	Label                                                                           func(TimelineProfile, ReleaseTraits) string
	Stem                                                                            func(string) string
}

var configured atomic.Pointer[DomainSpec]

// Default returns standalone settings for a file-only library with no catalog matcher.
func Default() DomainSpec {
	return DomainSpec{Name: "Media Core", DataName: "Media-Core", AppID: "org.example.mediacore", Version: "dev",
		Scheme: "media", HeaderPrefix: "X-Media-", RegistryName: "MediaCore", LaunchLabel: "org.example.mediacore", DesktopFile: "media-core.desktop",
		WorkHashPrefix: "media:work:v1:", RootHashPrefix: "media:root:v1:", PairPrefix: "media-pair-v1:", BundleMagic: "MCORENC1", VariantKey: "Variant", ProfileKey: "timelineProfile",
		Parse:     func(s string) ParsedCode { return ParsedCode{Namespace: "local", Raw: s} },
		ParsePath: func(s string) (ParsedCode, bool) { return Current().Parse(s), false },
		Profile:   func(string) TimelineProfile { return TimelineProfile{} }, Traits: func(string) ReleaseTraits { return ReleaseTraits{} },
		Kind: func(TimelineProfile) string { return "standard" }, Label: func(TimelineProfile, ReleaseTraits) string { return "" }, Stem: func(string) string { return "" }}
}

// Install freezes a complete policy for this process before opening a store or starting workers.
// Notes: programming errors are fatal because changing policy mid-session can split persisted IDs.
func Install(s DomainSpec) {
	if s.ProfileKey == "" {
		s.ProfileKey = "timelineProfile"
	}
	if s.Scheme == "" || strings.ContainsAny(s.Scheme, `/\.`) || s.WorkHashPrefix == "" || s.RootHashPrefix == "" || s.HeaderPrefix == "" || s.PairPrefix == "" || len(s.BundleMagic) != 8 || s.VariantKey == "" || s.Parse == nil || s.ParsePath == nil || s.Profile == nil || s.Traits == nil || s.Kind == nil || s.Label == nil || s.Stem == nil {
		panic("domain: incomplete policy")
	}
	if !configured.CompareAndSwap(nil, &s) {
		panic("domain: policy already in use")
	}
}

// Current returns a value copy of the process policy, freezing standalone defaults on first use.
func Current() DomainSpec {
	if spec := configured.Load(); spec != nil {
		return *spec
	}
	s := Default()
	configured.CompareAndSwap(nil, &s)
	return *configured.Load()
}

// Hidden builds a reserved name inside a managed library root.
func Hidden(suffix string) string { return "." + Current().Scheme + "-" + suffix }

// Header returns the host's HTTP extension header name.
func Header(suffix string) string { return Current().HeaderPrefix + suffix }
