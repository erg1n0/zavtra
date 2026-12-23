package svitlo

import (
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"sort"
	"strings"
)

// PageContractVersion is the versioned Svitlo page contract implemented here.
const PageContractVersion = "svitlo-page-v1"

// QueueBinding maps one exact visible external queue identity in a profile to
// its durable queue key.
type QueueBinding struct {
	ExternalID string
	QueueKey   string
}

// Profile is one approved, versioned Svitlo regional operator page contract.
type Profile struct {
	ID          string
	Version     string
	Digest      string
	Region      string
	Operator    string
	RegionLabel string
	Endpoint    string
	Bindings    []QueueBinding
}

var approvedProfiles = buildApprovedProfiles()

// ApprovedProfiles returns a defensive copy of the four approved profiles.
func ApprovedProfiles() map[string]Profile {
	result := make(map[string]Profile, len(approvedProfiles))
	for id, profile := range approvedProfiles {
		result[id] = cloneProfile(profile)
	}
	return result
}

func buildApprovedProfiles() map[string]Profile {
	staticQueues := []string{"1.1", "1.2", "2.1", "2.2", "3.1", "3.2", "4.1", "4.2", "5.1", "5.2", "6.1", "6.2"}
	dnemQueues := []string{
		"1.1", "2.1", "3.1", "4.1", "5.1", "6.1", "7.1", "8.1", "9.1",
		"10.1", "11.1", "12.1", "13.1", "14.1", "15.1", "16.1", "17.1", "18.1",
	}
	build := func(id, region, operator, label, endpoint string, keys []string, suffix string) Profile {
		bindings := make([]QueueBinding, len(keys))
		for i, key := range keys {
			external := key
			if suffix != "" {
				external = key + " (" + suffix + ")"
			}
			bindings[i] = QueueBinding{ExternalID: external, QueueKey: key}
		}
		sort.Slice(bindings, func(i, j int) bool { return bindings[i].ExternalID < bindings[j].ExternalID })
		profile := Profile{
			ID: id, Version: PageContractVersion, Region: region, Operator: operator,
			RegionLabel: label, Endpoint: endpoint, Bindings: bindings,
		}
		profile.Digest = profileDigest(profile)
		return profile
	}
	return map[string]Profile{
		"mykolaiv": build("mykolaiv", "mykolaiv", "mykolaivoblenergo", "Миколаївська область",
			"https://svitlo.day/oblast/mykolaivska", staticQueues, ""),
		"dnipro-dnem": build("dnipro-dnem", "dnipro", "dnem", "Дніпропетровська область",
			"https://svitlo.day/oblast/dnipropetrovska", dnemQueues, "ДТЕК"),
		"dnipro-cek": build("dnipro-cek", "dnipro", "tsek", "Дніпропетровська область",
			"https://svitlo.day/oblast/dnipropetrovska", staticQueues, "ЦЕК"),
		"odesa": build("odesa", "odesa", "dtek-odesa", "Одеська область",
			"https://svitlo.day/oblast/odeska", staticQueues, ""),
	}
}

func cloneProfile(p Profile) Profile {
	copy := p
	copy.Bindings = append([]QueueBinding(nil), p.Bindings...)
	return copy
}

func profileDigest(p Profile) string {
	h := sha256.New()
	write := func(name, value string) {
		fmt.Fprintf(h, "%s=%d:%s\n", name, len(value), value)
	}
	write("version", PageContractVersion)
	write("id", p.ID)
	write("region", p.Region)
	write("operator", p.Operator)
	write("region_label", p.RegionLabel)
	write("endpoint", p.Endpoint)
	bindings := append([]QueueBinding(nil), p.Bindings...)
	sort.Slice(bindings, func(i, j int) bool {
		if bindings[i].ExternalID == bindings[j].ExternalID {
			return bindings[i].QueueKey < bindings[j].QueueKey
		}
		return bindings[i].ExternalID < bindings[j].ExternalID
	})
	for _, binding := range bindings {
		write("external", binding.ExternalID)
		write("queue", binding.QueueKey)
	}
	return hex.EncodeToString(h.Sum(nil))
}

func approvedProfile(input Profile) (Profile, error) {
	approved, ok := approvedProfiles[input.ID]
	if !ok {
		return Profile{}, rejectf("unapproved svitlo profile")
	}
	if !profilesEqual(input, approved) {
		return Profile{}, rejectf("profile does not match approved contract")
	}
	if len(approved.Digest) != 64 || strings.Trim(approved.Digest, "0123456789abcdef") != "" {
		return Profile{}, rejectf("invalid approved profile digest")
	}
	if profileDigest(approved) != approved.Digest {
		return Profile{}, rejectf("profile digest mismatch")
	}
	return cloneProfile(approved), nil
}

func profilesEqual(a, b Profile) bool {
	if a.ID != b.ID || a.Version != b.Version || a.Digest != b.Digest ||
		a.Region != b.Region || a.Operator != b.Operator ||
		a.RegionLabel != b.RegionLabel || a.Endpoint != b.Endpoint ||
		len(a.Bindings) != len(b.Bindings) {
		return false
	}
	for i := range a.Bindings {
		if a.Bindings[i] != b.Bindings[i] {
			return false
		}
	}
	return true
}

func (p Profile) bindingFor(externalID string) (QueueBinding, bool) {
	for _, binding := range p.Bindings {
		if binding.ExternalID == externalID {
			return binding, true
		}
	}
	return QueueBinding{}, false
}

func approvedSiblingBinding(profile Profile, externalID string) bool {
	for id, other := range approvedProfiles {
		if id == profile.ID || other.Endpoint != profile.Endpoint || other.Region != profile.Region {
			continue
		}
		if _, ok := other.bindingFor(externalID); ok {
			return true
		}
	}
	return false
}
