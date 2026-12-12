package conf_test

import (
	"encoding/json"
	"strings"
	"testing"
	"time"

	. "github.com/xtls/xray-core/infra/conf"
	"github.com/xtls/xray-core/proxy/vless/multiplex"
	vlessoutbound "github.com/xtls/xray-core/proxy/vless/outbound"
)

func TestMuxResumeConfigDefaults(t *testing.T) {
	c := &MuxResumeConfig{Enabled: true}
	p := c.ToPolicy()
	if !p.Enabled {
		t.Fatal("enabled policy must be enabled")
	}
	if p.SuspendTimeout.Seconds() != 10 {
		t.Fatalf("default suspend timeout, got %v", p.SuspendTimeout)
	}
	if p.MaxStreamBuffer != 256*1024 || p.MaxWorkerBuffer != 4*1024*1024 {
		t.Fatal("default buffer caps")
	}
	if d := (&MuxResumeConfig{}).ToPolicy(); d.Enabled {
		t.Fatal("disabled config must stay disabled")
	}
}

func TestMuxResumeRequiresTag(t *testing.T) {
	c := &OutboundDetourConfig{Protocol: "freedom", MuxResume: &MuxResumeConfig{Enabled: true}}
	if _, err := c.Build(); err == nil || !strings.Contains(err.Error(), `"tag"`) {
		t.Fatalf("tag-less muxResume must fail loudly, got %v", err)
	}
}

func TestMuxResumeRejectsVision(t *testing.T) {
	raw := json.RawMessage(`{"address":"example.com","port":443,"id":"27848739-7e62-4138-9fd3-098a63964b6b","flow":"xtls-rprx-vision","encryption":"none"}`)
	c := &OutboundDetourConfig{Tag: "v", Protocol: "vless", Settings: &raw, MuxResume: &MuxResumeConfig{Enabled: true}}
	if _, err := c.Build(); err == nil || !strings.Contains(err.Error(), "vision") {
		t.Fatalf("vision+muxResume must fail loudly, got %v", err)
	}
}

func TestVLessVisionFlowDetect(t *testing.T) {
	if (&VLessOutboundConfig{Flow: "xtls-rprx-vision"}).HasVisionFlow() != true {
		t.Fatal("vision flow not detected")
	}
	if (&VLessOutboundConfig{Flow: "xtls-rprx-vision-udp443"}).HasVisionFlow() != true {
		t.Fatal("vision-udp443 flow not detected")
	}
	if (&VLessOutboundConfig{}).HasVisionFlow() {
		t.Fatal("empty config must not report vision")
	}
}

func TestMuxResumeConfigClamps(t *testing.T) {
	p := (&MuxResumeConfig{Enabled: true, SuspendTimeoutSec: 60, AckEveryMs: 5000, AckTimeoutSec: 1}).ToPolicy()
	if p.SuspendTimeout.Seconds() != 10 {
		t.Fatalf("suspend timeout must clamp to 10s, got %v", p.SuspendTimeout)
	}
	if p.AckEveryMs != 1000 {
		t.Fatalf("ackEveryMs must clamp to 1000, got %v", p.AckEveryMs)
	}
	if p.AckTimeout.Seconds() != 3 {
		t.Fatalf("ackTimeout must clamp to 3s, got %v", p.AckTimeout)
	}
	p2 := (&MuxResumeConfig{Enabled: true, MaxStreamBufferKB: 4096, MaxWorkerBufferMB: 1}).ToPolicy()
	if p2.MaxWorkerBuffer < p2.MaxStreamBuffer {
		t.Fatalf("maxWorkerBuffer (%d) must be >= maxStreamBuffer (%d)", p2.MaxWorkerBuffer, p2.MaxStreamBuffer)
	}
}

func TestMuxResumeBuildFailureDoesNotRegisterPolicy(t *testing.T) {
	tag := "failed-vision-outbound-no-register"
	raw := json.RawMessage(`{"address":"example.com","port":443,"id":"27848739-7e62-4138-9fd3-098a63964b6b","flow":"xtls-rprx-vision","encryption":"none"}`)
	c := &OutboundDetourConfig{Tag: tag, Protocol: "vless", Settings: &raw, MuxResume: &MuxResumeConfig{Enabled: true}}
	if _, err := c.Build(); err == nil {
		t.Fatal("expected build failure for vision+muxResume")
	}
	if p := multiplex.LookupResumePolicy(tag); p.Enabled {
		t.Fatal("failed Build() must not register resume policy in global registry")
	}
}

func TestMuxResumeWithXDriveAutoNativeMultiplex(t *testing.T) {
	tag := "xdrive-mux-resume-test"
	defer multiplex.UnregisterResumePolicy(tag)
	input := `{
		"tag": "` + tag + `",
		"protocol": "vless",
		"settings": {
			"address": "127.0.0.1",
			"port": 443,
			"id": "27848739-7e62-4138-9fd3-098a63964b6b",
			"encryption": "mlkem768x25519plus.native.0rtt.XKbaq1BuzJKKKPxZbwgRpn-gYQbnhrYketgezASCL1I"
		},
		"streamSettings": {
			"network": "xdrive",
			"xdriveSettings": {"remoteFolder": "f", "service": "local"}
		},
		"muxResume": {"enabled": true}
	}`
	var c OutboundDetourConfig
	if err := json.Unmarshal([]byte(input), &c); err != nil {
		t.Fatal(err)
	}
	built, err := c.Build()
	if err != nil {
		t.Fatalf("xdrive + muxResume failed to build: %v", err)
	}
	proxyCfg, err := built.ProxySettings.GetInstance()
	if err != nil {
		t.Fatal(err)
	}
	if vc := proxyCfg.(*vlessoutbound.Config); vc.Multiplex == nil || vc.Multiplex.MaxInnerConns != 128 {
		t.Fatalf("xdrive must auto-inject native multiplex with MaxInnerConns=128, got %v", vc.Multiplex)
	}
	if p := multiplex.LookupResumePolicy(tag); !p.Enabled {
		t.Fatal("resume policy was not registered for xdrive + muxResume outbound")
	}
}

func TestXTCPConfigDefaults(t *testing.T) {
	if d := (&XTCPConfig{}).ToPolicy(); d.Enabled {
		t.Fatal("disabled xtcp config must stay disabled")
	}
	if d := (*XTCPConfig)(nil).ToPolicy(); d.Enabled {
		t.Fatal("nil xtcp config must stay disabled")
	}

	want := multiplex.DefaultXTCPPolicy()
	want.Enabled = true
	got := (&XTCPConfig{Enabled: true}).ToPolicy()
	if got != want {
		t.Fatalf("default xtcp policy mismatch: got %+v, want %+v", got, want)
	}

	custom := (&XTCPConfig{
		Enabled:         true,
		FastThreshold:   3,
		BurstThreshold:  6,
		BurstWindowMs:   250,
		MaxReorderBytes: 1024 * 1024,
	}).ToPolicy()
	if !custom.Enabled ||
		custom.FastThreshold != 3 ||
		custom.BurstThreshold != 6 ||
		custom.BurstWindow != 250*time.Millisecond ||
		custom.MaxReorderBytes != 1024*1024 {
		t.Fatalf("custom xtcp policy overrides not applied: %+v", custom)
	}
}

func TestXTCPRequiresTag(t *testing.T) {
	c := &OutboundDetourConfig{Protocol: "freedom", XTCP: &XTCPConfig{Enabled: true}}
	if _, err := c.Build(); err == nil || !strings.Contains(err.Error(), `"tag"`) {
		t.Fatalf("tag-less xtcp must fail loudly, got %v", err)
	}
}

func TestXTCPRejectsVision(t *testing.T) {
	raw := json.RawMessage(`{"address":"example.com","port":443,"id":"27848739-7e62-4138-9fd3-098a63964b6b","flow":"xtls-rprx-vision","encryption":"none"}`)
	c := &OutboundDetourConfig{Tag: "v-xtcp", Protocol: "vless", Settings: &raw, XTCP: &XTCPConfig{Enabled: true}}
	if _, err := c.Build(); err == nil || !strings.Contains(err.Error(), "vision") {
		t.Fatalf("vision+xtcp must fail loudly, got %v", err)
	}
}

func TestXTCPBuildFailureDoesNotRegisterPolicy(t *testing.T) {
	tag := "failed-vision-outbound-xtcp-no-register"
	raw := json.RawMessage(`{"address":"example.com","port":443,"id":"27848739-7e62-4138-9fd3-098a63964b6b","flow":"xtls-rprx-vision","encryption":"none"}`)
	c := &OutboundDetourConfig{Tag: tag, Protocol: "vless", Settings: &raw, XTCP: &XTCPConfig{Enabled: true}}
	if _, err := c.Build(); err == nil {
		t.Fatal("expected build failure for vision+xtcp")
	}
	if p := multiplex.LookupXTCPPolicy(tag); p.Enabled {
		t.Fatal("failed Build() must not register xtcp policy in global registry")
	}
}

func TestXTCPWithVLessMultiplex(t *testing.T) {
	tag := "vless-mux-xtcp-test"
	defer multiplex.UnregisterXTCPPolicy(tag)
	input := `{
		"tag": "` + tag + `",
		"protocol": "vless",
		"settings": {
			"address": "127.0.0.1",
			"port": 443,
			"id": "27848739-7e62-4138-9fd3-098a63964b6b",
			"encryption": "none",
			"multiplex": {"maxInnerConns": 32}
		},
		"xtcp": {
			"enabled": true,
			"fastThreshold": 3,
			"burstThreshold": 5,
			"burstWindowMs": 250,
			"maxReorderBytes": 1048576
		}
	}`
	var c OutboundDetourConfig
	if err := json.Unmarshal([]byte(input), &c); err != nil {
		t.Fatal(err)
	}
	if _, err := c.Build(); err != nil {
		t.Fatalf("vless multiplex + xtcp failed to build: %v", err)
	}
	p := multiplex.LookupXTCPPolicy(tag)
	if !p.Enabled || p.FastThreshold != 3 || p.BurstThreshold != 5 || p.BurstWindow != 250*time.Millisecond || p.MaxReorderBytes != 1048576 {
		t.Fatalf("xtcp policy not registered with expected overrides: %+v", p)
	}
}

func TestXTCPWithXDriveAutoNativeMultiplex(t *testing.T) {
	tag := "xdrive-xtcp-test"
	defer multiplex.UnregisterXTCPPolicy(tag)
	input := `{
		"tag": "` + tag + `",
		"protocol": "vless",
		"settings": {
			"address": "127.0.0.1",
			"port": 443,
			"id": "27848739-7e62-4138-9fd3-098a63964b6b",
			"encryption": "mlkem768x25519plus.native.0rtt.XKbaq1BuzJKKKPxZbwgRpn-gYQbnhrYketgezASCL1I"
		},
		"streamSettings": {
			"network": "xdrive",
			"xdriveSettings": {"remoteFolder": "f", "service": "local"}
		},
		"xtcp": {"enabled": true}
	}`
	var c OutboundDetourConfig
	if err := json.Unmarshal([]byte(input), &c); err != nil {
		t.Fatal(err)
	}
	built, err := c.Build()
	if err != nil {
		t.Fatalf("xdrive + xtcp failed to build: %v", err)
	}
	proxyCfg, err := built.ProxySettings.GetInstance()
	if err != nil {
		t.Fatal(err)
	}
	if vc := proxyCfg.(*vlessoutbound.Config); vc.Multiplex == nil || vc.Multiplex.MaxInnerConns != 128 {
		t.Fatalf("xdrive must auto-inject native multiplex with MaxInnerConns=128, got %v", vc.Multiplex)
	}
	if p := multiplex.LookupXTCPPolicy(tag); !p.Enabled {
		t.Fatal("xtcp policy was not registered for xdrive + xtcp outbound")
	}
}
