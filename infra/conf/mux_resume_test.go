package conf_test

import (
	"encoding/json"
	"strings"
	"testing"

	"github.com/xtls/xray-core/common/mux"
	. "github.com/xtls/xray-core/infra/conf"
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
	if p := mux.LookupResumePolicy(tag); p.Enabled {
		t.Fatal("failed Build() must not register resume policy in global registry")
	}
}

func TestMuxResumeWithXDriveSkipsAutoNativeMultiplex(t *testing.T) {
	tag := "xdrive-legacy-mux-resume-test"
	defer mux.UnregisterResumePolicy(tag)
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
		"mux": {"enabled": true, "concurrency": 8},
		"muxResume": {"enabled": true}
	}`
	var c OutboundDetourConfig
	if err := json.Unmarshal([]byte(input), &c); err != nil {
		t.Fatal(err)
	}
	built, err := c.Build()
	if err != nil {
		t.Fatalf("xdrive + legacy mux + muxResume failed to build: %v", err)
	}
	proxyCfg, err := built.ProxySettings.GetInstance()
	if err != nil {
		t.Fatal(err)
	}
	if vc := proxyCfg.(*vlessoutbound.Config); vc.Multiplex != nil {
		t.Fatalf("xdrive with legacy mux enabled must not auto-inject native multiplex (would double-mux): %v", vc.Multiplex)
	}
	if p := mux.LookupResumePolicy(tag); !p.Enabled {
		t.Fatal("resume policy was not registered for xdrive + muxResume outbound")
	}
}
