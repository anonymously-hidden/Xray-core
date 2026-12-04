package inbound

import (
	"context"
	"strings"
	"testing"

	"github.com/xtls/xray-core/common/protocol"
	"github.com/xtls/xray-core/proxy"
	"github.com/xtls/xray-core/proxy/vless"
	vlessinbound "github.com/xtls/xray-core/proxy/vless/inbound"
)

func TestXDriveMultiplexTypedInboundCannotBypassDispatcherWithFallback(t *testing.T) {
	config := &vlessinbound.Config{Decryption: "present", Fallbacks: []*vlessinbound.Fallback{{}}}
	if err := validateXDriveMultiplexInbound(config); err == nil || !strings.Contains(err.Error(), "fallback") {
		t.Fatalf("expected the typed encrypted fallback to be rejected, got %v", err)
	}
}

type recordingUserManager struct {
	proxy.UserManager
	added []*protocol.MemoryUser
}

func (u *recordingUserManager) AddUser(_ context.Context, user *protocol.MemoryUser) error {
	u.added = append(u.added, user)
	return nil
}

func TestXDriveMultiplexUserAPIRejectsReverseAndVisionBeforeAdding(t *testing.T) {
	base := &recordingUserManager{}
	h := &AlwaysOnInboundHandler{xdriveUsers: &xdriveTCPUsers{UserManager: base}}
	manager := h.GetInbound().(proxy.UserManager)
	for _, account := range []*vless.MemoryAccount{{Reverse: &vless.Reverse{Tag: "reverse"}}, {Flow: vless.XRV}} {
		if err := manager.AddUser(context.Background(), &protocol.MemoryUser{Account: account}); err == nil {
			t.Fatal("an incompatible user reached the manager")
		}
	}
	valid := &protocol.MemoryUser{Account: &vless.MemoryAccount{}}
	if err := manager.AddUser(context.Background(), valid); err != nil {
		t.Fatal(err)
	}
	if len(base.added) != 1 || base.added[0] != valid {
		t.Fatalf("forwarded %d users", len(base.added))
	}
}
