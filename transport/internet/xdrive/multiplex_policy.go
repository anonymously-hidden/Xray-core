package xdrive

import (
	"github.com/xtls/xray-core/common/errors"
	"github.com/xtls/xray-core/common/net"
	"github.com/xtls/xray-core/common/protocol"
	"github.com/xtls/xray-core/proxy/vless"
)

// MultiplexAllowsTarget confines the experimental route to ordinary VLESS TCP.
func MultiplexAllowsTarget(target net.Destination) bool {
	if target.Network != net.Network_TCP || !target.IsValid() {
		return false
	}
	switch target.Address.String() {
	case "v1.mux.cool", "v1.rvs.cool":
		return false
	}
	return true
}

// ValidateMultiplexUser checks the VLESS account before a handler can start
// Reverse or use a flow other than ordinary encrypted TCP on this route.
func ValidateMultiplexUser(user *protocol.MemoryUser, outbound bool) error {
	if user == nil {
		return errors.New("xdrive multiplex needs a VLESS user")
	}
	account, ok := user.Account.(*vless.MemoryAccount)
	if !ok || account == nil {
		return errors.New("xdrive multiplex needs a VLESS user")
	}
	if account.Reverse != nil || account.Flow != "" {
		return errors.New("xdrive multiplex requires VLESS Reverse and Vision to be disabled")
	}
	if outbound && (account.Encryption == "" || account.Encryption == "none" || account.Testpre != 0) {
		return errors.New("xdrive multiplex requires VLESS encryption without testpre")
	}
	return nil
}
