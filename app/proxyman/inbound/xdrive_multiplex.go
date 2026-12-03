package inbound

import (
	"context"

	"github.com/xtls/xray-core/common/errors"
	"github.com/xtls/xray-core/common/net"
	"github.com/xtls/xray-core/common/protocol"
	"github.com/xtls/xray-core/core"
	"github.com/xtls/xray-core/features/routing"
	"github.com/xtls/xray-core/proxy"
	vlessinbound "github.com/xtls/xray-core/proxy/vless/inbound"
	"github.com/xtls/xray-core/transport"
	"github.com/xtls/xray-core/transport/internet/xdrive"
)

type xdriveTCPDispatcher struct{ routing.Dispatcher }

func newXDriveTCPDispatcher(ctx context.Context) (*xdriveTCPDispatcher, error) {
	dispatch := &xdriveTCPDispatcher{}
	err := core.RequireFeatures(ctx, func(base routing.Dispatcher) { dispatch.Dispatcher = base })
	return dispatch, err
}

func (d *xdriveTCPDispatcher) Dispatch(ctx context.Context, target net.Destination) (*transport.Link, error) {
	if !xdrive.MultiplexAllowsTarget(target) {
		return nil, errors.New("xdrive multiplex inbound accepts only ordinary VLESS TCP")
	}
	return d.Dispatcher.Dispatch(ctx, target)
}

func (d *xdriveTCPDispatcher) DispatchLink(ctx context.Context, target net.Destination, link *transport.Link) error {
	if !xdrive.MultiplexAllowsTarget(target) {
		return errors.New("xdrive multiplex inbound accepts only ordinary VLESS TCP")
	}
	return d.Dispatcher.DispatchLink(ctx, target, link)
}

func validateXDriveMultiplexInbound(config any) error {
	settings, ok := config.(*vlessinbound.Config)
	if !ok || settings.GetDecryption() == "" || settings.GetDecryption() == "none" {
		return errors.New("xdrive multiplex inbound requires VLESS decryption")
	}
	// The JSON VLESS builder already treats decryption and fallback as
	// exclusive. Preserve that boundary for typed API configurations too.
	if len(settings.GetFallbacks()) != 0 {
		return errors.New("VLESS decryption and fallback cannot be used together")
	}
	for _, configured := range settings.GetUsers() {
		if configured == nil {
			return errors.New("xdrive multiplex needs a VLESS user")
		}
		user, err := configured.ToMemoryUser()
		if err != nil {
			return err
		}
		if err := xdrive.ValidateMultiplexUser(user, false); err != nil {
			return err
		}
	}
	return nil
}

// Keep the user-management API on this inbound subject to the same policy.
type xdriveTCPUsers struct {
	proxy.Inbound
	proxy.UserManager
}

func (u *xdriveTCPUsers) AddUser(ctx context.Context, user *protocol.MemoryUser) error {
	if err := xdrive.ValidateMultiplexUser(user, false); err != nil {
		return err
	}
	return u.UserManager.AddUser(ctx, user)
}
