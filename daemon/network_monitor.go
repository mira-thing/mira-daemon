package daemon

import (
	"net"
	"time"

	"github.com/vishvananda/netlink"

	librespot "github.com/devgianlu/go-librespot"
)

const (
	networkMonitorTarget = "1.1.1.1"
	onlineProbeInterval  = 20 * time.Second
	offlineProbeInterval = 5 * time.Second
)

// linkUp reports whether a network interface exists and is up
func linkUp(name string) bool {
	link, err := netlink.LinkByName(name)
	if err != nil {
		return false
	}
	attrs := link.Attrs()
	return attrs.Flags&net.FlagUp != 0 && attrs.OperState != netlink.OperDown
}

// hasDefaultRoute reports whether an IPv4 default route exists
func hasDefaultRoute() bool {
	routes, err := netlink.RouteList(nil, netlink.FAMILY_V4)
	if err != nil {
		return false
	}
	for _, r := range routes {
		if r.Gw != nil && (r.Dst == nil || r.Dst.String() == "0.0.0.0/0") {
			return true
		}
	}
	return false
}

// hasLinkAndRoute reports whether a primary network interface is up with a default route.
// Used as a zero-packet fast path to detect offline state when links/routes are down.
func hasLinkAndRoute() bool {
	if !linkUp("usb0") && !linkUp("usb1") && !linkUp("bnep0") {
		return false
	}
	return hasDefaultRoute()
}

// tcpProbe verifies real internet reachability via a TCP connect to 1.1.1.1:443
// without generating ICMP echo traffic.
func tcpProbe() bool {
	conn, err := net.DialTimeout("tcp", networkMonitorTarget+":443", 1200*time.Millisecond)
	if err != nil {
		return false
	}
	_ = conn.Close()
	return true
}

type netProbeState struct {
	lastProbe   time.Time
	lastProbeOK bool
	hadLink     bool
}

func (s *netProbeState) check(now time.Time, online, emitted bool, linkAndRoute func() bool, probe func() bool) bool {
	if !linkAndRoute() {
		s.hadLink = false
		s.lastProbeOK = false
		s.lastProbe = time.Time{}
		return false
	}

	linkJustCameUp := !s.hadLink
	s.hadLink = true

	if !linkJustCameUp && !s.lastProbe.IsZero() {
		if online && s.lastProbeOK && now.Sub(s.lastProbe) < onlineProbeInterval {
			return true
		}
		if !online && emitted && !s.lastProbeOK && now.Sub(s.lastProbe) < offlineProbeInterval {
			return false
		}
	}

	ok := probe()
	s.lastProbe = now
	s.lastProbeOK = ok
	return ok
}

// startNetworkMonitor monitors network availability using local link/route state as a fast
// path to offline and periodic TCP reachability checks while a link is up.
func startNetworkMonitor(log librespot.Logger, server ApiServer, onTransition func(online bool)) {
	const (
		interval       = 1 * time.Second
		failThreshold  = 3
		rebroadcastSec = 15
	)

	go func() {
		var (
			online        bool
			failCount     int
			emitted       bool
			tickSinceEmit int
			probeState    netProbeState
		)

		emit := func(status string) {
			server.Emit(&ApiEvent{
				Type: ApiEventTypeNetworkStatus,
				Data: map[string]any{
					"status": status,
					"usb":    linkUp("usb0"),
					"bt":     linkUp("bnep0"),
				},
			})
			tickSinceEmit = 0
		}

		for {
			ok := probeState.check(time.Now(), online, emitted, hasLinkAndRoute, tcpProbe)
			if ok {
				failCount = 0
				if !online || !emitted {
					online = true
					emitted = true
					log.Info("network: online")
					emit("online")
					if onTransition != nil {
						onTransition(true)
					}
				}
			} else {
				failCount++
				if failCount >= failThreshold && (online || !emitted) {
					online = false
					emitted = true
					log.Warn("network: offline")
					emit("offline")
					if onTransition != nil {
						onTransition(false)
					}
				}
			}

			// re-broadcast for late WS clients, only once we've determined a state
			if emitted {
				tickSinceEmit++
				if tickSinceEmit >= rebroadcastSec {
					if online {
						emit("online")
					} else {
						emit("offline")
					}
				}
			}

			time.Sleep(interval)
		}
	}()
}
