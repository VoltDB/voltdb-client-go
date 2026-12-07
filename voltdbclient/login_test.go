/* This file is part of VoltDB.
 * Copyright (C) 2026 Volt Active Data Inc.
 *
 * This program is free software: you can redistribute it and/or modify
 * it under the terms of the GNU Affero General Public License as
 * published by the Free Software Foundation, either version 3 of the
 * License, or (at your option) any later version.
 *
 * This program is distributed in the hope that it will be useful,
 * but WITHOUT ANY WARRANTY; without even the implied warranty of
 * MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE.  See the
 * GNU Affero General Public License for more details.
 *
 * You should have received a copy of the GNU Affero General Public License
 * along with VoltDB.  If not, see <http://www.gnu.org/licenses/>.
 */

package voltdbclient

import (
	"net"
	"strings"
	"testing"
	"time"

	"github.com/VoltDB/voltdb-client-go/wire"
)

// refusingServerURL starts a stand-in server that answers every login with
// this status.
func refusingServerURL(t *testing.T, status int8) string {
	t.Helper()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { l.Close() })
	go func() {
		for {
			conn, err := l.Accept()
			if err != nil {
				return
			}
			if _, err := wire.NewDecoder(conn).Message(); err == nil {
				conn.Write([]byte{0, 0, 0, 2, 0, byte(status)}) // size, version, status
			}
			conn.Close()
		}
	}()
	return "voltdb://" + l.Addr().String()
}

// The reason the server gave for refusing the login reaches the caller.
func TestRefusedLoginNamesTheReason(t *testing.T) {
	for status, reason := range map[int8]string{9: "Account is locked", 10: "Account has expired"} {
		_, err := OpenConnWithConfig(refusingServerURL(t, status), ClientConfig{ConnectTimeout: time.Second})
		if err == nil || !strings.Contains(err.Error(), "failed to login to server") ||
			!strings.HasSuffix(err.Error(), ": "+reason) {
			t.Errorf("status %d: OpenConnWithConfig error = %v, want a failed login naming %q", status, err, reason)
		}
	}
}

// When no host can be connected to, the error names every host's failure,
// whichever host fails last.
func TestEveryFailedHostIsNamed(t *testing.T) {
	locked, offline := refusingServerURL(t, 9), closedPortURL(t)
	for _, hosts := range [][]string{{locked, offline}, {offline, locked}} {
		_, err := OpenConnWithConfig(strings.Join(hosts, ","), ClientConfig{ConnectTimeout: time.Second})
		if err == nil || !strings.Contains(err.Error(), "failed to login to server") ||
			!strings.Contains(err.Error(), ": Account is locked") ||
			!strings.Contains(err.Error(), strings.TrimPrefix(offline, "voltdb://")) {
			t.Errorf("hosts %v: OpenConnWithConfig error = %v, want the locked account and the offline host", hosts, err)
		}
	}
}
