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
	"errors"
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
	return standInServerURL(t, []byte{0, 0, 0, 2, 0, byte(status)}) // size, version, status
}

// standInServerURL starts a stand-in server that reads every login, answers
// it with these bytes, if any, and closes the connection.
func standInServerURL(t *testing.T, answer []byte) string {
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
				conn.Write(answer)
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

// The status with which the server refused the login reaches the caller in a
// LoginError, also when another host failed for another reason.
func TestRefusedLoginHasTheStatus(t *testing.T) {
	for _, status := range []wire.LoginStatus{
		wire.LoginAuthenticationFailure, wire.LoginRejoiningNode, wire.LoginAccountLocked, wire.LoginAccountExpired, 11,
	} {
		refusing, offline := refusingServerURL(t, int8(status)), closedPortURL(t)
		for _, hosts := range [][]string{{refusing}, {refusing, offline}, {offline, refusing}} {
			_, err := OpenConnWithConfig(strings.Join(hosts, ","), ClientConfig{ConnectTimeout: time.Second})
			var refused *wire.LoginError
			if !errors.As(err, &refused) || refused.Status != status {
				t.Errorf("status %d, hosts %v: OpenConnWithConfig error = %v, want a LoginError with the status",
					status, hosts, err)
			}
		}
	}
}

// A connection that fails before the login has no LoginError and is not an
// ErrLoginFailed.
func TestFailedConnectionHasNoLoginError(t *testing.T) {
	_, err := OpenConnWithConfig(closedPortURL(t), ClientConfig{ConnectTimeout: time.Second})
	var refused *wire.LoginError
	if err == nil || errors.As(err, &refused) || errors.Is(err, ErrLoginFailed) {
		t.Errorf("OpenConnWithConfig error = %v, want an error without a LoginError that is not an ErrLoginFailed", err)
	}
}

// A login that fails is an ErrLoginFailed, whether the server refuses it or
// closes the connection without an answer, and also when another host failed
// for another reason.
func TestFailedLoginIsErrLoginFailed(t *testing.T) {
	refusing, silent := refusingServerURL(t, int8(wire.LoginAccountLocked)), standInServerURL(t, nil)
	offline := closedPortURL(t)
	for _, hosts := range [][]string{{refusing}, {silent}, {refusing, offline}, {offline, silent}} {
		_, err := OpenConnWithConfig(strings.Join(hosts, ","), ClientConfig{ConnectTimeout: time.Second})
		if !errors.Is(err, ErrLoginFailed) {
			t.Errorf("hosts %v: OpenConnWithConfig error = %v, want an ErrLoginFailed", hosts, err)
		}
	}

	// A login without an answer has no status
	_, err := OpenConnWithConfig(silent, ClientConfig{ConnectTimeout: time.Second})
	var refused *wire.LoginError
	if errors.As(err, &refused) {
		t.Errorf("OpenConnWithConfig error = %v, want an error without a LoginError", err)
	}
}

// The message of a failed login is the one that callers match on.
func TestFailedLoginKeepsItsMessage(t *testing.T) {
	refusing := refusingServerURL(t, int8(wire.LoginAccountLocked))
	_, err := OpenConnWithConfig(refusing, ClientConfig{ConnectTimeout: time.Second})
	want := "No valid connections failed to login to server " + strings.TrimPrefix(refusing, "voltdb://") + ": Account is locked"
	if err == nil || err.Error() != want {
		t.Errorf("OpenConnWithConfig error = %v, want %q", err, want)
	}
}
