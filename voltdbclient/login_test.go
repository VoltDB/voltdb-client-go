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
	"crypto/tls"
	"errors"
	"net"
	"os"
	"strings"
	"sync"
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

// silentServerURL starts a stand-in server that accepts connections but never
// answers, like a wedged node or a port-forward with nothing behind it.
func silentServerURL(t *testing.T) string {
	t.Helper()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	var mu sync.Mutex
	var conns []net.Conn
	t.Cleanup(func() {
		l.Close()
		mu.Lock()
		defer mu.Unlock()
		for _, c := range conns {
			c.Close()
		}
	})
	go func() {
		for {
			conn, err := l.Accept()
			if err != nil {
				return
			}
			mu.Lock()
			conns = append(conns, conn)
			mu.Unlock()
		}
	}()
	return "voltdb://" + l.Addr().String()
}

// A server that accepts the connection but never answers the TLS handshake or
// the login makes opening the connection fail within the connect timeout, and
// the failure is a timeout, not a failed login.
func TestSilentServerTimesOut(t *testing.T) {
	const connectTimeout = 200 * time.Millisecond
	for name, config := range map[string]ClientConfig{
		"login":         {ConnectTimeout: connectTimeout},
		"TLS handshake": {ConnectTimeout: connectTimeout, TLSConfig: &tls.Config{InsecureSkipVerify: true}},
	} {
		t.Run(name, func(t *testing.T) {
			url := silentServerURL(t)
			errCh := make(chan error, 1)
			go func() {
				_, err := OpenConnWithConfig(url, config)
				errCh <- err
			}()
			select {
			case err := <-errCh:
				if !errors.Is(err, os.ErrDeadlineExceeded) || errors.Is(err, ErrLoginFailed) ||
					strings.Contains(err.Error(), "failed to login") {
					t.Errorf("OpenConnWithConfig error = %v, want a timeout that isn't a failed login", err)
				}
			case <-time.After(10 * connectTimeout):
				t.Fatalf("OpenConnWithConfig still hasn't returned after %v with a %v connect timeout", 10*connectTimeout, connectTimeout)
			}
		})
	}
}

// The connect timeout bounds only opening the connection: once the login
// succeeds, the connection stays usable past it.
func TestConnectionOutlivesConnectTimeout(t *testing.T) {
	const connectTimeout = 100 * time.Millisecond
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()
	served := make(chan net.Conn, 1)
	go func() {
		conn, err := l.Accept()
		if err != nil {
			return
		}
		if _, err := wire.NewDecoder(conn).Message(); err != nil {
			conn.Close()
			return
		}
		e := wire.NewEncoder()
		e.Byte(0)          // version
		e.Byte(0)          // status: login accepted
		e.Int32(0)         // host ID
		e.Int64(0)         // connection ID
		e.Time(time.Now()) // cluster start
		e.Int32(0)         // leader address
		e.String("test")   // build
		conn.Write(e.Message(e.Bytes()))
		served <- conn
	}()

	nc, err := newNodeConnWithTimeout("voltdb://"+l.Addr().String(), connectTimeout)
	if err != nil {
		t.Fatal(err)
	}
	c, _, err := nc.networkConnect(ProtocolVersion)
	if err != nil {
		t.Fatal(err)
	}
	conn := c.(net.Conn)
	defer conn.Close()
	server := <-served
	defer server.Close()

	time.Sleep(2 * connectTimeout) // past the time a leftover deadline would expire
	server.Write([]byte{1})
	if _, err := conn.Read(make([]byte, 1)); err != nil {
		t.Errorf("read after the connect timeout: %v, want the server's byte", err)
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
	refusing, closing := refusingServerURL(t, int8(wire.LoginAccountLocked)), standInServerURL(t, nil)
	offline := closedPortURL(t)
	for _, hosts := range [][]string{{refusing}, {closing}, {refusing, offline}, {offline, closing}} {
		_, err := OpenConnWithConfig(strings.Join(hosts, ","), ClientConfig{ConnectTimeout: time.Second})
		if !errors.Is(err, ErrLoginFailed) {
			t.Errorf("hosts %v: OpenConnWithConfig error = %v, want an ErrLoginFailed", hosts, err)
		}
	}

	// A login without an answer has no status
	_, err := OpenConnWithConfig(closing, ClientConfig{ConnectTimeout: time.Second})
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
