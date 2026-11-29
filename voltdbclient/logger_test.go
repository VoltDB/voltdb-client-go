/* This file is part of VoltDB.
 * Copyright (C) 2008-2025 Volt Active Data Inc.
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
	"bytes"
	"crypto/tls"
	"errors"
	"log"
	"log/slog"
	"net"
	"strings"
	"testing"
	"time"
)

// The standard logger belongs to the program that imports the client.
// Importing the package must not change its flags (issue #91).
func TestImportLeavesStandardLoggerFlags(t *testing.T) {
	if got := log.Flags(); got != log.LstdFlags {
		t.Errorf("log.Flags() = %d after importing voltdbclient, want log.LstdFlags (%d)", got, log.LstdFlags)
	}
}

// closedPortURL returns a voltdb:// URL for a local port with nothing
// listening on it, so connection attempts fail fast.
func closedPortURL(t *testing.T) string {
	t.Helper()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := l.Addr().String()
	l.Close()
	return "voltdb://" + addr
}

func TestNilLoggerResolvesToSlogDefaultAtCallTime(t *testing.T) {
	prev := slog.Default()
	defer slog.SetDefault(prev)

	nc := &nodeConn{}
	c := &Conn{}
	if nc.log() != slog.Default() || c.log() != slog.Default() {
		t.Fatal("a nil logger should resolve to slog.Default()")
	}
	later := slog.New(slog.NewTextHandler(&bytes.Buffer{}, nil))
	slog.SetDefault(later)
	if nc.log() != later || c.log() != later {
		t.Fatal("a nil logger should pick up a later slog.SetDefault")
	}

	own := slog.New(slog.NewTextHandler(&bytes.Buffer{}, nil))
	nc.logger, c.logger = own, own
	if nc.log() != own || c.log() != own {
		t.Fatal("a configured logger should be used")
	}
}

// A failed reconnect is logged once per attempt to the configured logger, as a
// structured warning, and nothing goes to the standard logger.
func TestReconnectLogsToConfiguredLogger(t *testing.T) {
	var std bytes.Buffer
	prevOut := log.Writer()
	log.SetOutput(&std)
	defer log.SetOutput(prevOut)

	nc, err := newNodeConnWithTimeout(closedPortURL(t), time.Second)
	if err != nil {
		t.Fatal(err)
	}
	var buf bytes.Buffer
	nc.logger = slog.New(slog.NewTextHandler(&buf, nil))
	nc.retry = true
	nc.retryInterval = 10 * time.Millisecond
	nc.maxRetries = 1
	nc.closed.Store(true)

	nc.reconnect(ProtocolVersion)

	out := buf.String()
	for _, want := range []string{
		"level=WARN",
		`msg="reconnect to VoltDB node failed, retrying"`,
		"host=" + nc.Host,
		"attempt=0",
		"attempt=1",
		"err=",
	} {
		if !strings.Contains(out, want) {
			t.Errorf("logger output is missing %q:\n%s", want, out)
		}
	}
	if got := strings.Count(out, "level=WARN"); got != 2 {
		t.Errorf("got %d warnings, want 2 (maxRetries 1 means attempts 0 and 1):\n%s", got, out)
	}
	if std.Len() != 0 {
		t.Errorf("the client wrote to the standard logger: %q", std.String())
	}
}

// An unparsable PEM root certificate is an error, not log.Fatal.
func TestBadPEMReturnsError(t *testing.T) {
	nc, err := newNodeTLSConn(closedPortURL(t), false, &tls.Config{}, []byte("not a certificate"), time.Second)
	if err != nil {
		t.Fatal(err)
	}
	_, _, err = nc.networkConnect(ProtocolVersion)
	if err == nil || !strings.Contains(err.Error(), "failed to parse root certificate") {
		t.Fatalf("networkConnect error = %v, want a root certificate parse error", err)
	}
}

func TestOpenConnWithConfigMissingServer(t *testing.T) {
	for _, cfg := range []ClientConfig{{}, {InsecureSkipVerify: true}} {
		if _, err := OpenConnWithConfig("  ", cfg); !errors.Is(err, ErrMissingServerArgument) {
			t.Errorf("OpenConnWithConfig(\"  \", %+v) error = %v, want ErrMissingServerArgument", cfg, err)
		}
	}
}

// OpenConnWithConfig with no TLS settings opens a plain connection, and a
// failed dial comes back as an error.
func TestOpenConnWithConfigPlainDialError(t *testing.T) {
	_, err := OpenConnWithConfig(closedPortURL(t), ClientConfig{ConnectTimeout: time.Second})
	if err == nil || !strings.Contains(err.Error(), "No valid connections") {
		t.Fatalf("OpenConnWithConfig error = %v, want a connection error", err)
	}
}
