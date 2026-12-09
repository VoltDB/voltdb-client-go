package wire

import (
	"bytes"
	"errors"
	"io/ioutil"
	"testing"
)

func TestDecodeLoginInfo(t *testing.T) {
	b, err := ioutil.ReadFile("fixture/authentication_response.msg")
	if err != nil {
		t.Fatal(err)
	}

	info, err := NewDecoder(bytes.NewReader(b)).Login()
	if err != nil {
		t.Fatal(err)
	}
	if info.HostID != 0 {
		t.Errorf("expected 0 got %d", info.HostID)
	}
	if info.Connection != 2 {
		t.Errorf("expected 2 got %d", info.Connection)
	}
	ip := "127.0.0.1"
	if info.LeaderAddr.IP.String() != ip {
		t.Errorf("expected %s got %s", ip, info.LeaderAddr.IP.String())
	}
	build := "volt_6.1_test_build_string"
	if info.Build != build {
		t.Errorf("expected build got %s", info.Build)
	}
}

// A refused login fails with the reason the Java client gives for the status.
func TestLoginRefusalReasons(t *testing.T) {
	for _, c := range []struct {
		status int8
		reason string
	}{
		{-1, "Authentication rejected"},
		{1, "Server has too many connections"},
		{2, "Connection timed out during authentication. The database server may be overloaded."},
		{3, "Wire protocol format violation error"},
		{4, "Failed to authenticate to rejoining node"},
		{5, "Export not enabled for server"},
		{6, "Server requires use of TLS/SSL"},
		{7, "Client certificate required for mutual authentication"},
		{8, "Client certificate revoked"},
		{9, "Account is locked"},
		{10, "Account has expired"},
		{11, "Authentication rejected"},
	} {
		info, err := NewDecoder(bytes.NewReader([]byte{0, byte(c.status)})).LoginInfo()
		if info != nil || err == nil || err.Error() != c.reason {
			t.Errorf("status %d: got %v, %v; want the error %q", c.status, info, err, c.reason)
		}
	}
}

// A refused login fails with a LoginError that has the status of the server,
// whether the status has a name or not.
func TestRefusedLoginHasTheStatus(t *testing.T) {
	for status := -128; status <= 127; status++ {
		if status == 0 {
			continue
		}
		info, err := NewDecoder(bytes.NewReader([]byte{0, byte(status)})).LoginInfo()
		var refused *LoginError
		if info != nil || !errors.As(err, &refused) || refused.Status != LoginStatus(status) {
			t.Errorf("status %d: got %v, %v; want a LoginError with the status", status, info, err)
		}
	}
}
