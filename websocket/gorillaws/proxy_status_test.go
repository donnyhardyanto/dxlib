package websocket

import (
	"bufio"
	"net"
	"net/http"
	"net/url"
	"strings"
	"testing"
)

// A CONNECT proxy that answers without a reason phrase ("HTTP/1.1 407")
// made the dial panic with an index out of range; it is an error naming the
// status.
func TestProxyStatusWithoutReasonPhrase(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()
	go func() {
		c, err := ln.Accept()
		if err != nil {
			return
		}
		defer c.Close()
		br := bufio.NewReader(c)
		if _, err := http.ReadRequest(br); err != nil {
			return
		}
		_, _ = c.Write([]byte("HTTP/1.1 407\r\nContent-Length: 0\r\n\r\n"))
	}()

	proxyURL, _ := url.Parse("http://" + ln.Addr().String())
	d := Dialer{Proxy: http.ProxyURL(proxyURL)}
	defer func() {
		if p := recover(); p != nil {
			t.Fatalf("dial through the proxy panicked: %v", p)
		}
	}()
	_, _, err = d.Dial("ws://backend.invalid/", nil)
	if err == nil || !strings.Contains(err.Error(), "407") {
		t.Fatalf("want an error naming 407, got %v", err)
	}
}
