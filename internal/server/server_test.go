package server

import (
	"bufio"
	"context"
	"io"
	"log/slog"
	"net"
	"strings"
	"testing"
	"time"

	"github.com/toximu/bank-ledger-go/internal/bank"
)

func TestServerProtocolAndMonitor(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	srv, err := New("127.0.0.1:0", bank.NewLedger(), logger)
	if err != nil {
		t.Fatalf("failed to create server: %v", err)
	}

	serveDone := make(chan error, 1)
	go func() {
		serveDone <- srv.Serve(ctx)
	}()

	aliceConn, err := net.DialTimeout("tcp", srv.Addr().String(), 2*time.Second)
	if err != nil {
		t.Fatalf("alice dial failed: %v", err)
	}
	defer aliceConn.Close()
	aliceReader := bufio.NewReader(aliceConn)

	assertLine(t, aliceConn, aliceReader, "What is your name?")
	sendLine(t, aliceConn, "Alice")
	assertLine(t, aliceConn, aliceReader, "Hi Alice")

	sendLine(t, aliceConn, "balance")
	assertLine(t, aliceConn, aliceReader, "100")

	sendLine(t, aliceConn, "transfer Bob 40 Оплата за кофе")
	assertLine(t, aliceConn, aliceReader, "OK")

	sendLine(t, aliceConn, "transfer Bob 10")
	assertLine(t, aliceConn, aliceReader, "OK")

	sendLine(t, aliceConn, "transfer Bob 1000 TooMuch")
	assertLine(t, aliceConn, aliceReader, "Not enough funds: 50 XTS available, 1000 XTS requested")

	sendLine(t, aliceConn, "transactions 2")
	assertLine(t, aliceConn, aliceReader, "CPTY\tBAL\tCOMM")
	assertLine(t, aliceConn, aliceReader, "Bob\t-40\tОплата за кофе")
	assertLine(t, aliceConn, aliceReader, "Bob\t-10\t")
	assertLine(t, aliceConn, aliceReader, "===== BALANCE: 50 XTS =====")

	sendLine(t, aliceConn, "foobar")
	assertLine(t, aliceConn, aliceReader, "Unknown command: 'foobar'")

	bobConn, err := net.DialTimeout("tcp", srv.Addr().String(), 2*time.Second)
	if err != nil {
		t.Fatalf("bob dial failed: %v", err)
	}
	defer bobConn.Close()
	bobReader := bufio.NewReader(bobConn)

	assertLine(t, bobConn, bobReader, "What is your name?")
	sendLine(t, bobConn, "Bob")
	assertLine(t, bobConn, bobReader, "Hi Bob")

	sendLine(t, bobConn, "monitor 1")
	assertLine(t, bobConn, bobReader, "CPTY\tBAL\tCOMM")
	assertLine(t, bobConn, bobReader, "Alice\t10\t")
	assertLine(t, bobConn, bobReader, "===== BALANCE: 150 XTS =====")

	sendLine(t, aliceConn, "transfer Bob 20 Ping")
	assertLine(t, aliceConn, aliceReader, "OK")
	assertLine(t, bobConn, bobReader, "Alice\t20\tPing")

	_ = bobConn.Close()
	_ = aliceConn.Close()
	cancel()

	select {
	case err := <-serveDone:
		if err != nil {
			t.Fatalf("server returned unexpected error: %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for graceful shutdown")
	}
}

func sendLine(t *testing.T, conn net.Conn, line string) {
	t.Helper()
	if err := conn.SetWriteDeadline(time.Now().Add(2 * time.Second)); err != nil {
		t.Fatalf("set write deadline: %v", err)
	}
	if _, err := io.WriteString(conn, line+"\n"); err != nil {
		t.Fatalf("write %q failed: %v", line, err)
	}
}

func assertLine(t *testing.T, conn net.Conn, r *bufio.Reader, want string) {
	t.Helper()
	if err := conn.SetReadDeadline(time.Now().Add(2 * time.Second)); err != nil {
		t.Fatalf("set read deadline: %v", err)
	}
	got, err := r.ReadString('\n')
	if err != nil {
		t.Fatalf("read line failed (want %q): %v", want, err)
	}
	got = strings.TrimRight(got, "\r\n")
	if got != want {
		t.Fatalf("got line %q, want %q", got, want)
	}
}
