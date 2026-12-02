package server

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"strconv"
	"strings"
	"sync"
	"unicode"

	"github.com/toximu/bank-ledger-go/internal/bank"
)

type Server struct {
	ledger   *bank.Ledger
	listener net.Listener
	logger   *slog.Logger
	wg       sync.WaitGroup
}

func New(addr string, ledger *bank.Ledger, logger *slog.Logger) (*Server, error) {
	if ledger == nil {
		ledger = bank.NewLedger()
	}
	if logger == nil {
		logger = slog.Default()
	}

	ln, err := net.Listen("tcp", addr)
	if err != nil {
		return nil, fmt.Errorf("listen %s: %w", addr, err)
	}

	return &Server{
		ledger:   ledger,
		listener: ln,
		logger:   logger,
	}, nil
}

func (s *Server) Addr() net.Addr {
	return s.listener.Addr()
}

func (s *Server) Port() int {
	if tcpAddr, ok := s.listener.Addr().(*net.TCPAddr); ok {
		return tcpAddr.Port
	}
	return 0
}

func (s *Server) Serve(ctx context.Context) error {
	stopClose := context.AfterFunc(ctx, func() {
		_ = s.listener.Close()
	})
	defer stopClose()

	s.logger.Info("listening", "addr", s.listener.Addr().String())

	for {
		conn, err := s.listener.Accept()
		if err != nil {
			if ctx.Err() != nil {
				break
			}
			s.logger.Error("accept connection failed", "error", err)
			continue
		}

		s.wg.Add(1)
		go func(c net.Conn) {
			defer s.wg.Done()
			s.handleConn(ctx, c)
		}(conn)
	}

	s.wg.Wait()
	return nil
}

func (s *Server) handleConn(ctx context.Context, conn net.Conn) {
	defer func() {
		_ = conn.Close()
	}()

	stopClose := context.AfterFunc(ctx, func() {
		_ = conn.Close()
	})
	defer stopClose()

	remote := conn.RemoteAddr().String()
	local := conn.LocalAddr().String()
	s.logger.Info("client connected", "remote", remote, "local", local)
	defer s.logger.Info("client disconnected", "remote", remote)

	scanner := bufio.NewScanner(conn)
	w := bufio.NewWriter(conn)

	if err := writeLine(w, "What is your name?"); err != nil {
		return
	}

	name, ok := readFirstToken(scanner)
	if !ok {
		return
	}

	if err := writeLine(w, "Hi "+name); err != nil {
		return
	}

	user := s.ledger.GetOrCreateUser(name)

	for scanner.Scan() {
		line := strings.TrimSpace(scanner.Text())
		if line == "" {
			continue
		}

		cmd, rest, _ := cutToken(line)
		switch cmd {
		case "balance":
			if err := writeLine(w, strconv.Itoa(user.Balance())); err != nil {
				return
			}

		case "transactions":
			n, err := parseCountArg(rest, "transactions")
			if err != nil {
				if writeErr := writeLine(w, err.Error()); writeErr != nil {
					return
				}
				continue
			}
			txs, balance := user.SnapshotTransactions(n)
			if err := writeTransactions(w, txs, balance); err != nil {
				return
			}

		case "transfer":
			counterpartyName, amount, comment, err := parseTransferArgs(line)
			if err != nil {
				if writeErr := writeLine(w, err.Error()); writeErr != nil {
					return
				}
				continue
			}
			counterparty := s.ledger.GetOrCreateUser(counterpartyName)
			if err := user.Transfer(counterparty, amount, comment); err != nil {
				if writeErr := writeLine(w, err.Error()); writeErr != nil {
					return
				}
				continue
			}
			if err := writeLine(w, "OK"); err != nil {
				return
			}

		case "monitor":
			n, err := parseCountArg(rest, "monitor")
			if err != nil {
				if writeErr := writeLine(w, err.Error()); writeErr != nil {
					return
				}
				continue
			}
			if err := s.handleMonitor(ctx, conn, scanner, w, user, n); err != nil {
				s.logger.Debug("monitor ended with error", "remote", remote, "error", err)
			}
			return

		default:
			if err := writeLine(w, fmt.Sprintf("Unknown command: '%s'", cmd)); err != nil {
				return
			}
		}
	}

	if err := scanner.Err(); err != nil && ctx.Err() == nil {
		s.logger.Debug("scanner error", "remote", remote, "error", err)
	}
}

func (s *Server) handleMonitor(
	ctx context.Context,
	conn net.Conn,
	scanner *bufio.Scanner,
	w *bufio.Writer,
	user *bank.User,
	n int,
) error {
	snapshot, balance, updates, unsubscribe := user.Monitor(n)
	defer unsubscribe()

	if err := writeTransactions(w, snapshot, balance); err != nil {
		return err
	}

	monitorCtx, cancel := context.WithCancel(ctx)
	defer cancel()

	readDone := make(chan struct{})
	go func() {
		defer close(readDone)
		defer cancel()
		for scanner.Scan() {
		}
	}()

	defer func() {
		_ = conn.Close()
		<-readDone
	}()

	for {
		select {
		case <-monitorCtx.Done():
			return nil
		case tx, ok := <-updates:
			if !ok {
				return nil
			}
			if _, err := fmt.Fprintf(w, "%s\t%d\t%s\n", tx.CounterpartyName(), tx.BalanceDelta, tx.Comment); err != nil {
				return err
			}
			if err := w.Flush(); err != nil {
				return err
			}
		}
	}
}

func writeLine(w *bufio.Writer, s string) error {
	if _, err := fmt.Fprintln(w, s); err != nil {
		return err
	}
	return w.Flush()
}

func writeTransactions(w *bufio.Writer, txs []bank.Transaction, balance int) error {
	if _, err := fmt.Fprintln(w, "CPTY\tBAL\tCOMM"); err != nil {
		return err
	}
	for _, tx := range txs {
		if _, err := fmt.Fprintf(w, "%s\t%d\t%s\n", tx.CounterpartyName(), tx.BalanceDelta, tx.Comment); err != nil {
			return err
		}
	}
	if _, err := fmt.Fprintf(w, "===== BALANCE: %d XTS =====\n", balance); err != nil {
		return err
	}
	return w.Flush()
}

func readFirstToken(scanner *bufio.Scanner) (string, bool) {
	for scanner.Scan() {
		token, _, ok := cutToken(scanner.Text())
		if ok {
			return token, true
		}
	}
	return "", false
}

func parseCountArg(rest, cmdName string) (int, error) {
	arg, _, ok := cutToken(rest)
	if !ok {
		return 0, fmt.Errorf("usage: %s <n>", cmdName)
	}
	n, err := strconv.Atoi(arg)
	if err != nil || n < 0 {
		return 0, fmt.Errorf("invalid count %q: must be a non-negative integer", arg)
	}
	return n, nil
}

func parseTransferArgs(line string) (counterparty string, amount int, comment string, err error) {
	rest := strings.TrimSpace(line)

	_, rest, ok := cutToken(rest)
	if !ok {
		return "", 0, "", errors.New("usage: transfer <user> <amount> [comment]")
	}

	counterparty, rest, ok = cutToken(rest)
	if !ok {
		return "", 0, "", errors.New("usage: transfer <user> <amount> [comment]")
	}

	amountStr, rest, ok := cutToken(rest)
	if !ok {
		return "", 0, "", errors.New("usage: transfer <user> <amount> [comment]")
	}

	amount, err = strconv.Atoi(amountStr)
	if err != nil {
		return "", 0, "", fmt.Errorf("invalid transfer amount %q", amountStr)
	}

	comment = strings.TrimLeftFunc(rest, unicode.IsSpace)
	return counterparty, amount, comment, nil
}

func cutToken(s string) (token, rest string, ok bool) {
	s = strings.TrimLeftFunc(s, unicode.IsSpace)
	if s == "" {
		return "", "", false
	}
	idx := strings.IndexFunc(s, unicode.IsSpace)
	if idx == -1 {
		return s, "", true
	}
	return s[:idx], s[idx:], true
}
