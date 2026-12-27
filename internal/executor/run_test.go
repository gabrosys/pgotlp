package executor_test

import (
	"context"
	"fmt"
	"net"
	"strings"
	"sync"
	"time"

	"github.com/jackc/pgx/v5/pgproto3"
	"github.com/jackc/pgx/v5/pgtype"
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	"github.com/gabrosys/pgotlp/internal/executor"
	"github.com/gabrosys/pgotlp/internal/pg"
	"github.com/gabrosys/pgotlp/planner"
	"github.com/gabrosys/pgotlp/queries"
	"github.com/gabrosys/pgotlp/selfmetrics"
	"github.com/gabrosys/pgotlp/settings"
)

// column is one result column of a fake result.
type column struct {
	name string
	oid  uint32
}

// result is what the fake server returns for one SQL text.
type result struct {
	columns []column
	rows    [][]any
}

// fakeServer speaks enough of the PostgreSQL protocol for one run: startup, simple and extended queries.
type fakeServer struct {
	ln      net.Listener
	results map[string]result
	wg      sync.WaitGroup

	mu  sync.Mutex // guards log
	log []string
}

func startFake(ctx context.Context, results map[string]result) *fakeServer {
	var lc net.ListenConfig
	ln, err := lc.Listen(ctx, "tcp", "127.0.0.1:0")
	Expect(err).NotTo(HaveOccurred())
	s := &fakeServer{ln: ln, results: results}
	s.wg.Go(func() {
		for {
			conn, err := ln.Accept()
			if err != nil {
				return
			}
			s.wg.Go(func() { s.serve(conn) })
		}
	})
	DeferCleanup(func() {
		Expect(ln.Close()).To(Succeed())
		s.wg.Wait()
	})
	return s
}

func (s *fakeServer) port() uint16 {
	addr, ok := s.ln.Addr().(*net.TCPAddr)
	Expect(ok).To(BeTrue())
	return uint16(addr.Port) //nolint:gosec // a TCP port fits in uint16
}

func (s *fakeServer) statements() []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]string(nil), s.log...)
}

func (s *fakeServer) record(sql string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.log = append(s.log, sql)
}

type portal struct {
	sql     string
	formats []int16
}

func (s *fakeServer) serve(conn net.Conn) {
	defer GinkgoRecover()
	defer func() { _ = conn.Close() }()
	b := pgproto3.NewBackend(conn, conn)
	if _, err := b.ReceiveStartupMessage(); err != nil {
		return
	}
	b.Send(&pgproto3.AuthenticationOk{})
	b.Send(&pgproto3.BackendKeyData{ProcessID: 1, SecretKey: []byte{0, 0, 0, 1}})
	b.Send(&pgproto3.ReadyForQuery{TxStatus: 'I'})
	if b.Flush() != nil {
		return
	}

	status := byte('I')
	statements := map[string]string{}
	portals := map[string]portal{}
	for {
		msg, err := b.Receive()
		if err != nil {
			return
		}
		switch m := msg.(type) {
		case *pgproto3.Query:
			s.record(m.String)
			switch strings.ToLower(strings.Fields(m.String + " x")[0]) {
			case "begin":
				status = 'T'
				b.Send(&pgproto3.CommandComplete{CommandTag: []byte("BEGIN")})
			case "commit", "rollback":
				status = 'I'
				b.Send(&pgproto3.CommandComplete{CommandTag: []byte(strings.ToUpper(m.String))})
			default:
				b.Send(&pgproto3.EmptyQueryResponse{})
			}
			b.Send(&pgproto3.ReadyForQuery{TxStatus: status})
		case *pgproto3.Parse:
			statements[m.Name] = m.Query
			b.Send(&pgproto3.ParseComplete{})
		case *pgproto3.Describe:
			sql := statements[m.Name]
			if m.ObjectType == 'S' {
				b.Send(&pgproto3.ParameterDescription{})
				s.describe(b, sql, nil)
			} else {
				s.describe(b, portals[m.Name].sql, portals[m.Name].formats)
			}
		case *pgproto3.Bind:
			portals[m.DestinationPortal] = portal{sql: statements[m.PreparedStatement], formats: m.ResultFormatCodes}
			b.Send(&pgproto3.BindComplete{})
		case *pgproto3.Execute:
			p := portals[m.Portal]
			s.record(p.sql)
			s.execute(b, p)
		case *pgproto3.Sync:
			b.Send(&pgproto3.ReadyForQuery{TxStatus: status})
		case *pgproto3.Terminate:
			return
		}
		if b.Flush() != nil {
			return
		}
	}
}

func format(formats []int16, i int) int16 {
	switch len(formats) {
	case 0:
		return 0
	case 1:
		return formats[0]
	}
	return formats[i]
}

func (s *fakeServer) describe(b *pgproto3.Backend, sql string, formats []int16) {
	r, ok := s.results[sql]
	if !ok {
		b.Send(&pgproto3.ErrorResponse{Severity: "ERROR", Code: "42601", Message: "unknown SQL in the fake: " + sql})
		return
	}
	fields := make([]pgproto3.FieldDescription, len(r.columns))
	for i, c := range r.columns {
		fields[i] = pgproto3.FieldDescription{Name: []byte(c.name), DataTypeOID: c.oid, DataTypeSize: -1, Format: format(formats, i)}
	}
	b.Send(&pgproto3.RowDescription{Fields: fields})
}

func (s *fakeServer) execute(b *pgproto3.Backend, p portal) {
	r := s.results[p.sql]
	m := pgtype.NewMap()
	for _, row := range r.rows {
		values := make([][]byte, len(row))
		for i, v := range row {
			buf, err := m.Encode(r.columns[i].oid, format(p.formats, i), v, nil)
			Expect(err).NotTo(HaveOccurred())
			values[i] = buf
		}
		b.Send(&pgproto3.DataRow{Values: values})
	}
	b.Send(&pgproto3.CommandComplete{CommandTag: fmt.Appendf(nil, "SELECT %d", len(r.rows))})
}

var _ = Describe("Run through the public packages", func() {
	It("sends the role check once and each query in a read-only transaction of its own, and returns the samples", func(ctx SpecContext) {
		const sql = "SELECT datname, xact_commit FROM pg_stat_database"
		cfg := pg.Config{Host: "127.0.0.1", User: "monitor", QueryTimeout: time.Second, LockTimeout: time.Second}
		const role = "SELECT rolsuper FROM pg_catalog.pg_roles WHERE rolname = session_user"
		const reset = "RESET SESSION AUTHORIZATION; RESET ALL; SELECT pg_catalog.pg_advisory_unlock_all()"
		server := startFake(ctx, map[string]result{
			role: {columns: []column{{"rolsuper", pgtype.BoolOID}}, rows: [][]any{{false}}},
			sql: {
				columns: []column{{"datname", pgtype.TextOID}, {"xact_commit", pgtype.Int8OID}},
				rows:    [][]any{{"app", int64(7)}},
			},
		})
		cfg.Port = server.port()

		uq, err := queries.Parse([]byte(`pg_stat_database:
  query: "` + sql + `"
  metrics:
    - datname: {usage: LABEL}
    - xact_commit: {usage: COUNTER, description: Commits}
`))
		Expect(err).NotTo(HaveOccurred())
		def := queries.Define("pg_stat_database", uq["pg_stat_database"], queries.Options{})
		Expect(def.Disabled).To(BeEmpty())
		limits := settings.Limits{QueryTimeout: time.Second, LockTimeout: time.Second, MaxRowsPerQuery: 10, MaxSeriesPerQuery: 10}
		pool := pg.NewPool(cfg, 1, nil, 0)
		pool.SetMaxIdle(time.Minute)
		DeferCleanup(pool.Close)
		exec := executor.New(pool, limits)

		for range 2 {
			res := exec.Run(ctx, planner.Job{Query: def.Key, Database: "app", Fingerprint: def.Fingerprint, Def: &def})
			Expect(res.Err).NotTo(HaveOccurred())
			Expect(res.Outcome).To(Equal(selfmetrics.OutcomeOK))
			Expect(res.Samples).To(Equal([]queries.Sample{{
				Metric: "pg_stat_database_xact_commit", Description: "Commits", Kind: queries.KindCounter,
				Labels: []queries.Label{{Key: "datname", Value: "app"}}, Value: 7,
			}}))
		}
		Expect(server.statements()).To(Equal([]string{
			role, "begin read only", sql, "commit", reset, "begin read only", sql, "commit",
		}))
	})
})
