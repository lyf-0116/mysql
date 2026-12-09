// Go MySQL Driver - A MySQL-Driver for Go's database/sql package
//
// Copyright 2026 The Go-MySQL-Driver Authors. All rights reserved.
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this file,
// You can obtain one at http://mozilla.org/MPL/2.0/.

package mysql

import (
	"context"
	"database/sql/driver"
	"errors"
	"io"
	"reflect"
	"testing"
	"time"
)

// okPacket builds an OK packet carrying affected rows, insert id and the
// given server status flags.
func okPacket(affected, insertID uint64, status statusFlag) []byte {
	payload := []byte{iOK}
	payload = appendLengthEncodedInteger(payload, affected)
	payload = appendLengthEncodedInteger(payload, insertID)
	payload = append(payload, byte(status), byte(status>>8))
	payload = append(payload, 0, 0) // warning count
	return payload
}

// eofPayload builds the terminating packet for a result set's rows.
func eofPayload(status statusFlag, deprecateEOF bool) []byte {
	if deprecateEOF {
		payload := []byte{iEOF}
		payload = appendLengthEncodedInteger(payload, 0)
		payload = appendLengthEncodedInteger(payload, 0)
		payload = append(payload, byte(status), byte(status>>8))
		payload = append(payload, 0, 0)
		return payload
	}
	return []byte{iEOF, 0, 0, byte(status), byte(status >> 8)}
}

func wrapPacket(seq byte, payload []byte) []byte {
	p := []byte{byte(len(payload)), byte(len(payload) >> 8), byte(len(payload) >> 16), seq}
	return append(p, payload...)
}

// multiResultStream builds the wire bytes for: a SELECT the caller is still
// reading (1 column, no rows consumed), followed by an OK result and another
// SELECT (1 column, one row). The final OK clears the more-results flag.
func multiResultStream(deprecateEOF bool) []byte {
	more := statusMoreResultsExists
	var stream []byte
	seq := byte(0)

	// EOF of the result set the caller abandoned.
	stream = append(stream, wrapPacket(seq, eofPayload(more, deprecateEOF))...)
	seq++

	// Remaining result set 2: an OK packet (e.g. INSERT ... VALUES (7 rows)).
	stream = append(stream, wrapPacket(seq, okPacket(7, 11, more))...)
	seq++

	// Remaining result set 3: a SELECT with one column and one row.
	stream = append(stream, wrapPacket(seq, []byte{1})...) // column count
	seq++
	column := []byte{
		0x03, 'd', 'e', 'f', // catalog
		0x00,      // schema
		0x00,      // table
		0x00,      // org_table
		0x01, 'v', // name
		0x00,       // org_name
		0x0c,       // length of fixed fields
		0x21, 0x00, // charset utf8
		0x0b, 0, 0, 0, // column length
		byte(fieldTypeLong), 0x00, 0x00, // type + flags
		0x00,       // decimals
		0x00, 0x00, // filler
	}
	stream = append(stream, wrapPacket(seq, column)...)
	seq++
	if deprecateEOF {
		// One row, then an 0xFE-headed OK packet that terminates the result
		// set and clears the more-results flag under CLIENT_DEPRECATE_EOF.
		stream = append(stream, wrapPacket(seq, appendLengthEncodedString(nil, "42"))...) // row
		seq++
		stream = append(stream, wrapPacket(seq, eofPayload(0, true))...)
	} else {
		stream = append(stream, wrapPacket(seq, []byte{iEOF, 0, 0, byte(more), byte(more >> 8)})...)
		seq++
		stream = append(stream, wrapPacket(seq, appendLengthEncodedString(nil, "42"))...) // row
		seq++
		stream = append(stream, wrapPacket(seq, eofPayload(0, false))...) // final EOF
	}

	return stream
}

// eofMockConn returns io.EOF once the buffered data is exhausted, so packet
// readers terminate instead of spinning on (0, nil) reads.
type eofMockConn struct {
	mockConn
}

func (m *eofMockConn) Read(b []byte) (int, error) {
	n, err := m.mockConn.Read(b)
	if n == 0 && err == nil {
		return 0, io.EOF
	}
	return n, err
}

func newDrainRowsEOF(t *testing.T, deprecateEOF bool) (*mysqlRows, *eofMockConn, *mysqlConn) {
	t.Helper()
	conn := new(eofMockConn)
	cfg := NewConfig()
	if err := cfg.normalize(); err != nil {
		panic(err)
	}
	mc := &mysqlConn{
		buf:              newBuffer(),
		cfg:              cfg,
		netConn:          conn,
		rawConn:          conn,
		closech:          make(chan struct{}),
		maxAllowedPacket: defaultMaxAllowedPacket,
	}
	if deprecateEOF {
		mc.capabilities |= clientDeprecateEOF
	}
	conn.data = multiResultStream(deprecateEOF)
	mc.result.affectedRows = []int64{0}
	mc.result.insertIds = []int64{0}
	mc.status = statusMoreResultsExists
	rows := &textRows{mysqlRows{
		mc: mc,
		rs: resultSet{columns: []mysqlField{{fieldType: fieldTypeLong, name: "v"}}},
	}}
	return &rows.mysqlRows, conn, mc
}

func TestRowsCloseBackgroundDrainAuditAndReuse(t *testing.T) {
	for _, deprecateEOF := range []bool{false, true} {
		t.Run("deprecateEOF", func(t *testing.T) {
			rows, conn, mc := newDrainRowsEOF(t, deprecateEOF)

			// Reference: fully reading an identical stream inline via the same
			// packet path the drainer uses.
			refRows, _, refMC := newDrainRowsEOF(t, deprecateEOF)
			if err := refMC.drainResults(refRows); err != nil {
				t.Fatalf("reference drain failed: %v", err)
			}
			refAudit := refRows.audit.affectedRows

			// Close must return without reading the remaining packets inline.
			start := time.Now()
			if err := rows.Close(); err != nil {
				t.Fatalf("Close returned error: %v", err)
			}
			if d := time.Since(start); d > 20*time.Millisecond {
				t.Fatalf("Close took %v, want <= 20ms", d)
			}

			if rows.drainDone == nil {
				t.Fatal("expected background drain to be started")
			}

			// The connection must accept a new statement after Close.
			if err := mc.ResetSession(context.Background()); err != nil {
				t.Fatalf("connection not reusable after early Close: %v", err)
			}
			if mc.buf.busy() {
				t.Fatal("read buffer still holds unread packets after drain")
			}
			if mc.status&statusMoreResultsExists != 0 {
				t.Fatal("more-results flag still set after drain")
			}

			// Audit must equal the full-read baseline, including every result set.
			wantAudit := []int64{0, 7, 0}
			if !reflect.DeepEqual(refAudit, wantAudit) {
				t.Fatalf("reference audit = %v, want %v", refAudit, wantAudit)
			}
			if got := rows.audit.affectedRows; !reflect.DeepEqual(got, wantAudit) {
				t.Fatalf("drain audit = %v, want %v", got, wantAudit)
			}
			if got, want := len(rows.audit.affectedRows), len(wantAudit); got != want {
				t.Fatalf("result set count = %d, want %d", got, want)
			}

			// A new command may now be written; the gate must not block it.
			// The command packet uses sequence 0, so the server's reply is 1.
			conn.queuedReplies = [][]byte{wrapPacket(1, okPacket(0, 0, statusInAutocommit))}
			writesBefore := conn.writes
			if err := mc.writeCommandPacket(comPing); err != nil {
				t.Fatalf("command after drain failed: %v", err)
			}
			if err := mc.resultUnchanged().readResultOK(); err != nil {
				t.Fatalf("reading post-drain response failed: %v", err)
			}
			// The drain itself sends no command: only the explicit ping writes.
			if got, want := conn.writes-writesBefore, 1; got != want {
				t.Fatalf("write round trips added by drain = %d, want %d", got, want)
			}
		})
	}
}

// blockingMockConn blocks Reads until the connection is closed, simulating a
// server that has not sent the remaining packets yet.
type blockingMockConn struct {
	mockConn
	released chan struct{}
	block    bool
	entered  chan struct{}
}

func (m *blockingMockConn) Read(b []byte) (int, error) {
	if m.closed {
		return 0, errConnClosed
	}
	if m.block {
		if m.entered != nil {
			select {
			case <-m.entered:
			default:
				close(m.entered)
			}
		}
		<-m.released
		return 0, errConnClosed
	}
	n, err := m.mockConn.Read(b)
	if n == 0 && err == nil {
		return 0, io.EOF
	}
	return n, err
}

func (m *blockingMockConn) Close() error {
	if !m.closed {
		m.closed = true
		// Wake a Read parked on released without panicking on a repeated close.
		select {
		case <-m.released:
		default:
			close(m.released)
		}
	}
	return nil
}

func TestRowsCloseDrainExitsOnCancel(t *testing.T) {
	conn := &blockingMockConn{
		released: make(chan struct{}),
		block:    true,
		entered:  make(chan struct{}),
	}
	cfg := NewConfig()
	if err := cfg.normalize(); err != nil {
		t.Fatal(err)
	}
	mc := &mysqlConn{
		buf:              newBuffer(),
		cfg:              cfg,
		netConn:          conn,
		rawConn:          conn,
		closech:          make(chan struct{}),
		maxAllowedPacket: defaultMaxAllowedPacket,
		status:           statusMoreResultsExists,
	}

	// Arm a context watcher equivalent to startWatcher, with a receiving end
	// for the finish signal.
	watcher := make(chan context.Context, 1)
	finished := make(chan struct{}, 1)
	mc.watcher = watcher
	mc.finished = finished
	go func() {
		select {
		case ctx := <-watcher:
			select {
			case <-ctx.Done():
				mc.cancel(ctx.Err())
			case <-finished:
			case <-mc.closech:
			}
		case <-mc.closech:
		}
	}()

	ctx, cancel := context.WithCancel(context.Background())
	if err := mc.watchCancel(ctx); err != nil {
		t.Fatal(err)
	}

	rows := &textRows{mysqlRows{
		mc:     mc,
		finish: mc.finish,
		rs:     resultSet{columns: []mysqlField{{fieldType: fieldTypeLong, name: "v"}}},
	}}

	start := time.Now()
	if err := rows.Close(); err != nil {
		t.Fatalf("Close returned error: %v", err)
	}
	if d := time.Since(start); d > 20*time.Millisecond {
		t.Fatalf("Close took %v, want <= 20ms", d)
	}

	// Make sure the drainer is actually parked on a blocked Read first.
	select {
	case <-conn.entered:
	case <-time.After(2 * time.Second):
		t.Fatal("drain goroutine never reached the blocked read")
	}

	// Cancel while the drainer is parked on Read: the goroutine must exit
	// rather than stay parked until the connection is reused.
	cancel()

	select {
	case <-rows.drainDone:
	case <-time.After(2 * time.Second):
		t.Fatal("drain goroutine did not exit after context cancellation")
	}

	if !mc.closed.Load() {
		t.Fatal("cancellation did not tear down the connection")
	}
	if mc.canceled.Value() == nil {
		t.Fatal("drainer did not observe the cancellation error")
	}
}

func TestRowsCloseDrainErrorMarksConnUnusable(t *testing.T) {
	conn := &blockingMockConn{released: make(chan struct{})}
	cfg := NewConfig()
	if err := cfg.normalize(); err != nil {
		t.Fatal(err)
	}
	mc := &mysqlConn{
		buf:              newBuffer(),
		cfg:              cfg,
		netConn:          conn,
		rawConn:          conn,
		closech:          make(chan struct{}),
		maxAllowedPacket: defaultMaxAllowedPacket,
		status:           statusMoreResultsExists,
	}
	mc.result.affectedRows = []int64{0}
	mc.result.insertIds = []int64{0}
	// Fewer bytes than a 4-byte packet header, then block on further reads.
	conn.data = []byte{0x05, 0x00, 0x00}
	rows := &textRows{mysqlRows{
		mc: mc,
		rs: resultSet{columns: []mysqlField{{fieldType: fieldTypeLong, name: "v"}}},
	}}

	if err := rows.Close(); err != nil {
		t.Fatalf("Close returned error: %v", err)
	}

	select {
	case <-rows.drainDone:
	case <-time.After(2 * time.Second):
		t.Fatal("drain goroutine did not finish")
	}

	err := mc.ResetSession(context.Background())
	if err == nil {
		t.Fatal("expected the connection to be rejected after a failed drain")
	}
	if !errors.Is(err, driver.ErrBadConn) {
		t.Fatalf("drain failure error = %v, want driver.ErrBadConn", err)
	}
}

func TestRowsCloseNoRemainingResultsIsInline(t *testing.T) {
	conn, mc := newRWMockConn(0)
	mc.result.affectedRows = []int64{3}
	mc.result.insertIds = []int64{9}
	rows := &textRows{mysqlRows{
		mc: mc,
		rs: resultSet{done: true},
	}}

	if err := rows.Close(); err != nil {
		t.Fatalf("Close returned error: %v", err)
	}
	if rows.drainDone != nil || mc.draining.Load() {
		t.Fatal("no drain should start when all result sets were consumed")
	}
	if conn.reads != 0 {
		t.Fatalf("Close read %d packets, want 0", conn.reads)
	}
	if got, want := rows.audit.affectedRows, []int64{3}; !reflect.DeepEqual(got, want) {
		t.Fatalf("audit = %v, want %v", got, want)
	}
}

func TestRowsCloseIsIdempotentDuringDrain(t *testing.T) {
	rows, _, mc := newDrainRowsEOF(t, false)

	if err := rows.Close(); err != nil {
		t.Fatalf("first Close returned error: %v", err)
	}
	if rows.mc != nil {
		t.Fatal("rows.mc should be detached after Close")
	}

	// A second Close must not panic, must wait for the drain to finish, and
	// must leave the connection reusable.
	if err := rows.Close(); err != nil {
		t.Fatalf("second Close returned error: %v", err)
	}
	if err := mc.ResetSession(context.Background()); err != nil {
		t.Fatalf("connection not reusable: %v", err)
	}
	if got, want := rows.audit.affectedRows, []int64{0, 7, 0}; !reflect.DeepEqual(got, want) {
		t.Fatalf("audit = %v, want %v", got, want)
	}
}

// slowReadMockConn gates each Read on a channel so the test can observe the
// connection while the drain is still in flight.
type slowReadMockConn struct {
	eofMockConn
	proceed chan struct{}
}

func (m *slowReadMockConn) Read(b []byte) (int, error) {
	if m.closed {
		return 0, errConnClosed
	}
	<-m.proceed
	return m.eofMockConn.Read(b)
}

func TestRowsCloseConnReuseWaitsForInFlightDrain(t *testing.T) {
	conn := new(slowReadMockConn)
	conn.proceed = make(chan struct{})
	cfg := NewConfig()
	if err := cfg.normalize(); err != nil {
		t.Fatal(err)
	}
	mc := &mysqlConn{
		buf:              newBuffer(),
		cfg:              cfg,
		netConn:          conn,
		rawConn:          conn,
		closech:          make(chan struct{}),
		maxAllowedPacket: defaultMaxAllowedPacket,
		status:           statusMoreResultsExists,
	}
	mc.result.affectedRows = []int64{0}
	mc.result.insertIds = []int64{0}
	conn.data = multiResultStream(false)
	rows := &textRows{mysqlRows{
		mc: mc,
		rs: resultSet{columns: []mysqlField{{fieldType: fieldTypeLong, name: "v"}}},
	}}

	if err := rows.Close(); err != nil {
		t.Fatalf("Close returned error: %v", err)
	}

	// While the drainer is parked, the buffer is owned by it and the conn is
	// not yet poolable.
	if !mc.draining.Load() {
		t.Fatal("expected drain to be in flight")
	}

	// Releasing one read lets the drainer run to completion; then the
	// connection must become reusable without any extra command round trip.
	done := make(chan struct{})
	go func() {
		if err := mc.ResetSession(context.Background()); err != nil {
			t.Errorf("ResetSession: %v", err)
		}
		close(done)
	}()

	// Unblock every read the drain needs (a handful of packets); keep
	// releasing until the drain finishes.
	go func() {
		for mc.draining.Load() {
			select {
			case conn.proceed <- struct{}{}:
			case <-done:
				return
			}
		}
	}()

	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("ResetSession did not return after the drain completed")
	}

	if got, want := rows.audit.affectedRows, []int64{0, 7, 0}; !reflect.DeepEqual(got, want) {
		t.Fatalf("audit = %v, want %v", got, want)
	}
	if conn.writes != 0 {
		t.Fatalf("drain performed %d writes, want 0", conn.writes)
	}
}
