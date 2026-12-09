// Go MySQL Driver - A MySQL-Driver for Go's database/sql package
//
// Copyright 2026 The Go-MySQL-Driver Authors. All rights reserved.
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this file,
// You can obtain one at http://mozilla.org/MPL/2.0/.

package mysql

import (
	"database/sql/driver"
	"slices"
)

// waitForDrain blocks while a goroutine started by Rows.Close is still
// draining result sets the caller did not consume. A connection must not
// send a new command until every packet of the previous statement has been
// read, otherwise the server stream would get out of sync.
func (mc *mysqlConn) waitForDrain() error {
	if !mc.draining.Load() {
		return nil
	}
	ch := mc.drainDone
	if ch != nil {
		<-ch
	}
	if err := mc.error(); err != nil {
		return err
	}
	if err := mc.drainErr.Value(); err != nil {
		mc.cleanup()
		return driver.ErrBadConn
	}
	return nil
}

// gateNewCommand serializes a new command behind a background drain. COM_QUIT
// is exempt: tearing the connection down must never wait for in-flight work.
func (mc *mysqlConn) gateNewCommand(command byte) error {
	if command == comQuit || mc.closed.Load() {
		// A closed connection never drains; let the write path surface the
		// original error (including reset-after-failure recovery packets).
		return nil
	}
	return mc.waitForDrain()
}

// startResultDrain consumes the remaining result sets of the current
// statement in the background. It returns immediately; the connection stays
// usable for new statements, which block in waitForDrain until the stream has
// been fully consumed. All result set headers and OK packets are processed
// through the regular packet path, so the audit data matches a full read.
func (rows *mysqlRows) startResultDrain() {
	mc := rows.mc

	done := make(chan struct{})
	rows.drainDone = done
	mc.drainDone = done
	mc.draining.Store(true)

	finish := rows.finish
	rows.finish = nil

	go func() {
		defer close(done)

		err := mc.drainResults(rows)
		if err != nil {
			mc.drainErr.Set(err)
			mc.cleanup()
		}

		mc.draining.Store(false)

		// The context watcher stays armed for the whole statement, including
		// the packets consumed here, so a cancellation during the drain still
		// tears the connection down through the regular cancel path.
		if finish != nil {
			finish()
		}
	}()
}

// drainResults skips the rows of the result set the caller was reading and
// then discards every remaining result set, accumulating per-statement
// affected rows and insert IDs exactly like a synchronous full read.
func (mc *mysqlConn) drainResults(rows *mysqlRows) error {
	if !rows.rs.done {
		if err := mc.skipRows(); err != nil {
			return err
		}
		rows.rs.done = true
	}

	// resultUnchanged keeps the entries already recorded for result sets the
	// caller consumed; each additional header appends its own entry.
	if err := mc.resultUnchanged().discardResults(); err != nil {
		return err
	}

	rows.audit = mysqlResult{
		affectedRows: slices.Clone(mc.result.affectedRows),
		insertIds:    slices.Clone(mc.result.insertIds),
	}
	return nil
}
