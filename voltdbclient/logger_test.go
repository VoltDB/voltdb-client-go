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
	"log"
	"testing"
)

// The standard logger belongs to the program that imports the client.
// Importing the package must not change its flags (issue #91).
func TestImportLeavesStandardLoggerFlags(t *testing.T) {
	if got := log.Flags(); got != log.LstdFlags {
		t.Errorf("log.Flags() = %d after importing voltdbclient, want log.LstdFlags (%d)", got, log.LstdFlags)
	}
}
