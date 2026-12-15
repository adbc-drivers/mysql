// Copyright (c) 2025 ADBC Drivers Contributors
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//         http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package mysql

import (
	"context"
	"encoding/hex"
	"fmt"
	"io"
	"strings"
	"time"

	"github.com/adbc-drivers/driverbase-go/sqlwrapper"
	"github.com/go-ext/variant"
)

var loadDataEscaper = strings.NewReplacer(
	"\\", "\\\\", "\b", "\\b", "\x1a", "\\Z", "\x00", "\\0",
	"\r", "\\r", "\t", "\\t", "\n", "\\n",
)

// writeLoadData writes MySQL's escaped, tab-separated LOAD DATA format.
func writeLoadData(ctx context.Context, w io.Writer, it *sqlwrapper.RowBufferIterator, numCols int) error {
	var buf strings.Builder
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		if !it.Next() {
			return it.Err()
		}
		rows, rowCount := it.CurrentBatch()
		buf.Reset()
		for rowIdx := range rowCount {
			if err := ctx.Err(); err != nil {
				return err
			}
			for colIdx := range numCols {
				if colIdx > 0 {
					buf.WriteByte('\t')
				}
				buf.WriteString(formatLoadDataValue(rows[rowIdx*numCols+colIdx]))
			}
			buf.WriteByte('\n')
		}
		if _, err := io.WriteString(w, buf.String()); err != nil {
			return fmt.Errorf("failed to write LOAD DATA batch: %w", err)
		}
	}
}

func formatLoadDataValue(val any) string {
	if val == nil {
		return "\\N"
	}
	switch v := val.(type) {
	case string:
		return loadDataEscaper.Replace(v)
	case variant.Variant:
		return loadDataEscaper.Replace(v.ToString())
	case []byte:
		return hex.EncodeToString(v)
	case time.Time:
		return v.UTC().Format("2006-01-02 15:04:05.999999")
	case bool:
		if v {
			return "1"
		}
		return "0"
	default:
		return fmt.Sprint(v)
	}
}
