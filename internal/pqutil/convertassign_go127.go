//go:build go1.27

package pqutil

import (
	"database/sql"
	"database/sql/driver"
)

func ConvertAssign(dest, src any) error {
	return sql.ConvertAssign(driver.ScanContext{}, dest, src)
}
