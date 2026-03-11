//go:build !go1.27

package pqutil

import _ "unsafe"

//go:linkname ConvertAssign database/sql.convertAssign
func ConvertAssign(dest, src any) error
