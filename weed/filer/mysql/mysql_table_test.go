package mysql

import (
	"github.com/seaweedfs/seaweedfs/weed/util"
	"strings"
	"testing"
)

type tableConfig struct {
	util.Configuration
	name string
}

func (c tableConfig) GetString(key string) string {
	if key != "mysql.table_name" {
		panic("expected validation before DB initialization")
	}
	return c.name
}
func TestInvalidTableName(t *testing.T) {
	for _, name := range []string{" ", "old.filemeta", "a`b", strings.Repeat("a", 65)} {
		if err := new(MysqlStore).Initialize(tableConfig{name: name}, "mysql."); err == nil || !strings.Contains(err.Error(), "mysql.table_name") {
			t.Fatalf("%q: %v", name, err)
		}
	}
}
