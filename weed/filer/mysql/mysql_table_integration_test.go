package mysql

import (
	"context"
	"os"
	"testing"

	"github.com/seaweedfs/seaweedfs/weed/filer"
	"github.com/spf13/viper"
)

// Run only against an empty disposable MySQL database.
func TestSingleTableIsolation(t *testing.T) {
	dsn := os.Getenv("WEED_MYSQL_EMPTY_TEST_DSN")
	if dsn == "" {
		t.Skip("requires disposable MySQL database")
	}
	check := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	ctx := context.Background()
	key := []byte("shared-key")
	const path = "/buckets/test/object"
	var old, current MysqlStore

	for i, s := range []*MysqlStore{&old, &current} {
		cfg := viper.New()
		cfg.Set("mysql.dsn", dsn)
		name := "filemeta"
		if i == 1 {
			name = "wd01_filemeta"
			cfg.Set("mysql.table_name", name)
		}
		check(s.Initialize(cfg, "mysql."))
		defer s.Shutdown()
		_, err := s.DB.Exec("CREATE TABLE `" + name + "` (dirhash BIGINT NOT NULL, name VARCHAR(766) NOT NULL, directory TEXT NOT NULL, meta LONGBLOB, PRIMARY KEY(dirhash,name)) DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin")
		check(err)
		defer s.DB.Exec("DROP TABLE `" + name + "`")
		check(s.InsertEntry(ctx, &filer.Entry{FullPath: path}))
		check(s.KvPut(ctx, key, []byte(name)))
		check(s.KvPut(ctx, key, []byte(name+"2")))
		val, err := s.KvGet(ctx, key)
		check(err)
		if string(val) != name+"2" {
			t.Fatal(string(val))
		}
	}
	check(current.DeleteFolderChildren(ctx, "/buckets/test"))
	check(current.KvDelete(ctx, key))
	var count int
	check(current.DB.QueryRow("SELECT COUNT(*) FROM wd01_filemeta").Scan(&count))
	if count != 0 {
		t.Fatal(count)
	}
	_, err := old.FindEntry(ctx, path)
	check(err)
	val, err := old.KvGet(ctx, key)
	check(err)
	if string(val) != "filemeta2" {
		t.Fatal(string(val))
	}
}
