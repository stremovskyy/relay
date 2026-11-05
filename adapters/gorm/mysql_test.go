package gorm

import (
	"context"
	"crypto/rand"
	"errors"
	"os"
	"testing"
	"time"

	"github.com/stremovskyy/relay"
	"github.com/stremovskyy/relay/internal/storetest"
	"gorm.io/driver/mysql"
	orm "gorm.io/gorm"
)

func TestMySQLTransactionIsSharedAndBaseUnchanged(t *testing.T) {
	dsn := os.Getenv("MYSQL_DSN")

	if dsn == "" {
		t.Skip("MYSQL_DSN required")
	}

	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()

	db, err := orm.Open(mysql.Open(dsn), &orm.Config{})
	if err != nil {
		t.Fatal(err)
	}

	pool, err := db.DB()
	if err != nil {
		t.Fatal(err)
	}

	defer pool.Close()

	journal, err := Store(db)
	if err != nil {
		t.Fatal(err)
	}

	storetest.CreateSchema(t, ctx, pool, "../../store/sqlstore/schema/mysql.sql")
	op := relay.NewOperation[string, string]("writer", "save")
	flow := relay.MustDefine("save", "v1", func(b *relay.Builder, in relay.Ref[string]) relay.Plan[string] {
		return relay.Plan[string]{Result: relay.CallTask(b, op, in)}
	})
	client, err := relay.NewClient(
		relay.Config{Namespace: "gorm", Service: "writer", Store: journal},
	)
	if err != nil {
		t.Fatal(err)
	}

	writer, err := relay.Register(client, flow)
	if err != nil {
		t.Fatal(err)
	}

	table := "relay_gorm_" + rand.Text()[:12]

	if err = db.WithContext(ctx).Exec("CREATE TABLE " + table + " (id INT PRIMARY KEY) ENGINE=InnoDB").Error; err != nil {
		t.Fatal(err)
	}

	defer db.WithContext(t.Context()).Exec("DROP TABLE " + table)

	key := table
	rollback := errors.New("roll back")
	prepares := 0
	prepare := func(tx relay.Transaction) error {
		prepares++
		session, err := In(tx, db)
		if err != nil {
			return err
		}

		native, err := tx.SQL()
		if err != nil {
			return err
		}

		if session.Statement.ConnPool != native || session.Config.ConnPool != native {
			t.Fatal("GORM is outside the transaction")
		}

		if err = session.Exec("INSERT INTO "+table+" (id) VALUES (?)", 1).Error; err != nil {
			return err
		}

		if prepares == 1 {
			return rollback
		}

		return nil
	}

	request := writer.ForTenant("test").WithKey(key).WithInput("value")

	for i := 0; i < 3; i++ {
		_, err = request.SubmitAtomic(ctx, prepare)

		if i == 0 && !errors.Is(err, rollback) || i != 0 && err != nil {
			t.Fatalf("attempt %d: %v", i, err)
		}

		if db.Config.ConnPool != pool || db.Statement.ConnPool != pool || db.Config.SkipDefaultTransaction {
			t.Fatal("base GORM handle changed")
		}

		var count int64

		if err = db.WithContext(ctx).Table(table).Count(&count).Error; err != nil {
			t.Fatal(err)
		}

		if count != min(1, int64(i)) {
			t.Fatalf("attempt %d: unexpected row count %d", i, count)
		}
	}

	if prepares != 2 {
		t.Fatalf("ran prepare %d times", prepares)
	}
}
