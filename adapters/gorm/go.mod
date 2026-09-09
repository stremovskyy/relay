module github.com/stremovskyy/relay/adapters/gorm

go 1.26.0

require (
	github.com/stremovskyy/relay v0.1.0-rc.3
	gorm.io/driver/mysql v1.6.0
	gorm.io/gorm v1.31.2
)

require (
	filippo.io/edwards25519 v1.2.0 // indirect
	github.com/go-sql-driver/mysql v1.10.1 // indirect
	github.com/jinzhu/inflection v1.0.0 // indirect
	github.com/jinzhu/now v1.1.5 // indirect
	golang.org/x/text v0.41.0 // indirect
)

replace github.com/stremovskyy/relay => ../..
