package metadata

import (
	"context"
	"database/sql"
	"embed"
	"errors"
	"fmt"
	"time"

	"github.com/go-sql-driver/mysql"
	"github.com/golang-migrate/migrate/v4"
	mysqlmigrate "github.com/golang-migrate/migrate/v4/database/mysql"
	"github.com/golang-migrate/migrate/v4/source/iofs"
)

const SchemaVersion = 10

const schemaTable = "object_storage_schema_migrations"

//go:embed migrations/*.sql
var migrations embed.FS

type Store struct{ db *sql.DB }

func Open(dsn string) (*Store, error) {
	db, err := openDB(dsn, false)
	if err != nil {
		return nil, err
	}
	db.SetMaxOpenConns(32)
	db.SetMaxIdleConns(16)
	db.SetConnMaxLifetime(5 * time.Minute)
	db.SetConnMaxIdleTime(time.Minute)
	return &Store{db: db}, nil
}

func (s *Store) Close() error { return s.db.Close() }

func (s *Store) Ready(ctx context.Context) error {
	var version uint
	var dirty bool
	if err := s.db.QueryRowContext(ctx, "SELECT version, dirty FROM "+schemaTable).Scan(&version, &dirty); err != nil {
		return fmt.Errorf("read object storage schema: %w", err)
	}
	if version != SchemaVersion || dirty {
		return fmt.Errorf("require clean object storage schema version %d", SchemaVersion)
	}
	return nil
}

func Migrate(dsn string) (uint, error) {
	version, dirty, err := applyMigrations(dsn, (*migrate.Migrate).Up)
	if err != nil {
		return 0, err
	}
	if version != SchemaVersion || dirty {
		return 0, fmt.Errorf("require clean object storage schema version %d", SchemaVersion)
	}
	return version, nil
}

func applyMigrations(dsn string, apply func(*migrate.Migrate) error) (uint, bool, error) {
	source, err := iofs.New(migrations, "migrations")
	if err != nil {
		return 0, false, fmt.Errorf("read embedded migrations: %w", err)
	}
	defer source.Close()
	db, err := openDB(dsn, true)
	if err != nil {
		return 0, false, err
	}
	defer db.Close()
	driver, err := mysqlmigrate.WithInstance(db, &mysqlmigrate.Config{MigrationsTable: schemaTable, StatementTimeout: 30 * time.Second})
	if err != nil {
		return 0, false, fmt.Errorf("prepare migration database: %w", err)
	}
	defer driver.Close()
	migrator, err := migrate.NewWithInstance("iofs", source, "mysql", driver)
	if err != nil {
		return 0, false, fmt.Errorf("prepare migration runner: %w", err)
	}
	if err := apply(migrator); err != nil && !errors.Is(err, migrate.ErrNoChange) {
		return 0, false, fmt.Errorf("apply migrations: %w", err)
	}
	version, dirty, err := migrator.Version()
	if err != nil {
		return 0, false, fmt.Errorf("read migration version: %w", err)
	}
	return version, dirty, nil
}

func openDB(dsn string, migration bool) (*sql.DB, error) {
	config, err := mysql.ParseDSN(dsn)
	if err != nil || config.DBName == "" {
		return nil, errors.New("set OBJECT_STORAGE_MYSQL_DSN with a named database")
	}
	config.ParseTime = true
	config.Loc = time.UTC
	config.MultiStatements = migration
	config.InterpolateParams = false
	config.AllowAllFiles = false
	config.AllowCleartextPasswords = false
	config.Timeout = 5 * time.Second
	config.ReadTimeout = 15 * time.Second
	config.WriteTimeout = 15 * time.Second
	if config.Params == nil {
		config.Params = make(map[string]string)
	}
	config.Params["time_zone"] = "'+00:00'"
	connector, err := mysql.NewConnector(config)
	if err != nil {
		return nil, errors.New("invalid MySQL connection settings")
	}
	return sql.OpenDB(connector), nil
}
