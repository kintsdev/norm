package benchmarks

import (
	"context"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/kintsdev/norm"
	"gorm.io/gorm"
	"gorm.io/gorm/clause"
)

// User is the norm model; norm maps it to the "users" table and owns the schema.
type User struct {
	ID        int64      `db:"id" norm:"primary_key,auto_increment"`
	Email     string     `db:"email" norm:"unique,not_null,varchar(255)"`
	Username  string     `db:"username" norm:"unique,not_null,varchar(50)"`
	Password  string     `db:"password" norm:"not_null,varchar(255)"`
	IsActive  bool       `db:"is_active" norm:"default:true"`
	CreatedAt time.Time  `db:"created_at" norm:"not_null,default:now()"`
	UpdatedAt time.Time  `db:"updated_at" norm:"not_null,default:now(),on_update:now()"`
	DeletedAt *time.Time `db:"deleted_at" norm:"index"`
	Version   int64      `db:"version" norm:"version"`
}

// gormUser maps the same table with GORM's own soft-delete type.
type gormUser struct {
	ID        int64
	Email     string
	Username  string
	Password  string
	IsActive  bool
	CreatedAt time.Time
	UpdatedAt time.Time
	DeletedAt gorm.DeletedAt
	Version   int64
}

func (gormUser) TableName() string { return "users" }

// variant is one library (or configuration) under test. Reads return what they
// loaded so the benchmarks can reject a variant that does less work.
type variant struct {
	name          string
	getByID       func(ctx context.Context, id int64) (email string, err error)
	find          func(ctx context.Context, limit int) (rows int, err error)
	findPage      func(ctx context.Context, limit, offset int) (rows int, total int64, err error)
	insert        func(ctx context.Context, key string) error
	insertTx      func(ctx context.Context, key string) error
	update        func(ctx context.Context, id int64) (next func() error, err error)
	updatePartial func(ctx context.Context, id int64, password string) error
	upsert        func(ctx context.Context, key string) error
}

const userColumns = "id, email, username, password, is_active, created_at, updated_at, deleted_at, version"

func userFields(u *User) []any {
	return []any{&u.ID, &u.Email, &u.Username, &u.Password, &u.IsActive, &u.CreatedAt, &u.UpdatedAt, &u.DeletedAt, &u.Version}
}

// pgxVariant is hand-written SQL: the floor an ORM on pgx can approach.
func pgxVariant(pool *pgxpool.Pool) variant {
	const insertSQL = "INSERT INTO users (email, username, password, is_active) VALUES ($1, $2, $3, $4)"
	query := func(ctx context.Context, sql string, args ...any) (int, error) {
		rows, err := pool.Query(ctx, sql, args...)
		if err != nil {
			return 0, err
		}
		defer rows.Close()
		var users []User
		var u User // one scan target for all rows; append copies it
		fields := userFields(&u)
		for rows.Next() {
			if err := rows.Scan(fields...); err != nil {
				return 0, err
			}
			users = append(users, u)
		}
		return len(users), rows.Err()
	}
	return variant{
		name: "pgx",
		getByID: func(ctx context.Context, id int64) (string, error) {
			var u User
			err := pool.QueryRow(ctx, "SELECT "+userColumns+" FROM users WHERE id = $1 AND deleted_at IS NULL LIMIT 1", id).Scan(userFields(&u)...)
			return u.Email, err
		},
		find: func(ctx context.Context, limit int) (int, error) {
			return query(ctx, "SELECT "+userColumns+" FROM users WHERE is_active = $1 AND deleted_at IS NULL ORDER BY id LIMIT $2", true, limit)
		},
		findPage: func(ctx context.Context, limit, offset int) (int, int64, error) {
			var total int64
			if err := pool.QueryRow(ctx, "SELECT COUNT(*) FROM users WHERE deleted_at IS NULL").Scan(&total); err != nil {
				return 0, 0, err
			}
			n, err := query(ctx, "SELECT "+userColumns+" FROM users WHERE deleted_at IS NULL ORDER BY id DESC LIMIT $1 OFFSET $2", limit, offset)
			return n, total, err
		},
		insert: func(ctx context.Context, key string) error {
			_, err := pool.Exec(ctx, insertSQL, key, key, "pw", true)
			return err
		},
		insertTx: func(ctx context.Context, key string) error {
			return pgx.BeginFunc(ctx, pool, func(tx pgx.Tx) error {
				_, err := tx.Exec(ctx, insertSQL, key, key, "pw", true)
				return err
			})
		},
		update: func(ctx context.Context, id int64) (func() error, error) {
			var u User
			if err := pool.QueryRow(ctx, "SELECT "+userColumns+" FROM users WHERE id = $1", id).Scan(userFields(&u)...); err != nil {
				return nil, err
			}
			return func() error {
				_, err := pool.Exec(ctx, "UPDATE users SET email = $1, username = $2, password = $3, is_active = $4, created_at = $5, updated_at = NOW(), deleted_at = $6, version = version + 1 WHERE id = $7",
					u.Email, u.Username, u.Password, u.IsActive, u.CreatedAt, u.DeletedAt, u.ID)
				return err
			}, nil
		},
		updatePartial: func(ctx context.Context, id int64, password string) error {
			_, err := pool.Exec(ctx, "UPDATE users SET password = $1, updated_at = NOW() WHERE id = $2", password, id)
			return err
		},
		upsert: func(ctx context.Context, key string) error {
			_, err := pool.Exec(ctx, insertSQL+" ON CONFLICT (email) DO UPDATE SET password = EXCLUDED.password", key, key, "pw", true)
			return err
		},
	}
}

func normVariant(kn *norm.KintsNorm) variant {
	repo := norm.NewRepository[User](kn)
	newUser := func(key string) *User {
		return &User{Email: key, Username: key, Password: "pw", IsActive: true}
	}
	return variant{
		name: "norm",
		getByID: func(ctx context.Context, id int64) (string, error) {
			u, err := repo.GetByID(ctx, id)
			if err != nil {
				return "", err
			}
			return u.Email, nil
		},
		find: func(ctx context.Context, limit int) (int, error) {
			var users []User
			err := kn.Model(&User{}).Where("is_active = ?", true).OrderBy("id").Limit(limit).Find(ctx, &users)
			return len(users), err
		},
		findPage: func(ctx context.Context, limit, offset int) (int, int64, error) {
			page, err := repo.FindPage(ctx, norm.PageRequest{Limit: limit, Offset: offset, OrderBy: "id DESC"})
			return len(page.Items), page.Total, err
		},
		insert: func(ctx context.Context, key string) error { return repo.Create(ctx, newUser(key)) },
		insertTx: func(ctx context.Context, key string) error {
			return kn.Tx().WithTransaction(ctx, func(tx norm.Transaction) error {
				return norm.NewRepositoryWithExecutor[User](kn, tx.Exec()).Create(ctx, newUser(key))
			})
		},
		update: func(ctx context.Context, id int64) (func() error, error) {
			u, err := repo.GetByID(ctx, id)
			if err != nil {
				return nil, err
			}
			return func() error {
				if err := repo.Update(ctx, u); err != nil {
					return err
				}
				u.Version++ // norm checks the version but does not write it back
				return nil
			}, nil
		},
		updatePartial: func(ctx context.Context, id int64, password string) error {
			return repo.UpdatePartial(ctx, id, map[string]any{"password": password})
		},
		upsert: func(ctx context.Context, key string) error {
			return repo.Upsert(ctx, newUser(key), []string{"email"}, []string{"password"})
		},
	}
}

func gormVariant(name string, db *gorm.DB) variant {
	newUser := func(key string) *gormUser {
		return &gormUser{Email: key, Username: key, Password: "pw", IsActive: true}
	}
	return variant{
		name: name,
		getByID: func(ctx context.Context, id int64) (string, error) {
			var u gormUser
			err := db.WithContext(ctx).Take(&u, id).Error
			return u.Email, err
		},
		find: func(ctx context.Context, limit int) (int, error) {
			var users []gormUser
			err := db.WithContext(ctx).Where("is_active = ?", true).Order("id").Limit(limit).Find(&users).Error
			return len(users), err
		},
		findPage: func(ctx context.Context, limit, offset int) (int, int64, error) {
			var total int64
			if err := db.WithContext(ctx).Model(&gormUser{}).Count(&total).Error; err != nil {
				return 0, 0, err
			}
			var users []gormUser
			err := db.WithContext(ctx).Order("id DESC").Limit(limit).Offset(offset).Find(&users).Error
			return len(users), total, err
		},
		insert: func(ctx context.Context, key string) error {
			return db.WithContext(ctx).Create(newUser(key)).Error
		},
		insertTx: func(ctx context.Context, key string) error {
			return db.WithContext(ctx).Transaction(func(tx *gorm.DB) error { return tx.Create(newUser(key)).Error })
		},
		update: func(ctx context.Context, id int64) (func() error, error) {
			var u gormUser
			if err := db.WithContext(ctx).Take(&u, id).Error; err != nil {
				return nil, err
			}
			return func() error { return db.WithContext(ctx).Save(&u).Error }, nil
		},
		updatePartial: func(ctx context.Context, id int64, password string) error {
			return db.WithContext(ctx).Model(&gormUser{}).Where("id = ?", id).Updates(map[string]any{"password": password}).Error
		},
		upsert: func(ctx context.Context, key string) error {
			return db.WithContext(ctx).Clauses(clause.OnConflict{
				Columns:   []clause.Column{{Name: "email"}},
				DoUpdates: clause.AssignmentColumns([]string{"password"}),
			}).Create(newUser(key)).Error
		},
	}
}
