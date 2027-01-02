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

// Author and Post are the norm models for loading relations.
type Author struct {
	ID    int64   `db:"id" norm:"primary_key,auto_increment"`
	Name  string  `db:"name" norm:"not_null"`
	Posts []*Post `norm:"-"`
}

type Post struct {
	ID        int64      `db:"id" norm:"primary_key,auto_increment"`
	AuthorID  int64      `db:"author_id" norm:"not_null,index"`
	Title     string     `db:"title" norm:"not_null"`
	DeletedAt *time.Time `db:"deleted_at" norm:"index"`
}

type gormAuthor struct {
	ID    int64
	Name  string
	Posts []gormPost `gorm:"foreignKey:AuthorID"`
}

func (gormAuthor) TableName() string { return "authors" }

type gormPost struct {
	ID        int64
	AuthorID  int64
	Title     string
	DeletedAt gorm.DeletedAt
}

func (gormPost) TableName() string { return "posts" }

// variant is one library (or configuration) under test. Reads return what they
// loaded so the benchmarks can reject a variant that does less work.
type variant struct {
	name          string
	getByID       func(ctx context.Context, id int64) (email string, err error)
	find          func(ctx context.Context, limit int) (rows int, err error)
	findPage      func(ctx context.Context, limit, offset int) (rows int, total int64, err error)
	findAfter     func(ctx context.Context, id int64, limit int) (rows int, last int64, err error)
	insert        func(ctx context.Context, key string) error
	insertTx      func(ctx context.Context, key string) error
	update        func(ctx context.Context, id int64) (next func() error, err error)
	updatePartial func(ctx context.Context, id int64, password string) error
	upsert        func(ctx context.Context, key string) error
	hardDelete    func(ctx context.Context, id int64) error
	softDelete    func(ctx context.Context, id int64) error
	eagerLoad     func(ctx context.Context, limit int) (authors, posts int, err error)
	lazyLoad      func(ctx context.Context, authorID int64) (posts int, err error)
}

const (
	userColumns = "id, email, username, password, is_active, created_at, updated_at, deleted_at, version"
	postColumns = "id, author_id, title, deleted_at"
)

func userFields(u *User) []any {
	return []any{&u.ID, &u.Email, &u.Username, &u.Password, &u.IsActive, &u.CreatedAt, &u.UpdatedAt, &u.DeletedAt, &u.Version}
}

func postFields(p *Post) []any { return []any{&p.ID, &p.AuthorID, &p.Title, &p.DeletedAt} }

// collect reads all rows of a query for pgxVariant. fields returns the scan targets in a row.
func collect[T any](ctx context.Context, pool *pgxpool.Pool, fields func(*T) []any, sql string, args ...any) ([]T, error) {
	rows, err := pool.Query(ctx, sql, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var all []T
	var row T // one scan target for all rows; append copies it
	targets := fields(&row)
	for rows.Next() {
		if err := rows.Scan(targets...); err != nil {
			return nil, err
		}
		all = append(all, row)
	}
	return all, rows.Err()
}

// pgxVariant is hand-written SQL: the floor an ORM on pgx can approach.
func pgxVariant(pool *pgxpool.Pool) variant {
	const insertSQL = "INSERT INTO users (email, username, password, is_active) VALUES ($1, $2, $3, $4)"
	return variant{
		name: "pgx",
		getByID: func(ctx context.Context, id int64) (string, error) {
			var u User
			err := pool.QueryRow(ctx, "SELECT "+userColumns+" FROM users WHERE id = $1 AND deleted_at IS NULL LIMIT 1", id).Scan(userFields(&u)...)
			return u.Email, err
		},
		find: func(ctx context.Context, limit int) (int, error) {
			users, err := collect(ctx, pool, userFields, "SELECT "+userColumns+" FROM users WHERE is_active = $1 AND deleted_at IS NULL ORDER BY id LIMIT $2", true, limit)
			return len(users), err
		},
		findPage: func(ctx context.Context, limit, offset int) (int, int64, error) {
			var total int64
			if err := pool.QueryRow(ctx, "SELECT COUNT(*) FROM users WHERE deleted_at IS NULL").Scan(&total); err != nil {
				return 0, 0, err
			}
			users, err := collect(ctx, pool, userFields, "SELECT "+userColumns+" FROM users WHERE deleted_at IS NULL ORDER BY id DESC LIMIT $1 OFFSET $2", limit, offset)
			return len(users), total, err
		},
		findAfter: func(ctx context.Context, id int64, limit int) (int, int64, error) {
			users, err := collect(ctx, pool, userFields, "SELECT "+userColumns+" FROM users WHERE id > $1 AND deleted_at IS NULL ORDER BY id LIMIT $2", id, limit)
			if err != nil || len(users) == 0 {
				return 0, 0, err
			}
			return len(users), users[len(users)-1].ID, nil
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
		hardDelete: func(ctx context.Context, id int64) error {
			_, err := pool.Exec(ctx, "DELETE FROM users WHERE id = $1", id)
			return err
		},
		softDelete: func(ctx context.Context, id int64) error {
			_, err := pool.Exec(ctx, "UPDATE users SET deleted_at = NOW() WHERE id = $1", id)
			return err
		},
		eagerLoad: func(ctx context.Context, limit int) (int, int, error) {
			authors, err := collect(ctx, pool, func(a *Author) []any { return []any{&a.ID, &a.Name} }, "SELECT id, name FROM authors ORDER BY id LIMIT $1", limit)
			if err != nil {
				return 0, 0, err
			}
			ids := make([]int64, len(authors))
			byID := make(map[int64]*Author, len(authors))
			for i := range authors {
				ids[i] = authors[i].ID
				byID[ids[i]] = &authors[i]
			}
			posts, err := collect(ctx, pool, postFields, "SELECT "+postColumns+" FROM posts WHERE author_id = ANY($1) AND deleted_at IS NULL", ids)
			for i := range posts {
				a := byID[posts[i].AuthorID]
				a.Posts = append(a.Posts, &posts[i])
			}
			loaded := 0
			for i := range authors {
				loaded += len(authors[i].Posts)
			}
			return len(authors), loaded, err
		},
		lazyLoad: func(ctx context.Context, authorID int64) (int, error) {
			posts, err := collect(ctx, pool, postFields, "SELECT "+postColumns+" FROM posts WHERE author_id = $1 AND deleted_at IS NULL", authorID)
			return len(posts), err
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
		findAfter: func(ctx context.Context, id int64, limit int) (int, int64, error) {
			var users []User
			if err := kn.Model(&User{}).OrderBy("id").After("id", id).Limit(limit).Find(ctx, &users); err != nil || len(users) == 0 {
				return 0, 0, err
			}
			return len(users), users[len(users)-1].ID, nil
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
			return func() error { return repo.Update(ctx, u) }, nil
		},
		updatePartial: func(ctx context.Context, id int64, password string) error {
			return repo.UpdatePartial(ctx, id, map[string]any{"password": password})
		},
		upsert: func(ctx context.Context, key string) error {
			return repo.Upsert(ctx, newUser(key), []string{"email"}, []string{"password"})
		},
		hardDelete: func(ctx context.Context, id int64) error { return repo.Delete(ctx, id) },
		softDelete: func(ctx context.Context, id int64) error { return repo.SoftDelete(ctx, id) },
		eagerLoad: func(ctx context.Context, limit int) (int, int, error) {
			var authors []*Author
			if err := kn.Model(&Author{}).OrderBy("id").Limit(limit).Find(ctx, &authors); err != nil {
				return 0, 0, err
			}
			err := norm.EagerLoadMany(ctx, kn, authors, func(a *Author) any { return a.ID }, "author_id",
				func(a *Author, posts []*Post) { a.Posts = posts })
			loaded := 0
			for _, a := range authors {
				loaded += len(a.Posts)
			}
			return len(authors), loaded, err
		},
		lazyLoad: func(ctx context.Context, authorID int64) (int, error) {
			posts, err := norm.LazyLoadMany[Post](ctx, kn, authorID, "author_id")
			return len(posts), err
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
		findAfter: func(ctx context.Context, id int64, limit int) (int, int64, error) {
			var users []gormUser
			if err := db.WithContext(ctx).Where("id > ?", id).Order("id").Limit(limit).Find(&users).Error; err != nil || len(users) == 0 {
				return 0, 0, err
			}
			return len(users), users[len(users)-1].ID, nil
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
		hardDelete: func(ctx context.Context, id int64) error {
			return db.WithContext(ctx).Unscoped().Delete(&gormUser{}, id).Error
		},
		softDelete: func(ctx context.Context, id int64) error {
			return db.WithContext(ctx).Delete(&gormUser{}, id).Error
		},
		eagerLoad: func(ctx context.Context, limit int) (int, int, error) {
			var authors []gormAuthor
			err := db.WithContext(ctx).Preload("Posts").Order("id").Limit(limit).Find(&authors).Error
			loaded := 0
			for i := range authors {
				loaded += len(authors[i].Posts)
			}
			return len(authors), loaded, err
		},
		lazyLoad: func(ctx context.Context, authorID int64) (int, error) {
			var posts []gormPost
			err := db.WithContext(ctx).Where("author_id = ?", authorID).Find(&posts).Error
			return len(posts), err
		},
	}
}
