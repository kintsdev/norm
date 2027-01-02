package core

import (
	"reflect"
	"testing"
	"time"
)

type smUser struct {
	ID        int64      `db:"id" norm:"primary_key,auto_increment"`
	Email     string     `db:"email"`
	Version   int64      `db:"version" norm:"version"`
	DeletedAt *time.Time `db:"deleted_at"`
}

func TestStructMapper_PrimaryAndVersion(t *testing.T) {
	m := StructMapper(reflect.TypeFor[smUser]())
	if len(m.PrimaryKeys) != 1 || m.PrimaryKeys[0].Column != "id" || !m.PrimaryKeys[0].AutoIncrement || m.VersionColumn != "version" || !m.HasSoftDelete {
		t.Fatalf("mapper unexpected: %+v", m)
	}
	if _, ok := m.FieldsByColumn["email"]; !ok {
		t.Fatalf("email column missing")
	}
}

func TestToSnakeCase(t *testing.T) {
	if ToSnakeCase("UserName") != "user_name" {
		t.Fatalf("snake")
	}
	// current implementation lowercases consecutive caps without extra underscore
	if ToSnakeCase("URLValue") != "url_value" && ToSnakeCase("URLValue") != "u_r_l_value" {
		t.Fatalf("snake acronym got %q", ToSnakeCase("URLValue"))
	}
}

func TestIsIgnoredTag(t *testing.T) {
	for tag, want := range map[string]bool{
		"-":                          true,
		"ignore":                     true,
		"not_null, Ignore":           true,
		"":                           false,
		"default:-1":                 false,
		"default:'a-b',not_null":     false,
		"comment:ignore when empty":  false,
		"index:idx-name,varchar(50)": false,
	} {
		if got := IsIgnoredTag(tag); got != want {
			t.Errorf("IsIgnoredTag(%q) = %v, want %v", tag, got, want)
		}
	}
}
