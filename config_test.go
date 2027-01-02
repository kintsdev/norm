package norm

import (
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
)

func TestConnString_Defaults(t *testing.T) {
	t.Setenv("PGSSLMODE", "")
	c := &Config{Database: "postgres", Username: "u", Password: "p", ApplicationName: "app"}
	s := c.ConnString()
	if !strings.Contains(s, "host=localhost") || !strings.Contains(s, "port=5432") {
		t.Fatalf("defaults missing: %s", s)
	}
	got, err := pgx.ParseConfig(s)
	if err != nil {
		t.Fatal(err)
	}
	if got.TLSConfig == nil || len(got.Fallbacks) != 1 || got.Fallbacks[0].TLSConfig != nil {
		t.Errorf("want TLS first and then a plain connection, got %+v", got)
	}
}

func TestConnString_Custom(t *testing.T) {
	c := &Config{Host: "h", Port: 5555, SSLMode: "require", Database: "d", Username: "u", Password: "p", ApplicationName: "app", ConnectTimeout: 3 * time.Second}
	s := c.ConnString()
	if !strings.Contains(s, "host=h") || !strings.Contains(s, "port=5555") || !strings.Contains(s, "sslmode=require") || !strings.Contains(s, "connect_timeout=3") {
		t.Fatalf("custom mismatch: %s", s)
	}
}

func TestConnString_KeepsEveryValue(t *testing.T) {
	t.Setenv("PGPASSWORD", "") // pgx falls back to it when the config has no password
	for _, c := range []Config{
		{Database: "d", Username: "u", Password: ""}, // an empty value used to swallow the next setting
		{Database: "my db", Username: `o'hara`, Password: `p w'd\x sslmode=disable`, ApplicationName: "app 1"},
		{Database: "d", Username: "u", Password: "\ttab=\n", ApplicationName: `\`},
	} {
		c.SSLMode = "require"
		c.ConnectTimeout = 500 * time.Millisecond
		got, err := pgx.ParseConfig(c.ConnString())
		if err != nil {
			t.Errorf("%+v: %v", c, err)
			continue
		}
		if got.Database != c.Database || got.User != c.Username || got.Password != c.Password ||
			got.RuntimeParams["application_name"] != c.ApplicationName || got.TLSConfig == nil || len(got.Fallbacks) != 0 || got.ConnectTimeout != time.Second {
			t.Errorf("got %+v\nwant %+v", got, c)
		}
	}
}
