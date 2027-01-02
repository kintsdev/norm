package norm

import (
	"math"
	"strconv"
	"strings"
	"time"
)

// Config holds database and runtime configuration for Kints-Norm
type Config struct {
	Host                   string
	Port                   int
	Database               string
	Username               string
	Password               string
	SSLMode                string // empty means PGSSLMODE or else prefer: TLS if the server offers it
	MaxConnections         int32
	MinConnections         int32
	MaxConnLifetime        time.Duration
	MaxConnIdleTime        time.Duration
	HealthCheckPeriod      time.Duration
	ConnectTimeout         time.Duration
	ApplicationName        string
	ReadOnlyConnString     string        // optional DSN for read replica(s)
	RetryAttempts          int           // transient error retries (default 0 = no retry)
	RetryBackoff           time.Duration // backoff between retries
	StatementCacheCapacity int           // pgx per-conn statement cache capacity (0 = default)
	// Circuit breaker
	CircuitBreakerEnabled   bool
	CircuitFailureThreshold int           // consecutive failures to open the circuit (default 5 if 0)
	CircuitOpenTimeout      time.Duration // how long to stay open before half-open trial (default 30s if 0)
	CircuitHalfOpenMaxCalls int           // allowed concurrent trial calls in half-open (default 1 if 0)
}

// ConnString returns a PostgreSQL connection string compatible with pgx
func (c *Config) ConnString() string {
	host := c.Host
	if host == "" {
		host = "localhost"
	}
	port := c.Port
	if port == 0 {
		port = 5432
	}
	var sb strings.Builder
	add := func(key, value string) {
		if value == "" {
			return
		}
		if sb.Len() > 0 {
			sb.WriteByte(' ')
		}
		if strings.ContainsAny(value, " \t\r\n\f\v'\\") {
			value = "'" + strings.NewReplacer(`\`, `\\`, `'`, `\'`).Replace(value) + "'"
		}
		sb.WriteString(key + "=" + value)
	}
	add("host", host)
	add("port", strconv.Itoa(port))
	add("dbname", c.Database)
	add("user", c.Username)
	add("password", c.Password)
	add("sslmode", c.SSLMode)
	add("application_name", c.ApplicationName)
	// whole seconds only, and 0 means no timeout: round up
	add("connect_timeout", strconv.Itoa(int(math.Ceil(c.ConnectTimeout.Seconds()))))
	return sb.String()
}
