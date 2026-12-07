package drivers

import (
	"testing"

	sf "github.com/snowflakedb/gosnowflake/v2"
)

// Snowflake's Go driver takes the account from the host only when the host contains
// ".snowflakecomputing.", and rewrites a host without a port into a snowflakecomputing.com host,
// so a Go connection string that moves to Superheavy keeps the port and names the account.
func TestGoConnectionStringsMovedToSuperheavy(t *testing.T) {
	cases := []struct {
		dsn     string
		account string
		host    string
	}{
		{"analyst:secret@myorg-myaccount.snowflakecomputing.com:443/SALES", "myorg-myaccount", "myorg-myaccount.snowflakecomputing.com"},
		{"analyst:secret@myorg-myaccount.snowflake.example.com:443/SALES?account=myorg-myaccount", "myorg-myaccount", "myorg-myaccount.snowflake.example.com"},
		{"analyst:secret@203.0.113.7:443/SALES?account=myorg-myaccount", "myorg-myaccount", "203.0.113.7"},
	}
	for _, c := range cases {
		cfg, err := sf.ParseDSN(c.dsn)
		if err != nil {
			t.Fatalf("%s: %v", c.dsn, err)
		}
		if cfg.Account != c.account || cfg.Host != c.host || cfg.Port != 443 {
			t.Fatalf("%s: account %q host %q port %d", c.dsn, cfg.Account, cfg.Host, cfg.Port)
		}
	}

	if cfg, err := sf.ParseDSN("analyst:secret@myorg-myaccount.snowflake.example.com:443/SALES"); err == nil {
		t.Fatalf("changing only the host kept account %q", cfg.Account)
	}
	cfg, err := sf.ParseDSN("analyst:secret@myorg-myaccount.snowflake.example.com/SALES?account=myorg-myaccount")
	if err == nil && cfg.Host == "myorg-myaccount.snowflake.example.com" {
		t.Fatalf("a host without a port was kept, so the docs can drop the port")
	}
}
