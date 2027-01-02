package migration

import "testing"

func TestCanonicalPgType(t *testing.T) {
	for in, want := range map[string]string{
		"INTEGER":                        "integer",
		"int8":                           "bigint",
		"character varying":              "varchar",
		"character varying(50)":          "varchar(50)",
		"VARCHAR (50)":                   "varchar(50)",
		"DECIMAL(10, 2)":                 "numeric(10,2)",
		"numeric(10)":                    "numeric(10,0)",
		"numeric":                        "numeric",
		"char":                           "char(1)",
		"character(3)":                   "char(3)",
		"timestamp(3) with time zone":    "timestamptz(3)",
		"timestamp without time zone":    "timestamp",
		"double  precision":              "double precision",
		"text[]":                         "text[]",
		"int[3][3]":                      "integer[]",
		"character varying(5)[]":         "varchar(5)[]",
		"citext":                         "citext",
		"(not a type":                    "(not a type",
		"timestamp(3) without time zone": "timestamp(3)",
	} {
		if got := canonicalPgType(in); got != want {
			t.Errorf("%s: got %q, want %q", in, got, want)
		}
	}
}
