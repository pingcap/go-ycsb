package mongodb

import (
	"testing"

	"go.mongodb.org/mongo-driver/mongo"
	"go.mongodb.org/mongo-driver/x/mongo/driver/connstring"
)

func TestDatabaseFromURI(t *testing.T) {
	// NewClient does not connect to a server.
	cli, err := mongo.NewClient()
	if err != nil {
		t.Fatal(err)
	}

	for _, tc := range []struct {
		uri  string
		want string
	}{
		{mongodbUrlDefault, "ycsb"},
		{"mongodb://localhost", "ycsb"},
		{"mongodb://localhost/?authSource=admin", "ycsb"},
		{"mongodb://localhost/benchmark_test?authSource=admin", "benchmark_test"},
		{"mongodb://localhost/test%2Ddb", "test-db"},
	} {
		t.Run(tc.uri, func(t *testing.T) {
			cs, err := connstring.Parse(tc.uri)
			if err != nil {
				t.Fatal(err)
			}
			if got := newMongoDB(cli, cs.Database).db.Name(); got != tc.want {
				t.Errorf("database = %q, want %q", got, tc.want)
			}
		})
	}
}
