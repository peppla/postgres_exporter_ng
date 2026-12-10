package distribution

import (
	"context"
	"errors"
	"testing"

	"github.com/DATA-DOG/go-sqlmock"
	"github.com/stretchr/testify/require"
)

const dsn = "postgres://user:pass@127.0.0.1:5432/postgres?sslmode=disable"

func clearCache() {
	mtx.Lock()
	defer mtx.Unlock()

	cache = make(map[string]string)
}

func TestParseFingerprint(t *testing.T) {
	tests := []struct {
		name string
		dsn  string
		want string
	}{
		{
			name: "URL with port",
			dsn:  "postgres://user:pass@127.0.0.1:5433/postgres?sslmode=disable",
			want: "127.0.0.1:5433",
		},
		{
			name: "URL without port",
			dsn:  "postgres://user:pass@db.example.com/postgres?sslmode=disable",
			want: "db.example.com:5432",
		},
		{
			name: "Keyword DSN with host and port",
			dsn:  "host=db.example.com port=55432 user=pmm-agent dbname=postgres",
			want: "db.example.com:55432",
		},
		{
			name: "Keyword DSN defaults",
			dsn:  "user=pmm-agent dbname=postgres",
			want: "localhost:5432",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := parseFingerprint(tt.dsn)
			require.NoError(t, err)
			require.Equal(t, tt.want, got)
		})
	}
}

func TestGetCachesByFingerprint(t *testing.T) {
	clearCache()
	t.Cleanup(clearCache)

	db, mock, err := sqlmock.New()
	require.NoError(t, err)
	t.Cleanup(func() { _ = db.Close() })

	mock.ExpectQuery(`SELECT to_regproc\('aurora_version'\) IS NOT NULL;`).
		WillReturnRows(sqlmock.NewRows([]string{"exists"}).AddRow(false))

	first, err := Get(context.Background(), "postgres://user:pass@127.0.0.1:5432/postgres?sslmode=disable", db)
	require.NoError(t, err)
	second, err := Get(context.Background(), "postgres://user:pass@127.0.0.1:5432/app_1?sslmode=disable", db)
	require.NoError(t, err)

	require.Equal(t, Standard, first)
	require.Equal(t, Standard, second)
	require.NoError(t, mock.ExpectationsWereMet())
}

// TestADetectionThatFailedIsNotAnAnswer is the first half of what went wrong
// here. The scan error used to fall through to the standard distribution, so a
// caller asking an Aurora server whether it was Aurora got "no" and had no way
// to tell that apart from a server that answered.
func TestADetectionThatFailedIsNotAnAnswer(t *testing.T) {
	clearCache()
	t.Cleanup(clearCache)

	db, mock, err := sqlmock.New()
	require.NoError(t, err)
	t.Cleanup(func() { _ = db.Close() })

	mock.ExpectQuery(`SELECT to_regproc\('aurora_version'\) IS NOT NULL;`).
		WillReturnError(errors.New("permission denied"))

	found, err := Get(context.Background(), dsn, db)
	require.Error(t, err)
	require.Empty(t, found, "a failed detection reported a distribution")
	require.Contains(t, err.Error(), "permission denied")

	require.NoError(t, mock.ExpectationsWereMet())
}

// TestIsAuroraSaysWhenItCouldNotFindOut is the same for the caller the two
// Aurora guards use. Without the error they cannot tell a confirmed standard
// server from a question they could not ask.
func TestIsAuroraSaysWhenItCouldNotFindOut(t *testing.T) {
	clearCache()
	t.Cleanup(clearCache)

	db, mock, err := sqlmock.New()
	require.NoError(t, err)
	t.Cleanup(func() { _ = db.Close() })

	mock.ExpectQuery(`SELECT to_regproc\('aurora_version'\) IS NOT NULL;`).
		WillReturnError(errors.New("connection reset"))

	aurora, err := IsAurora(context.Background(), dsn, db)
	require.Error(t, err)
	require.False(t, aurora)
}

// TestAFailedDetectionIsNotCached is the second half, and the worse one. The
// answer is cached by host and port, so a single failed read used to classify
// the server as standard for the life of the process: an Aurora server stayed
// standard, the guards never fired, and the collectors went on running the
// queries it does not have.
//
// The second call here is the one that matters. It gets the server's real
// answer, which it could only do if the first failure left nothing behind.
func TestAFailedDetectionIsNotCached(t *testing.T) {
	clearCache()
	t.Cleanup(clearCache)

	db, mock, err := sqlmock.New()
	require.NoError(t, err)
	t.Cleanup(func() { _ = db.Close() })

	mock.ExpectQuery(`SELECT to_regproc\('aurora_version'\) IS NOT NULL;`).
		WillReturnError(errors.New("connection reset"))
	mock.ExpectQuery(`SELECT to_regproc\('aurora_version'\) IS NOT NULL;`).
		WillReturnRows(sqlmock.NewRows([]string{"exists"}).AddRow(true))

	if _, err := Get(context.Background(), dsn, db); err == nil {
		t.Fatal("the failing detection reported no error")
	}

	found, err := Get(context.Background(), dsn, db)
	require.NoError(t, err)
	require.Equal(t, Aurora, found, "the server said Aurora and the failed read answered for it")

	require.NoError(t, mock.ExpectationsWereMet(), "the second call did not reach the server")
}

// TestAnAnswerIsStillCached keeps the mutation honest. Returning early on
// every call, rather than only on a failure, would pass the three cases above
// and ask the server once per scrape forever.
func TestAnAnswerIsStillCached(t *testing.T) {
	clearCache()
	t.Cleanup(clearCache)

	db, mock, err := sqlmock.New()
	require.NoError(t, err)
	t.Cleanup(func() { _ = db.Close() })

	// One expectation, two calls.
	mock.ExpectQuery(`SELECT to_regproc\('aurora_version'\) IS NOT NULL;`).
		WillReturnRows(sqlmock.NewRows([]string{"exists"}).AddRow(true))

	for i := range 2 {
		found, err := Get(context.Background(), dsn, db)
		require.NoErrorf(t, err, "call %d", i)
		require.Equal(t, Aurora, found)
	}

	require.NoError(t, mock.ExpectationsWereMet())
}
