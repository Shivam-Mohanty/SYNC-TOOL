package main

import (
	"context"
	"database/sql"
	"flag"
	"fmt"
	"os"
	"time"

	"github.com/google/uuid"
	_ "github.com/jackc/pgx/v5/stdlib"
	"github.com/sync-tool/gateway/internal/auth"
)

func usage() {
	fmt.Fprintln(os.Stderr, "Usage: tokenctl <mint|revoke|list> [flags]")
	os.Exit(2)
}

func openDB() *sql.DB {
	dbURL := os.Getenv("DATABASE_URL")
	if dbURL == "" {
		fmt.Fprintln(os.Stderr, "DATABASE_URL is required")
		os.Exit(1)
	}
	db, err := sql.Open("pgx", dbURL)
	if err != nil {
		fmt.Fprintf(os.Stderr, "failed to open db: %v\n", err)
		os.Exit(1)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := db.PingContext(ctx); err != nil {
		fmt.Fprintf(os.Stderr, "failed to connect to db: %v\n", err)
		os.Exit(1)
	}
	return db
}

func runMint(args []string) {
	fs := flag.NewFlagSet("mint", flag.ExitOnError)
	ws := fs.String("workspace", "", "Workspace UUID (required)")
	login := fs.String("login", "", "User login handle (required)")
	role := fs.String("role", string(auth.RoleContributor), "Workspace role: admin|contributor|viewer")
	name := fs.String("name", "cli", "Token label")
	ttl := fs.Duration("ttl", 90*24*time.Hour, "Token lifetime (e.g. 2160h)")
	_ = fs.Parse(args)

	if *ws == "" || *login == "" {
		fmt.Fprintln(os.Stderr, "--workspace and --login are required")
		os.Exit(2)
	}
	if auth.RoleLevel(auth.Role(*role)) == 0 {
		fmt.Fprintf(os.Stderr, "invalid role %q (want admin|contributor|viewer)\n", *role)
		os.Exit(2)
	}

	signer, err := auth.LoadOrCreateSigner(os.Getenv("JWT_ED25519_SEED"), os.Getenv("JWT_KEY_DIR"))
	if err != nil {
		fmt.Fprintf(os.Stderr, "failed to load signing key: %v\n", err)
		os.Exit(1)
	}

	db := openDB()
	defer db.Close()
	ctx := context.Background()

	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		fmt.Fprintf(os.Stderr, "failed to start tx: %v\n", err)
		os.Exit(1)
	}
	defer tx.Rollback()

	var userID string
	err = tx.QueryRowContext(ctx, `
		INSERT INTO users (login)
		VALUES ($1)
		ON CONFLICT (login) DO UPDATE SET login = EXCLUDED.login
		RETURNING id::text
	`, *login).Scan(&userID)
	if err != nil {
		fmt.Fprintf(os.Stderr, "failed to upsert user: %v\n", err)
		os.Exit(1)
	}

	_, err = tx.ExecContext(ctx, `
		INSERT INTO workspace_members (workspace_id, user_id, role)
		VALUES ($1, $2, $3)
		ON CONFLICT (workspace_id, user_id) DO UPDATE SET role = EXCLUDED.role
	`, *ws, userID, *role)
	if err != nil {
		fmt.Fprintf(os.Stderr, "failed to upsert workspace member: %v\n", err)
		os.Exit(1)
	}

	jti := uuid.NewString()
	now := time.Now().UTC()
	exp := now.Add(*ttl)
	_, err = tx.ExecContext(ctx, `
		INSERT INTO api_tokens (jti, workspace_id, user_id, name, created_at, expires_at)
		VALUES ($1, $2, $3, $4, $5, $6)
	`, jti, *ws, userID, *name, now, exp)
	if err != nil {
		fmt.Fprintf(os.Stderr, "failed to record api token: %v\n", err)
		os.Exit(1)
	}

	if err := tx.Commit(); err != nil {
		fmt.Fprintf(os.Stderr, "failed to commit tx: %v\n", err)
		os.Exit(1)
	}

	token, err := signer.Issue(auth.Claims{
		Iss: auth.Issuer,
		Sub: userID,
		WS:  *ws,
		Typ: "api",
		JTI: jti,
		IAT: now.Unix(),
		EXP: exp.Unix(),
	})
	if err != nil {
		fmt.Fprintf(os.Stderr, "failed to sign token: %v\n", err)
		os.Exit(1)
	}

	fmt.Printf("jti=%s\nuser_id=%s\nexpires_at=%s\ntoken=%s\n", jti, userID, exp.Format(time.RFC3339), token)
}

func runRevoke(args []string) {
	fs := flag.NewFlagSet("revoke", flag.ExitOnError)
	jti := fs.String("jti", "", "Token JTI UUID to revoke (required)")
	_ = fs.Parse(args)
	if *jti == "" {
		fmt.Fprintln(os.Stderr, "--jti is required")
		os.Exit(2)
	}

	db := openDB()
	defer db.Close()
	res, err := db.ExecContext(context.Background(), `
		UPDATE api_tokens SET revoked_at = NOW()
		WHERE jti = $1 AND revoked_at IS NULL
	`, *jti)
	if err != nil {
		fmt.Fprintf(os.Stderr, "revoke failed: %v\n", err)
		os.Exit(1)
	}
	rows, _ := res.RowsAffected()
	fmt.Printf("revoked=%d\n", rows)
}

func runList(args []string) {
	fs := flag.NewFlagSet("list", flag.ExitOnError)
	ws := fs.String("workspace", "", "Workspace UUID (required)")
	_ = fs.Parse(args)
	if *ws == "" {
		fmt.Fprintln(os.Stderr, "--workspace is required")
		os.Exit(2)
	}

	db := openDB()
	defer db.Close()
	rows, err := db.QueryContext(context.Background(), `
		SELECT t.jti::text, u.login, m.role, t.name, t.created_at, t.expires_at, t.revoked_at
		FROM api_tokens t
		JOIN users u ON u.id = t.user_id
		LEFT JOIN workspace_members m ON m.workspace_id = t.workspace_id AND m.user_id = t.user_id
		WHERE t.workspace_id = $1
		ORDER BY t.created_at DESC
	`, *ws)
	if err != nil {
		fmt.Fprintf(os.Stderr, "list failed: %v\n", err)
		os.Exit(1)
	}
	defer rows.Close()

	for rows.Next() {
		var jti, login, name string
		var role sql.NullString
		var createdAt time.Time
		var expiresAt, revokedAt sql.NullTime
		if err := rows.Scan(&jti, &login, &role, &name, &createdAt, &expiresAt, &revokedAt); err != nil {
			fmt.Fprintf(os.Stderr, "scan failed: %v\n", err)
			os.Exit(1)
		}
		status := "active"
		if revokedAt.Valid {
			status = "revoked"
		} else if expiresAt.Valid && time.Now().After(expiresAt.Time) {
			status = "expired"
		}
		fmt.Printf("%s\t%s\t%s\t%s\t%s\n", jti, login, role.String, name, status)
	}
}

func main() {
	if len(os.Args) < 2 {
		usage()
	}
	switch os.Args[1] {
	case "mint":
		runMint(os.Args[2:])
	case "revoke":
		runRevoke(os.Args[2:])
	case "list":
		runList(os.Args[2:])
	default:
		usage()
	}
}

