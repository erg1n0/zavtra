package auth

import (
	"bufio"
	"context"
	"database/sql"
	"fmt"
	"io"
	"os"
	"strings"

	"energy-mk/internal/config"

	"golang.org/x/sys/unix"
)

// Bootstrap is the local CLI entry point wired into cmd/adminctl. It reads the
// operator password from the terminal (or a piped secret), refuses to run when
// an administrator already exists, and prints the TOTP enrollment URI once.
// There is no web equivalent and no default account.
func Bootstrap(ctx context.Context, db *sql.DB, username string) error {
	totpKey := os.Getenv(config.EnvTOTPEncryptionKey)
	if strings.TrimSpace(totpKey) == "" {
		return fmt.Errorf("bootstrap requires %s so the TOTP secret can be stored encrypted", config.EnvTOTPEncryptionKey)
	}
	return BootstrapWithIO(ctx, db, username, os.Stdin, os.Stdout, DefaultParams)
}

// BootstrapWithIO is the testable form of Bootstrap. The password is read from
// in; the enrollment URI is written to out exactly once.
func BootstrapWithIO(ctx context.Context, db *sql.DB, username string, in io.Reader, out io.Writer, params Params) error {
	totpKey := os.Getenv(config.EnvTOTPEncryptionKey)
	if strings.TrimSpace(totpKey) == "" {
		return fmt.Errorf("bootstrap requires %s so the TOTP secret can be stored encrypted", config.EnvTOTPEncryptionKey)
	}
	password, err := readPassword(in, out)
	if err != nil {
		return err
	}
	defer clearBytes(password)

	provisioner, err := New(Config{
		DB:                db,
		SessionKey:        []byte(totpKey + "/bootstrap-session-scope"),
		TOTPEncryptionKey: []byte(totpKey),
		Params:            params,
	})
	if err != nil {
		return err
	}
	enrollment, err := provisioner.Provision(ctx, username, password)
	if err != nil {
		return err
	}
	fmt.Fprintf(out, `Administrator %q created.

Enroll this secret in your authenticator application now; it is shown once:
  secret:  %s
  otpauth: %s

The account is not usable until a current TOTP code is submitted at first
login. Recovery codes are issued and displayed only at that moment.
`, enrollment.Username, enrollment.TOTPSecret, enrollment.OtpauthURL)
	return nil
}

// readPassword reads one line, disabling terminal echo when the input is a
// terminal. Piped input (e.g. from a secret store) is read as a single line.

// ResetPassword is the local CLI entry point wired into cmd/adminctl password.
// It reads the new password from an interactive terminal or a protected pipe,
// requires an existing administrator, replaces only the Argon2id hash, revokes
// that administrator's sessions, and preserves TOTP enrollment and recovery
// codes. The operator runbook requires exclusive database access and a verified
// stopped backup before this command; this function verifies neither.
func ResetPassword(ctx context.Context, db *sql.DB, username string, in io.Reader, out io.Writer) error {
	return ResetPasswordWithIO(ctx, db, username, in, out, DefaultParams)
}

// ResetPasswordWithIO is the testable form of ResetPassword. The password is
// read once from in and cleared from memory; neither the password nor its hash
// is written to out.
func ResetPasswordWithIO(ctx context.Context, db *sql.DB, username string, in io.Reader, out io.Writer, params Params) error {
	sessionKey := os.Getenv(config.EnvSessionKey)
	if strings.TrimSpace(sessionKey) == "" {
		return fmt.Errorf("password reset requires %s", config.EnvSessionKey)
	}
	totpKey := os.Getenv(config.EnvTOTPEncryptionKey)
	if strings.TrimSpace(totpKey) == "" {
		return fmt.Errorf("password reset requires %s so the existing TOTP enrollment stays readable", config.EnvTOTPEncryptionKey)
	}
	if err := requireProtectedInput(in); err != nil {
		return err
	}
	password, err := readPasswordPrompt(in, out, "New password: ")
	if err != nil {
		return err
	}
	defer clearBytes(password)
	service, err := New(Config{
		DB:                db,
		SessionKey:        []byte(sessionKey),
		TOTPEncryptionKey: []byte(totpKey),
		Params:            params,
	})
	if err != nil {
		return err
	}
	username = strings.TrimSpace(username)
	if err := service.ResetPassword(ctx, username, password); err != nil {
		return err
	}
	fmt.Fprintf(out, "Password reset for %q. Sessions were revoked; TOTP enrollment and recovery codes are unchanged.\n", username)
	return nil
}

// requireProtectedInput refuses a redirected regular file that other local
// users could read or modify. Pipes, terminals, and in-memory readers have no
// such mode and remain allowed.
func requireProtectedInput(in io.Reader) error {
	file, isFile := in.(*os.File)
	if !isFile {
		return nil
	}
	info, err := file.Stat()
	if err != nil {
		return fmt.Errorf("inspect password input: %w", err)
	}
	if info.Mode().IsRegular() && info.Mode().Perm()&0o077 != 0 {
		return fmt.Errorf("password input file must not be readable or writable by other users (use mode 0600 or stricter)")
	}
	return nil
}
func readPassword(in io.Reader, out io.Writer) ([]byte, error) {
	return readPasswordPrompt(in, out, "Password: ")
}

func readPasswordPrompt(in io.Reader, out io.Writer, prompt string) ([]byte, error) {
	file, isFile := in.(*os.File)
	if isFile {
		if termios, err := unix.IoctlGetTermios(int(file.Fd()), unix.TCGETS); err == nil {
			fmt.Fprint(out, prompt)
			muted := *termios
			muted.Lflag &^= unix.ECHO
			if muteErr := unix.IoctlSetTermios(int(file.Fd()), unix.TCSETS, &muted); muteErr == nil {
				defer func() {
					_ = unix.IoctlSetTermios(int(file.Fd()), unix.TCSETS, termios)
					fmt.Fprintln(out)
				}()
			}
		}
	}
	line, err := bufio.NewReader(in).ReadString('\n')
	if err != nil && (err != io.EOF || line == "") {
		return nil, fmt.Errorf("read password: %w", err)
	}
	return []byte(strings.TrimRight(line, "\r\n")), nil
}

func clearBytes(b []byte) {
	for i := range b {
		b[i] = 0
	}
}
