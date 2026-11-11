// trig — scheduled triggers for agent products: jobs fire on time and
// trig delivers a signed webhook; the product runs the logic. Multi-tenant
// (apps with API keys and webhooks, owned by console users), multi-pod.
//
//	trig serve                                     API (/v1), console (/admin), scheduler, delivery
//	trig admin create EMAIL [--password-stdin]     create an administrator (or reset one's password)
//	trig app create --owner EMAIL --name NAME [--webhook URL]
//	trig app list
//	trig version
package main

import (
	"bufio"
	"context"
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"sync"
	"syscall"
	"text/tabwriter"
	"time"

	"golang.org/x/term"

	"github.com/thinkany-ai/trig/docs"
	"github.com/thinkany-ai/trig/internal/api"
	"github.com/thinkany-ai/trig/internal/apps"
	"github.com/thinkany-ai/trig/internal/config"
	"github.com/thinkany-ai/trig/internal/console"
	"github.com/thinkany-ai/trig/internal/delivery"
	"github.com/thinkany-ai/trig/internal/scheduler"
	"github.com/thinkany-ai/trig/internal/secret"
	"github.com/thinkany-ai/trig/internal/store"
)

// version is set at build time: -ldflags "-X main.version=0.1.0".
var version = "0.1.0-dev"

func main() {
	if len(os.Args) < 2 {
		usage()
		os.Exit(2)
	}
	var err error
	switch os.Args[1] {
	case "serve":
		err = serve()
	case "admin":
		err = adminCmd(os.Args[2:])
	case "app":
		err = appCmd(os.Args[2:])
	case "version", "--version", "-v":
		fmt.Println("trig", version)
	case "help", "--help", "-h":
		usage()
	default:
		usage()
		os.Exit(2)
	}
	if err != nil {
		fmt.Fprintln(os.Stderr, "trig:", err)
		os.Exit(1)
	}
}

func usage() {
	fmt.Fprint(os.Stderr, `trig — scheduled triggers for agent products

Usage:
  trig serve
  trig admin create EMAIL [--password-stdin]
  trig app create --owner EMAIL --name NAME [--webhook URL]
  trig app list
  trig version

Environment: TRIG_ADDR, TRIG_DATABASE_URL, TRIG_SECRET_KEY, TRIG_PUBLIC_URL,
TRIG_WEBHOOK_ALLOW_PRIVATE, TRIG_POD_ID, TRIG_RUN_SCHEDULER,
TRIG_RUN_DELIVERY, TRIG_MAX_JOBS_PER_APP. See README.md.
`)
}

func open(ctx context.Context) (config.Config, *store.Store, *secret.Box, error) {
	cfg, err := config.FromEnv()
	if err != nil {
		return cfg, nil, nil, err
	}
	box, err := secret.NewBox(cfg.SecretKey)
	if err != nil {
		return cfg, nil, nil, err
	}
	st, err := store.Open(ctx, cfg.DatabaseURL)
	if err != nil {
		return cfg, nil, nil, err
	}
	return cfg, st, box, nil
}

func serve() error {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	slog.SetDefault(slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: slog.LevelInfo})))

	cfg, st, box, err := open(ctx)
	if err != nil {
		return err
	}
	defer st.Close()
	if !box.Encrypted() {
		slog.Warn("TRIG_SECRET_KEY is not set: webhook secrets are stored in plaintext")
	}
	if st.Dialect() == "sqlite" {
		slog.Info("using SQLite — run a single pod; set TRIG_DATABASE_URL=postgres://… for several")
	}
	if cfg.PublicURL == "" {
		slog.Warn("TRIG_PUBLIC_URL is not set: the console trusts the request's own host for its origin check (fine locally, set it in production)")
	}
	if n, err := st.CountAdmins(ctx); err == nil && n == 0 {
		slog.Warn("no console administrator yet — create one with: trig admin create you@example.com")
	}

	var wg sync.WaitGroup
	if cfg.RunScheduler {
		sc := scheduler.New(st, scheduler.Config{Pod: cfg.PodID})
		wg.Add(1)
		go func() { defer wg.Done(); sc.Run(ctx) }()
	}
	if cfg.RunDelivery {
		dl := delivery.New(st, box, delivery.Config{Worker: cfg.PodID, UserAgent: "trig/" + version, AllowPrivate: cfg.WebhookAllowPrivate})
		wg.Add(1)
		go func() { defer wg.Done(); dl.Run(ctx) }()
	}

	mux := http.NewServeMux()
	apiH := api.New(st, box, api.Config{Version: version, MaxJobsPerApp: cfg.MaxJobsPerApp}).Handler()
	mux.Handle("/v1/", apiH)
	mux.Handle("GET /healthz", apiH)
	con, err := console.New(st, box, console.Config{
		PublicURL: cfg.PublicURL, Version: version, AllowPrivateWebhooks: cfg.WebhookAllowPrivate, Docs: docs.API,
	})
	if err != nil {
		return err
	}
	con.Register(mux)
	mux.HandleFunc("GET /{$}", func(w http.ResponseWriter, r *http.Request) { http.Redirect(w, r, "/admin", http.StatusFound) })

	srv := &http.Server{Addr: cfg.Addr, Handler: mux, ReadHeaderTimeout: 10 * time.Second}
	errc := make(chan error, 1)
	go func() {
		slog.Info("trig listening", "addr", cfg.Addr, "pod", cfg.PodID, "version", version,
			"scheduler", cfg.RunScheduler, "delivery", cfg.RunDelivery)
		if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			errc <- err
		}
	}()
	select {
	case <-ctx.Done():
	case err := <-errc:
		stop()
		wg.Wait()
		return err
	}
	shutdown, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	_ = srv.Shutdown(shutdown)
	wg.Wait()
	return nil
}

// adminCmd: trig admin create EMAIL [--password-stdin]
func adminCmd(args []string) error {
	if len(args) < 2 || args[0] != "create" {
		return errors.New("usage: trig admin create EMAIL [--password-stdin]")
	}
	email := args[1]
	fs := flag.NewFlagSet("admin create", flag.ContinueOnError)
	fromStdin := fs.Bool("password-stdin", false, "read the password from stdin (automation)")
	if err := fs.Parse(args[2:]); err != nil {
		return err
	}
	password, err := readPassword(*fromStdin)
	if err != nil {
		return err
	}
	ctx := context.Background()
	_, st, _, err := open(ctx)
	if err != nil {
		return err
	}
	defer st.Close()
	u, created, err := console.EnsureAdmin(ctx, st, email, password)
	if err != nil {
		return err
	}
	if created {
		fmt.Printf("administrator %s created — sign in at /admin\n", u.Email)
	} else {
		fmt.Printf("administrator %s: password reset, sessions signed out\n", u.Email)
	}
	return nil
}

func readPassword(fromStdin bool) (string, error) {
	if fromStdin {
		line, err := bufio.NewReader(os.Stdin).ReadString('\n')
		if err != nil && line == "" {
			return "", err
		}
		return strings.TrimRight(line, "\r\n"), nil
	}
	if !term.IsTerminal(int(os.Stdin.Fd())) {
		return "", errors.New("no terminal: pass --password-stdin and pipe the password")
	}
	fmt.Fprint(os.Stderr, "Password (8+ characters): ")
	p1, err := term.ReadPassword(int(os.Stdin.Fd()))
	fmt.Fprintln(os.Stderr)
	if err != nil {
		return "", err
	}
	fmt.Fprint(os.Stderr, "Again: ")
	p2, err := term.ReadPassword(int(os.Stdin.Fd()))
	fmt.Fprintln(os.Stderr)
	if err != nil {
		return "", err
	}
	if string(p1) != string(p2) {
		return "", errors.New("passwords don't match")
	}
	return string(p1), nil
}

func appCmd(args []string) error {
	if len(args) == 0 {
		return errors.New("app: expected create | list")
	}
	ctx := context.Background()
	_, st, box, err := open(ctx)
	if err != nil {
		return err
	}
	defer st.Close()

	switch args[0] {
	case "create":
		fs := flag.NewFlagSet("app create", flag.ContinueOnError)
		owner := fs.String("owner", "", "console user (email) who owns the app")
		name := fs.String("name", "", "app name")
		webhook := fs.String("webhook", "", "webhook URL that receives fired jobs")
		if err := fs.Parse(args[1:]); err != nil {
			return err
		}
		u, err := st.UserByEmail(ctx, strings.TrimSpace(*owner))
		if err != nil {
			return fmt.Errorf("--owner %q: no such console user (create one with trig admin create, or in the console)", *owner)
		}
		a, key, err := apps.Create(ctx, st, box, u.ID, *name, *webhook)
		if err != nil {
			return err
		}
		whsec, err := apps.WebhookSecret(box, a)
		if err != nil {
			return err
		}
		fmt.Printf("app:            %s (%s, owner %s)\napi key:        %s\nwebhook secret: %s\n\nThe API key is shown once — store it now. The secret is also shown in the console.\n",
			a.ID, a.Name, u.Email, key, whsec)
	case "list":
		users, err := st.ListUsers(ctx)
		if err != nil {
			return err
		}
		tw := tabwriter.NewWriter(os.Stdout, 0, 4, 2, ' ', 0)
		fmt.Fprintln(tw, "ID\tNAME\tOWNER\tWEBHOOK\tDISABLED")
		for _, u := range users {
			list, err := st.ListOwnedApps(ctx, u.ID)
			if err != nil {
				return err
			}
			for _, a := range list {
				fmt.Fprintf(tw, "%s\t%s\t%s\t%s\t%v\n", a.ID, a.Name, u.Email, a.WebhookURL, a.Disabled)
			}
		}
		return tw.Flush()
	default:
		return fmt.Errorf("app: unknown command %q", args[0])
	}
	return nil
}
