// norto-connector liest Stammdaten aus dem System des Kunden und schickt sie verschlüsselt an Norto.
package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"os"
	"os/signal"
	"path/filepath"
	"syscall"
	"time"
	_ "time/tzdata" // distroless hat keine Zeitzonen, TZ=Europe/Berlin braucht sie

	"github.com/Friedrich-X/norto-connector/internal/config"
	"github.com/Friedrich-X/norto-connector/internal/source"
	"github.com/Friedrich-X/norto-connector/internal/state"
	nsync "github.com/Friedrich-X/norto-connector/internal/sync"
	"github.com/Friedrich-X/norto-connector/internal/transport"
)

var version = "dev" // beim Bauen: -ldflags "-X main.version=1.0.0"

const usage = `norto-connector <befehl> [--env .env] [--config connector.yml]

  run              Dauerbetrieb nach Zeitplan
  check            Quelle testen, Pflichtfelder prüfen, Zeilen zählen
  preview [--full] lesen und vergleichen wie run, nur nach DATA_DIR/preview schreiben
  once [--full]    einen Lauf sofort
  status           Kopplung, letzter Lauf, letzte Fehler (Exit 1 bei Problem, für den Healthcheck)
  version`

func main() {
	if len(os.Args) < 2 {
		fmt.Fprintln(os.Stderr, usage)
		os.Exit(2)
	}
	cmd := os.Args[1]
	fs := flag.NewFlagSet(cmd, flag.ExitOnError)
	envFile := fs.String("env", ".env", "Datei mit Zugangsdaten und Zeitplan")
	cfgFile := fs.String("config", "connector.yml", "Datei mit den Abfragen")
	full := fs.Bool("full", false, "voller Abgleich statt nur Änderungen")
	out := fs.String("out", "", "preview: Ordner, Standard DATA_DIR/preview; - schreibt auf stdout")
	fs.Parse(os.Args[2:])

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	var err error
	switch cmd {
	case "version":
		fmt.Println(version)
		return
	case "status":
		err = status(*envFile)
	case "run", "once", "preview", "check":
		err = withApp(*envFile, *cfgFile, func(a *app) error {
			switch cmd {
			case "run":
				return a.run(ctx)
			case "once":
				if a.cfg.Preview {
					return a.preview(ctx, *full, "")
				}
				if err := a.client.EnsureEnrolled(ctx, a.cfg.EnrollCode); err != nil {
					return err
				}
				return a.once(ctx, *full)
			case "preview":
				return a.preview(ctx, *full, *out)
			default:
				return a.check(ctx)
			}
		})
	default:
		fmt.Fprintln(os.Stderr, usage)
		os.Exit(2)
	}
	if err != nil {
		slog.Error(err.Error())
		os.Exit(1)
	}
}

type app struct {
	cfg    *config.Config
	log    *slog.Logger
	st     *state.Store
	src    source.Source
	client *transport.Client
}

func withApp(envFile, cfgFile string, f func(*app) error) error {
	cfg, err := config.Load(envFile, cfgFile)
	if err != nil {
		return err
	}
	var lvl slog.Level
	lvl.UnmarshalText([]byte(cfg.LogLevel))
	log := slog.New(slog.NewJSONHandler(os.Stdout, &slog.HandlerOptions{Level: lvl}))
	slog.SetDefault(log)
	st, err := state.Open(cfg.DataDir)
	if err != nil {
		return err
	}
	defer st.Close()
	src, err := source.Open(cfg.Env)
	if err != nil {
		return err
	}
	defer src.Close()
	return f(&app{cfg: cfg, log: log, st: st, src: src, client: transport.New(cfg.NortoURL, version, cfg.Driver, st, log)})
}

func (a *app) engine(out nsync.Sender, preview bool) *nsync.Engine {
	return &nsync.Engine{Datasets: a.cfg.Datasets, Src: a.src, St: a.st, Out: out, Preview: preview, Log: a.log}
}

// run läuft, bis der Container stoppt: Änderungen alle SCHEDULE_CHANGES, voller Abgleich täglich um SCHEDULE_FULL.
func (a *app) run(ctx context.Context) error {
	if !a.cfg.Preview {
		if err := a.client.EnsureEnrolled(ctx, a.cfg.EnrollCode); err != nil {
			return err
		}
	}
	a.log.Info("gestartet", "version", version, "driver", a.cfg.Driver, "preview", a.cfg.Preview)
	for {
		var err error
		if a.cfg.Preview {
			err = a.preview(ctx, false, "")
		} else {
			err = a.once(ctx, false)
		}
		if err != nil && ctx.Err() == nil {
			a.log.Error("Lauf fehlgeschlagen", "fehler", err.Error())
		}
		_, nextFull := fullDue(a.st, a.cfg.ScheduleFull, time.Now())
		wait := min(a.cfg.ScheduleChanges, time.Until(nextFull)+time.Second)
		select {
		case <-ctx.Done():
			a.log.Info("beendet")
			return nil
		case <-time.After(wait):
		}
	}
}

// once: Herzschlag (meldet den letzten Lauf, holt ggf. neuen Schlüssel), dann abgleichen und Ergebnis merken.
func (a *app) once(ctx context.Context, forceFull bool) error {
	if a.st.Get("blocked") == "1" {
		return transport.ErrBlocked
	}
	var counts any
	if c := a.st.Get("counts"); c != "" {
		counts = json.RawMessage(c)
	}
	hb, err := a.client.Heartbeat(ctx, transport.Status{LastRun: a.st.Get("last_run"), LastError: a.st.Get("last_error"), Counts: counts})
	if err != nil {
		a.st.Set("last_error", err.Error())
		return err
	}
	due, _ := fullDue(a.st, a.cfg.ScheduleFull, time.Now())
	full := forceFull || hb.FullSyncRequested || due
	start := time.Now()
	res, err := a.engine(a.client, false).Run(ctx, full)
	cj, _ := json.Marshal(res)
	msg := ""
	if err != nil {
		msg = err.Error()
	}
	kv := []string{"last_run", start.Format(time.RFC3339), "last_error", msg, "counts", string(cj)}
	if full && err == nil {
		kv = append(kv, "last_full", start.Format(time.RFC3339))
	}
	a.st.Set(kv...)
	a.log.Info("Lauf fertig", "mode", map[bool]string{true: "full", false: "delta"}[full], "dauer", time.Since(start).Round(time.Millisecond).String(), "counts", res)
	return err
}

func (a *app) preview(ctx context.Context, full bool, dir string) error {
	if dir == "" {
		dir = filepath.Join(a.cfg.DataDir, "preview")
	}
	p := &nsync.Preview{Dir: dir}
	defer p.Close()
	if dir == "-" { // stdout gehört der Vorschau, Logs nach stderr
		a.log = slog.New(slog.NewJSONHandler(os.Stderr, nil))
	}
	res, err := a.engine(p, true).Run(ctx, full)
	a.log.Info("Vorschau geschrieben, nichts gesendet", "ziel", dir, "counts", res)
	return err
}

func (a *app) check(ctx context.Context) error {
	res, err := a.engine(nsync.Discard{}, true).Run(ctx, false)
	bad := err != nil
	for _, ds := range a.cfg.Datasets {
		c := res[ds.Name]
		fmt.Printf("%-10s %6d Zeilen  %6d ungültig  %6d würden gesendet  %6d würden gelöscht\n", ds.Name, c.Rows, c.Invalid, c.Upserts, c.Deletes)
		for p, n := range c.Problems {
			fmt.Printf("           %6d× %s\n", n, p)
		}
		bad = bad || c.Invalid > 0
	}
	if err != nil {
		return err
	}
	if bad {
		return errors.New("check: ungültige Zeilen, siehe oben")
	}
	fmt.Println("ok")
	return nil
}

func status(envFile string) error {
	if err := config.LoadDotenv(envFile); err != nil {
		return err
	}
	dir := os.Getenv("DATA_DIR")
	if dir == "" {
		dir = "/data"
	}
	st, err := state.Open(dir)
	if err != nil {
		return err
	}
	defer st.Close()
	s := map[string]string{"version": version}
	for _, k := range []string{"connector_id", "key_id", "blocked", "last_run", "last_full", "last_error", "counts"} {
		s[k] = st.Get(k)
	}
	b, _ := json.MarshalIndent(s, "", "  ")
	fmt.Println(string(b))
	switch {
	case s["connector_id"] == "":
		return transport.ErrNotEnrolled
	case s["blocked"] == "1":
		return transport.ErrBlocked
	case s["last_error"] != "":
		return errors.New("letzter Lauf fehlgeschlagen: " + s["last_error"])
	}
	return nil
}

// fullDue sagt, ob seit dem letzten geplanten Zeitpunkt (z. B. heute 03:00) ein voller Abgleich fehlt, und wann der nächste ist.
func fullDue(st *state.Store, hhmm string, now time.Time) (bool, time.Time) {
	t, _ := time.Parse("15:04", hhmm)
	at := time.Date(now.Year(), now.Month(), now.Day(), t.Hour(), t.Minute(), 0, 0, time.Local)
	if at.After(now) {
		at = at.AddDate(0, 0, -1)
	}
	last, err := time.Parse(time.RFC3339, st.Get("last_full"))
	return err != nil || last.Before(at), at.AddDate(0, 0, 1)
}
