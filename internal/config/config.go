// Package config liest .env (woher, wohin, wann) und connector.yml (was) und prüft beides vor dem ersten Lauf.
package config

import (
	"bufio"
	"errors"
	"fmt"
	"net/url"
	"os"
	"regexp"
	"slices"
	"strings"
	"time"

	"gopkg.in/yaml.v3"
)

// Spec beschreibt einen Datensatz des Vertrags mit Norto (siehe docs/connector.md in norto-app).
type Spec struct {
	Key         []string // Pflicht-Schlüssel
	OptionalKey []string // Schlüsselteil, der leer sein darf
	Required    []string
	Optional    []string
}

// Fields liefert alle Felder in fester Reihenfolge.
func (s Spec) Fields() []string {
	return append(append(append(append([]string{}, s.Key...), s.OptionalKey...), s.Required...), s.Optional...)
}

// IsKey sagt, ob f Teil des Schlüssels ist.
func (s Spec) IsKey(f string) bool {
	for _, k := range append(append([]string{}, s.Key...), s.OptionalKey...) {
		if k == f {
			return true
		}
	}
	return false
}

// Order ist die Reihenfolge beim Senden: erst Lieferanten, dann was darauf verweist.
var Order = []string{"suppliers", "sites", "contacts", "materials", "sources", "purchase_volumes"}

// Contract: company ist die Gesellschaft (Mandant im ERP, z. B. DATAAREAID in AX). Nötig, wenn dieselbe
// Kreditorennummer in mehreren Gesellschaften vorkommt; ohne Gesellschaften weglassen.
var Contract = map[string]Spec{
	"suppliers": {Key: []string{"erp_number"}, OptionalKey: []string{"company"}, Required: []string{"name", "country_code"},
		Optional: []string{"vat_id", "street", "postal_code", "city", "purchaser_email", "blocked", "email", "phone", "language",
			"payment_terms", "delivery_terms", "delivery_mode", "iban", "bic"}},
	// Ansprechpartner als Personen; contact_id ist ihre ID im ERP. role: quality bekommt die Anfragen, ohne Angabe sales.
	"contacts": {Key: []string{"erp_number", "contact_id"}, OptionalKey: []string{"company"}, Required: []string{"name"},
		Optional: []string{"email", "phone", "role"}},
	"sites": {Key: []string{"erp_number", "site_code"}, OptionalKey: []string{"company"}, Required: []string{"name", "country_code"},
		Optional: []string{"street", "postal_code", "city"}},
	"materials": {Key: []string{"article_number"}, Required: []string{"name"},
		// material_group_code: Schlüssel der Artikelgruppe im ERP; Norto macht daraus die Materialgruppe (Name aus material_group)
		Optional: []string{"material_group", "material_group_code", "unit", "active"}},
	"sources": {Key: []string{"article_number", "erp_number"}, OptionalKey: []string{"site_code", "company"},
		Optional: []string{"role", "supplier_article_number", "active"}},
	"purchase_volumes": {Key: []string{"erp_number", "year", "currency"}, OptionalKey: []string{"company", "article_number", "plant_code", "unit"},
		Required: []string{"net_amount"}, Optional: []string{"quantity"}},
}

// Drivers sind die Quellen, die dieses Programm schon kann.
var Drivers = []string{"sqlserver", "postgres"}

type Env struct {
	NortoURL   string
	EnrollCode string

	Driver, Host, Port, Database, User, Password, TLS string

	ScheduleChanges time.Duration
	ScheduleFull    string // HH:MM Ortszeit

	Preview  bool
	LogLevel string
	DataDir  string
}

type Dataset struct {
	Name          string            `yaml:"-"`
	Query         string            `yaml:"query"`
	ChangedColumn string            `yaml:"changed_column"`
	Mapping       map[string]string `yaml:"-"` // Norto-Feld -> Spalte der Quelle
	Raw           bool              `yaml:"-"` // aus tables: alle Spalten unverändert, Norto filtert je Firma
}

type Config struct {
	Env
	Datasets []Dataset // in Order
}

// Load liest beide Dateien. Eine fehlende .env ist in Ordnung (Werte kommen dann aus der Umgebung, z. B. compose).
func Load(envFile, ymlFile string) (*Config, error) {
	if err := LoadDotenv(envFile); err != nil {
		return nil, err
	}
	env, err := LoadEnv()
	if err != nil {
		return nil, err
	}
	ds, err := loadDatasets(ymlFile)
	if err != nil {
		return nil, err
	}
	return &Config{Env: env, Datasets: ds}, nil
}

// LoadEnv liest die Umgebung und prüft sie.
func LoadEnv() (Env, error) {
	e := Env{
		NortoURL:     get("NORTO_URL", "https://connect.norto.ai"),
		EnrollCode:   get("NORTO_ENROLL_CODE", ""),
		Driver:       get("SOURCE_DRIVER", ""),
		Host:         get("SOURCE_HOST", ""),
		Port:         get("SOURCE_PORT", ""),
		Database:     get("SOURCE_DATABASE", ""),
		User:         get("SOURCE_USER", ""),
		Password:     get("SOURCE_PASSWORD", ""),
		TLS:          get("SOURCE_TLS", "require"),
		ScheduleFull: get("SCHEDULE_FULL", "03:00"),
		Preview:      get("PREVIEW", "false") == "true",
		LogLevel:     get("LOG_LEVEL", "info"),
		DataDir:      get("DATA_DIR", "/data"),
	}
	var errs []error
	if !slices.Contains(Drivers, e.Driver) {
		errs = append(errs, fmt.Errorf("SOURCE_DRIVER %q: möglich sind %s", e.Driver, strings.Join(Drivers, ", ")))
	}
	if e.Host == "" || e.Database == "" || e.User == "" {
		errs = append(errs, errors.New("SOURCE_HOST, SOURCE_DATABASE und SOURCE_USER sind Pflicht"))
	}
	if !slices.Contains([]string{"require", "verify", "off"}, e.TLS) {
		errs = append(errs, fmt.Errorf("SOURCE_TLS %q: möglich sind require, verify, off", e.TLS))
	}
	if err := checkNortoURL(e.NortoURL); err != nil {
		errs = append(errs, err)
	}
	d, err := time.ParseDuration(get("SCHEDULE_CHANGES", "15m"))
	if err != nil || d < time.Minute {
		errs = append(errs, errors.New("SCHEDULE_CHANGES muss eine Dauer ab 1m sein, z. B. 15m"))
	}
	e.ScheduleChanges = d
	if _, err := time.Parse("15:04", e.ScheduleFull); err != nil {
		errs = append(errs, errors.New("SCHEDULE_FULL muss HH:MM sein, z. B. 03:00"))
	}
	return e, errors.Join(errs...)
}

// checkNortoURL erlaubt http nur für lokale Tests, sonst https.
func checkNortoURL(raw string) error {
	u, err := url.Parse(raw)
	if err != nil || u.Host == "" {
		return fmt.Errorf("NORTO_URL %q ist keine gültige Adresse", raw)
	}
	h := u.Hostname()
	local := h == "localhost" || h == "127.0.0.1" || h == "::1" || strings.HasSuffix(h, ".local") || strings.HasSuffix(h, ".test")
	if u.Scheme != "https" && !(u.Scheme == "http" && local) {
		return errors.New("NORTO_URL muss https sein (http nur für localhost, .local, .test)")
	}
	return nil
}

func loadDatasets(path string) ([]Dataset, error) {
	b, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("connector.yml: %w", err)
	}
	var raw struct {
		Datasets map[string]Dataset           `yaml:"datasets"`
		Mapping  map[string]map[string]string `yaml:"mapping"`
		Tables   []string                     `yaml:"tables"`
	}
	dec := yaml.NewDecoder(strings.NewReader(string(b)))
	dec.KnownFields(true)
	if err := dec.Decode(&raw); err != nil {
		return nil, fmt.Errorf("connector.yml: %w", err)
	}
	var errs []error
	for name := range raw.Datasets {
		if _, ok := Contract[name]; !ok {
			errs = append(errs, fmt.Errorf("connector.yml: unbekannter Datensatz %q (möglich: %s)", name, strings.Join(Order, ", ")))
		}
	}
	for name, m := range raw.Mapping {
		spec, ok := Contract[name]
		if !ok {
			errs = append(errs, fmt.Errorf("connector.yml: mapping für unbekannten Datensatz %q", name))
			continue
		}
		for f := range m {
			if !slices.Contains(spec.Fields(), f) {
				errs = append(errs, fmt.Errorf("connector.yml: mapping.%s.%s ist kein Norto-Feld (möglich: %s)", name, f, strings.Join(spec.Fields(), ", ")))
			}
		}
	}
	var out []Dataset
	for _, name := range Order {
		d, ok := raw.Datasets[name]
		if !ok {
			continue
		}
		d.Name, d.Mapping = name, raw.Mapping[name]
		if err := ValidateQuery(d.Query); err != nil {
			errs = append(errs, fmt.Errorf("connector.yml: datasets.%s.query: %w", name, err))
		}
		out = append(out, d)
	}
	// Rohdaten: nur der Name der View, der Connector liest SELECT * und schickt jede Zeile unverändert.
	// Der Name ist ein reiner Bezeichner (geprüft), deshalb darf er in die Abfrage.
	seen := map[string]bool{}
	for _, t := range raw.Tables {
		if !tableName.MatchString(t) {
			errs = append(errs, fmt.Errorf("connector.yml: tables: %q ist kein Name einer View oder Tabelle (z. B. dbo.NORTO_Lieferanten)", t))
			continue
		}
		name := "raw:" + t[strings.LastIndexByte(t, '.')+1:]
		if seen[name] {
			errs = append(errs, fmt.Errorf("connector.yml: tables: %q steht doppelt", t))
			continue
		}
		seen[name] = true
		out = append(out, Dataset{Name: name, Query: "SELECT * FROM " + t, Raw: true})
	}
	if len(out) == 0 && len(errs) == 0 {
		errs = append(errs, errors.New("connector.yml: kein Datensatz unter datasets oder tables"))
	}
	return out, errors.Join(errs...)
}

var (
	// Zeichenketten, Bezeichner in Anführungszeichen und Kommentare zählen beim Prüfen nicht mit.
	literals = regexp.MustCompile(`'(?:[^']|'')*'|"[^"]*"|\[[^\]]*\]|` + "`[^`]*`" + `|--[^\n]*|/\*[\s\S]*?\*/`)
	// Alles, was schreibt, Rechte ändert, Prozeduren ausführt oder Dateien liest.
	forbidden    = regexp.MustCompile(`(?i)\b(insert|update|delete|merge|upsert|replace|drop|alter|create|truncate|rename|grant|revoke|deny|exec|execute|call|do|into|copy|declare|set|backup|restore|bulk|openrowset|opendatasource|openquery|openxml|dbcc|shutdown|kill|lock|vacuum|analyze|reindex|cluster|listen|notify|load|import|xp_\w+|sp_\w+|lo_\w+|dblink\w*|pg_read\w*|pg_ls\w*|pg_write\w*|pg_terminate_backend|pg_cancel_backend|pg_sleep\w*|set_config|nextval|setval|waitfor)\b`)
	startsSelect = regexp.MustCompile(`(?i)^\s*(select|with)\b`)
	// Schema und Name, je nur Buchstaben, Ziffern und _, z. B. dbo.NORTO_Materialien
	tableName = regexp.MustCompile(`^[A-Za-z_][A-Za-z0-9_]{0,59}(\.[A-Za-z_][A-Za-z0-9_]{0,59})?$`)
)

// ValidateQuery lässt nur eine einzelne lesende Abfrage zu. Die eigentliche Grenze ist der Datenbank-Login mit
// Leserecht nur auf die Views; das hier fängt Fehler und Übermut in der connector.yml vorher ab.
func ValidateQuery(q string) error {
	s := literals.ReplaceAllString(q, " ")
	s = strings.TrimRight(strings.TrimSpace(s), "; \t\r\n")
	if s == "" {
		return errors.New("Abfrage fehlt")
	}
	if !startsSelect.MatchString(s) {
		return errors.New("nur SELECT (oder WITH ... SELECT) ist erlaubt")
	}
	if strings.Contains(s, ";") {
		return errors.New("nur eine Anweisung ist erlaubt")
	}
	if m := forbidden.FindString(s); m != "" {
		return fmt.Errorf("%q ist nicht erlaubt, nur lesende Abfragen", strings.ToUpper(m))
	}
	return nil
}

// LoadDotenv setzt Werte aus der Datei, die nicht schon in der Umgebung stehen.
func LoadDotenv(path string) error {
	f, err := os.Open(path)
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		return err
	}
	defer f.Close()
	sc := bufio.NewScanner(f)
	for sc.Scan() {
		line := strings.TrimSpace(sc.Text())
		if line == "" || line[0] == '#' {
			continue
		}
		k, v, ok := strings.Cut(line, "=")
		if !ok {
			continue
		}
		k, v = strings.TrimSpace(strings.TrimPrefix(k, "export ")), strings.TrimSpace(v)
		if len(v) > 0 && (v[0] == '"' || v[0] == '\'') {
			if end := strings.IndexByte(v[1:], v[0]); end >= 0 {
				v = v[1 : end+1]
			}
		} else if i := strings.Index(v, " #"); i >= 0 {
			v = strings.TrimSpace(v[:i])
		} else if strings.HasPrefix(v, "#") {
			v = ""
		}
		if _, set := os.LookupEnv(k); !set {
			os.Setenv(k, v)
		}
	}
	return sc.Err()
}

func get(k, def string) string {
	if v := strings.TrimSpace(os.Getenv(k)); v != "" {
		return v
	}
	return def
}
