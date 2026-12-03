// Package config reads .env (from where, to where, when) and connector.yml (what) and checks both before the first run.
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

// Spec describes one dataset of the contract with Norto.
type Spec struct {
	Key         []string
	OptionalKey []string // key part that may be empty
	Required    []string
	Optional    []string
}

// Fields returns all fields in a fixed order.
func (s Spec) Fields() []string {
	return append(append(append(append([]string{}, s.Key...), s.OptionalKey...), s.Required...), s.Optional...)
}

// IsKey reports whether f is part of the key.
func (s Spec) IsKey(f string) bool {
	for _, k := range append(append([]string{}, s.Key...), s.OptionalKey...) {
		if k == f {
			return true
		}
	}
	return false
}

// Order is the send order: suppliers first, then what refers to them.
var Order = []string{"suppliers", "sites", "contacts", "materials", "sources", "purchase_volumes"}

// Contract: company is the legal entity in the ERP (e.g. DATAAREAID in AX). Needed when the same vendor
// number exists in several companies; leave it out otherwise.
var Contract = map[string]Spec{
	"suppliers": {Key: []string{"erp_number"}, OptionalKey: []string{"company"}, Required: []string{"name", "country_code"},
		Optional: []string{"vat_id", "street", "postal_code", "city", "purchaser_email", "blocked", "email", "phone", "language",
			"payment_terms", "delivery_terms", "delivery_mode", "iban", "bic"}},
	// Contact persons; contact_id is their ID in the ERP. role quality receives requests, default is sales.
	"contacts": {Key: []string{"erp_number", "contact_id"}, OptionalKey: []string{"company"}, Required: []string{"name"},
		Optional: []string{"email", "phone", "role"}},
	"sites": {Key: []string{"erp_number", "site_code"}, OptionalKey: []string{"company"}, Required: []string{"name", "country_code"},
		Optional: []string{"street", "postal_code", "city"}},
	"materials": {Key: []string{"article_number"}, Required: []string{"name"},
		// material_group_code: item group key in the ERP; Norto turns it into a material group named material_group
		Optional: []string{"material_group", "material_group_code", "unit", "active"}},
	"sources": {Key: []string{"article_number", "erp_number"}, OptionalKey: []string{"site_code", "company"},
		Optional: []string{"role", "supplier_article_number", "active"}},
	"purchase_volumes": {Key: []string{"erp_number", "year", "currency"}, OptionalKey: []string{"company", "article_number", "plant_code", "unit"},
		Required: []string{"net_amount"}, Optional: []string{"quantity"}},
}

// Drivers are the sources this program supports.
var Drivers = []string{"sqlserver", "postgres"}

type Env struct {
	NortoURL   string
	EnrollCode string

	Driver, Host, Port, Database, User, Password, TLS string

	ScheduleChanges time.Duration
	ScheduleFull    string // HH:MM local time

	Preview  bool
	LogLevel string
	DataDir  string
}

type Dataset struct {
	Name          string            `yaml:"-"`
	Query         string            `yaml:"query"`
	ChangedColumn string            `yaml:"changed_column"`
	Mapping       map[string]string `yaml:"-"` // Norto field -> source column
	Raw           bool              `yaml:"-"` // from tables: all columns unchanged, Norto filters per customer
}

type Config struct {
	Env
	Datasets []Dataset // in Order
}

// Load reads both files. A missing .env is fine (values then come from the environment, e.g. compose).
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

// LoadEnv reads and checks the environment.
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
		errs = append(errs, fmt.Errorf("SOURCE_DRIVER %q: allowed are %s", e.Driver, strings.Join(Drivers, ", ")))
	}
	if e.Host == "" || e.Database == "" || e.User == "" {
		errs = append(errs, errors.New("SOURCE_HOST, SOURCE_DATABASE and SOURCE_USER are required"))
	}
	if !slices.Contains([]string{"require", "verify", "off"}, e.TLS) {
		errs = append(errs, fmt.Errorf("SOURCE_TLS %q: allowed are require, verify, off", e.TLS))
	}
	if err := checkNortoURL(e.NortoURL); err != nil {
		errs = append(errs, err)
	}
	d, err := time.ParseDuration(get("SCHEDULE_CHANGES", "15m"))
	if err != nil || d < time.Minute {
		errs = append(errs, errors.New("SCHEDULE_CHANGES must be a duration of at least 1m, e.g. 15m"))
	}
	e.ScheduleChanges = d
	if _, err := time.Parse("15:04", e.ScheduleFull); err != nil {
		errs = append(errs, errors.New("SCHEDULE_FULL must be HH:MM, e.g. 03:00"))
	}
	return e, errors.Join(errs...)
}

// checkNortoURL allows http only for local tests, https otherwise.
func checkNortoURL(raw string) error {
	u, err := url.Parse(raw)
	if err != nil || u.Host == "" {
		return fmt.Errorf("NORTO_URL %q is not a valid address", raw)
	}
	h := u.Hostname()
	local := h == "localhost" || h == "127.0.0.1" || h == "::1" || strings.HasSuffix(h, ".local") || strings.HasSuffix(h, ".test")
	if u.Scheme != "https" && !(u.Scheme == "http" && local) {
		return errors.New("NORTO_URL must be https (http only for localhost, .local, .test)")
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
			errs = append(errs, fmt.Errorf("connector.yml: unknown dataset %q (allowed: %s)", name, strings.Join(Order, ", ")))
		}
	}
	for name, m := range raw.Mapping {
		spec, ok := Contract[name]
		if !ok {
			errs = append(errs, fmt.Errorf("connector.yml: mapping for unknown dataset %q", name))
			continue
		}
		for f := range m {
			if !slices.Contains(spec.Fields(), f) {
				errs = append(errs, fmt.Errorf("connector.yml: mapping.%s.%s is not a Norto field (allowed: %s)", name, f, strings.Join(spec.Fields(), ", ")))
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
	// Raw mode: only the view name; the connector reads SELECT * and sends every row unchanged.
	// The name is a plain identifier (checked), so it may go into the query.
	seen := map[string]bool{}
	for _, t := range raw.Tables {
		if !tableName.MatchString(t) {
			errs = append(errs, fmt.Errorf("connector.yml: tables: %q is not a view or table name (e.g. dbo.NORTO_SUPPLIERS)", t))
			continue
		}
		name := "raw:" + t[strings.LastIndexByte(t, '.')+1:]
		if seen[name] {
			errs = append(errs, fmt.Errorf("connector.yml: tables: %q is listed twice", t))
			continue
		}
		seen[name] = true
		out = append(out, Dataset{Name: name, Query: "SELECT * FROM " + t, Raw: true})
	}
	if len(out) == 0 && len(errs) == 0 {
		errs = append(errs, errors.New("connector.yml: no dataset under datasets or tables"))
	}
	return out, errors.Join(errs...)
}

var (
	// String literals, quoted identifiers and comments are ignored by the check.
	literals = regexp.MustCompile(`'(?:[^']|'')*'|"[^"]*"|\[[^\]]*\]|` + "`[^`]*`" + `|--[^\n]*|/\*[\s\S]*?\*/`)
	// Anything that writes, changes permissions, runs procedures or reads files.
	forbidden    = regexp.MustCompile(`(?i)\b(insert|update|delete|merge|upsert|drop|alter|create|truncate|rename|grant|revoke|deny|exec|execute|call|do|into|copy|declare|set|backup|restore|bulk|openrowset|opendatasource|openquery|openxml|dbcc|shutdown|kill|lock|vacuum|analyze|reindex|cluster|listen|notify|load|import|xp_\w+|sp_\w+|lo_\w+|dblink\w*|pg_read\w*|pg_ls\w*|pg_write\w*|pg_terminate_backend|pg_cancel_backend|pg_sleep\w*|set_config|nextval|setval|waitfor)\b`)
	startsSelect = regexp.MustCompile(`(?i)^\s*(select|with)\b`)
	// Schema and name, letters, digits and _ only, e.g. dbo.NORTO_MATERIALS
	tableName = regexp.MustCompile(`^[A-Za-z_][A-Za-z0-9_]{0,59}(\.[A-Za-z_][A-Za-z0-9_]{0,59})?$`)
)

// ValidateQuery allows a single read-only query. The real boundary is the database login with read access to
// the views only; this catches mistakes in connector.yml early.
func ValidateQuery(q string) error {
	s := literals.ReplaceAllString(q, " ")
	s = strings.TrimRight(strings.TrimSpace(s), "; \t\r\n")
	if s == "" {
		return errors.New("query missing")
	}
	if !startsSelect.MatchString(s) {
		return errors.New("only SELECT (or WITH ... SELECT) is allowed")
	}
	if strings.Contains(s, ";") {
		return errors.New("only one statement is allowed")
	}
	if m := forbidden.FindString(s); m != "" {
		return fmt.Errorf("%q is not allowed, read-only queries only", strings.ToUpper(m))
	}
	return nil
}

// LoadDotenv sets values from the file that are not already in the environment.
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

// get reads a variable. A value starting with "# " is a comment: Docker Compose turns
// "NORTO_ENROLL_CODE=   # note" into the note as value (older env.example files had that form).
func get(k, def string) string {
	if v := strings.TrimSpace(os.Getenv(k)); v != "" && !strings.HasPrefix(v, "# ") {
		return v
	}
	return def
}
