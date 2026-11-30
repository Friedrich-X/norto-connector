package sync

import (
	"errors"
	"fmt"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/Friedrich-X/norto-connector/internal/config"
	"github.com/Friedrich-X/norto-connector/internal/source"
)

// Normalize macht aus einer Zeile der Quelle Schlüssel und Daten im Vertragsformat. Der Schlüssel kommt auch dann
// zurück, wenn nur ein Datenfeld ungültig ist. Fehlermeldungen enthalten nie Werte aus der Zeile.
//
// Optionale Felder: Spalte fehlt -> nicht gesendet (Norto behält seinen Wert), Spalte leer -> null (Norto leert).
func Normalize(spec config.Spec, mapping map[string]string, row source.Row) (key, data map[string]any, err error) {
	key, data = map[string]any{}, map[string]any{}
	var errs []error
	keyOK := true
	for _, f := range spec.Fields() {
		col := f
		if m := mapping[f]; m != "" {
			col = m
		}
		raw, present := row[strings.ToLower(col)]
		v, verr := value(f, raw)
		must := slices.Contains(spec.Key, f) || slices.Contains(spec.Required, f)
		switch {
		case verr != nil:
			errs = append(errs, fmt.Errorf("%s: %w", f, verr))
		case v == nil && must && !present:
			if col == f {
				errs = append(errs, fmt.Errorf("Spalte %s fehlt", col))
			} else {
				errs = append(errs, fmt.Errorf("Spalte %s für %s fehlt", col, f))
			}
		case v == nil && must:
			errs = append(errs, fmt.Errorf("Pflichtfeld %s ist leer", f))
		case v == nil && (!present || spec.IsKey(f)):
			continue
		case spec.IsKey(f):
			key[f] = v
			continue
		default:
			data[f] = v
			continue
		}
		if spec.IsKey(f) {
			keyOK = false
		}
	}
	if !keyOK {
		key = nil
	}
	return key, data, errors.Join(errs...)
}

var iso2 = regexp.MustCompile(`^[A-Z]{2}$`)

func value(field string, raw any) (any, error) {
	s := text(raw)
	if s == "" {
		return nil, nil
	}
	switch field {
	case "blocked", "active":
		switch strings.ToLower(s) {
		case "1", "true", "t", "yes", "y", "ja", "j", "x":
			return true, nil
		case "0", "false", "f", "no", "n", "nein":
			return false, nil
		}
		return nil, errors.New("ist kein Ja/Nein-Wert")
	case "country_code":
		s = strings.ToUpper(s)
		if c, ok := countries[s]; ok {
			s = c
		}
		if !iso2.MatchString(s) {
			return nil, errors.New("ist kein ISO-Ländercode")
		}
		return s, nil
	case "role":
		s = strings.ToLower(s)
		if s != "primary" && s != "secondary" {
			return nil, errors.New("muss primary oder secondary sein")
		}
		return s, nil
	case "purchaser_email":
		return strings.ToLower(s), nil
	}
	return s, nil
}

// text macht aus jedem Treiberwert einen getrimmten Text; Datum als ISO.
func text(raw any) string {
	switch v := raw.(type) {
	case nil:
		return ""
	case string:
		return strings.TrimSpace(v)
	case []byte:
		return strings.TrimSpace(string(v))
	case time.Time:
		if v.Hour() == 0 && v.Minute() == 0 && v.Second() == 0 && v.Nanosecond() == 0 {
			return v.Format(time.DateOnly)
		}
		return v.UTC().Format(time.RFC3339)
	case bool:
		return strconv.FormatBool(v)
	case int64:
		return strconv.FormatInt(v, 10)
	case float64:
		return strconv.FormatFloat(v, 'f', -1, 64)
	default:
		return strings.TrimSpace(fmt.Sprint(v))
	}
}

// countries: ISO-3 und alte Kfz-Kennzeichen, wie sie in deutschen ERP vorkommen, auf ISO-2.
// ponytail: die üblichen Handelsländer, nicht alle 249; fehlt eines, meldet check die Zeile.
var countries = func() map[string]string {
	m := map[string]string{}
	for _, p := range strings.Fields(`DEU:DE AUT:AT CHE:CH FRA:FR ITA:IT ESP:ES PRT:PT NLD:NL BEL:BE LUX:LU DNK:DK SWE:SE
		NOR:NO FIN:FI ISL:IS IRL:IE GBR:GB POL:PL CZE:CZ SVK:SK HUN:HU SVN:SI HRV:HR ROU:RO BGR:BG GRC:GR CYP:CY
		MLT:MT EST:EE LVA:LV LTU:LT LIE:LI MCO:MC AND:AD SMR:SM SRB:RS BIH:BA MNE:ME MKD:MK ALB:AL XKX:XK UKR:UA
		BLR:BY MDA:MD RUS:RU TUR:TR GEO:GE ARM:AM AZE:AZ KAZ:KZ USA:US CAN:CA MEX:MX BRA:BR ARG:AR CHL:CL COL:CO
		PER:PE URY:UY CHN:CN HKG:HK TWN:TW JPN:JP KOR:KR IND:IN IDN:ID MYS:MY THA:TH VNM:VN SGP:SG PHL:PH PAK:PK
		BGD:BD LKA:LK KHM:KH AUS:AU NZL:NZ ZAF:ZA EGY:EG MAR:MA TUN:TN DZA:DZ NGA:NG KEN:KE ETH:ET ISR:IL ARE:AE
		SAU:SA QAT:QA KWT:KW OMN:OM BHR:BH JOR:JO LBN:LB IRN:IR IRQ:IQ
		D:DE A:AT F:FR I:IT E:ES P:PT B:BE L:LU S:SE N:NO H:HU FL:LI CDN:CA J:JP`) {
		k, v, _ := strings.Cut(p, ":")
		m[k] = v
	}
	return m
}()
