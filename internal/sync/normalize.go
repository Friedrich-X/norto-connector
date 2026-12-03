package sync

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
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

// Normalize turns a source row into key and data in contract format. The key is returned even when only a data
// field is invalid. Error messages never contain row values.
//
// Optional fields: column missing -> not sent (Norto keeps its value), column empty -> null (Norto clears it).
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
				errs = append(errs, fmt.Errorf("column %s missing", col))
			} else {
				errs = append(errs, fmt.Errorf("column %s for %s missing", col, f))
			}
		case v == nil && must:
			errs = append(errs, fmt.Errorf("required field %s is empty", f))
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

var (
	iso2     = regexp.MustCompile(`^[A-Z]{2}$`)
	year     = regexp.MustCompile(`^(19|20)\d{2}$`)
	currency = regexp.MustCompile(`^[A-Z]{3}$`)
	decimal  = regexp.MustCompile(`^-?\d{1,15}(\.\d+)?$`)
	language = regexp.MustCompile(`^[a-z]{2}(-[a-z]{2})?$`)
	iban     = regexp.MustCompile(`^[A-Z]{2}\d{2}[A-Z0-9]{10,30}$`)
	bic      = regexp.MustCompile(`^[A-Z0-9]{8}([A-Z0-9]{3})?$`)
	email    = regexp.MustCompile(`^[^@\s]+@[^@\s]+\.[^@\s]+$`)
)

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
		return nil, errors.New("is not a yes/no value")
	case "country_code":
		// AX has variants like "CH-BE", "NLD-AUT" or "GBR Dritt": only the leading part counts
		parts := strings.FieldsFunc(s, func(r rune) bool { return r == '-' || r == ' ' || r == '_' })
		if len(parts) == 0 {
			return nil, errors.New("is not an ISO country code")
		}
		s = strings.ToUpper(parts[0])
		if c, ok := countries[s]; ok {
			s = c
		}
		if !iso2.MatchString(s) {
			return nil, errors.New("is not an ISO country code")
		}
		return s, nil
	case "role":
		s = strings.ToLower(s)
		if !slices.Contains([]string{"primary", "secondary", "quality", "sales", "emergency"}, s) {
			return nil, errors.New("must be primary, secondary, quality, sales or emergency")
		}
		return s, nil
	case "iban", "bic":
		// Strip spaces; unreadable values are dropped instead of rejecting the row
		s = strings.ToUpper(strings.ReplaceAll(s, " ", ""))
		if (field == "iban" && !iban.MatchString(s)) || (field == "bic" && !bic.MatchString(s)) {
			return nil, nil
		}
		return s, nil
	case "purchaser_email":
		return strings.ToLower(s), nil
	case "email":
		// The general address is often badly maintained ("info(at)..."); then none, instead of rejecting the row.
		// Takes the first of several addresses ("a@x.de; b@x.de") and strips quotes and angle brackets.
		parts := strings.FieldsFunc(s, func(r rune) bool { return r == ';' || r == ',' || r == ' ' })
		if len(parts) == 0 {
			return nil, nil
		}
		if s = strings.ToLower(strings.Trim(parts[0], `'"<>`)); !email.MatchString(s) {
			return nil, nil
		}
		return s, nil
	case "language":
		s = strings.ReplaceAll(strings.ToLower(s), "_", "-")
		if !language.MatchString(s) {
			return nil, nil
		}
		return s, nil
	case "year":
		if !year.MatchString(s) {
			return nil, errors.New("is not a year")
		}
		return s, nil
	case "currency":
		if s = strings.ToUpper(s); !currency.MatchString(s) {
			return nil, errors.New("is not a currency code")
		}
		return s, nil
	case "quantity", "net_amount":
		if !decimal.MatchString(s) {
			return nil, errors.New("is not a number with a decimal point")
		}
		if i := strings.IndexByte(s, '.'); i >= 0 { // 160.0000000000 -> 160, at most 10 decimals
			s = strings.TrimRight(strings.TrimRight(s[:min(len(s), i+11)], "0"), ".")
		}
		if s == "-0" {
			s = "0"
		}
		return s, nil
	}
	return s, nil
}

// Raw takes a row unchanged, as text only (dates ISO, empty = null). The key is its hash: a changed row arrives
// as a new one and the old one as deleted. Norto filters per customer what it keeps.
// Two identical rows count as one; the views deliver totals and master data, not single postings.
func Raw(row source.Row) (key, data map[string]any) {
	data = make(map[string]any, len(row))
	for c, v := range row {
		if s := text(v); s != "" {
			data[c] = s
		} else {
			data[c] = nil
		}
	}
	b, _ := json.Marshal(data) // keys sorted, so stable
	sum := sha256.Sum256(b)
	return map[string]any{"_row": hex.EncodeToString(sum[:])}, data
}

// text turns any driver value into trimmed text; dates as ISO.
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

// countries maps ISO-3 and old vehicle codes, as found in German ERPs, to ISO-2.
// Common trading countries only, not all 249; a missing one shows up as an invalid row in check.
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
