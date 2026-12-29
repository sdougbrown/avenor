package escalationbridge

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"math"
	"math/big"
	"reflect"
	"sort"
	"strconv"
	"strings"
)

// StableStringify serializes a JSON-compatible value the way Python's
// json.loads followed by json.dumps(value, sort_keys=True) does:
// code-point-sorted object keys, ", " / ": " separators, ensure_ascii escaping
// (including UTF-16 surrogate pairs for non-BMP runes), no HTML escaping, and
// canonical numbers (exact integer literals, Python float repr otherwise).
func StableStringify(value any) (string, error) {
	var b strings.Builder
	if err := writeStableJSON(&b, value); err != nil {
		return "", err
	}
	return b.String(), nil
}

// DecisionResponseHash hashes the stable serialization of a decision and
// returns the first 32 lowercase hex characters of its SHA-256 digest.
func DecisionResponseHash(decision any) (string, error) {
	stable, err := StableStringify(decision)
	if err != nil {
		return "", err
	}
	sum := sha256.Sum256([]byte(stable))
	return hex.EncodeToString(sum[:])[:32], nil
}

func writeStableJSON(b *strings.Builder, value any) error {
	if value == nil {
		b.WriteString("null")
		return nil
	}
	switch v := value.(type) {
	case bool:
		if v {
			b.WriteString("true")
		} else {
			b.WriteString("false")
		}
		return nil
	case string:
		writeJSONString(b, v)
		return nil
	case json.Number:
		return writeJSONNumber(b, v)
	case int:
		b.WriteString(strconv.FormatInt(int64(v), 10))
		return nil
	case int8:
		b.WriteString(strconv.FormatInt(int64(v), 10))
		return nil
	case int16:
		b.WriteString(strconv.FormatInt(int64(v), 10))
		return nil
	case int32:
		b.WriteString(strconv.FormatInt(int64(v), 10))
		return nil
	case int64:
		b.WriteString(strconv.FormatInt(v, 10))
		return nil
	case uint:
		b.WriteString(strconv.FormatUint(uint64(v), 10))
		return nil
	case uint8:
		b.WriteString(strconv.FormatUint(uint64(v), 10))
		return nil
	case uint16:
		b.WriteString(strconv.FormatUint(uint64(v), 10))
		return nil
	case uint32:
		b.WriteString(strconv.FormatUint(uint64(v), 10))
		return nil
	case uint64:
		b.WriteString(strconv.FormatUint(v, 10))
		return nil
	case float32:
		return writeFloat(b, float64(v), 32)
	case float64:
		return writeFloat(b, v, 64)
	case map[string]any:
		if v == nil {
			b.WriteString("null")
			return nil
		}
		return writeStringKeyedMap(b, v)
	case []any:
		if v == nil {
			b.WriteString("null")
			return nil
		}
		b.WriteByte('[')
		for i, item := range v {
			if i > 0 {
				b.WriteString(", ")
			}
			if err := writeStableJSON(b, item); err != nil {
				return err
			}
		}
		b.WriteByte(']')
		return nil
	}

	rv := reflect.ValueOf(value)
	switch rv.Kind() {
	case reflect.Map:
		if rv.IsNil() {
			b.WriteString("null")
			return nil
		}
		if rv.Type().Key().Kind() != reflect.String {
			return fmt.Errorf("cannot serialize %T in decision payload: object keys must be strings", value)
		}
		type entry struct {
			name  string
			value reflect.Value
		}
		entries := make([]entry, 0, rv.Len())
		iter := rv.MapRange()
		for iter.Next() {
			entries = append(entries, entry{name: iter.Key().String(), value: iter.Value()})
		}
		sort.Slice(entries, func(i, j int) bool { return entries[i].name < entries[j].name })
		b.WriteByte('{')
		for i, item := range entries {
			if i > 0 {
				b.WriteString(", ")
			}
			writeJSONString(b, item.name)
			b.WriteString(": ")
			if err := writeStableJSON(b, item.value.Interface()); err != nil {
				return err
			}
		}
		b.WriteByte('}')
		return nil
	case reflect.Slice, reflect.Array:
		if rv.Kind() == reflect.Slice && rv.IsNil() {
			b.WriteString("null")
			return nil
		}
		b.WriteByte('[')
		for i := 0; i < rv.Len(); i++ {
			if i > 0 {
				b.WriteString(", ")
			}
			if err := writeStableJSON(b, rv.Index(i).Interface()); err != nil {
				return err
			}
		}
		b.WriteByte(']')
		return nil
	case reflect.Pointer:
		if rv.IsNil() {
			b.WriteString("null")
			return nil
		}
		return writeStableJSON(b, rv.Elem().Interface())
	}
	return fmt.Errorf("cannot serialize %T in decision payload", value)
}

func writeStringKeyedMap(b *strings.Builder, value map[string]any) error {
	keys := make([]string, 0, len(value))
	for key := range value {
		keys = append(keys, key)
	}
	sort.Strings(keys)
	b.WriteByte('{')
	for i, key := range keys {
		if i > 0 {
			b.WriteString(", ")
		}
		writeJSONString(b, key)
		b.WriteString(": ")
		if err := writeStableJSON(b, value[key]); err != nil {
			return err
		}
	}
	b.WriteByte('}')
	return nil
}

// writeJSONNumber canonicalizes a json.Number the way Python's json.loads and
// json.dumps do: integer literals without a fraction or exponent stay exact
// (arbitrary precision, with -0 normalized to 0), and literals with a fraction
// or exponent become IEEE-754 doubles rendered with Python's float repr.
func writeJSONNumber(b *strings.Builder, number json.Number) error {
	token := number.String()
	if !isJSONNumber(token) {
		return fmt.Errorf("invalid json.Number %q", token)
	}
	if !strings.ContainsAny(token, ".eE") {
		value, ok := new(big.Int).SetString(token, 10)
		if !ok {
			return fmt.Errorf("invalid json.Number %q", token)
		}
		b.WriteString(value.String())
		return nil
	}
	value, err := strconv.ParseFloat(token, 64)
	if err != nil {
		return fmt.Errorf("invalid json.Number %q: %w", token, err)
	}
	return writeFloat(b, value, 64)
}

func writeFloat(b *strings.Builder, value float64, bits int) error {
	if math.IsNaN(value) || math.IsInf(value, 0) {
		return fmt.Errorf("cannot serialize non-finite number in decision payload")
	}
	text, err := formatPythonFloat(value, bits)
	if err != nil {
		return err
	}
	b.WriteString(text)
	return nil
}

// formatPythonFloat renders a float like Python's repr(float): the shortest
// round-trip decimal, fixed notation for 1e-4 <= |value| < 1e16 (always with a
// fractional part), scientific notation otherwise with a signed two-digit
// exponent.
func formatPythonFloat(value float64, bits int) (string, error) {
	scientific := strconv.FormatFloat(value, 'e', -1, bits)
	eIdx := strings.IndexByte(scientific, 'e')
	if eIdx < 0 {
		return "", fmt.Errorf("format float %v: no exponent", value)
	}
	mantissa := scientific[:eIdx]
	exp, err := strconv.Atoi(scientific[eIdx+1:])
	if err != nil {
		return "", fmt.Errorf("format float %v: %w", value, err)
	}
	if exp < -4 || exp >= 16 {
		sign := "+"
		if exp < 0 {
			sign = "-"
			exp = -exp
		}
		digits := strconv.Itoa(exp)
		if len(digits) < 2 {
			digits = "0" + digits
		}
		return mantissa + "e" + sign + digits, nil
	}
	negative := strings.HasPrefix(mantissa, "-")
	if negative {
		mantissa = mantissa[1:]
	}
	digits := strings.Replace(mantissa, ".", "", 1)
	point := exp + 1
	var out string
	switch {
	case point <= 0:
		out = "0." + strings.Repeat("0", -point) + digits
	case point >= len(digits):
		out = digits + strings.Repeat("0", point-len(digits)) + ".0"
	default:
		out = digits[:point] + "." + digits[point:]
	}
	if negative {
		out = "-" + out
	}
	return out, nil
}

func writeJSONString(b *strings.Builder, s string) {
	b.WriteByte('"')
	for _, r := range s {
		switch r {
		case '"':
			b.WriteString(`\"`)
		case '\\':
			b.WriteString(`\\`)
		case '\b':
			b.WriteString(`\b`)
		case '\f':
			b.WriteString(`\f`)
		case '\n':
			b.WriteString(`\n`)
		case '\r':
			b.WriteString(`\r`)
		case '\t':
			b.WriteString(`\t`)
		default:
			switch {
			case r >= 0x20 && r <= 0x7e:
				b.WriteRune(r)
			case r > 0xffff:
				value := r - 0x10000
				high := 0xd800 + (value >> 10)
				low := 0xdc00 + (value & 0x3ff)
				fmt.Fprintf(b, `\u%04x\u%04x`, high, low)
			default:
				fmt.Fprintf(b, `\u%04x`, r)
			}
		}
	}
	b.WriteByte('"')
}

func isJSONNumber(token string) bool {
	if token == "" {
		return false
	}
	i := 0
	if token[i] == '-' {
		i++
		if i >= len(token) {
			return false
		}
	}
	if token[i] == '0' {
		i++
	} else if token[i] >= '1' && token[i] <= '9' {
		for i < len(token) && token[i] >= '0' && token[i] <= '9' {
			i++
		}
	} else {
		return false
	}
	if i < len(token) && token[i] == '.' {
		i++
		start := i
		for i < len(token) && token[i] >= '0' && token[i] <= '9' {
			i++
		}
		if i == start {
			return false
		}
	}
	if i < len(token) && (token[i] == 'e' || token[i] == 'E') {
		i++
		if i < len(token) && (token[i] == '+' || token[i] == '-') {
			i++
		}
		start := i
		for i < len(token) && token[i] >= '0' && token[i] <= '9' {
			i++
		}
		if i == start {
			return false
		}
	}
	return i == len(token)
}
