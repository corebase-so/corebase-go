package postgrest

import (
	"encoding/json"
	"fmt"
	"reflect"
	"strings"
	"time"
)

// formatValue writes a filter value the way PostgREST reads it.
func formatValue(v any) string {
	switch v := v.(type) {
	case nil:
		return "null"
	case string:
		return v
	case bool:
		if v {
			return "true"
		}
		return "false"
	case time.Time:
		return v.Format(time.RFC3339Nano)
	case *time.Time:
		if v == nil {
			return "null"
		}
		return v.Format(time.RFC3339Nano)
	case fmt.Stringer:
		return v.String()
	case json.Number:
		return v.String()
	case float64:
		b, _ := json.Marshal(v)
		return string(b)
	}
	rv := reflect.ValueOf(v)
	if rv.Kind() == reflect.Pointer {
		if rv.IsNil() {
			return "null"
		}
		return formatValue(rv.Elem().Interface())
	}
	return fmt.Sprint(v)
}

// listValues writes the items of a slice; quote puts the ones PostgREST
// would misread in double quotes.
func listValues(values any, quote bool) []string {
	rv := reflect.ValueOf(values)
	if rv.Kind() != reflect.Slice && rv.Kind() != reflect.Array {
		return []string{quoteItem(formatValue(values), quote)}
	}
	out := make([]string, rv.Len())
	for i := range out {
		out[i] = quoteItem(formatValue(rv.Index(i).Interface()), quote)
	}
	return out
}

func quoteItem(s string, quote bool) string {
	if quote && strings.ContainsAny(s, `,()"\ `) {
		return `"` + strings.NewReplacer(`\`, `\\`, `"`, `\"`).Replace(s) + `"`
	}
	return s
}

// containerValue writes the value of cs, cd and ov: a slice as an array
// literal, a map or struct as JSON, a string as is.
func containerValue(v any) string {
	if s, ok := v.(string); ok {
		return s
	}
	rv := reflect.ValueOf(v)
	switch rv.Kind() {
	case reflect.Slice, reflect.Array:
		if _, isBytes := v.([]byte); !isBytes {
			return "{" + strings.Join(listValues(v, true), ",") + "}"
		}
	}
	b, err := json.Marshal(v)
	if err != nil {
		return fmt.Sprint(v)
	}
	return string(b)
}
