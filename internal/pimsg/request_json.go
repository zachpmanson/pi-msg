package pimsg

import (
	"bytes"
	"encoding/json"
	"errors"
	"io"
	"strconv"
	"strings"
	"unicode/utf8"

	schema "github.com/santhosh-tekuri/jsonschema/v6"
)

const maxRequestBytes = 64 << 10
const maxResultBytes = 128 << 10

// Validate the very same JSON value that the recipient will see. In particular,
// don't silently overwrite a duplicate key or round a number through float64.
func strictJSON(data []byte) (any, error) {
	bad := errors.New("invalid or ambiguous JSON")
	if !utf8.Valid(data) {
		return nil, bad
	}
	d := json.NewDecoder(bytes.NewReader(data))
	d.UseNumber()
	var read func(int) (any, error)
	read = func(depth int) (any, error) {
		if depth > 32 {
			return nil, bad
		}
		t, err := d.Token()
		if err != nil {
			return nil, bad
		}
		switch t {
		case json.Delim('{'):
			obj := map[string]any{}
			for d.More() {
				key, err := d.Token()
				k, ok := key.(string)
				if err != nil || !ok {
					return nil, bad
				}
				if _, exists := obj[k]; exists {
					return nil, bad
				}
				v, err := read(depth + 1)
				if err != nil {
					return nil, err
				}
				obj[k] = v
			}
			if end, err := d.Token(); err != nil || end != json.Delim('}') {
				return nil, bad
			}
			return obj, nil
		case json.Delim('['):
			arr := []any{}
			for d.More() {
				v, err := read(depth + 1)
				if err != nil {
					return nil, err
				}
				arr = append(arr, v)
			}
			if end, err := d.Token(); err != nil || end != json.Delim(']') {
				return nil, bad
			}
			return arr, nil
		default:
			// Bound exponents before the schema library constructs arbitrary-precision rationals.
			if n, ok := t.(json.Number); ok {
				if len(n) > 128 {
					return nil, bad
				}
				if i := strings.IndexAny(n.String(), "Ee"); i >= 0 {
					e, err := strconv.Atoi(n.String()[i+1:])
					if err != nil || e < -308 || e > 308 {
						return nil, bad
					}
				}
			}
			return t, nil
		}
	}
	v, err := read(0)
	if err != nil {
		return nil, err
	}
	if _, err = d.Token(); err != io.EOF {
		return nil, bad
	}
	return v, nil
}

// Only structural, local JSON Schema. No references, user-defined vocabularies,
// regexes or combinators that could multiply validation work on untrusted data.
func structuralSchema(doc any, depth int) bool {
	obj, ok := doc.(map[string]any)
	if !ok || depth > 8 || obj["type"] == nil {
		return false
	}
	for k, v := range obj {
		switch k {
		case "properties":
			props, ok := v.(map[string]any)
			if !ok || len(props) > 64 {
				return false
			}
			for _, sub := range props {
				if !structuralSchema(sub, depth+1) {
					return false
				}
			}
		case "items":
			if !structuralSchema(v, depth+1) {
				return false
			}
		case "additionalProperties":
			if _, ok := v.(bool); !ok {
				return false
			}
		case "enum":
			if list, ok := v.([]any); !ok || len(list) > 64 {
				return false
			}
		case "minLength", "maxLength", "minItems", "maxItems":
			// The schema compiler stores these bounds in a native int.
			n, ok := v.(json.Number)
			limit, err := n.Int64()
			if !ok || err != nil || limit < 0 || limit > maxResultBytes {
				return false
			}
		case "type", "description", "title", "required", "minimum", "maximum", "const":
		default:
			return false
		}
	}
	return true
}

func requestSchema(body string) (*schema.Schema, string) {
	if len(body) > maxRequestBytes {
		return nil, "too_large"
	}
	value, err := strictJSON([]byte(body))
	obj, ok := value.(map[string]any)
	prompt, _ := obj["prompt"].(string)
	_, input := obj["input"]
	if err != nil || !ok || len(obj) != 3 || strings.TrimSpace(prompt) == "" || !input {
		return nil, "invalid_request"
	}
	doc := obj["responseSchema"]
	raw, _ := json.Marshal(doc)
	if len(raw) > 8192 || !structuralSchema(doc, 0) {
		return nil, "invalid_schema"
	}
	c := schema.NewCompiler()
	c.UseLoader(schema.SchemeURLLoader{})
	c.DefaultDraft(schema.Draft2020)
	const root = "https://pi-msg.invalid/result.json"
	if c.AddResource(root, doc) != nil {
		return nil, "invalid_schema"
	}
	compiled, err := c.Compile(root)
	if err != nil {
		return nil, "invalid_schema"
	}
	return compiled, ""
}
