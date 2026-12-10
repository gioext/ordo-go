package ordo

import (
	"bytes"
	"encoding/json"
	"fmt"
	"math"
	"reflect"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"
)

var timeType = reflect.TypeOf(time.Time{})

// OutputSchema builds a strict JSON Schema (json.RawMessage) from Go struct type T using
// standard json tags for field names, desc tags for descriptions, and schema tags for constraints.
//
// Example:
//
//	type ProductSpec struct {
//		Name     string  `json:"name" desc:"Product name" schema:"minLength=1"`
//		PriceJPY int     `json:"price_jpy" desc:"Price in JPY" schema:"minimum=1"`
//		Note     *string `json:"note" desc:"Optional note"`
//	}
//	s, err := ordo.OutputSchema[ProductSpec]()
func OutputSchema[T any]() (json.RawMessage, error) {
	t := reflect.TypeFor[T]()
	if t == nil {
		return nil, fmt.Errorf("%w: OutputSchema type parameter cannot be an untyped interface", ErrInvalidConfig)
	}
	for t.Kind() == reflect.Pointer {
		t = t.Elem()
	}
	if t.Kind() != reflect.Struct || t == timeType {
		return nil, fmt.Errorf("%w: top-level OutputSchema[T] must be a struct, got %s", ErrInvalidConfig, t.String())
	}

	visiting := make(map[reflect.Type]bool)
	doc, err := buildTypeSchema(t, visiting)
	if err != nil {
		return nil, err
	}
	raw, err := json.Marshal(doc)
	if err != nil {
		return nil, fmt.Errorf("%w: marshal schema for %s: %v", ErrInvalidConfig, t.String(), err)
	}
	if _, err := compileSchema("OutputSchema["+t.String()+"]", raw); err != nil {
		return nil, err
	}
	return raw, nil
}

// MustOutputSchema calls OutputSchema[T]() and panics on invalid struct definitions or tags.
func MustOutputSchema[T any]() json.RawMessage {
	raw, err := OutputSchema[T]()
	if err != nil {
		panic(err)
	}
	return raw
}

func buildTypeSchema(t reflect.Type, visiting map[reflect.Type]bool) (map[string]any, error) {
	if t == timeType {
		return map[string]any{
			"type":   "string",
			"format": "date-time",
		}, nil
	}

	switch t.Kind() {
	case reflect.Pointer:
		inner, err := buildTypeSchema(t.Elem(), visiting)
		if err != nil {
			return nil, err
		}
		return makeNullableSchema(inner), nil

	case reflect.String:
		return map[string]any{"type": "string"}, nil

	case reflect.Bool:
		return map[string]any{"type": "boolean"}, nil

	case reflect.Int, reflect.Int8, reflect.Int16, reflect.Int32, reflect.Int64,
		reflect.Uint, reflect.Uint8, reflect.Uint16, reflect.Uint32, reflect.Uint64:
		return map[string]any{"type": "integer"}, nil

	case reflect.Float32, reflect.Float64:
		return map[string]any{"type": "number"}, nil

	case reflect.Slice:
		if t.Elem().Kind() == reflect.Uint8 {
			return map[string]any{"type": "string"}, nil
		}
		elemSchema, err := buildTypeSchema(t.Elem(), visiting)
		if err != nil {
			return nil, err
		}
		return map[string]any{
			"type":  "array",
			"items": elemSchema,
		}, nil

	case reflect.Array:
		elemSchema, err := buildTypeSchema(t.Elem(), visiting)
		if err != nil {
			return nil, err
		}
		return map[string]any{
			"type":     "array",
			"items":    elemSchema,
			"minItems": t.Len(),
			"maxItems": t.Len(),
		}, nil

	case reflect.Struct:
		if visiting[t] {
			return nil, fmt.Errorf("%w: recursive struct type %s is not supported in strict JSON Schema", ErrInvalidConfig, t.String())
		}
		visiting[t] = true
		defer delete(visiting, t)

		props := make(map[string]any)
		var required []string
		if err := collectStructFields(t, visiting, props, &required); err != nil {
			return nil, err
		}
		if required == nil {
			required = []string{}
		}
		return map[string]any{
			"type":                 "object",
			"additionalProperties": false,
			"required":             required,
			"properties":           props,
		}, nil

	default:
		return nil, fmt.Errorf("%w: unsupported schema type %s (kind %s)", ErrInvalidConfig, t.String(), t.Kind())
	}
}

func collectStructFields(t reflect.Type, visiting map[reflect.Type]bool, props map[string]any, required *[]string) error {
	for i := range t.NumField() {
		f := t.Field(i)
		if !f.IsExported() {
			continue
		}

		jsonTag := f.Tag.Get("json")
		if jsonTag == "-" {
			continue
		}
		jsonName := parseJSONFieldName(jsonTag)

		// Flatten embedded struct fields unless an explicit JSON field name is given.
		if f.Anonymous && jsonName == "" {
			ft := f.Type
			if ft.Kind() == reflect.Struct && ft != timeType {
				if err := collectStructFields(ft, visiting, props, required); err != nil {
					return err
				}
				continue
			}
		}

		if jsonName == "" {
			jsonName = f.Name
		}
		if _, dup := props[jsonName]; dup {
			return fmt.Errorf("%w: duplicate json field name %q in struct %s", ErrInvalidConfig, jsonName, t.String())
		}

		isPtr := f.Type.Kind() == reflect.Pointer
		baseType := f.Type
		if isPtr {
			baseType = f.Type.Elem()
		}

		fieldSchema, err := buildTypeSchema(baseType, visiting)
		if err != nil {
			return fmt.Errorf("field %s.%s: %w", t.Name(), f.Name, err)
		}

		if schemaTag := strings.TrimSpace(f.Tag.Get("schema")); schemaTag != "" {
			if err := applySchemaTag(fieldSchema, baseType, schemaTag); err != nil {
				return fmt.Errorf("field %s.%s: %w", t.Name(), f.Name, err)
			}
		}

		if isPtr {
			fieldSchema = makeNullableSchema(fieldSchema)
		}

		if desc := strings.TrimSpace(f.Tag.Get("desc")); desc != "" {
			fieldSchema["description"] = desc
		}

		props[jsonName] = fieldSchema
		*required = append(*required, jsonName)
	}
	return nil
}

func parseJSONFieldName(tag string) string {
	if tag == "" {
		return ""
	}
	name, _, _ := strings.Cut(tag, ",")
	return name
}

func makeNullableSchema(inner map[string]any) map[string]any {
	// If enum or const is present, represent nullability via anyOf so null is not rejected by enum/const.
	_, hasEnum := inner["enum"]
	_, hasConst := inner["const"]
	if hasEnum || hasConst {
		return map[string]any{
			"anyOf": []any{
				inner,
				map[string]any{"type": "null"},
			},
		}
	}
	switch t := inner["type"].(type) {
	case string:
		inner["type"] = []string{t, "null"}
		return inner
	case []string:
		if !slices.Contains(t, "null") {
			inner["type"] = append(t, "null")
		}
		return inner
	default:
		return map[string]any{
			"anyOf": []any{
				inner,
				map[string]any{"type": "null"},
			},
		}
	}
}

func applySchemaTag(node map[string]any, baseType reflect.Type, tag string) error {
	tokens := splitSchemaTag(tag)
	for _, tok := range tokens {
		tok = strings.TrimSpace(tok)
		if tok == "" {
			continue
		}
		key, val, hasVal := strings.Cut(tok, "=")
		key = strings.TrimSpace(key)
		val = strings.TrimSpace(val)

		switch key {
		case "minLength", "maxLength", "minItems", "maxItems":
			if !hasVal {
				return fmt.Errorf("%w: schema tag %q requires an integer value", ErrInvalidConfig, key)
			}
			n, err := strconv.Atoi(val)
			if err != nil || n < 0 {
				return fmt.Errorf("%w: schema tag %s=%q must be a non-negative integer", ErrInvalidConfig, key, val)
			}
			node[key] = n

		case "minimum", "maximum", "exclusiveMinimum", "exclusiveMaximum", "multipleOf":
			if !hasVal {
				return fmt.Errorf("%w: schema tag %q requires a numeric value", ErrInvalidConfig, key)
			}
			if i, err := strconv.ParseInt(val, 10, 64); err == nil {
				node[key] = i
			} else if f, err := strconv.ParseFloat(val, 64); err == nil {
				node[key] = f
			} else {
				return fmt.Errorf("%w: schema tag %s=%q must be numeric", ErrInvalidConfig, key, val)
			}

		case "uniqueItems":
			if !hasVal {
				node["uniqueItems"] = true
			} else {
				b, err := strconv.ParseBool(val)
				if err != nil {
					return fmt.Errorf("%w: schema tag uniqueItems=%q must be boolean", ErrInvalidConfig, val)
				}
				node["uniqueItems"] = b
			}

		case "pattern":
			if !hasVal || val == "" {
				return fmt.Errorf("%w: schema tag pattern requires a regexp", ErrInvalidConfig)
			}
			if _, err := regexp.Compile(val); err != nil {
				return fmt.Errorf("%w: invalid pattern %q: %v", ErrInvalidConfig, val, err)
			}
			node["pattern"] = val

		case "format":
			if !hasVal || val == "" {
				return fmt.Errorf("%w: schema tag format requires a value", ErrInvalidConfig)
			}
			node["format"] = val

		case "enum":
			if !hasVal || val == "" {
				return fmt.Errorf("%w: schema tag enum requires |-separated values", ErrInvalidConfig)
			}
			parts := strings.Split(val, "|")
			values := make([]any, len(parts))
			for i, p := range parts {
				typed, err := parseTypedLiteral(p, baseType)
				if err != nil {
					return fmt.Errorf("%w: invalid enum value %q: %v", ErrInvalidConfig, p, err)
				}
				values[i] = typed
			}
			node["enum"] = values

		case "const":
			if !hasVal {
				return fmt.Errorf("%w: schema tag const requires a value", ErrInvalidConfig)
			}
			typed, err := parseTypedLiteral(val, baseType)
			if err != nil {
				return fmt.Errorf("%w: invalid const value %q: %v", ErrInvalidConfig, val, err)
			}
			node["const"] = typed

		default:
			return fmt.Errorf("%w: unknown schema tag directive %q", ErrInvalidConfig, key)
		}
	}
	return nil
}

// splitSchemaTag splits comma-separated directives while ignoring commas inside {...} (e.g. regex quantifiers).
func splitSchemaTag(tag string) []string {
	var parts []string
	depth := 0
	start := 0
	for i := range len(tag) {
		switch tag[i] {
		case '{':
			depth++
		case '}':
			if depth > 0 {
				depth--
			}
		case ',':
			if depth == 0 {
				parts = append(parts, tag[start:i])
				start = i + 1
			}
		}
	}
	parts = append(parts, tag[start:])
	return parts
}

func parseTypedLiteral(raw string, t reflect.Type) (any, error) {
	switch t.Kind() {
	case reflect.String:
		return raw, nil
	case reflect.Bool:
		return strconv.ParseBool(raw)
	case reflect.Int, reflect.Int8, reflect.Int16, reflect.Int32, reflect.Int64,
		reflect.Uint, reflect.Uint8, reflect.Uint16, reflect.Uint32, reflect.Uint64:
		return strconv.ParseInt(raw, 10, 64)
	case reflect.Float32, reflect.Float64:
		return strconv.ParseFloat(raw, 64)
	default:
		return raw, nil
	}
}

type compiledSchema struct {
	root map[string]any
}

func compileSchema(label string, raw json.RawMessage) (*compiledSchema, error) {
	if err := validateJSON(label, raw); err != nil {
		return nil, err
	}
	var root map[string]any
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.UseNumber()
	if err := dec.Decode(&root); err != nil {
		return nil, fmt.Errorf("%w: %s must be a JSON Schema object: %v", ErrInvalidConfig, label, err)
	}
	if root == nil {
		return nil, fmt.Errorf("%w: %s must be a JSON Schema object", ErrInvalidConfig, label)
	}
	cs := &compiledSchema{root: root}
	if err := cs.validateDefinition(root, "$", 0); err != nil {
		return nil, fmt.Errorf("%w: %s: %v", ErrInvalidConfig, label, err)
	}
	return cs, nil
}

func (cs *compiledSchema) validateDefinition(node map[string]any, path string, depth int) error {
	if depth > 64 {
		return fmt.Errorf("%s: schema nesting too deep", path)
	}
	if ref, ok := node["$ref"]; ok {
		refStr, isStr := ref.(string)
		if !isStr || strings.TrimSpace(refStr) == "" {
			return fmt.Errorf("%s.$ref must be a non-empty string", path)
		}
		if _, err := cs.resolveRef(refStr); err != nil {
			return fmt.Errorf("%s: %v", path, err)
		}
	}
	if t, ok := node["type"]; ok {
		if _, err := parseSchemaTypes(t); err != nil {
			return fmt.Errorf("%s.type: %v", path, err)
		}
	}
	if p, ok := node["pattern"]; ok {
		pat, isStr := p.(string)
		if !isStr {
			return fmt.Errorf("%s.pattern must be a string", path)
		}
		if _, err := regexp.Compile(pat); err != nil {
			return fmt.Errorf("%s.pattern invalid regexp %q: %v", path, pat, err)
		}
	}
	for _, mapKey := range []string{"properties", "$defs", "definitions"} {
		if children, ok := node[mapKey].(map[string]any); ok {
			for k, v := range children {
				if cm, ok := v.(map[string]any); ok {
					if err := cs.validateDefinition(cm, path+"."+mapKey+"."+k, depth+1); err != nil {
						return err
					}
				}
			}
		}
	}
	for _, subKey := range []string{"items", "additionalProperties"} {
		if cm, ok := node[subKey].(map[string]any); ok {
			if err := cs.validateDefinition(cm, path+"."+subKey, depth+1); err != nil {
				return err
			}
		}
	}
	for _, arrKey := range []string{"allOf", "anyOf", "oneOf"} {
		if arr, ok := node[arrKey].([]any); ok {
			for i, elem := range arr {
				if cm, ok := elem.(map[string]any); ok {
					if err := cs.validateDefinition(cm, fmt.Sprintf("%s.%s[%d]", path, arrKey, i), depth+1); err != nil {
						return err
					}
				}
			}
		}
	}
	return nil
}

func (cs *compiledSchema) Validate(raw json.RawMessage) *Violation {
	var doc any
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.UseNumber()
	if err := dec.Decode(&doc); err != nil {
		return &Violation{
			Kind:                ViolationMechanical,
			Location:            "$",
			ImpactOrRequirement: fmt.Sprintf("invalid JSON: %v", err),
		}
	}
	return cs.checkNode(cs.root, doc, "$", 0)
}

func (cs *compiledSchema) checkNode(schema map[string]any, val any, path string, depth int) *Violation {
	if depth > 64 {
		return &Violation{
			Kind:                ViolationMechanical,
			Location:            path,
			ImpactOrRequirement: "schema validation exceeded maximum nesting depth",
		}
	}

	if ref, ok := schema["$ref"].(string); ok {
		target, err := cs.resolveRef(ref)
		if err != nil {
			return &Violation{
				Kind:                ViolationMechanical,
				Location:            path,
				ImpactOrRequirement: err.Error(),
			}
		}
		if v := cs.checkNode(target, val, path, depth+1); v != nil {
			return v
		}
	}

	if allOf, ok := schema["allOf"].([]any); ok {
		for _, elem := range allOf {
			if sub, ok := elem.(map[string]any); ok {
				if v := cs.checkNode(sub, val, path, depth+1); v != nil {
					return v
				}
			}
		}
	}
	if anyOf, ok := schema["anyOf"].([]any); ok && len(anyOf) > 0 {
		var firstViol *Violation
		matched := false
		for _, elem := range anyOf {
			if sub, ok := elem.(map[string]any); ok {
				v := cs.checkNode(sub, val, path, depth+1)
				if v == nil {
					matched = true
					break
				}
				if firstViol == nil {
					firstViol = v
				}
			}
		}
		if !matched {
			if firstViol != nil {
				return firstViol
			}
			return &Violation{
				Kind:                ViolationMechanical,
				Location:            path,
				ImpactOrRequirement: "value did not match any allowed schema in anyOf",
			}
		}
	}
	if oneOf, ok := schema["oneOf"].([]any); ok && len(oneOf) > 0 {
		matches := 0
		var firstViol *Violation
		for _, elem := range oneOf {
			if sub, ok := elem.(map[string]any); ok {
				v := cs.checkNode(sub, val, path, depth+1)
				if v == nil {
					matches++
				} else if firstViol == nil {
					firstViol = v
				}
			}
		}
		if matches != 1 {
			if matches == 0 && firstViol != nil {
				return firstViol
			}
			return &Violation{
				Kind:                ViolationMechanical,
				Location:            path,
				ImpactOrRequirement: fmt.Sprintf("value matched %d schemas in oneOf (expected exactly 1)", matches),
			}
		}
	}

	if rawType, ok := schema["type"]; ok {
		allowed, err := parseSchemaTypes(rawType)
		if err == nil && !matchesAnyType(val, allowed) {
			return &Violation{
				Kind:                ViolationMechanical,
				Location:            path,
				ImpactOrRequirement: fmt.Sprintf("expected type %s, got %s", strings.Join(allowed, "|"), jsonValueType(val)),
			}
		}
	}

	if expected, ok := schema["const"]; ok {
		if !jsonEqual(val, expected) {
			return &Violation{
				Kind:                ViolationMechanical,
				Location:            path,
				ImpactOrRequirement: fmt.Sprintf("value must equal constant %v", expected),
			}
		}
	}

	if enumVals, ok := schema["enum"].([]any); ok {
		found := false
		for _, allowed := range enumVals {
			if jsonEqual(val, allowed) {
				found = true
				break
			}
		}
		if !found {
			return &Violation{
				Kind:                ViolationMechanical,
				Location:            path,
				ImpactOrRequirement: fmt.Sprintf("value %v is not in allowed enum %v", val, enumVals),
			}
		}
	}

	switch typed := val.(type) {
	case map[string]any:
		return cs.checkObject(schema, typed, path, depth)
	case []any:
		return cs.checkArray(schema, typed, path, depth)
	case string:
		return checkString(schema, typed, path)
	case json.Number:
		return checkNumber(schema, typed, path)
	}
	return nil
}

func (cs *compiledSchema) checkObject(schema map[string]any, obj map[string]any, path string, depth int) *Violation {
	if reqs, ok := schema["required"].([]any); ok {
		for _, r := range reqs {
			key, ok := r.(string)
			if !ok {
				continue
			}
			if _, exists := obj[key]; !exists {
				return &Violation{
					Kind:                ViolationMechanical,
					Location:            path + "." + key,
					ImpactOrRequirement: fmt.Sprintf("missing required property %q", key),
				}
			}
		}
	}

	props, _ := schema["properties"].(map[string]any)
	addProps, hasAddProps := schema["additionalProperties"]

	keys := make([]string, 0, len(obj))
	for k := range obj {
		keys = append(keys, k)
	}
	slices.Sort(keys)

	for _, k := range keys {
		v := obj[k]
		childPath := path + "." + k
		if propSchema, exists := props[k]; exists {
			if pm, ok := propSchema.(map[string]any); ok {
				if viol := cs.checkNode(pm, v, childPath, depth+1); viol != nil {
					return viol
				}
			}
			continue
		}
		if hasAddProps {
			switch ap := addProps.(type) {
			case bool:
				if !ap {
					return &Violation{
						Kind:                ViolationMechanical,
						Location:            childPath,
						ImpactOrRequirement: fmt.Sprintf("unexpected additional property %q (additionalProperties is false)", k),
					}
				}
			case map[string]any:
				if viol := cs.checkNode(ap, v, childPath, depth+1); viol != nil {
					return viol
				}
			}
		}
	}
	return nil
}

func (cs *compiledSchema) checkArray(schema map[string]any, arr []any, path string, depth int) *Violation {
	if minItems, ok := schemaInt(schema, "minItems"); ok && len(arr) < minItems {
		return &Violation{
			Kind:                ViolationMechanical,
			Location:            path,
			ImpactOrRequirement: fmt.Sprintf("array has %d item(s), must have at least minItems %d", len(arr), minItems),
		}
	}
	if maxItems, ok := schemaInt(schema, "maxItems"); ok && len(arr) > maxItems {
		return &Violation{
			Kind:                ViolationMechanical,
			Location:            path,
			ImpactOrRequirement: fmt.Sprintf("array has %d item(s), must have at most maxItems %d", len(arr), maxItems),
		}
	}
	if uniq, ok := schema["uniqueItems"].(bool); ok && uniq {
		for i := range arr {
			for j := i + 1; j < len(arr); j++ {
				if jsonEqual(arr[i], arr[j]) {
					return &Violation{
						Kind:                ViolationMechanical,
						Location:            fmt.Sprintf("%s[%d]", path, j),
						ImpactOrRequirement: "array items must be unique (uniqueItems is true)",
					}
				}
			}
		}
	}
	if itemSchema, ok := schema["items"].(map[string]any); ok {
		for i, elem := range arr {
			if viol := cs.checkNode(itemSchema, elem, fmt.Sprintf("%s[%d]", path, i), depth+1); viol != nil {
				return viol
			}
		}
	}
	return nil
}

func checkString(schema map[string]any, s string, path string) *Violation {
	n := utf8.RuneCountInString(s)
	if minLen, ok := schemaInt(schema, "minLength"); ok && n < minLen {
		return &Violation{
			Kind:                ViolationMechanical,
			Location:            path,
			ImpactOrRequirement: fmt.Sprintf("string length %d is shorter than minLength %d", n, minLen),
		}
	}
	if maxLen, ok := schemaInt(schema, "maxLength"); ok && n > maxLen {
		return &Violation{
			Kind:                ViolationMechanical,
			Location:            path,
			ImpactOrRequirement: fmt.Sprintf("string length %d exceeds maxLength %d", n, maxLen),
		}
	}
	if pat, ok := schema["pattern"].(string); ok {
		re, err := regexp.Compile(pat)
		if err == nil && !re.MatchString(s) {
			return &Violation{
				Kind:                ViolationMechanical,
				Location:            path,
				ImpactOrRequirement: fmt.Sprintf("string does not match pattern %q", pat),
			}
		}
	}
	return nil
}

func checkNumber(schema map[string]any, num json.Number, path string) *Violation {
	f, err := num.Float64()
	if err != nil {
		return &Violation{
			Kind:                ViolationMechanical,
			Location:            path,
			ImpactOrRequirement: fmt.Sprintf("invalid number %q", num),
		}
	}
	if minVal, ok := schemaFloat(schema, "minimum"); ok && f < minVal {
		return &Violation{
			Kind:                ViolationMechanical,
			Location:            path,
			ImpactOrRequirement: fmt.Sprintf("value %s is less than minimum %v", num, minVal),
		}
	}
	if maxVal, ok := schemaFloat(schema, "maximum"); ok && f > maxVal {
		return &Violation{
			Kind:                ViolationMechanical,
			Location:            path,
			ImpactOrRequirement: fmt.Sprintf("value %s exceeds maximum %v", num, maxVal),
		}
	}
	if exMin, ok := schemaFloat(schema, "exclusiveMinimum"); ok && f <= exMin {
		return &Violation{
			Kind:                ViolationMechanical,
			Location:            path,
			ImpactOrRequirement: fmt.Sprintf("value %s must be greater than exclusiveMinimum %v", num, exMin),
		}
	}
	if exMax, ok := schemaFloat(schema, "exclusiveMaximum"); ok && f >= exMax {
		return &Violation{
			Kind:                ViolationMechanical,
			Location:            path,
			ImpactOrRequirement: fmt.Sprintf("value %s must be less than exclusiveMaximum %v", num, exMax),
		}
	}
	if mult, ok := schemaFloat(schema, "multipleOf"); ok && mult > 0 {
		q := f / mult
		if math.Abs(q-math.Round(q)) > 1e-9 {
			return &Violation{
				Kind:                ViolationMechanical,
				Location:            path,
				ImpactOrRequirement: fmt.Sprintf("value %s must be a multiple of %v", num, mult),
			}
		}
	}
	return nil
}

func (cs *compiledSchema) resolveRef(ref string) (map[string]any, error) {
	if !strings.HasPrefix(ref, "#/") {
		return nil, fmt.Errorf("unsupported external $ref %q (only local #/... references are supported)", ref)
	}
	parts := strings.Split(strings.TrimPrefix(ref, "#/"), "/")
	var cur any = cs.root
	for _, rawPart := range parts {
		part := strings.ReplaceAll(strings.ReplaceAll(rawPart, "~1", "/"), "~0", "~")
		m, ok := cur.(map[string]any)
		if !ok {
			return nil, fmt.Errorf("unresolved $ref %q", ref)
		}
		next, exists := m[part]
		if !exists {
			return nil, fmt.Errorf("unresolved $ref %q", ref)
		}
		cur = next
	}
	target, ok := cur.(map[string]any)
	if !ok {
		return nil, fmt.Errorf("$ref %q did not resolve to a schema object", ref)
	}
	return target, nil
}

func parseSchemaTypes(raw any) ([]string, error) {
	switch t := raw.(type) {
	case string:
		if !isValidSchemaTypeName(t) {
			return nil, fmt.Errorf("unknown schema type %q", t)
		}
		return []string{t}, nil
	case []any:
		if len(t) == 0 {
			return nil, fmt.Errorf("type array must not be empty")
		}
		out := make([]string, len(t))
		for i, elem := range t {
			s, ok := elem.(string)
			if !ok || !isValidSchemaTypeName(s) {
				return nil, fmt.Errorf("invalid schema type %v", elem)
			}
			out[i] = s
		}
		return out, nil
	default:
		return nil, fmt.Errorf("type must be a string or array of strings")
	}
}

func isValidSchemaTypeName(s string) bool {
	switch s {
	case "object", "array", "string", "integer", "number", "boolean", "null":
		return true
	default:
		return false
	}
}

func matchesAnyType(val any, allowed []string) bool {
	for _, t := range allowed {
		if matchesType(val, t) {
			return true
		}
	}
	return false
}

func matchesType(val any, t string) bool {
	switch t {
	case "null":
		return val == nil
	case "boolean":
		_, ok := val.(bool)
		return ok
	case "string":
		_, ok := val.(string)
		return ok
	case "object":
		_, ok := val.(map[string]any)
		return ok
	case "array":
		_, ok := val.([]any)
		return ok
	case "number":
		_, ok := val.(json.Number)
		return ok
	case "integer":
		num, ok := val.(json.Number)
		if !ok {
			return false
		}
		if _, err := strconv.ParseInt(string(num), 10, 64); err == nil {
			return true
		}
		f, err := num.Float64()
		return err == nil && math.Trunc(f) == f
	default:
		return false
	}
}

func jsonValueType(val any) string {
	switch v := val.(type) {
	case nil:
		return "null"
	case bool:
		return "boolean"
	case string:
		return "string"
	case map[string]any:
		return "object"
	case []any:
		return "array"
	case json.Number:
		if matchesType(v, "integer") {
			return "integer"
		}
		return "number"
	default:
		return fmt.Sprintf("%T", val)
	}
}

func schemaInt(schema map[string]any, key string) (int, bool) {
	raw, ok := schema[key]
	if !ok {
		return 0, false
	}
	switch v := raw.(type) {
	case json.Number:
		if i, err := v.Int64(); err == nil {
			return int(i), true
		}
		if f, err := v.Float64(); err == nil {
			return int(f), true
		}
	case float64:
		return int(v), true
	case int:
		return v, true
	}
	return 0, false
}

func schemaFloat(schema map[string]any, key string) (float64, bool) {
	raw, ok := schema[key]
	if !ok {
		return 0, false
	}
	switch v := raw.(type) {
	case json.Number:
		if f, err := v.Float64(); err == nil {
			return f, true
		}
	case float64:
		return v, true
	case int:
		return float64(v), true
	}
	return 0, false
}

func jsonEqual(a, b any) bool {
	if an, ok := a.(json.Number); ok {
		if bn, ok := b.(json.Number); ok {
			af, errA := an.Float64()
			bf, errB := bn.Float64()
			if errA == nil && errB == nil {
				return af == bf
			}
		}
	}
	ba, errA := json.Marshal(a)
	bb, errB := json.Marshal(b)
	return errA == nil && errB == nil && bytes.Equal(ba, bb)
}
