package core

import (
	"bytes"
	"fmt"

	"github.com/santhosh-tekuri/jsonschema/v5"
)

// compileSchema compiles JSON Schema bytes into a reusable validator.
func compileSchema(data []byte) *jsonschema.Schema {
	if len(bytes.TrimSpace(data)) == 0 {
		return nil
	}
	compiler := jsonschema.NewCompiler()
	if err := compiler.AddResource("inline.json", bytes.NewReader(data)); err != nil {
		fmt.Printf("schema compile add resource failed: %v\n", err)
		return nil
	}
	schema, err := compiler.Compile("inline.json")
	if err != nil {
		fmt.Printf("schema compile failed: %v\n", err)
		return nil
	}
	return schema
}

// validateSchema uses a compiled schema against a Go value.
func validateSchema(schema *jsonschema.Schema, value any) error {
	if schema == nil {
		return nil
	}
	return schema.Validate(value)
}
